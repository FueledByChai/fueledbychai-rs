//! What each answer to an order request means: one final outcome, or one query result. The
//! sources, each read 2026-12-17: Monaco's errors page,
//! <https://docs.0xmonaco.com/reference/errors.md> (the envelope, the classes, the retry rules),
//! its error codes, <https://docs.0xmonaco.com/reference/details/error-codes.md>, its rate limits,
//! <https://docs.0xmonaco.com/developers/rate-limits.md>, its order lifecycle,
//! <https://docs.0xmonaco.com/reference/details/order-lifecycle.md>, and its OpenAPI document.
//!
//! A refusal is told by its HTTP status, the class in `error` and the `code` when it has one,
//! each as a row of [`REFUSALS`]. The `message` is for people: a refusal carries it along
//! ([`Reject::raw`]), and nothing is decided by it.

use core::time::Duration;

use fbc_core::{
    AckLevel, CancelReason, CidMatch, DecodeScope, Effect, Effects, ExecEvent, ExecSink,
    HttpFailure, HttpResponse, HttpTag, ItemRef, Lots, ModeScope, OpKind, OrderUpdate, QueryAnswer,
    RateCharge, Reject, RejectKind, RpcId, SpecTable, SubmitOutcome, Tif, VenueMeta, VenueMode,
    VenueOrderId, VenueOrderState,
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::account::Origin;
use super::order::{self, optional, venue_id};
use super::{Asked, Awaited, MonacoOrders, ORDER_STREAM, ORDER_TAGS, push};
use crate::auth::SessionNumber;
use crate::discover::plain_decimal;
use crate::md::json::{Obj, text, uint};

/// What a documented refusal means for the request it answers.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Meaning {
    /// Monaco did not apply it.
    Refused(RejectKind),
    /// Monaco did not apply it and says when to send again, if at all:
    /// [`RejectKind::RateLimited`] with that wait.
    BackOff,
    /// Monaco may have applied it.
    Unknown,
}

/// One documented refusal.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct Refusal {
    /// The HTTP status.
    pub status: u16,
    /// The envelope's `error`.
    pub class: &'static str,
    /// The envelope's `code`; `None` for a refusal that carries none.
    pub code: Option<&'static str>,
    pub means: Meaning,
}

const fn row(
    status: u16,
    class: &'static str,
    code: Option<&'static str>,
    means: Meaning,
) -> Refusal {
    Refusal {
        status,
        class,
        code,
        means,
    }
}

const OTHER: Meaning = Meaning::Refused(RejectKind::Other);
const MARGIN: Meaning = Meaning::Refused(RejectKind::Margin);
const QUANTITY: Meaning = Meaning::Refused(RejectKind::InvalidQty);
const PRICE: Meaning = Meaning::Refused(RejectKind::InvalidPrice);
const CROSSES: Meaning = Meaning::Refused(RejectKind::PostOnlyWouldCross);
const NO_ORDER: Meaning = Meaning::Refused(RejectKind::NotFound);
const REGION: Meaning = Meaning::Refused(RejectKind::Unsupported);
const HALTED: Meaning = Meaning::Refused(RejectKind::VenueMode(VenueMode::Halted));
const REDUCE_ONLY: Meaning = Meaning::Refused(RejectKind::VenueMode(VenueMode::ReduceOnly));
const CANCEL_ONLY: Meaning = Meaning::Refused(RejectKind::VenueMode(VenueMode::CancelOnly));

/// The documented refusals an order request can meet: every class of the errors page, with the one
/// status it has there, for a refusal with no code; every code of the error-codes page's "Order
/// and matching codes"; and its access codes that are no 401. (It gives `ADDRESS_RESTRICTED` for a
/// sign-in or a withdrawal's destination alone, so on an order it is listed to be safe.) One that
/// is no row here is not documented, and its request is [`Unknown`](SubmitOutcome::Unknown).
///
/// The rows are what the pages say of an order. What they say apart of a cancel or of the timer is
/// applied where the request is known (`Asked::means`).
///
/// A row is judged by whether the order exists. A refusal before Monaco took the request is
/// `Refused`. Where the pages say the request may have been applied, or do not say it was not (a
/// 500, a bare 503, a 409 with no code, a 413 the retry rules leave out), it is `Unknown`.
///
/// **Each coded 409 is `Unknown` too.** Monaco did not apply such a place, but it says that an
/// order under our client id is resting, or was accepted. Refused, our record of that client id
/// would end, and an order it then names would be hidden: fbc-oms neither cancels nor lists one
/// whose record has ended. `Unknown` counts as resting until the ladder or the order's own events
/// say otherwise (decision 0005).
///
/// **A 400 with no code is `Other`, on a cancel too.** Monaco answers a cancel so when the order
/// has already ended, and, for a delegated session, when it has not stored the order yet
/// (<https://docs.0xmonaco.com/developers/market-maker-runbook.md>), which then still rests. Only
/// the message tells the two apart. `Other` clears the cancel and ends nothing, so the order may be
/// cancelled again and its own events end it. `AlreadyTerminal` would be false of an order that
/// rests, and `NotFound` would hand it to the Unknown ladder, where the planner stops cancelling
/// it. Its events do not always come: Monaco replays no frame missed while the stream was down, so
/// the codec then reads the order by its id ([`MonacoExec`](super::MonacoExec)).
///
/// Only [`RejectKind::Unsupported`] is the region's, so a consumer can tell it from any other.
pub const REFUSALS: [Refusal; 52] = [
    row(400, "BAD_REQUEST", None, OTHER),
    row(400, "BAD_REQUEST", Some("INVALID_ORDER"), OTHER),
    row(400, "BAD_REQUEST", Some("INSUFFICIENT_BALANCE"), MARGIN),
    row(
        400,
        "BAD_REQUEST",
        Some("INSUFFICIENT_LOCKED_BALANCE"),
        MARGIN,
    ),
    row(400, "BAD_REQUEST", Some("BALANCE_NOT_FOUND"), MARGIN),
    row(400, "BAD_REQUEST", Some("INSUFFICIENT_LIQUIDITY"), OTHER),
    row(400, "BAD_REQUEST", Some("POST_ONLY_WOULD_CROSS"), CROSSES),
    row(400, "BAD_REQUEST", Some("SELF_TRADE_NOT_ALLOWED"), OTHER),
    row(400, "BAD_REQUEST", Some("MARGIN_MODE_CONFLICT"), OTHER),
    row(400, "BAD_REQUEST", Some("CROSS_MARGIN_NOT_ALLOWED"), OTHER),
    row(400, "BAD_REQUEST", Some("ORDER_CAP_EXCEEDED"), OTHER),
    row(400, "BAD_REQUEST", Some("INVALID_TRADING_PAIR"), OTHER),
    row(400, "BAD_REQUEST", Some("INVALID_UUID"), OTHER),
    row(400, "BAD_REQUEST", Some("EXCEEDS_LIMIT"), QUANTITY),
    row(400, "BAD_REQUEST", Some("EXCEEDS_DAILY_LIMIT"), QUANTITY),
    row(400, "BAD_REQUEST", Some("QUANTITY_EXCEEDED"), QUANTITY),
    row(400, "BAD_REQUEST", Some("ORDER_EXPIRED"), OTHER),
    row(400, "BAD_REQUEST", Some("PRICE_MISMATCH"), PRICE),
    row(
        400,
        "BAD_REQUEST",
        Some("LIQUIDATION_ACCOUNT_NOT_LIQUIDATING"),
        OTHER,
    ),
    // The session refused. With the code, the order is another account's and the session stands.
    row(401, "UNAUTHORIZED", None, OTHER),
    ANOTHERS_ORDER,
    row(403, "FORBIDDEN", None, OTHER),
    // "Only reduce-only orders that close a perp position are accepted."
    row(403, "FORBIDDEN", Some("APPLICATION_INACTIVE"), REDUCE_ONLY),
    row(403, "FORBIDDEN", Some("ACCOUNT_DEACTIVATED"), HALTED),
    row(403, "ADDRESS_RESTRICTED", None, HALTED),
    row(
        403,
        "ADDRESS_RESTRICTED",
        Some("ADDRESS_RESTRICTED"),
        HALTED,
    ),
    row(403, "ACCOUNT_RESTRICTED", None, HALTED),
    row(
        403,
        "ACCOUNT_RESTRICTED",
        Some("ACCOUNT_RESTRICTED"),
        HALTED,
    ),
    // With no code, what is missing is not named; on a cancel it is the order.
    row(404, "NOT_FOUND", None, OTHER),
    row(404, "NOT_FOUND", Some("ORDER_NOT_FOUND"), NO_ORDER),
    row(404, "NOT_FOUND", Some("TRADING_PAIR_NOT_FOUND"), OTHER),
    row(404, "NOT_FOUND", Some("USER_NOT_FOUND"), OTHER),
    row(404, "NOT_FOUND", Some("APPLICATION_NOT_FOUND"), OTHER),
    row(404, "NOT_FOUND", Some("COPY_RELATIONSHIP_NOT_FOUND"), OTHER),
    row(409, "CONFLICT", None, Meaning::Unknown),
    row(
        409,
        "CONFLICT",
        Some("CLIENT_ORDER_ID_CONFLICT"),
        Meaning::Unknown,
    ),
    row(
        409,
        "CONFLICT",
        Some("IDEMPOTENCY_KEY_CONFLICT"),
        Meaning::Unknown,
    ),
    row(
        409,
        "CONFLICT",
        Some("ORDER_ALREADY_EXISTS"),
        Meaning::Unknown,
    ),
    row(413, "PAYLOAD_TOO_LARGE", None, Meaning::Unknown),
    row(422, "VALIDATION_ERROR", None, OTHER),
    // The errors page says this class carries no code; the rate-limits page calls it one.
    row(429, "RATE_LIMIT_EXCEEDED", None, Meaning::BackOff),
    row(
        429,
        "RATE_LIMIT_EXCEEDED",
        Some("RATE_LIMIT_EXCEEDED"),
        Meaning::BackOff,
    ),
    row(451, "REGION_RESTRICTED", None, REGION),
    row(500, "INTERNAL_ERROR", None, Meaning::Unknown),
    row(500, "MATCHING_ENGINE_ERROR", None, Meaning::Unknown),
    row(502, "BAD_GATEWAY", None, Meaning::Unknown),
    row(503, "SERVICE_UNAVAILABLE", None, Meaning::Unknown),
    row(
        503,
        "SERVICE_UNAVAILABLE",
        Some("MARKET_UNAVAILABLE"),
        HALTED,
    ),
    row(
        503,
        "SERVICE_UNAVAILABLE",
        Some("OVERLOADED"),
        Meaning::BackOff,
    ),
    row(
        503,
        "SERVICE_UNAVAILABLE",
        Some("ORDER_SUBMISSION_CAPACITY_EXCEEDED"),
        Meaning::BackOff,
    ),
    // "The order may exist."
    row(
        503,
        "SERVICE_UNAVAILABLE",
        Some("ORDER_SUBMISSION_UNAVAILABLE"),
        Meaning::Unknown,
    ),
    // Maintenance: "Order cancels and position closes still work."
    row(503, "OPERATIONS_BLOCKED", None, CANCEL_ONLY),
];

/// The one 401 that is not of the session.
const ANOTHERS_ORDER: Refusal = row(401, "UNAUTHORIZED", Some("UNAUTHORIZED"), OTHER);

/// The longest wait a hint is taken for: the longest block Monaco documents. "An IP that keeps
/// sending after repeated `429`s is blocked at the edge for five minutes, and for an hour if
/// blocked again within ten minutes" (its rate-limits page).
const LONGEST_WAIT: Duration = Duration::from_secs(3_600);

impl MonacoOrders {
    /// Reads the answer to the request `tag` names: pushes one final outcome for it, or one query
    /// result, and gives the session Monaco refused, if it refused one, for
    /// [`SignInCycle::session_refused`](crate::auth::SignInCycle::session_refused). It is the
    /// session that signed the request, which may not be the live one. A tag that is not of a
    /// request of ours does nothing.
    ///
    /// Beside the outcome:
    ///
    /// - An accepted order that Monaco then refused unfilled ends with an order event after its
    ///   acceptance, so it ends even if its own events are lost: `Canceled(Unfilled)` for an IOC,
    ///   else `Rejected`.
    /// - A 429 holds the budget its request spent for the wait Monaco gives, with an
    ///   [`Effect::RateLimited`] on [`ORDER_STREAM`], or every budget when it is a block at the
    ///   edge. The limiter counts such a 429 twice, since the runtime counts each one it sees
    ///   (FBC-rnol).
    /// - The first 451 pushes [`VenueMode::Halted`] for the account, and no place is encoded after
    ///   it ([`Self::region_refused`]).
    ///
    /// A request not held, since it timed out or was asked on an earlier connection, is
    /// [`Unknown`](SubmitOutcome::Unknown) whatever its answer says.
    #[must_use]
    pub fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Option<SessionNumber> {
        if !Self::owns_request(tag) {
            return None;
        }
        let rpc = RpcId(tag.0 - ORDER_TAGS);
        let awaited = self.awaited.remove(&rpc);
        let item = awaited.as_ref().map(|a| a.asked.item());
        let resp = match resp {
            Ok(resp) => resp,
            Err(failure) => {
                push(sink, rpc, item, failure.outcome());
                return None;
            }
        };
        let shown = core::str::from_utf8(resp.body).ok();
        let body: Option<Obj> = shown.and_then(|shown| serde_json::from_str(shown).ok());
        let wait = retry_after(&resp, body.as_ref());
        if resp.status == 451 && !self.region_refused {
            self.region_refused = true;
            let halted = ExecEvent::Mode {
                scope: ModeScope::Account,
                mode: VenueMode::Halted,
            };
            sink.push(VenueMeta::NONE, halted);
        }
        if resp.status == 429 {
            let charge = awaited.as_ref().map(|a| a.charge);
            hold(charge, body.as_ref(), wait, fx);
        }
        let Some(Awaited { session, asked, .. }) = awaited else {
            push(sink, rpc, None, SubmitOutcome::Unknown);
            return None;
        };
        if (200..300).contains(&resp.status) {
            let read = body.and_then(|body| asked.success(rpc, &body, scope, specs, sink));
            if read.is_none() {
                push(sink, rpc, item, SubmitOutcome::Unknown);
            }
            return None;
        }
        let refusal = body.as_ref().and_then(|body| documented(resp.status, body));
        if let Asked::Query { target, .. } = &asked
            && refusal.is_some_and(|r| r.code == Some("ORDER_NOT_FOUND"))
        {
            // Nothing found proves nothing: the row may not be readable yet.
            let nothing = QueryAnswer::new(rpc, target.clone(), None);
            let nothing = nothing.expect("no row names another order");
            sink.push(VenueMeta::NONE, ExecEvent::QueryResult(nothing));
            return None;
        }
        let kind = match refusal.map(|row| asked.means(row)) {
            Some(Meaning::Refused(kind)) => Some(kind),
            Some(Meaning::BackOff) => Some(RejectKind::RateLimited { retry_after: wait }),
            Some(Meaning::Unknown) => None,
            // A signature or a session refused is plain text, which is not to be parsed.
            None => {
                (resp.status == 401 && shown.is_some_and(plain_text)).then_some(RejectKind::Other)
            }
        };
        let message = body.as_ref().and_then(|body| body.get("message")?.as_str());
        let outcome = kind.map_or(SubmitOutcome::Unknown, |kind| {
            SubmitOutcome::Rejected(Reject {
                kind,
                venue_code: refusal.map(|row| row.code.unwrap_or(row.class).into()),
                raw: message.or(shown).unwrap_or_default().into(),
            })
        });
        push(sink, rpc, item, outcome);
        (resp.status == 401 && refusal != Some(ANOTHERS_ORDER)).then_some(session)
    }
}

impl Asked {
    /// What `row` means for this request, where the pages say of it apart what they do not say of
    /// an order.
    fn means(&self, row: Refusal) -> Meaning {
        match (self, row.status, row.code) {
            // What a cancel names and Monaco does not find is the order.
            (Asked::Cancel { .. }, 404, None) => NO_ORDER,
            // "With error code OVERLOADED the matching engine refused the call before applying it";
            // "Any other 503 is a transport failure whose outcome is unknown" (the OpenAPI
            // document, `cancel-all-after`).
            (Asked::Timer { .. }, 503, code) if code != Some("OVERLOADED") => Meaning::Unknown,
            _ => row.means,
        }
    }

    /// Pushes what the body of a success says of this request, or nothing, and `None`, when it is
    /// not that of one: a value missing or not as documented, or one that answers another request.
    fn success(
        &self,
        rpc: RpcId,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Option<()> {
        let accepted = SubmitOutcome::Accepted {
            ack: AckLevel::Final,
        };
        match self {
            Asked::Place {
                cid,
                inst,
                side,
                tif,
            } => {
                // These two values are the acceptance, and nothing beside them takes it back. A
                // `matchResult` that cannot be read leaves open only how the order stands, which
                // its own events say. Calling the place `Unknown` for that would lose the id with
                // it, the one thing a cancel or a query can name the order by.
                let vid = succeeded(body, scope)?;
                let result = body.get("matchResult").and_then(Value::as_object);
                let ended = result.and_then(|result| unfilled(result, *tif));
                let item = ItemRef {
                    vid: Some(vid.clone()),
                    ..self.item()
                };
                push(sink, rpc, Some(item), accepted);
                if let Some(state) = ended {
                    let end = OrderUpdate {
                        cid: Some(CidMatch::Ours(*cid)),
                        vid: Some(vid),
                        inst: *inst,
                        side: *side,
                        state,
                        cum_filled: Lots::ZERO,
                        px: None,
                        qty: None,
                        post_only: None,
                        reduce_only: None,
                    };
                    sink.push(VenueMeta::NONE, ExecEvent::Order(end));
                }
            }
            // That Monaco took the cancel is no end of the order: its own event is.
            Asked::Cancel { vid, .. } => {
                let same = succeeded(body, scope)? == *vid;
                same.then(|| push(sink, rpc, Some(self.item()), accepted))?;
            }
            // A timer not shown set protects nothing. `cancelAt` is "Absent when the timer was
            // disarmed" (the OpenAPI document).
            Asked::Timer { pair, millis } => {
                text(body, "cancelAt").ok()?;
                let same = text(body, "tradingPairId").ok()? == pair
                    && uint(body, "timeoutMs").ok()? == *millis;
                same.then(|| push(sink, rpc, Some(self.item()), accepted))?;
            }
            Asked::Query { target, inst, pair } => {
                let spec = specs.get(*inst)?;
                let (meta, row) = order::read(body, pair, spec, Origin::Account, scope).ok()?;
                let answer = QueryAnswer::new(rpc, target.clone(), Some(row))?;
                sink.push(meta, ExecEvent::QueryResult(answer));
            }
        }
        Some(())
    }
}

/// The order a success of a place or a cancel names, when it says it is one.
fn succeeded(body: &Obj, scope: &DecodeScope<'_>) -> Option<VenueOrderId> {
    (text(body, "status").ok()? == "SUCCESS").then_some(())?;
    venue_id(body, "orderId", scope).ok()
}

/// How an accepted order ended unfilled, as its match `result` says. `None` when it did not end so,
/// or `result` is not as documented: its own events then say how it stands.
///
/// "An `IOC` or `FOK` order that can't fill is accepted and then rejected" (order fields). One
/// `REJECTED` with something filled contradicts itself, so it ends nothing here.
fn unfilled(result: &Obj, tif: Tif) -> Option<VenueOrderState> {
    let state = order::state(text(result, "status").ok()?, None)?;
    let filled = match optional(result, "totalFilled", Value::as_str).ok()? {
        Some(filled) => plain_decimal(filled)?,
        None => Decimal::ZERO,
    };
    let refused = matches!(state, VenueOrderState::Rejected(_)) && filled.is_zero();
    refused.then_some(match tif {
        Tif::Ioc => VenueOrderState::Canceled(CancelReason::Unfilled),
        _ => state,
    })
}

/// The row of [`REFUSALS`] an error envelope is: its `statusCode` the status it came with, and its
/// class and code documented together under it.
fn documented(status: u16, body: &Obj) -> Option<Refusal> {
    if uint(body, "statusCode").ok()? != u64::from(status) {
        return None;
    }
    let class = text(body, "error").ok()?;
    let code = optional(body, "code", Value::as_str).ok()?;
    let row = (status, class, code);
    REFUSALS
        .into_iter()
        .find(|r| (r.status, r.class, r.code) == row)
}

/// Whether `body` is words and not JSON, nor the start of some: a cut-off envelope says nothing.
fn plain_text(body: &str) -> bool {
    let body = body.trim();
    !body.is_empty()
        && !body.starts_with(['{', '['])
        && serde_json::from_str::<Value>(body).is_err()
}

/// How long Monaco says to wait: the `Retry-After` header, or `details.retryAfter` when there is
/// none to read, each in whole seconds and at most [`LONGEST_WAIT`]. A block at the edge has only
/// the second. A wait of zero holds nothing, so it is none: with no hint the limiter holds for the
/// longest window it knows (decision 0030).
pub(super) fn retry_after(resp: &HttpResponse<'_>, body: Option<&Obj>) -> Option<Duration> {
    let header = resp
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .map(|(_, value)| value.trim())
        .filter(|value| value.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|value| value.parse().ok());
    let stated = details(body).and_then(|d| d.get("retryAfter")?.as_u64());
    let hint = [header, stated]
        .into_iter()
        .flatten()
        .find(|secs| *secs > 0);
    hint.map(|secs| Duration::from_secs(secs).min(LONGEST_WAIT))
}

fn details(body: Option<&Obj>) -> Option<&Obj> {
    body?.get("details")?.as_object()
}

/// Holds what a 429 says to: the budget `spent` by the request it answers, or every one when it is a block
/// at the edge, which is of the address whatever it sends, and which sending through it lengthens.
pub(super) fn hold(
    spent: Option<RateCharge>,
    body: Option<&Obj>,
    retry_after: Option<Duration>,
    fx: &mut Effects,
) {
    let reason = details(body)
        .and_then(|d| d.get("reason"))
        .and_then(Value::as_str);
    let budgets = match reason {
        Some("edge_429_flood" | "edge_request_flood") => {
            [OpKind::Place, OpKind::Cancel, OpKind::Query]
                .map(|op| RateCharge::one(op, None))
                .to_vec()
        }
        _ => spent.into_iter().collect(),
    };
    for charge in budgets {
        fx.push(Effect::RateLimited {
            stream: ORDER_STREAM,
            charge: Some(charge),
            retry_after,
        });
    }
}
