//! What each answer to an order request means: one outcome, or one query result. The source is
//! GRVT's trading API page, <https://api-docs.grvt.io/trading_api/>, read 2026-12-26, but for 451,
//! which no page of GRVT's gives (decision 0194 item 8).
//!
//! A refusal is told by its `code` alone, each a row of [`REFUSALS`]. An order has ended when its
//! `status` says so, and its `reject_reason`, each a row of [`REASONS`], only says why. A message is
//! for people: a refusal carries it along ([`Reject::raw`]), and nothing is decided by it.

use core::ops::Range;
use std::borrow::Cow;

use fbc_core::{
    AckLevel, CancelReason, CidMatch, ClientOrderId, DecodeError, DecodeScope, Effect, Effects,
    ExchNs, ExchTsKind, ExecEvent, ExecSink, Feature, InstrumentId, InstrumentSpec, ItemRef, Lots,
    ModeScope, OrderRef, OrderUpdate, QueryAnswer, RateCharge, Reject, RejectKind, RpcId, Side,
    SpecTable, SubmitOutcome, TerminalReject, Ticks, VenueMeta, VenueMode, VenueOrderId,
    VenueOrderSnapshot, VenueOrderState, encode_cid,
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::caps::CLIENT_ID;
use super::encode::order_id;
use super::{Asked, Awaited, GrvtOrders, ORDER_STREAM, push};
use crate::md::json::{Obj, array, boolean, count, decimal, lots, malformed, object, text, ticks};
use crate::unread::note_others;

/// The requests a code is documented for.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Request {
    /// `v1/create_order`.
    Create,
    /// `v1/cancel_order`.
    Cancel,
    /// `v1/cancel_on_disconnect`.
    Timer,
    /// `v1/order`.
    Read,
}

/// What a documented refusal means for the request it answers.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Meaning {
    /// GRVT did not apply it.
    Refused(RejectKind),
    /// GRVT did not apply it: too many requests. The budget it spent is held.
    RateLimited,
    /// GRVT holds no order the read named, which proves nothing: it may not be readable yet.
    NothingFound,
    /// GRVT may have applied it.
    Unknown,
}

/// One documented refusal.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct Refusal {
    /// The error's `code`.
    pub code: u16,
    /// The HTTP status the page gives it.
    pub status: u16,
    /// The requests whose tables list it. Beside any other it is not documented.
    pub of: &'static [Request],
    pub means: Meaning,
}

const EVERY: &[Request] = &[
    Request::Create,
    Request::Cancel,
    Request::Timer,
    Request::Read,
];
const CREATE: &[Request] = &[Request::Create];
const CANCEL: &[Request] = &[Request::Cancel];
const TIMER: &[Request] = &[Request::Timer];
const READ: &[Request] = &[Request::Read];
const NAMED: &[Request] = &[Request::Cancel, Request::Read];

/// One row of [`REFUSALS`].
macro_rules! row {
    ($code:literal, $status:literal, $of:expr, $means:expr) => {
        Refusal {
            code: $code,
            status: $status,
            of: $of,
            means: $means,
        }
    };
}

const OTHER: Meaning = Meaning::Refused(RejectKind::Other);
const PRICE: Meaning = Meaning::Refused(RejectKind::InvalidPrice);
const QUANTITY: Meaning = Meaning::Refused(RejectKind::InvalidQty);
const NOTIONAL: Meaning = Meaning::Refused(RejectKind::MinNotional);
const MARGIN: Meaning = Meaning::Refused(RejectKind::Margin);
const CLOSED: Meaning = Meaning::Refused(HALTED);
const REDUCE_ONLY: Meaning = Meaning::Refused(RejectKind::VenueMode(VenueMode::ReduceOnly));
const POST_ONLY_IOC: Meaning =
    Meaning::Refused(RejectKind::FlagConflict(Feature::PostOnly, Feature::Ioc));

const HALTED: RejectKind = RejectKind::VenueMode(VenueMode::Halted);

/// Every code the page lists for the four requests sent. One that is no row here, or is not listed
/// for the request it answers, is not documented, and that request is
/// [`Unknown`](SubmitOutcome::Unknown).
///
/// A row is judged by whether the order exists. A check that comes before GRVT took the request is
/// `Refused`; every 500, 503 and 504 is `Unknown`, since the page says nothing of what was done.
/// Two rows of status 400 are `Unknown` too:
///
/// - **2012**, "Client Order ID overlaps with existing active order": GRVT did not take this order,
///   but one under our client id is resting. Refused, our record of that id would end and the order
///   it names would be hidden.
/// - **2084**, "Post-order check failed": the page does not say whether the order it follows stands.
///
/// **A cancel's refusal ends no order**: none is [`RejectKind::NotFound`] or
/// [`RejectKind::AlreadyTerminal`].
///
/// 2090 is a 429 by its status, but it counts open orders, not requests, so it holds no budget.
///
/// [`RejectKind::Unsupported`] is not used here. It is the region's refusal alone, so a consumer
/// can tell that one from any other.
pub const REFUSALS: [Refusal; 95] = [
    row!(1000, 401, EVERY, OTHER),
    row!(1001, 403, EVERY, OTHER),
    row!(1002, 500, EVERY, Meaning::Unknown),
    row!(1003, 400, EVERY, OTHER),
    row!(1004, 404, CREATE, OTHER),
    row!(1004, 404, READ, Meaning::NothingFound),
    row!(1005, 500, CREATE, Meaning::Unknown),
    row!(1006, 429, EVERY, Meaning::RateLimited),
    row!(1008, 401, EVERY, OTHER),
    row!(1009, 503, CREATE, Meaning::Unknown),
    row!(1012, 400, CREATE, OTHER),
    row!(1014, 504, READ, Meaning::Unknown),
    row!(1015, 503, READ, Meaning::Unknown),
    row!(1400, 403, CREATE, OTHER),
    row!(2000, 403, CREATE, OTHER),
    row!(2001, 403, CREATE, OTHER),
    row!(2002, 403, CREATE, OTHER),
    row!(2003, 403, CREATE, OTHER),
    row!(2004, 403, CREATE, OTHER),
    row!(2005, 403, CREATE, OTHER),
    row!(2006, 403, CREATE, OTHER),
    row!(2007, 403, CREATE, OTHER),
    row!(2010, 400, CREATE, OTHER),
    row!(2011, 400, CREATE, OTHER),
    row!(2012, 400, CREATE, Meaning::Unknown),
    row!(2020, 400, CREATE, OTHER),
    row!(2021, 400, CREATE, PRICE),
    row!(2030, 400, CREATE, OTHER),
    row!(2031, 400, CREATE, OTHER),
    row!(2032, 400, CREATE, POST_ONLY_IOC),
    row!(2040, 400, CREATE, OTHER),
    row!(2041, 400, CREATE, OTHER),
    row!(2042, 400, CREATE, OTHER),
    row!(2050, 400, CREATE, OTHER),
    row!(2051, 400, CREATE, OTHER),
    row!(2060, 400, CREATE, CLOSED),
    row!(2061, 400, CREATE, OTHER),
    row!(2062, 400, CREATE, QUANTITY),
    row!(2063, 400, CREATE, QUANTITY),
    row!(2064, 400, CREATE, PRICE),
    row!(2065, 400, CREATE, QUANTITY),
    row!(2066, 400, CREATE, NOTIONAL),
    row!(2067, 400, CREATE, NOTIONAL),
    row!(2070, 400, CREATE, OTHER),
    row!(2080, 400, CREATE, MARGIN),
    row!(2081, 400, CREATE, QUANTITY),
    row!(2082, 400, CREATE, OTHER),
    row!(2083, 400, CREATE, QUANTITY),
    row!(2084, 400, CREATE, Meaning::Unknown),
    row!(2090, 429, CREATE, OTHER),
    row!(2091, 403, CREATE, REDUCE_ONLY),
    row!(2110, 400, CREATE, OTHER),
    row!(2111, 400, CREATE, OTHER),
    row!(2112, 400, CREATE, OTHER),
    row!(2113, 400, CREATE, OTHER),
    row!(2114, 400, CREATE, OTHER),
    row!(2115, 400, CREATE, OTHER),
    row!(2116, 400, CREATE, OTHER),
    row!(2117, 400, CREATE, OTHER),
    row!(2118, 400, CREATE, OTHER),
    row!(2147, 400, CREATE, OTHER),
    row!(2148, 400, CREATE, OTHER),
    row!(2242, 400, CREATE, OTHER),
    row!(2300, 400, CANCEL, OTHER),
    row!(2301, 400, CANCEL, OTHER),
    row!(2400, 400, CREATE, OTHER),
    row!(2401, 400, CREATE, OTHER),
    row!(2402, 400, CREATE, QUANTITY),
    row!(2450, 400, CREATE, OTHER),
    row!(2451, 400, CREATE, OTHER),
    row!(2452, 400, CREATE, OTHER),
    row!(2453, 400, CREATE, OTHER),
    row!(3004, 500, CREATE, Meaning::Unknown),
    row!(3005, 500, CREATE, Meaning::Unknown),
    row!(3006, 500, CREATE, Meaning::Unknown),
    row!(3021, 400, NAMED, OTHER),
    row!(6000, 400, TIMER, OTHER),
    row!(7303, 400, CREATE, CLOSED),
    row!(7304, 400, CREATE, REDUCE_ONLY),
    row!(7600, 400, CREATE, OTHER),
    row!(7601, 400, CREATE, OTHER),
    row!(7602, 400, CREATE, OTHER),
    row!(7603, 400, CREATE, OTHER),
    row!(7701, 403, CREATE, OTHER),
    row!(7704, 400, CREATE, OTHER),
    row!(7705, 400, CREATE, OTHER),
    row!(7706, 400, CREATE, OTHER),
    row!(7707, 400, CREATE, OTHER),
    row!(7708, 400, CREATE, OTHER),
    row!(7709, 400, CREATE, OTHER),
    row!(7711, 400, CREATE, OTHER),
    row!(7712, 400, CREATE, OTHER),
    row!(7723, 400, CREATE, OTHER),
    row!(7724, 400, CREATE, OTHER),
    row!(7726, 400, CREATE, CLOSED),
];

/// Why an order that GRVT ended did, read from its reason.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Ended {
    /// `canceled` when its status is `CANCELLED`, and `refused` when it is `REJECTED`.
    As {
        canceled: CancelReason,
        refused: RejectKind,
    },
    /// Its signature expired: [`VenueOrderState::Expired`], or [`RejectKind::Other`].
    Expired,
    /// Another active order has its client id, so one under our id may rest: this one's end is not
    /// told, and the order stays `Unknown`.
    Unknown,
}

/// One documented `reject_reason`.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct Reason {
    pub name: &'static str,
    pub means: Ended,
}

/// One row of [`REASONS`]: what it means, or how an order cancelled and one rejected for it ended,
/// or neither, for one that says nothing a [`CancelReason`] or a [`RejectKind`] has a word for.
macro_rules! reason {
    ($name:literal) => {
        reason!($name, CancelReason::Venue, RejectKind::Other)
    };
    ($name:literal, $canceled:expr, $refused:expr $(,)?) => {
        reason!(
            $name,
            Ended::As {
                canceled: $canceled,
                refused: $refused,
            }
        )
    };
    ($name:literal, $means:expr $(,)?) => {
        Reason {
            name: $name,
            means: $means,
        }
    };
}

/// Every `OrderRejectReason` the page lists. The order's status decides that it ended, so one ended
/// for a reason that is not here, or with none, has ended too: [`CancelReason::Venue`] when it was
/// cancelled and [`RejectKind::Other`] when it was refused. So have `UNSPECIFIED` ("order is not
/// cancelled or rejected") and `SYSTEM_FAILOVER` ("loss of order state").
///
/// One reason alone leaves it `Unknown`: `OVERLAPPING_CLIENT_ORDER_ID`, an active order "shares the
/// same clientOrderId", as code 2012 (decision 0198 item 2).
pub const REASONS: [Reason; 76] = [
    reason!("UNSPECIFIED"),
    reason!("CLIENT_CANCEL", CancelReason::Requested, RejectKind::Other),
    reason!(
        "CLIENT_BULK_CANCEL",
        CancelReason::Requested,
        RejectKind::Other,
    ),
    reason!(
        "CLIENT_SESSION_END",
        CancelReason::Disconnect,
        RejectKind::Other,
    ),
    reason!("MARKET_CANCEL", CancelReason::Unfilled, RejectKind::Other),
    reason!("IOC_CANCEL", CancelReason::Unfilled, RejectKind::Other),
    reason!("AON_CANCEL", CancelReason::Unfilled, RejectKind::Other),
    reason!("FOK_CANCEL", CancelReason::Unfilled, RejectKind::Other),
    reason!("EXPIRED", Ended::Expired),
    reason!(
        "FAIL_POST_ONLY",
        CancelReason::PostOnly,
        RejectKind::PostOnlyWouldCross,
    ),
    reason!(
        "FAIL_REDUCE_ONLY",
        CancelReason::ReduceOnly,
        RejectKind::Other,
    ),
    reason!("MM_PROTECTION"),
    reason!(
        "SELF_TRADE_PROTECTION",
        CancelReason::SelfTrade,
        RejectKind::Other,
    ),
    reason!(
        "SELF_MATCHED_SUBACCOUNT",
        CancelReason::SelfTrade,
        RejectKind::Other,
    ),
    reason!("OVERLAPPING_CLIENT_ORDER_ID", Ended::Unknown),
    reason!("BELOW_MARGIN", CancelReason::Venue, RejectKind::Margin),
    reason!("LIQUIDATION", CancelReason::Liquidation, RejectKind::Other),
    reason!("INSTRUMENT_INVALID"),
    reason!("INSTRUMENT_DEACTIVATED", CancelReason::Venue, HALTED),
    reason!("SYSTEM_FAILOVER"),
    reason!("UNAUTHORISED"),
    reason!("SESSION_KEY_EXPIRED"),
    reason!("SUB_ACCOUNT_NOT_FOUND"),
    reason!("NO_TRADE_PERMISSION"),
    reason!("UNSUPPORTED_TIME_IN_FORCE"),
    reason!("MULTI_LEGGED_ORDER"),
    reason!(
        "EXCEED_MAX_POSITION_SIZE",
        CancelReason::Venue,
        RejectKind::InvalidQty,
    ),
    reason!("EXCEED_MAX_SIGNATURE_EXPIRATION"),
    reason!("MARKET_ORDER_WITH_LIMIT_PRICE"),
    reason!(
        "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED",
        CancelReason::Disconnect,
        RejectKind::Other,
    ),
    reason!("OCO_COUNTER_PART_TRIGGERED"),
    reason!(
        "REDUCE_ONLY_LIMIT",
        CancelReason::ReduceOnly,
        RejectKind::Other,
    ),
    reason!("CLIENT_REPLACE", CancelReason::Requested, RejectKind::Other),
    reason!("DERISK_MUST_BE_IOC"),
    reason!("DERISK_MUST_BE_REDUCE_ONLY"),
    reason!("DERISK_NOT_SUPPORTED"),
    reason!("INVALID_ORDER_TYPE"),
    reason!("CURRENCY_NOT_DEFINED"),
    reason!("INVALID_CHAIN_ID"),
    reason!("BUILDER_ORDER_FEE_EXCEED"),
    reason!("BUILDER_ORDER_FEE_NEGATIVE"),
    reason!("BUILDER_ORDER_BUILDER_NOT_AUTHORIZED"),
    reason!("BUILDER_ORDER_BUILDER_NOT_EXIST"),
    reason!("TRADE_PRICE_WORSE_THAN_BANKRUPTCY_PRICE"),
    reason!("TOO_MANY_MAKER_ORDERS"),
    reason!("REDUCE_ONLY_NOT_SUPPORTED_FOR_SPOT_ORDER"),
    reason!("TPSL_NOT_SUPPORTED_FOR_SPOT_ORDER"),
    reason!("SPOT_ORDER_NOT_SUPPORTED"),
    reason!(
        "INSUFFICIENT_BALANCE",
        CancelReason::Venue,
        RejectKind::Margin,
    ),
    reason!("SPOT_TRADING_BLOCKED_DURING_SOCIALIZED_LOSS"),
    reason!(
        "BELOW_MARGIN_WITH_PENALTY_DEVIATION",
        CancelReason::Venue,
        RejectKind::Margin,
    ),
    reason!("CORPORATE_ACTION"),
    reason!("NOT_QUALIFIED_MAKER"),
    reason!("PRIVATE_QUOTE_REQUIRES_RFQ"),
    reason!("STABLE_PERP_REQUIRES_PRICE_BOUND"),
    reason!("UNSUPPORTED_TRIGGER_BY"),
    reason!("RFQ_NOT_FOUND"),
    reason!(
        "RESTING_ORDER_WOULD_CROSS",
        CancelReason::PostOnly,
        RejectKind::PostOnlyWouldCross,
    ),
    reason!("SESSION_CLOSED", CancelReason::Venue, HALTED),
    reason!("RFQ_TERMINATED"),
    reason!("STABLE_PERP_REQUIRES_MULTI_ASSET_MODE"),
    reason!("BORROW_LIMIT_EXCEEDED_AFTER_TRADE"),
    reason!("UNDEPLOYED_LOAN_AUTO_EXCHANGE"),
    reason!(
        "LIQUIDATION_AUTO_EXCHANGE",
        CancelReason::Liquidation,
        RejectKind::Other,
    ),
    reason!("USDC_COLLATERAL_DISABLED"),
    reason!("SFP_POST_ONLY_NOT_ALLOWED"),
    reason!("VAULT_NON_QUOTE_INVESTMENT_CURRENCY"),
    reason!("RFQ_ID_REQUIRES_STABLE_PERP"),
    reason!("RFQ_PRIVATE_POOL_NOT_SUPPORTED"),
    reason!("RFQ_REQUIRES_IOC"),
    reason!("RFQ_MISMATCH"),
    reason!("RFQ_ALREADY_BOUND"),
    reason!("RFQ_MAKER_MUST_BE_ECN"),
    reason!("FOK_NOT_SUPPORTED"),
    reason!("MARKET_ORDER_NOT_SUPPORTED"),
    reason!("STABLE_PERP_ORDER_NOT_SUPPORTED"),
];

/// The status of a refusal for where a request came from: HTTP 451 (decision 0194 item 8). No page
/// of GRVT's gives such a refusal a code. That an error whose `code` is 451 is one too is a reading,
/// since an error over the WebSocket may state no status.
const REGION: u64 = 451;

/// "Order cancel time-to-live settings currently disabled": no cancel by our client id does
/// anything until GRVT enables it again.
const NO_TIME_TO_LIVE: u64 = 2300;

/// An error as read.
pub(super) struct Failure<'a> {
    pub code: Option<u64>,
    /// `None` when it states none, as over a WebSocket; `Some(None)` when it is no whole number.
    status: Option<Option<u64>>,
    message: &'a str,
}

impl<'a> Failure<'a> {
    pub(super) fn read(error: &'a Obj) -> Failure<'a> {
        note_others(
            "the error of an order request's answer",
            error,
            &["code", "message", "status", "request_id"],
        );
        Failure {
            code: error.get("code").and_then(Value::as_u64),
            status: error.get("status").map(Value::as_u64),
            message: text(error, "message").unwrap_or_default(),
        }
    }

    pub(super) fn limited(&self) -> bool {
        self.code == Some(1006)
    }

    /// Why `request` was refused, when it was: `None` when GRVT may have done it, or did not say.
    fn refusal(&self, request: Request) -> Option<RejectKind> {
        if self.region() {
            return Some(RejectKind::Unsupported);
        }
        match self.row(request)?.means {
            Meaning::Refused(kind) => Some(kind),
            Meaning::RateLimited => Some(RejectKind::RateLimited { retry_after: None }),
            Meaning::NothingFound | Meaning::Unknown => None,
        }
    }

    /// Whether an order read found nothing.
    pub(super) fn nothing_found(&self) -> bool {
        // A refusal by region has no row.
        let row = self.row(Request::Read);
        row.is_some_and(|row| row.means == Meaning::NothingFound)
    }

    fn region(&self) -> bool {
        self.code == Some(REGION) || self.status == Some(Some(REGION))
    }

    /// Its row for `request`, when the status it states is the page's.
    fn row(&self, request: Request) -> Option<&'static Refusal> {
        REFUSALS.iter().find(|row| {
            self.code == Some(row.code.into())
                && row.of.contains(&request)
                && self
                    .status
                    .is_none_or(|status| status == Some(row.status.into()))
        })
    }
}

impl GrvtOrders {
    /// Reads `frame`, a message of the trading WebSocket, when it answers a request held here:
    /// pushes one outcome for it, or one query result, and says `true`. A frame that answers none
    /// pushes nothing, and `false`: a stream's, an answer to a request of the codec's own, one to a
    /// request that timed out or was asked on an earlier connection, or no JSON object. The request
    /// a frame that cannot be read was for ends at its timeout, as `Unknown`.
    ///
    /// One answer after a timeout does something: a documented refusal of a place ends its order, as
    /// refused, with an order event by our id, and is `true`. No other late answer is taken for
    /// anything GRVT did. One that refuses a place for its rate also holds the budget the place spent,
    /// even when GRVT has named the order meanwhile and so it is not ended.
    ///
    /// Any answer that names an order of ours, a late one or one to another request included, tells
    /// the places held of it ([`Self::heard`], [`Self::named`]). A place's own answer, a late one
    /// included, whose result names no order that can be read counts as naming the place.
    ///
    /// Beside the outcome:
    ///
    /// - An order whose create is answered `CANCELLED`, as an IOC that did not fill is, or `FILLED`,
    ///   ends with an order event after its acceptance, so it ends even if its own events are lost.
    ///   When what a cancelled one traded, or when, cannot be read, it is `Unknown` instead. A filled
    ///   one is accepted all the same.
    /// - An order read by our id alone that ended under no id of GRVT's, as one refused may, ends with
    ///   an order event, since a query result must give the id; the read itself is then `Unknown`.
    /// - A rate refusal holds the budget its request spent, with an [`Effect::RateLimited`] that
    ///   gives no wait, since GRVT gives none.
    /// - The first refusal by region pushes [`VenueMode::Halted`] for the account, whichever request
    ///   it answers, one not held here included, and no place is encoded after it
    ///   ([`Self::region_refused`]).
    pub fn on_answer(
        &mut self,
        frame: &str,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> bool {
        let Ok(body) = serde_json::from_str::<Obj>(frame) else {
            return false;
        };
        let given = |key: &str| body.get(key).filter(|v| !v.is_null());
        let failure = given("error").and_then(Value::as_object).map(Failure::read);
        if failure.as_ref().is_some_and(Failure::region) && !self.region_refused {
            self.region_refused = true;
            let halted = ExecEvent::Mode {
                scope: ModeScope::Account,
                mode: VenueMode::Halted,
            };
            sink.push(VenueMeta::NONE, halted);
        }
        let result = given("result").and_then(Value::as_object);
        let rpc = given("id").and_then(Value::as_u64).map(RpcId);
        let Some((rpc, Awaited { charge, asked, .. })) =
            rpc.and_then(|rpc| Some((rpc, self.awaited.remove(&rpc)?)))
        else {
            let own = self.unsettled.iter().find_map(|(cid, held)| {
                let late = held.late.is_some_and(|late| Some(late.0) == rpc);
                late.then_some(*cid)
            });
            self.told(given("result"), own, scope, false);
            // Said to be both done and refused is neither.
            let whole = given("result").is_none() || given("error").is_none();
            return whole
                && rpc
                    .is_some_and(|rpc| self.late(rpc, result, failure.as_ref(), scope, sink, fx));
        };
        note_others(
            "an order request's answer",
            &body,
            &["jsonrpc", "result", "error", "id", "method"],
        );
        if failure.as_ref().is_some_and(Failure::limited) {
            fx.push(hold(charge));
        }
        let settled = match (result, &failure) {
            (Some(result), None) if given("error").is_none() => {
                asked.success(rpc, result, scope, specs, sink)
            }
            (None, Some(failure)) if given("result").is_none() => {
                self.refused(rpc, &asked, failure, sink)
            }
            // Neither, or both at once.
            _ => None,
        };
        if settled.is_none() {
            push(sink, rpc, Some(asked.item()), SubmitOutcome::Unknown);
        }
        let own = match asked {
            Asked::Place { cid, .. } => Some(cid),
            _ => None,
        };
        let settled = settled == Some(true);
        self.told(given("result"), own, scope, settled);
        if let Some(cid) = own.filter(|_| settled) {
            self.heard(cid);
        }
        true
    }

    /// Tells the places held what `result` says of the order it names, if that is one of ours.
    /// `settled` is whether what it says was pushed: its end, or the order whole.
    ///
    /// `own` is the place this is the answer to, by its request id. When no order can be told from the
    /// result, it is of that place, which GRVT has therefore named, unless it plainly refuses it with
    /// nothing traded (decision 0198 item 2).
    fn told(
        &mut self,
        result: Option<&Value>,
        own: Option<ClientOrderId>,
        scope: &DecodeScope<'_>,
        settled: bool,
    ) {
        let Some(result) = result else {
            return;
        };
        let result = result.as_object();
        let order = result.and_then(|result| holding(result, "metadata"));
        if !order.is_some_and(|order| self.told_of(order, scope, settled)) {
            let state = result
                .and_then(|result| holding(result, "state"))
                .and_then(|order| object(order, "state").ok());
            if let Some(own) = own.filter(|_| !state.is_some_and(refused_untraded)) {
                self.named(own);
            }
        }
    }

    /// Tells the places held what `order`, a stream's, a read's or an answer's, says of the order it
    /// names, if that is one of ours, and whether it names one at all. `settled` is as for
    /// [`Self::told`].
    pub(super) fn told_of(&mut self, order: &Obj, scope: &DecodeScope<'_>, settled: bool) -> bool {
        let id = match client_id(order) {
            Some(ClientId::Is(id)) if is_a_number(&id) => id,
            Some(ClientId::Rounded(id)) => {
                self.named_rounded(id);
                return false;
            }
            _ => return false,
        };
        let CidMatch::Ours(cid) = scope.client_order_id(&id) else {
            return true;
        };
        let state = object(order, "state").ok();
        let status = state.and_then(|state| text(state, "status").ok());
        match status {
            _ if settled => self.heard(cid),
            // So GRVT does not have it (decision 0198 items 1 and 2).
            _ if state.is_some_and(refused_untraded) => {}
            // Ended, and how was not pushed.
            Some("REJECTED" | "CANCELLED" | "FILLED") => self.named(cid),
            _ if matches!(venue_id(order, scope), Ok(Some(_))) => self.heard(cid),
            _ => self.named(cid),
        }
        true
    }

    /// GRVT named an order whose client id a JSON reader may have rounded to `id`. Each place held
    /// whose own id rounds to the same may be that order, so none of them is ended as never received
    /// (decision 0198 item 2).
    pub(super) fn named_rounded(&mut self, id: u64) {
        for (cid, held) in &mut self.unsettled {
            let ours = encode_cid(&CLIENT_ID, *cid).ok();
            let ours = ours.and_then(|ours| ours.parse::<u64>().ok());
            held.named |= ours.is_some_and(|ours| ours as f64 == id as f64);
        }
    }

    /// Ends the order of a place that timed out as request `rpc`, when this late answer is a
    /// documented refusal of it, and says whether it did. An order GRVT has named meanwhile is left
    /// alone.
    fn late(
        &mut self,
        rpc: RpcId,
        result: Option<&Obj>,
        failure: Option<&Failure<'_>>,
        scope: &DecodeScope<'_>,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> bool {
        let place = self.unsettled.iter().find_map(|(cid, held)| {
            let charge = held.late.filter(|late| late.0 == rpc)?.1;
            Some((*cid, *held, charge))
        });
        let Some((cid, held, charge)) = place else {
            return false;
        };
        if failure.is_some_and(Failure::limited) {
            fx.push(hold(charge));
        }
        let kind = match (result, failure) {
            (Some(result), None) => rejected(result, cid, scope).map(|(_, kind)| kind),
            (None, Some(failure)) => failure.refusal(Request::Create),
            _ => None,
        };
        let Some(end) = kind.filter(|_| !held.named).and_then(TerminalReject::new) else {
            return false;
        };
        let end = Order {
            cid,
            vid: None,
            inst: held.inst,
            side: held.side,
        }
        .ended(VenueOrderState::Rejected(end), Lots::ZERO);
        sink.push(VenueMeta::NONE, end);
        self.heard(cid);
        true
    }

    /// Pushes what `failure` says of `asked`, and whether that settles a place, or nothing, and
    /// `None`, when it is not known.
    fn refused(
        &self,
        rpc: RpcId,
        asked: &Asked,
        failure: &Failure<'_>,
        sink: &mut dyn ExecSink,
    ) -> Option<bool> {
        if let Asked::Query { target, .. } = asked
            && failure.nothing_found()
        {
            let nothing = QueryAnswer::new(rpc, target.clone(), None)?;
            sink.push(VenueMeta::NONE, ExecEvent::QueryResult(nothing));
            return Some(false);
        }
        let kind = failure.refusal(asked.request())?;
        // The table reads it of a cancel alone.
        if failure.code == Some(NO_TIME_TO_LIVE) {
            log::warn!(
                "GRVT refused a cancel by our client id: such cancels are disabled now (code 2300), \
                 so an order it has given no id cannot be cancelled"
            );
        }
        let rejected = SubmitOutcome::Rejected(Reject {
            kind,
            venue_code: failure.code.map(|code| code.to_string().into()),
            raw: self.shown(failure.message).into(),
        });
        push(sink, rpc, Some(asked.item()), rejected);
        // A cancel's refusal ends no order.
        Some(matches!(asked, Asked::Place { .. }))
    }

    /// `message`, unless it names the account, or holds what may name any: an address, or a number
    /// as long as an account's. A refusal is logged by whoever reads it.
    fn shown<'a>(&self, message: &'a str) -> &'a str {
        match self.may_show(message) {
            true => message,
            false => "a message that may name an account, not shown",
        }
    }
}

impl GrvtOrders {
    /// Whether `message` names no account that can be seen: neither what [`Self::told_in`] finds nor a
    /// run of seven digits or more, as the shortest account id GRVT's pages show has. An order id's
    /// digits may hide it too.
    pub(super) fn may_show(&self, message: &str) -> bool {
        let digits = |part: &str| part.len() >= 7;
        let long = message.split(|c: char| !c.is_ascii_digit()).any(digits);
        !long && self.told_in(message).is_empty()
    }

    /// Where `text` holds the account's id, the signer's address, with `0x` or without, or any other
    /// address (`0x` and 40 hex digits or more), in order and apart.
    pub(super) fn told_in(&self, text: &str) -> Vec<Range<usize>> {
        let text = text.to_ascii_lowercase();
        let account = self.sub_account.get().to_string();
        let signer = self.signer.address().as_str().to_ascii_lowercase();
        let known = [account.as_str(), signer.trim_start_matches("0x")];
        let found = known.iter().flat_map(|known| text.match_indices(known));
        let mut parts: Vec<_> = found.map(|(at, part)| at..at + part.len()).collect();
        parts.extend(text.match_indices("0x").filter_map(|(at, _)| {
            let digits = text[at + 2..].bytes();
            let hex = digits.take_while(u8::is_ascii_hexdigit).count();
            (hex >= 40).then_some(at..at + 2 + hex)
        }));
        parts.sort_by_key(|part| part.start);
        parts.dedup_by(|next, last| {
            let joined = next.start <= last.end;
            if joined {
                last.end = last.end.max(next.end);
            }
            joined
        });
        parts
    }
}

impl Asked {
    fn request(&self) -> Request {
        match self {
            Asked::Place { .. } => Request::Create,
            Asked::Cancel { .. } => Request::Cancel,
            Asked::Timer => Request::Timer,
            Asked::Query { .. } => Request::Read,
        }
    }

    /// Pushes what `result` says of this request, and whether that is how the order it names ended,
    /// or the order whole. Nothing, and `None`, when it is not that of one: a value missing or not as
    /// documented, or one that answers another request.
    fn success(
        &self,
        rpc: RpcId,
        result: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Option<bool> {
        let accepted = |ack| SubmitOutcome::Accepted { ack };
        match self {
            // Received, no more: the order ends by its own events (decision 0194 item 5).
            Asked::Cancel { .. } => {
                acknowledged(result)?;
                push(
                    sink,
                    rpc,
                    Some(self.item()),
                    accepted(AckLevel::Provisional),
                );
                Some(false)
            }
            // Decision 0196 item 7.
            Asked::Timer => {
                acknowledged(result)?;
                push(sink, rpc, Some(self.item()), accepted(AckLevel::Final));
                Some(false)
            }
            Asked::Place {
                cid,
                inst,
                side,
                qty,
            } => {
                let order = holding(result, "state")?;
                if matched(order, scope)? != Some(CidMatch::Ours(*cid)) {
                    return None;
                }
                let state = object(order, "state").ok()?;
                let vid = venue_id(order, scope).ok()?;
                let item = ItemRef {
                    vid: vid.clone(),
                    ..self.item()
                };
                // "the exchange can only assign order_ids to already-processed order creations", so
                // without one the order may still be refused.
                let ack = match vid {
                    Some(_) => AckLevel::Final,
                    None => AckLevel::Provisional,
                };
                // What it traded and when are part of its end.
                let filled = || {
                    let filled = lots(traded(state)?, specs.get(*inst)?, "traded_size").ok()?;
                    Some((filled, updated(state)?))
                };
                let (end, filled, meta) = match text(state, "status").ok()? {
                    "PENDING" => {
                        push(sink, rpc, Some(item), accepted(AckLevel::Provisional));
                        return Some(false);
                    }
                    "OPEN" => {
                        push(sink, rpc, Some(item), accepted(ack));
                        return Some(false);
                    }
                    "REJECTED" => {
                        let (reason, kind) = rejected(result, *cid, scope)?;
                        let refused = Reject {
                            kind,
                            venue_code: reason.map(Into::into),
                            raw: Default::default(),
                        };
                        push(sink, rpc, Some(item), SubmitOutcome::Rejected(refused));
                        return Some(true);
                    }
                    "CANCELLED" => {
                        let end = canceled(ended_by(state).1)?;
                        let (filled, meta) = filled().filter(|(filled, _)| filled <= qty)?;
                        (end, filled, meta)
                    }
                    "FILLED" => match filled().filter(|(filled, _)| filled == qty) {
                        Some((filled, meta)) => (VenueOrderState::Filled, filled, meta),
                        None => {
                            push(sink, rpc, Some(item), accepted(ack));
                            return Some(false);
                        }
                    },
                    _ => return None,
                };
                push(sink, rpc, Some(item), accepted(ack));
                let order = Order {
                    cid: *cid,
                    vid,
                    inst: *inst,
                    side: *side,
                };
                sink.push(meta, order.ended(end, filled));
                Some(true)
            }
            Asked::Query { target, inst } => {
                let order = holding(result, "state")?;
                // An answer about an order of ours that leaves its client id out is not one to go by.
                matched(order, scope)?;
                let row = read_order(order, specs.get(*inst)?, scope).ok()??;
                if row.cid.is_none() && target.venue().is_none() {
                    // Asked by our id, and what came back may be another's.
                    return None;
                }
                let Some(vid) = row.vid.clone() else {
                    // A query result must give GRVT's id. An order that ended without one, asked for
                    // by our id alone, ends by an event instead.
                    let (OrderRef::Client(cid), false) =
                        (target, row.state == VenueOrderState::Open)
                    else {
                        return None;
                    };
                    if row.cid != Some(CidMatch::Ours(*cid)) {
                        return None;
                    }
                    let order = Order {
                        cid: *cid,
                        vid: None,
                        inst: *inst,
                        side: row.side,
                    };
                    sink.push(row.meta, order.ended(row.state, row.filled));
                    push(sink, rpc, Some(self.item()), SubmitOutcome::Unknown);
                    return Some(true);
                };
                let meta = row.meta;
                let found = row.listed(*inst, vid);
                let answer = QueryAnswer::new(rpc, target.clone(), Some(found))?;
                sink.push(meta, ExecEvent::QueryResult(answer));
                Some(true)
            }
        }
    }
}

/// An order of ours, as an event of its end names it.
struct Order {
    cid: ClientOrderId,
    vid: Option<VenueOrderId>,
    inst: InstrumentId,
    side: Side,
}

impl Order {
    /// It ended so, with `cum_filled` traded.
    fn ended(self, state: VenueOrderState, cum_filled: Lots) -> ExecEvent {
        ExecEvent::Order(OrderUpdate {
            cid: Some(CidMatch::Ours(self.cid)),
            vid: self.vid,
            inst: self.inst,
            side: self.side,
            state,
            cum_filled,
            px: None,
            qty: None,
            post_only: None,
            reduce_only: None,
        })
    }
}

/// The hold on the budget `charge` spent, after a rate refusal.
pub(super) fn hold(charge: RateCharge) -> Effect {
    Effect::RateLimited {
        stream: ORDER_STREAM,
        charge: Some(charge),
        retry_after: None,
    }
}

/// The object that holds `key`: `result`, or the `result` within it. The page gives the first; an
/// answer recorded in a comment of GRVT's own SDK (`grvt_ccxt_ws.py`) has the second, whose other
/// members are named as the envelope's are (decision 0186).
pub(super) fn holding<'a>(result: &'a Obj, key: &'static str) -> Option<&'a Obj> {
    if result.contains_key(key) {
        return Some(result);
    }
    let within = object(result, "result").ok();
    let within = within.filter(|m| m.contains_key(key))?;
    note_others("the result around a result", result, &["result"]);
    Some(within)
}

/// Whether `result` acknowledges the request: `ack` is `true`, or `"true"` as the page's examples
/// write it.
fn acknowledged(result: &Obj) -> Option<()> {
    let of = holding(result, "ack")?;
    note_others("an acknowledgement", of, &["ack"]);
    let ack = &of["ack"];
    (*ack == Value::Bool(true) || ack == "true").then_some(())
}

/// Whether `id` is a client id a create may carry: digits, and not zero, the page's default.
fn is_a_number(id: &str) -> bool {
    id.bytes().all(|b| b.is_ascii_digit()) && id.bytes().any(|b| b != b'0')
}

/// Whether an order in `state` was refused with nothing traded.
fn refused_untraded(state: &Obj) -> bool {
    text(state, "status").is_ok_and(|status| status == "REJECTED")
        && traded(state).is_some_and(|size| size.is_zero())
}

/// A client id as GRVT sent it back.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(super) enum ClientId<'a> {
    /// Its digits.
    Is(Cow<'a, str>),
    /// A JSON number that a reader which holds numbers in 53 bits may have changed: its last digits
    /// may not be those of the order it names, so it is never taken for ours (decision 0197).
    Rounded(u64),
}

/// `value`, a member `client_order_id`: text, or a whole JSON number.
///
/// Our ids are above 2^63, and such a reader writes one back either as the double's own value or as
/// the shortest digits that read as it. A number that is either is not taken for exact, though one
/// id in 2,048 truly is one.
pub(super) fn read_client_id(value: Option<&Value>) -> Option<ClientId<'_>> {
    let id = match value? {
        Value::String(id) => return Some(ClientId::Is(id.into())),
        value => value.as_u64()?,
    };
    let digits = id.to_string();
    let double = id as f64;
    let rounded = double as u64 == id || double.to_string() == digits;
    Some(match id >= 1 << 53 && rounded {
        true => ClientId::Rounded(id),
        false => ClientId::Is(digits.into()),
    })
}

/// The client id `order` carries.
fn client_id(order: &Obj) -> Option<ClientId<'_>> {
    read_client_id(object(order, "metadata").ok()?.get("client_order_id"))
}

/// Whose `order` is by its client id: `Some(None)` when that may have been rounded, and `None` when
/// it carries none that can be read.
fn matched(order: &Obj, scope: &DecodeScope<'_>) -> Option<Option<CidMatch>> {
    Some(match client_id(order)? {
        ClientId::Is(id) => Some(scope.client_order_id(&id)),
        ClientId::Rounded(_) => None,
    })
}

/// `order`'s id: none when it is left out, empty or zero, the page's default for one GRVT has not
/// given yet, and refused when it is not of the form GRVT gives.
pub(super) fn venue_id(
    order: &Obj,
    scope: &DecodeScope<'_>,
) -> Result<Option<VenueOrderId>, DecodeError> {
    let id = match order.get("order_id") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(id)) => id,
        Some(_) => return Err(malformed("order_id")),
    };
    if id.trim_start_matches("0x").bytes().all(|b| b == b'0') {
        return Ok(None);
    }
    if !order_id(id) {
        return Err(malformed("order_id"));
    }
    scope
        .venue_order_id(id)
        .map(Some)
        .map_err(|_| malformed("order_id"))
}

/// The reason an ended order gives, and what it means. A reason the page does not list is given only
/// when it is written as GRVT writes its own.
fn ended_by(state: &Obj) -> (Option<&str>, Ended) {
    const OTHERWISE: Ended = Ended::As {
        canceled: CancelReason::Venue,
        refused: RejectKind::Other,
    };
    let plain = |b: u8| b.is_ascii_uppercase() || b == b'_';
    let given = text(state, "reject_reason").ok();
    let given = given.filter(|name| (1..=64).contains(&name.len()) && name.bytes().all(plain));
    let row = REASONS.iter().find(|row| Some(row.name) == given);
    (given, row.map_or(OTHERWISE, |row| row.means))
}

/// Why `cid` was refused, when `result` shows it `REJECTED` with nothing traded: the reason it gives
/// and what that means.
fn rejected<'a>(
    result: &'a Obj,
    cid: ClientOrderId,
    scope: &DecodeScope<'_>,
) -> Option<(Option<&'a str>, RejectKind)> {
    let order = holding(result, "state")?;
    let state = object(order, "state").ok()?;
    let ours = matched(order, scope)? == Some(CidMatch::Ours(cid));
    if !ours || text(state, "status").ok()? != "REJECTED" || !traded(state)?.is_zero() {
        return None;
    }
    let (reason, means) = ended_by(state);
    Some((reason, refused(means)?))
}

/// The end of an order whose status is `CANCELLED`.
fn canceled(means: Ended) -> Option<VenueOrderState> {
    match means {
        Ended::As { canceled, .. } => Some(VenueOrderState::Canceled(canceled)),
        Ended::Expired => Some(VenueOrderState::Expired),
        Ended::Unknown => None,
    }
}

/// Why an order whose status is `REJECTED` was refused.
fn refused(means: Ended) -> Option<RejectKind> {
    match means {
        Ended::As { refused, .. } => Some(refused),
        Ended::Expired => Some(RejectKind::Other),
        Ended::Unknown => None,
    }
}

/// How much of a one-leg order traded.
fn traded(state: &Obj) -> Option<Decimal> {
    let [traded] = array(state, "traded_size").ok()? else {
        return None;
    };
    decimal(traded.as_str()?, "traded_size").ok()
}

/// When GRVT last updated the order, which orders its events.
fn updated(state: &Obj) -> Option<VenueMeta> {
    let at = count(state.get("update_time"), "update_time").ok()?;
    let at = i64::try_from(at).ok().filter(|at| *at != 0)?;
    Some(VenueMeta {
        exch_ts: Some(ExchNs(at)),
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: None,
    })
}

/// When GRVT last updated `order`, on whatever market, where it says so.
pub(super) fn last_updated(order: &Obj) -> Option<ExchNs> {
    updated(object(order, "state").ok()?)?.exch_ts
}

/// An order as GRVT holds it.
#[derive(Clone, Debug)]
pub(super) struct Row {
    /// Whose it is by its client id; none when that may have been rounded ([`ClientId::Rounded`]).
    pub cid: Option<CidMatch>,
    pub vid: Option<VenueOrderId>,
    pub side: Side,
    pub state: VenueOrderState,
    /// None when it states none, as a market order of another client's does.
    pub px: Option<Ticks>,
    pub qty: Lots,
    pub filled: Lots,
    /// None when GRVT does not state it, of an order of another client's.
    pub post_only: Option<bool>,
    pub reduce_only: Option<bool>,
    /// The reason GRVT gives for its end, as it writes it.
    pub reason: Option<String>,
    /// When GRVT received it.
    pub created: Option<ExchNs>,
    /// When GRVT last updated it.
    pub meta: VenueMeta,
}

impl Row {
    /// It as a row of a snapshot, under `vid`.
    pub(super) fn listed(self, inst: InstrumentId, vid: VenueOrderId) -> VenueOrderSnapshot {
        VenueOrderSnapshot {
            cid: self.cid,
            vid,
            inst,
            side: self.side,
            state: self.state,
            px: self.px,
            qty: self.qty,
            cum_filled: self.filled,
            post_only: self.post_only,
            reduce_only: self.reduce_only,
        }
    }

    /// It as an order event.
    pub(super) fn update(self, inst: InstrumentId) -> ExecEvent {
        ExecEvent::Order(OrderUpdate {
            cid: self.cid,
            vid: self.vid,
            inst,
            side: self.side,
            state: self.state,
            cum_filled: self.filled,
            px: self.px,
            qty: Some(self.qty),
            post_only: self.post_only,
            reduce_only: self.reduce_only,
        })
    }
}

/// The instrument of `order`'s one leg.
pub(super) fn instrument(order: &Obj) -> Result<&str, DecodeError> {
    text(leg(order)?, "instrument")
}

fn leg(order: &Obj) -> Result<&Obj, DecodeError> {
    let [leg] = array(order, "legs")? else {
        return Err(malformed("legs"));
    };
    leg.as_object().ok_or(malformed("legs"))
}

/// `order` as GRVT holds it, on `spec`'s market. `None` when its state decides nothing: `PENDING`,
/// which may yet be refused, or a refusal that leaves it open. Refused when a value is missing or not
/// as documented, or when the two sizes deny the status.
///
/// GRVT's page requires neither `post_only`, `reduce_only`, `is_market` nor `limit_price` ("Required:
/// False"; [TRADE], Order and OrderLeg), so an order of another client's may leave each out, and is then
/// told without it. It may leave out its client id too, though the page requires one, as long as it has an
/// id of GRVT's. Ours states them all, since we do.
///
/// An open order of no size is refused, whoever's it is, and so is any order whose size, traded size or
/// limit price is off the market's grid, which no whole number of lots or ticks states. No page says whether GRVT lists a trigger order
/// that waits for its price, nor what size one that is to close a whole position states (`close_position`).
/// If it states none, no quantity told for it would be true: it may trade the whole position. So while an
/// order of either kind rests no list of the open orders can be read: no resync ends, each epoch is ended at the session's
/// deadline, and nothing is placed until it is cancelled elsewhere.
pub(super) fn read_order(
    order: &Obj,
    spec: &InstrumentSpec,
    scope: &DecodeScope<'_>,
) -> Result<Option<Row>, DecodeError> {
    let leg = leg(order)?;
    if text(leg, "instrument")? != spec.venue_symbol.as_wire() {
        return Err(malformed("instrument"));
    }
    let qty = lots(decimal(text(leg, "size")?, "size")?, spec, "size")?;
    let state = object(order, "state")?;
    let filled = traded(state).ok_or(malformed("traded_size"))?;
    let filled = lots(filled, spec, "traded_size")?;
    let ended = match text(state, "status")? {
        "PENDING" => return Ok(None),
        "OPEN" if filled < qty => Some(VenueOrderState::Open),
        "FILLED" if filled == qty => Some(VenueOrderState::Filled),
        "CANCELLED" if filled <= qty => canceled(ended_by(state).1),
        "REJECTED" if filled == Lots::ZERO => refused(ended_by(state).1)
            .and_then(TerminalReject::new)
            .map(VenueOrderState::Rejected),
        "OPEN" if qty == Lots::ZERO => return Err(malformed("size")),
        _ => return Err(malformed("status")),
    };
    let Some(ended) = ended else {
        return Ok(None);
    };
    let given = |m: &'_ Obj, key| m.get(key).is_some_and(|v: &Value| !v.is_null());
    let metadata = object(order, "metadata")?;
    let vid = venue_id(order, scope)?;
    let cid = match matched(order, scope) {
        Some(cid) => cid,
        None if vid.is_some() && !given(metadata, "client_order_id") => None,
        None => return Err(malformed("client_order_id")),
    };
    let ours = matches!(cid, Some(CidMatch::Ours(_)));
    let flag = |key| match ours || given(order, key) {
        true => boolean(order, key).map(Some),
        false => Ok(None),
    };
    // "This should be null/0 if the order is a market order".
    let px = match (flag("is_market")?, given(leg, "limit_price")) {
        (Some(true), _) => None,
        (_, false) if !ours => None,
        _ => {
            let px = decimal(text(leg, "limit_price")?, "limit_price")?;
            let stated = ours || !px.is_zero();
            stated.then(|| ticks(px, spec, "limit_price")).transpose()?
        }
    };
    Ok(Some(Row {
        cid,
        vid,
        side: match boolean(leg, "is_buying_asset")? {
            true => Side::Buy,
            false => Side::Sell,
        },
        state: ended,
        px,
        qty,
        filled,
        post_only: flag("post_only")?,
        reduce_only: flag("reduce_only")?,
        reason: ended_by(state).0.map(str::to_owned),
        created: count(metadata.get("create_time"), "create_time")
            .ok()
            .and_then(|at| i64::try_from(at).ok())
            .filter(|at| *at != 0)
            .map(ExchNs),
        meta: updated(state).ok_or(malformed("update_time"))?,
    }))
}
