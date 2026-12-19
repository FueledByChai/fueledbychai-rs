//! FBC-7pvr (decisions 0003, 0005, 0012, 0030, 0180, 0181 and 0182): what each answer to one of
//! Monaco's order requests means. The answers are the hand-built ones of
//! `fixtures/monaco/exec/replies/` and changes of them.
//!
//! - Every code Monaco's error-codes page lists for an order maps to one refusal, or to `Unknown`
//!   where the page says the request may have been applied; the list is written out here from the
//!   page and held to the table both ways, and tried on every kind of command.
//! - An order Monaco says it accepted is accepted under its id, whatever else the answer says.
//! - An accepted IOC that filled nothing is an ended order, whichever of its answer and its own
//!   events comes first, through a real fbc-oms registry.
//! - A cancel's plain 400 ends no order: it is cancelled again.
//! - A 429 holds the budget of the request it refused, through a real rate limiter, and an edge
//!   block every budget.
//! - `REGION_RESTRICTED`, to any request, holds back every later place and nothing else, and no
//!   later answer lifts it.
//! - An answer Monaco does not document, or that cannot be read, is `Unknown` for each kind of
//!   command, and never a success.

mod common;
mod orders;
mod sign_in;
mod signing_vectors;

use std::collections::BTreeSet;
use std::time::Duration;

use common::{BTC, ETH_ID};
use fbc_core::{
    AckLevel, CancelReason, CidMatch, ConnKey, Effect, ExecEvent, HttpFailure, HttpResponse,
    HttpTag, ItemRef, Lots, ModeScope, MonoNs, NewOrder, NotSentReason, OpKind, OrderUpdate,
    RateCharge, Reject, RejectKind, RpcId, Side, SpecTable, SubmitOutcome, TerminalReject, Ticks,
    Tif, VenueCommand, VenueMeta, VenueMode, VenueOrderSnapshot, VenueOrderState,
};
use fbc_oms::{CancelChoice, OrdState, OrderKey, OrderOp, Registry, TerminalKind};
use fbc_runtime::{RateLimiter, Request, SafetyReserve};
use fbc_venue_monaco::auth::{Round, Step};
use fbc_venue_monaco::exec::{self, Meaning, ORDER_STREAM, REFUSALS};
use orders::{
    Desk, OID, OTHER, Read, answer, both, changed, cid, dead_man, each_command, fixture, ioc,
    order, query, reply, vid,
};
use serde_json::{Value, json};
use sign_in::{Rig, TIMEOUT};

/// The request every test asks first.
const RPC: u64 = 3;

fn place() -> VenueCommand {
    VenueCommand::Place(order())
}

fn cancel() -> VenueCommand {
    let [_, cancel, _, _] = each_command();
    cancel
}

fn ask_order() -> VenueCommand {
    VenueCommand::Query(query(both()))
}

/// What each command's outcome names: the order it is about, or nothing for the timer.
fn item(cmd: &VenueCommand) -> ItemRef {
    let (cid, vid) = match cmd {
        VenueCommand::Place(o) => (Some(o.cid), None),
        VenueCommand::Cancel(c) => (c.target.client(), c.target.venue().cloned()),
        VenueCommand::Query(q) => (q.target.client(), q.target.venue().cloned()),
        _ => (None, None),
    };
    ItemRef { idx: 0, cid, vid }
}

fn outcome(item: ItemRef, outcome: SubmitOutcome) -> ExecEvent {
    ExecEvent::Outcome {
        rpc: RpcId(RPC),
        item: Some(item),
        outcome,
    }
}

const ACCEPTED: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Final,
};

/// What the acceptance of a place names: our client id and the id Monaco gave it.
fn placed_item() -> Option<ItemRef> {
    Some(ItemRef {
        idx: 0,
        cid: Some(cid(0)),
        vid: Some(vid(OID)),
    })
}

fn placed() -> ExecEvent {
    outcome(placed_item().unwrap(), ACCEPTED)
}

/// What `body` answering `cmd` with `status` did, on a desk of its own.
fn ask(cmd: &VenueCommand, status: u16, body: &str) -> Read {
    Desk::new().ask(RPC, cmd, status, body)
}

/// The one outcome `body` answering `cmd` with `status` gave, naming what it is about, with no
/// event beside it and no effect asked for.
fn only(cmd: &VenueCommand, status: u16, body: &str) -> SubmitOutcome {
    let mut read = ask(cmd, status, body);
    assert_eq!(read.metas, [VenueMeta::NONE], "{status} {body}");
    assert!(read.effects.is_empty(), "{status} {body}: {read:?}");
    match read.events.pop() {
        Some(ExecEvent::Outcome {
            rpc: RpcId(RPC),
            item: Some(named),
            outcome,
        }) => {
            assert_eq!(named, item(cmd));
            outcome
        }
        other => panic!("{status} {body}: {other:?}"),
    }
}

/// A refusal under `code` by the envelope `body`, with the message it carries.
fn refusal(kind: RejectKind, code: &str, body: &str) -> SubmitOutcome {
    let body: Value = serde_json::from_str(body).unwrap();
    SubmitOutcome::Rejected(Reject {
        kind,
        venue_code: Some(code.into()),
        raw: body["message"].as_str().expect("a message").into(),
    })
}

/// Leaves `key` out of `v`, or states it as `null`: Monaco may do either.
fn unstated(v: &mut Value, key: &str, null: bool) {
    let stated = v.as_object_mut().unwrap().remove(key);
    assert!(stated.is_some(), "{key} was never there");
    if null {
        v[key] = Value::Null;
    }
}

/// An error envelope.
fn envelope(status: u16, class: &str, code: Option<&str>) -> String {
    let mut body = json!({"error": class, "message": "made up", "statusCode": status});
    if let Some(code) = code {
        body["code"] = code.into();
    }
    body.to_string()
}

// The order codes.

/// Every code of the "Order and matching codes" table of Monaco's error-codes page
/// (<https://docs.0xmonaco.com/reference/details/error-codes.md>, read 2026-12-17) with its HTTP
/// status there, and what it means here: `None` where Monaco may have applied the request.
const ORDER_CODES: [(u16, &str, Option<RejectKind>); 32] = [
    (400, "INVALID_ORDER", Some(RejectKind::Other)),
    (400, "INSUFFICIENT_BALANCE", Some(RejectKind::Margin)),
    (400, "INSUFFICIENT_LOCKED_BALANCE", Some(RejectKind::Margin)),
    (400, "BALANCE_NOT_FOUND", Some(RejectKind::Margin)),
    (400, "INSUFFICIENT_LIQUIDITY", Some(RejectKind::Other)),
    (
        400,
        "POST_ONLY_WOULD_CROSS",
        Some(RejectKind::PostOnlyWouldCross),
    ),
    (400, "SELF_TRADE_NOT_ALLOWED", Some(RejectKind::Other)),
    (400, "MARGIN_MODE_CONFLICT", Some(RejectKind::Other)),
    (400, "CROSS_MARGIN_NOT_ALLOWED", Some(RejectKind::Other)),
    (400, "ORDER_CAP_EXCEEDED", Some(RejectKind::Other)),
    (400, "INVALID_TRADING_PAIR", Some(RejectKind::Other)),
    (400, "INVALID_UUID", Some(RejectKind::Other)),
    (400, "EXCEEDS_LIMIT", Some(RejectKind::InvalidQty)),
    (400, "EXCEEDS_DAILY_LIMIT", Some(RejectKind::InvalidQty)),
    (400, "QUANTITY_EXCEEDED", Some(RejectKind::InvalidQty)),
    (400, "ORDER_EXPIRED", Some(RejectKind::Other)),
    (400, "PRICE_MISMATCH", Some(RejectKind::InvalidPrice)),
    (
        400,
        "LIQUIDATION_ACCOUNT_NOT_LIQUIDATING",
        Some(RejectKind::Other),
    ),
    (401, "UNAUTHORIZED", Some(RejectKind::Other)),
    (
        403,
        "APPLICATION_INACTIVE",
        Some(RejectKind::VenueMode(VenueMode::ReduceOnly)),
    ),
    (404, "ORDER_NOT_FOUND", Some(RejectKind::NotFound)),
    (404, "TRADING_PAIR_NOT_FOUND", Some(RejectKind::Other)),
    (404, "USER_NOT_FOUND", Some(RejectKind::Other)),
    (404, "APPLICATION_NOT_FOUND", Some(RejectKind::Other)),
    (404, "COPY_RELATIONSHIP_NOT_FOUND", Some(RejectKind::Other)),
    (409, "CLIENT_ORDER_ID_CONFLICT", None),
    (409, "IDEMPOTENCY_KEY_CONFLICT", None),
    (409, "ORDER_ALREADY_EXISTS", None),
    (
        503,
        "MARKET_UNAVAILABLE",
        Some(RejectKind::VenueMode(VenueMode::Halted)),
    ),
    (503, "OVERLOADED", Some(SLOW_DOWN)),
    (503, "ORDER_SUBMISSION_CAPACITY_EXCEEDED", Some(SLOW_DOWN)),
    (503, "ORDER_SUBMISSION_UNAVAILABLE", None),
];

const SLOW_DOWN: RejectKind = RejectKind::RateLimited { retry_after: None };

/// The same page's access codes, which a request that is no sign-in can meet too, and their
/// classes.
const ACCESS_CODES: [(&str, &str); 3] = [
    ("FORBIDDEN", "ACCOUNT_DEACTIVATED"),
    ("ADDRESS_RESTRICTED", "ADDRESS_RESTRICTED"),
    ("ACCOUNT_RESTRICTED", "ACCOUNT_RESTRICTED"),
];

/// The classes of Monaco's errors page (<https://docs.0xmonaco.com/reference/errors.md>, read
/// 2026-12-17), each with its one status, and what a refusal with no `code` means.
const CLASSES: [(u16, &str, Option<RejectKind>); 16] = [
    (400, "BAD_REQUEST", Some(RejectKind::Other)),
    (401, "UNAUTHORIZED", Some(RejectKind::Other)),
    (403, "FORBIDDEN", Some(RejectKind::Other)),
    (403, "ADDRESS_RESTRICTED", Some(HALTED)),
    (403, "ACCOUNT_RESTRICTED", Some(HALTED)),
    (404, "NOT_FOUND", Some(RejectKind::Other)),
    (409, "CONFLICT", None),
    (413, "PAYLOAD_TOO_LARGE", None),
    (422, "VALIDATION_ERROR", Some(RejectKind::Other)),
    (429, "RATE_LIMIT_EXCEEDED", Some(SLOW_DOWN)),
    (451, "REGION_RESTRICTED", Some(RejectKind::Unsupported)),
    (500, "INTERNAL_ERROR", None),
    (500, "MATCHING_ENGINE_ERROR", None),
    (502, "BAD_GATEWAY", None),
    (503, "SERVICE_UNAVAILABLE", None),
    (
        503,
        "OPERATIONS_BLOCKED",
        Some(RejectKind::VenueMode(VenueMode::CancelOnly)),
    ),
];

const HALTED: RejectKind = RejectKind::VenueMode(VenueMode::Halted);

/// The class a code of `status` comes under.
fn class_of(status: u16) -> &'static str {
    let found = CLASSES.iter().find(|(of, ..)| *of == status);
    found.unwrap().1
}

/// What an outcome of a refusal naming `code` is.
fn expected(kind: Option<RejectKind>, code: &str, body: &str) -> SubmitOutcome {
    kind.map_or(SubmitOutcome::Unknown, |kind| refusal(kind, code, body))
}

/// Whether what a refusal means depends on the command, or does more than refuse it. Each of these
/// has a test of its own below.
fn apart(cmd: &VenueCommand, status: u16, code: Option<&str>) -> bool {
    match (cmd, status) {
        (_, 401 | 429 | 451) => true,
        (VenueCommand::Query(_), 404) => code == Some("ORDER_NOT_FOUND"),
        (VenueCommand::Cancel(_), 404) => code.is_none(),
        (VenueCommand::RefreshDeadMan { .. }, 503) => true,
        _ => false,
    }
}

/// Every documented refusal, as its status, class and code and what it means.
fn documented() -> Vec<(u16, &'static str, Option<&'static str>, Option<RejectKind>)> {
    let mut all = Vec::new();
    for (status, code, kind) in ORDER_CODES {
        all.push((status, class_of(status), Some(code), kind));
    }
    for (class, code) in ACCESS_CODES {
        all.push((403, class, Some(code), Some(HALTED)));
    }
    for (status, class, kind) in CLASSES {
        all.push((status, class, None, kind));
    }
    all
}

#[test]
fn every_documented_refusal_is_one_outcome_for_every_command() {
    for cmd in each_command() {
        let mut desk = Desk::new();
        let mut tried = 0;
        for (status, class, code, kind) in documented() {
            if apart(&cmd, status, code) {
                continue;
            }
            tried += 1;
            let body = envelope(status, class, code);
            let read = desk.ask(RPC, &cmd, status, &body);
            let expected = expected(kind, code.unwrap_or(class), &body);
            assert_eq!(
                read.events,
                [outcome(item(&cmd), expected)],
                "{cmd:?} {body}"
            );
            assert_eq!(read.metas, [VenueMeta::NONE]);
            assert!(read.effects.is_empty(), "{cmd:?} {body}");
            assert_eq!(read.refused, None, "{cmd:?} {body}");
        }
        let apart = match cmd {
            VenueCommand::RefreshDeadMan { .. } => 10,
            VenueCommand::Place(_) => 4,
            _ => 5,
        };
        assert_eq!(tried, documented().len() - apart, "{cmd:?}");
    }
}

#[test]
fn a_code_under_another_status_is_not_documented() {
    for cmd in each_command() {
        let mut desk = Desk::new();
        for (status, code, _) in ORDER_CODES {
            for other in [400, 401, 403, 404, 409, 503] {
                if other == status {
                    continue;
                }
                let body = envelope(other, class_of(other), Some(code));
                let read = desk.ask(RPC, &cmd, other, &body);
                let unknown = outcome(item(&cmd), SubmitOutcome::Unknown);
                assert_eq!(read.events, [unknown], "{cmd:?} {body}");
                assert!(read.effects.is_empty());
                assert_eq!(read.refused.is_some(), other == 401, "{cmd:?} {body}");
            }
        }
    }
}

/// "Any other 503 is a transport failure whose outcome is unknown" (Monaco's OpenAPI document,
/// the timer's 503), so none but `OVERLOADED` says the timer was not set.
#[test]
fn a_503_to_the_timer_is_unknown_unless_monaco_was_overloaded() {
    let timer = dead_man(BTC, 30_000);
    let mut tried = 0;
    for (status, class, code, _) in documented() {
        if status != 503 {
            continue;
        }
        tried += 1;
        let body = envelope(status, class, code);
        let expected = match code {
            Some("OVERLOADED") => refusal(SLOW_DOWN, "OVERLOADED", &body),
            _ => SubmitOutcome::Unknown,
        };
        assert_eq!(only(&timer, status, &body), expected, "{body}");
    }
    assert_eq!(tried, 6);
}

/// The table holds what the pages list and nothing else, each once.
#[test]
fn the_refusal_table_is_the_pages_list() {
    let table: BTreeSet<_> = REFUSALS
        .iter()
        .map(|r| (r.status, r.class, r.code))
        .collect();
    assert_eq!(table.len(), REFUSALS.len(), "no row twice");
    let mut listed = BTreeSet::new();
    for (status, code, _) in ORDER_CODES {
        listed.insert((status, class_of(status), Some(code)));
    }
    for (class, code) in ACCESS_CODES {
        listed.insert((403, class, Some(code)));
    }
    for (status, class, _) in CLASSES {
        listed.insert((status, class, None));
    }
    // The errors page says this class carries no code; the rate-limits page calls it one.
    listed.insert((429, "RATE_LIMIT_EXCEEDED", Some("RATE_LIMIT_EXCEEDED")));
    assert_eq!(table, listed);
    // `REGION_RESTRICTED` alone is refused as something Monaco does not offer.
    let unsupported = REFUSALS
        .iter()
        .filter(|r| r.means == Meaning::Refused(RejectKind::Unsupported))
        .map(|r| (r.status, r.class));
    assert!(unsupported.eq([(451, "REGION_RESTRICTED")]));
}

/// Monaco's own example, as the file has it.
#[test]
fn a_post_only_order_that_would_cross_never_rested() {
    let crossed = SubmitOutcome::Rejected(Reject {
        kind: RejectKind::PostOnlyWouldCross,
        venue_code: Some("POST_ONLY_WOULD_CROSS".into()),
        raw: "Bad request: would cross the book".into(),
    });
    assert_eq!(only(&place(), 400, &reply("refusal_code")), crossed);
}

/// A refusal's text is Monaco's message, or the whole answer when it carries none. It is shown and
/// never read: the same code means the same whatever the text says.
#[test]
fn a_refusals_text_is_monacos_message_and_decides_nothing() {
    let raw_of = |body: &str| match only(&place(), 400, body) {
        SubmitOutcome::Rejected(Reject {
            kind: RejectKind::PostOnlyWouldCross,
            raw,
            ..
        }) => raw,
        other => panic!("{other:?}"),
    };
    let said = changed("refusal_code", |v| v["message"] = "order not found".into());
    assert_eq!(&*raw_of(&said), "order not found");
    for body in [
        changed("refusal_code", |v| unstated(v, "message", false)),
        changed("refusal_code", |v| unstated(v, "message", true)),
        changed("refusal_code", |v| v["message"] = 7.into()),
    ] {
        assert_eq!(&*raw_of(&body), body);
    }
}

/// With no code, a 404 is an order Monaco does not know only where the request named one to
/// cancel: the pages say a cancel's 404 is that. Elsewhere it could be any resource.
#[test]
fn a_404_with_no_code_is_a_missing_order_on_a_cancel_alone() {
    let coded = envelope(404, "NOT_FOUND", Some("USER_NOT_FOUND"));
    let other = refusal(RejectKind::Other, "USER_NOT_FOUND", &coded);
    assert_eq!(only(&cancel(), 404, &coded), other, "its code names what");
    let body = envelope(404, "NOT_FOUND", None);
    for cmd in each_command() {
        let kind = match cmd {
            VenueCommand::Cancel(_) => RejectKind::NotFound,
            _ => RejectKind::Other,
        };
        assert_eq!(only(&cmd, 404, &body), refusal(kind, "NOT_FOUND", &body));
    }
}

// Accepted places.

#[test]
fn an_accepted_place_names_our_id_and_the_venues() {
    for name in ["place_resting", "place_filled"] {
        let read = ask(&place(), 200, &reply(name));
        assert_eq!(read.events, [placed()], "{name}");
        assert_eq!(read.metas, [VenueMeta::NONE]);
        assert!(read.effects.is_empty() && read.refused.is_none());
    }
    // Any 2xx, and each other status an accepted order can have: its events say the rest.
    for status in [
        "PARTIALLY_FILLED",
        "SETTLED",
        "SETTLED_ON_CHAIN",
        "CANCELLED",
        "EXPIRED",
    ] {
        let body = changed("place_resting", |v| {
            v["matchResult"]["status"] = status.into()
        });
        assert_eq!(ask(&place(), 201, &body).events, [placed()], "{status}");
    }
    let bare = json!({"orderId": OID, "status": "SUCCESS"}).to_string();
    assert_eq!(ask(&place(), 200, &bare).events, [placed()]);
}

/// The acceptance is `status` and `orderId`. What the match did is read beside it, and when it
/// cannot be read it ends nothing and hides nothing: without its id no request could name the
/// order.
#[test]
fn an_accepted_place_whose_match_cannot_be_read_is_still_accepted() {
    let result = |change: &dyn Fn(&mut Value)| {
        let body = |v: &mut Value| change(&mut v["matchResult"]);
        changed("place_unfilled", body)
    };
    let bodies = [
        changed("place_unfilled", |v| unstated(v, "matchResult", false)),
        changed("place_unfilled", |v| unstated(v, "matchResult", true)),
        changed("place_unfilled", |v| v["matchResult"] = "REJECTED".into()),
        changed("place_unfilled", |v| v["matchResult"] = json!([])),
        changed("place_unfilled", |v| v["matchResult"] = json!({})),
        result(&|m| m["status"] = 1.into()),
        result(&|m| unstated(m, "status", true)),
        // Not a status the order-lifecycle page lists.
        result(&|m| m["status"] = "OPEN".into()),
        result(&|m| m["status"] = "rejected".into()),
        result(&|m| m["totalFilled"] = 0.into()),
        result(&|m| m["totalFilled"] = "none".into()),
    ];
    for cmd in [place(), VenueCommand::Place(ioc())] {
        for body in &bodies {
            let read = ask(&cmd, 200, body);
            assert_eq!(read.events, [placed()], "{cmd:?} {body}");
            assert!(read.effects.is_empty() && read.refused.is_none());
        }
    }
}

#[test]
fn a_place_not_said_to_be_accepted_is_unknown() {
    let bodies = [
        changed("place_resting", |v| v["status"] = "FAILED".into()),
        changed("place_resting", |v| v["status"] = "success".into()),
        changed("place_resting", |v| v["status"] = Value::Null),
        changed("place_resting", |v| v["orderId"] = Value::Null),
        changed("place_resting", |v| v["orderId"] = "42".into()),
        changed("place_resting", |v| {
            v["orderId"] = OID.to_uppercase().into();
        }),
        changed("place_resting", |v| unstated(v, "status", false)),
        changed("place_resting", |v| unstated(v, "orderId", false)),
        // The match alone accepts nothing.
        changed("place_filled", |v| v["status"] = "PENDING".into()),
        changed("place_filled", |v| v["orderId"] = 42.into()),
    ];
    for body in bodies {
        assert_eq!(only(&place(), 200, &body), SubmitOutcome::Unknown, "{body}");
    }
}

/// The order event an accepted order that filled nothing ends with.
fn ended(state: VenueOrderState) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: Some(vid(OID)),
        inst: BTC,
        side: Side::Buy,
        state,
        cum_filled: Lots::ZERO,
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    })
}

const UNFILLED: VenueOrderState = VenueOrderState::Canceled(CancelReason::Unfilled);

fn venue_rejected() -> VenueOrderState {
    VenueOrderState::Rejected(TerminalReject::new(RejectKind::Other).unwrap())
}

#[test]
fn an_accepted_ioc_that_filled_nothing_is_accepted_then_ended() {
    let body = reply("place_unfilled");
    let take = VenueCommand::Place(ioc());
    let read = ask(&take, 200, &body);
    assert_eq!(read.events, [placed(), ended(UNFILLED)]);
    assert_eq!(read.metas, [VenueMeta::NONE; 2]);
    // Any other order Monaco accepted and then refused was rejected.
    let read = ask(&place(), 200, &body);
    assert_eq!(read.events, [placed(), ended(venue_rejected())]);
    // A fill it does not state, or states as zero in any form, is none.
    for body in [
        changed("place_unfilled", |v| {
            unstated(&mut v["matchResult"], "totalFilled", false);
        }),
        changed("place_unfilled", |v| {
            unstated(&mut v["matchResult"], "totalFilled", true);
        }),
        changed("place_unfilled", |v| {
            v["matchResult"]["totalFilled"] = "0.000".into();
        }),
    ] {
        let read = ask(&take, 200, &body);
        assert_eq!(read.events, [placed(), ended(UNFILLED)], "{body}");
    }
    // Refused before any fill, and filled: the two contradict, so the order's events decide.
    let body = changed("place_unfilled", |v| {
        v["matchResult"]["totalFilled"] = "0.0005".into();
    });
    assert_eq!(ask(&take, 200, &body).events, [placed()]);
}

// Through a registry.

/// A registry holding `order`, sent and unanswered.
fn registry(order: NewOrder) -> Registry {
    let mut reg = Registry::new();
    reg.insert(order).unwrap();
    reg
}

/// Applies what an answer to the order's `op` pushed, each event under its own ingest number.
fn apply(reg: &mut Registry, op: OrderOp, events: &[ExecEvent], ingest: u64) {
    for (i, event) in (ingest..).zip(events) {
        match event {
            ExecEvent::Outcome { item, outcome, .. } => {
                let item = item.as_ref().expect("an item");
                reg.on_outcome(cid(0), op, item, outcome, MonoNs(i))
                    .unwrap();
            }
            ExecEvent::Order(u) => {
                let key = OrderKey {
                    venue: None,
                    ingest: i,
                };
                reg.apply_update(u, key);
            }
            other => panic!("{other:?}"),
        }
    }
}

/// What the order's own channel reports of it under `version`.
fn streamed(reg: &mut Registry, state: VenueOrderState, version: u64) {
    let ExecEvent::Order(u) = ended(state) else {
        unreachable!()
    };
    let key = OrderKey {
        venue: Some(version),
        ingest: version,
    };
    reg.apply_update(&u, key);
}

/// Monaco sends `OrderPlaced` then `OrderRejected` for such an order, before its answer or after
/// it (decision 0181). Either way it ends once, nothing of it left resting.
#[test]
fn an_unfilled_iocs_answer_and_events_end_it_in_either_order() {
    let answered = ask(&VenueCommand::Place(ioc()), 200, &reply("place_unfilled")).events;

    let mut reg = registry(ioc());
    apply(&mut reg, OrderOp::Place, &answered, 1);
    let ended = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Unfilled));
    assert_eq!(reg.get(cid(0)).unwrap().state(), ended);
    streamed(&mut reg, VenueOrderState::Open, 7);
    streamed(&mut reg, venue_rejected(), 8);
    assert_eq!(reg.get(cid(0)).unwrap().state(), ended);

    let mut reg = registry(ioc());
    streamed(&mut reg, VenueOrderState::Open, 1);
    streamed(&mut reg, venue_rejected(), 2);
    let rejected = reg.get(cid(0)).unwrap().state();
    assert!(matches!(
        rejected,
        OrdState::Terminal(TerminalKind::Rejected(_))
    ));
    apply(&mut reg, OrderOp::Place, &answered, 3);
    let record = reg.get(cid(0)).unwrap();
    assert_eq!(record.state(), rejected);
    assert_eq!(
        (record.resting(), record.filled()),
        (Lots::ZERO, Lots::ZERO)
    );
}

/// The cancel the registry builds now for our order.
fn built(reg: &mut Registry) -> VenueCommand {
    let caps = exec::caps().order;
    match reg.cancellable(cid(0)).unwrap().cancel(&caps) {
        CancelChoice::Send(cmd) => cmd.command().clone(),
        other => panic!("{other:?}"),
    }
}

/// Monaco did not apply a place it answers so, but says that an order under our client id rests or
/// was accepted. Were the place refused, its record would end and hide that order, so it is
/// `Unknown`: shown resting by an event of its own, the order is open and can be cancelled.
#[test]
fn a_place_refused_for_a_conflict_hides_no_order_under_its_client_id() {
    for code in [
        "CLIENT_ORDER_ID_CONFLICT",
        "IDEMPOTENCY_KEY_CONFLICT",
        "ORDER_ALREADY_EXISTS",
    ] {
        let mut reg = registry(order());
        let body = envelope(409, "CONFLICT", Some(code));
        let answered = ask(&place(), 409, &body).events;
        apply(&mut reg, OrderOp::Place, &answered, 1);
        assert_eq!(reg.get(cid(0)).unwrap().state(), OrdState::Unknown);
        streamed(&mut reg, VenueOrderState::Open, 7);
        assert_eq!(reg.get(cid(0)).unwrap().state(), OrdState::Open, "{code}");
        let VenueCommand::Cancel(cancel) = built(&mut reg) else {
            panic!("a cancel");
        };
        assert_eq!(cancel.target, both());
    }
}

/// Monaco answers a cancel with a plain 400 when the order already ended, and, to a delegated
/// session, when it has not stored the order yet, which still rests. So the refusal ends nothing
/// and the order is cancelled again, until its own event ends it.
#[test]
fn a_cancels_plain_400_ends_no_order_and_it_is_cancelled_again() {
    let mut desk = Desk::new();
    let mut reg = registry(order());
    let placed = desk.ask(1, &place(), 200, &reply("place_resting")).events;
    apply(&mut reg, OrderOp::Place, &placed, 1);
    assert_eq!(reg.get(cid(0)).unwrap().state(), OrdState::Open);

    let body = reply("refusal_plain");
    for rpc in [RPC, RPC + 1] {
        let cmd = built(&mut reg);
        assert!(reg.cancel_sent(cid(0), RpcId(rpc), MonoNs(rpc)).unwrap());
        let read = desk.ask(rpc, &cmd, 400, &body);
        let refused = refusal(RejectKind::Other, "BAD_REQUEST", &body);
        let [ExecEvent::Outcome { outcome, .. }] = &read.events[..] else {
            panic!("{:?}", read.events);
        };
        assert_eq!(*outcome, refused);
        apply(&mut reg, OrderOp::Cancel(RpcId(rpc)), &read.events, rpc);
        let record = reg.get(cid(0)).unwrap();
        assert_eq!(record.state(), OrdState::Open, "it may still rest");
        assert_eq!(record.resting(), order().qty);
    }
    streamed(
        &mut reg,
        VenueOrderState::Canceled(CancelReason::Requested),
        9,
    );
    assert!(reg.get(cid(0)).unwrap().state().is_terminal());
    assert!(reg.cancellable(cid(0)).is_err());
}

// Cancels and the timer.

#[test]
fn a_cancel_is_accepted_only_by_its_own_orders_id() {
    let read = ask(&cancel(), 200, &reply("cancel"));
    assert_eq!(
        read.events,
        [outcome(item(&cancel()), ACCEPTED)],
        "no event"
    );
    for body in [
        changed("cancel", |v| v["status"] = "FAILED".into()),
        changed("cancel", |v| v["status"] = Value::Null),
        changed("cancel", |v| v["orderId"] = OTHER.into()),
        changed("cancel", |v| v["orderId"] = Value::Null),
    ] {
        assert_eq!(
            only(&cancel(), 200, &body),
            SubmitOutcome::Unknown,
            "{body}"
        );
    }
}

/// A timer not shown set protects nothing.
#[test]
fn the_timer_is_accepted_only_when_its_length_pair_and_deadline_come_back() {
    let timer = dead_man(BTC, 30_000);
    let read = ask(&timer, 200, &reply("dead_man"));
    assert_eq!(read.events, [outcome(item(&timer), ACCEPTED)]);
    for body in [
        changed("dead_man", |v| v["timeoutMs"] = 0.into()),
        changed("dead_man", |v| v["timeoutMs"] = 29_999.into()),
        changed("dead_man", |v| v["timeoutMs"] = "30000".into()),
        changed("dead_man", |v| v["timeoutMs"] = Value::Null),
        // Absent for the account's own timer, which is not the one asked for.
        changed("dead_man", |v| v["tradingPairId"] = Value::Null),
        changed("dead_man", |v| v["tradingPairId"] = ETH_ID.into()),
        // "Absent when the timer was disarmed."
        changed("dead_man", |v| unstated(v, "cancelAt", false)),
        changed("dead_man", |v| unstated(v, "cancelAt", true)),
        changed("dead_man", |v| v["cancelAt"] = 1_790_000_030.into()),
    ] {
        assert_eq!(only(&timer, 200, &body), SubmitOutcome::Unknown, "{body}");
    }
}

// Queries.

/// The row a query's answer shows.
fn found(read: &Read) -> &VenueOrderSnapshot {
    match &read.events[..] {
        [ExecEvent::QueryResult(answer)] => {
            assert_eq!((answer.rpc(), answer.target()), (RpcId(RPC), &both()));
            answer.found().expect("a row")
        }
        other => panic!("{other:?}"),
    }
}

fn version(venue_seq: Option<u64>) -> VenueMeta {
    VenueMeta {
        venue_seq,
        ..VenueMeta::NONE
    }
}

#[test]
fn a_query_shows_the_order_and_its_version() {
    let read = ask(&ask_order(), 200, &reply("order_resting"));
    let resting = VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: vid(OID),
        inst: BTC,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(Ticks(6_200_050)),
        qty: Lots::new(150).unwrap(),
        cum_filled: Lots::ZERO,
        post_only: Some(true),
        reduce_only: Some(false),
    };
    assert_eq!(found(&read), &resting);
    assert_eq!(read.metas, [version(Some(918_342))]);

    let read = ask(&ask_order(), 200, &reply("order_cancelled"));
    let cancelled = VenueOrderSnapshot {
        state: VenueOrderState::Canceled(CancelReason::Disconnect),
        cum_filled: Lots::new(50).unwrap(),
        ..resting.clone()
    };
    assert_eq!(found(&read), &cancelled);
    assert_eq!(read.metas, [version(Some(918_977))]);

    // Each of these is a property Monaco may leave out or send as `null`.
    for null in [false, true] {
        let body = changed("order_resting", |v| {
            for key in ["clientOrderId", "postOnly", "reduceOnly", "version"] {
                unstated(v, key, null);
            }
        });
        let read = ask(&ask_order(), 200, &body);
        let quiet = VenueOrderSnapshot {
            cid: None,
            post_only: None,
            reduce_only: None,
            ..resting.clone()
        };
        assert_eq!(found(&read), &quiet);
        assert_eq!(read.metas, [VenueMeta::NONE], "no version is no version");
    }
}

/// Each status of the order-lifecycle page, and each reason it gives for a cancelled order.
#[test]
fn a_row_says_how_the_order_stands_and_why_it_ended() {
    let state = |change: &dyn Fn(&mut Value)| {
        let body = changed("order_cancelled", |v| change(v));
        found(&ask(&ask_order(), 200, &body)).state.clone()
    };
    for (status, expected) in [
        ("SUBMITTED", VenueOrderState::Open),
        ("PARTIALLY_FILLED", VenueOrderState::Open),
        ("FILLED", VenueOrderState::Filled),
        ("SETTLED", VenueOrderState::Filled),
        ("SETTLED_ON_CHAIN", VenueOrderState::Filled),
        ("REJECTED", venue_rejected()),
        ("EXPIRED", VenueOrderState::Expired),
    ] {
        assert_eq!(
            state(&|v| v["status"] = status.into()),
            expected,
            "{status}"
        );
    }
    for (reason, expected) in [
        ("USER_REQUESTED", CancelReason::Requested),
        ("CANCEL_ALL_AFTER", CancelReason::Disconnect),
        ("SELF_TRADE_PREVENTION", CancelReason::SelfTrade),
        ("REDUCE_ONLY_EXHAUSTED", CancelReason::ReduceOnly),
        ("LIQUIDATION", CancelReason::Liquidation),
        ("REPLACED", CancelReason::Venue),
        ("INSUFFICIENT_MARGIN", CancelReason::Venue),
        ("POSITION_CLOSED", CancelReason::Venue),
        ("OCO_SIBLING_TRIGGERED", CancelReason::Venue),
        ("AUTO_DELEVERAGING", CancelReason::Venue),
        ("PRICE_BAND", CancelReason::Venue),
        ("SLIPPAGE_TOLERANCE", CancelReason::Venue),
        ("BANKRUPTCY_PRICE", CancelReason::Venue),
        ("SYSTEM", CancelReason::Venue),
        ("A_REASON_MONACO_ADDS", CancelReason::Venue),
    ] {
        let got = state(&|v| v["terminalReason"] = reason.into());
        assert_eq!(got, VenueOrderState::Canceled(expected), "{reason}");
    }
    for null in [false, true] {
        let got = state(&|v| unstated(v, "terminalReason", null));
        assert_eq!(got, VenueOrderState::Canceled(CancelReason::Venue));
    }
}

#[test]
fn a_market_orders_row_has_no_price() {
    for null in [false, true] {
        let body = changed("order_cancelled", |v| {
            v["orderType"] = "MARKET".into();
            unstated(v, "price", null);
            v["side"] = "SELL".into();
        });
        let read = ask(&ask_order(), 200, &body);
        assert_eq!((found(&read).px, found(&read).side), (None, Side::Sell));
    }
}

#[test]
fn a_row_that_is_another_orders_or_not_exact_is_unknown() {
    let changes: [(&str, Value); 27] = [
        ("id", OTHER.into()),
        ("id", Value::Null),
        ("tradingPairId", ETH_ID.into()),
        ("tradingPairId", Value::Null),
        ("tradingMode", "SPOT".into()),
        ("tradingMode", Value::Null),
        // Another order's client id, and one not in our form.
        ("clientOrderId", "00SKtpk7pg2aj2Iu2EjkB".into()),
        ("clientOrderId", "made-up".into()),
        ("clientOrderId", 7.into()),
        ("side", "LONG".into()),
        ("side", Value::Null),
        ("orderType", "STOP".into()),
        // A limit order states its price, and a market order none.
        ("price", Value::Null),
        ("orderType", "MARKET".into()),
        ("price", "62000.505".into()),
        ("price", "0".into()),
        ("price", "-62000.5".into()),
        ("quantity", "0.001505".into()),
        ("quantity", "0".into()),
        ("quantity", Value::Null),
        ("filledQuantity", Value::Null),
        ("filledQuantity", "0.000005".into()),
        ("filledQuantity", "0.00151".into()),
        ("status", "OPEN".into()),
        ("status", Value::Null),
        ("version", "918342".into()),
        ("postOnly", "true".into()),
    ];
    for (key, value) in changes {
        let body = changed("order_resting", |v| v[key] = value.clone());
        let got = only(&ask_order(), 200, &body);
        assert_eq!(got, SubmitOutcome::Unknown, "{key} {value}");
    }
    for (key, value) in [("terminalReason", json!(3)), ("reduceOnly", json!("no"))] {
        let body = changed("order_cancelled", |v| v[key] = value);
        assert_eq!(only(&ask_order(), 200, &body), SubmitOutcome::Unknown);
    }
    // Nothing to read the row by.
    let mut desk = Desk::new();
    let (tag, _) = desk.send(RPC, &ask_order());
    desk.specs = SpecTable::new();
    let read = desk.take(tag, answer(200, reply("order_resting").as_bytes()));
    let unknown = outcome(item(&ask_order()), SubmitOutcome::Unknown);
    assert_eq!(read.events, [unknown]);
    // The wrapper one of Monaco's SDK examples shows, which its API document does not.
    let wrapped = format!(r#"{{"order":{}}}"#, reply("order_resting"));
    assert_eq!(only(&ask_order(), 200, &wrapped), SubmitOutcome::Unknown);
    // Filled whole is not filled past.
    let body = changed("order_resting", |v| v["filledQuantity"] = "0.0015".into());
    let read = ask(&ask_order(), 200, &body);
    assert_eq!(found(&read).cum_filled, found(&read).qty);
}

/// A missing row proves nothing, so it is a query that found nothing, never an ended order.
#[test]
fn a_query_of_an_order_monaco_does_not_know_found_nothing() {
    let body = envelope(404, "NOT_FOUND", Some("ORDER_NOT_FOUND"));
    let read = ask(&ask_order(), 404, &body);
    let [ExecEvent::QueryResult(answer)] = &read.events[..] else {
        panic!("{:?}", read.events);
    };
    assert_eq!((answer.rpc(), answer.found()), (RpcId(RPC), None));
    assert_eq!(answer.target(), &both());
    assert_eq!(read.metas, [VenueMeta::NONE]);
    assert!(read.effects.is_empty() && read.refused.is_none());
    // Only as Monaco documents it: anything else with the code in it says nothing of the order.
    for (status, class, stated) in [
        (404, "NOT_FOUND", 400),
        (404, "BAD_REQUEST", 404),
        (400, "NOT_FOUND", 400),
        (200, "NOT_FOUND", 404),
    ] {
        let body = envelope(stated, class, Some("ORDER_NOT_FOUND"));
        let got = only(&ask_order(), status, &body);
        assert_eq!(got, SubmitOutcome::Unknown, "{status} {body}");
    }
    // The same code answers a cancel as a refusal.
    let refused = refusal(RejectKind::NotFound, "ORDER_NOT_FOUND", &body);
    assert_eq!(only(&cancel(), 404, &body), refused);
}

// Answers nothing documents.

#[test]
fn an_undocumented_or_unreadable_answer_is_unknown_for_every_command() {
    let refused = reply("refusal_plain");
    let mut answers: Vec<(u16, Vec<u8>)> = vec![
        (200, b"\xff\xfe".to_vec()),
        (400, b"\xff\xfe".to_vec()),
        (401, b"\xff\xfe".to_vec()),
    ];
    for body in ["", "ok", "null", "[]", "7", "{}", r#"{"orderId""#] {
        answers.push((200, body.into()));
        answers.push((400, body.into()));
        answers.push((503, body.into()));
        // A session refused is plain text ("ok" here), and anything else under a 401 is not.
        if body != "ok" {
            answers.push((401, body.into()));
        }
    }
    for body in [
        " \n",
        "true",
        r#""refused""#,
        "[",
        r#" {"error":"UNAUTHORIZED""#,
    ] {
        answers.push((401, body.into()));
    }
    // A refusal's body under a success, and a success's under a refusal.
    answers.push((200, refused.clone().into()));
    answers.push((400, reply("place_resting").into()));
    answers.push((400, reply("cancel").into()));
    // Statuses no page gives these requests, whatever the body says.
    answers.push((204, Vec::new()));
    for status in [100, 301, 402, 418, 504, 599] {
        answers.push((status, Vec::new()));
        answers.push((status, reply("place_resting").into()));
        answers.push((status, envelope(status, "BAD_REQUEST", None).into()));
    }
    let edit = |change: &dyn Fn(&mut Value)| changed("refusal_plain", |v| change(v)).into();
    answers.extend([
        (400, edit(&|v| v["statusCode"] = 409.into())),
        (400, edit(&|v| v["statusCode"] = "400".into())),
        (400, edit(&|v| v["statusCode"] = Value::Null)),
        (400, edit(&|v| v["error"] = Value::Null)),
        (400, edit(&|v| v["error"] = 400.into())),
        (400, edit(&|v| v["error"] = "CONFLICT".into())),
        (400, edit(&|v| v["error"] = "A_NEW_CLASS".into())),
        (400, edit(&|v| v["code"] = "A_NEW_CODE".into())),
        (400, edit(&|v| v["code"] = 7.into())),
        // The status on the wire, not the one in the body, is the answer's.
        (409, refused.into()),
        (503, envelope(503, "SERVICE_UNAVAILABLE", None).into()),
        (
            500,
            envelope(500, "INTERNAL_ERROR", Some("A_NEW_CODE")).into(),
        ),
    ]);
    for cmd in each_command() {
        for (status, body) in &answers {
            let mut desk = Desk::new();
            let (tag, _) = desk.send(RPC, &cmd);
            let read = desk.take(tag, answer(*status, body));
            let unknown = outcome(item(&cmd), SubmitOutcome::Unknown);
            let shown = String::from_utf8_lossy(body);
            assert_eq!(read.events, [unknown], "{cmd:?} {status} {shown}");
            assert_eq!(read.metas, [VenueMeta::NONE]);
            assert!(read.effects.is_empty());
            // The status alone says the session was refused.
            let number = (*status == 401).then(|| desk.rig.number());
            assert_eq!(read.refused, number, "{cmd:?} {status} {shown}");
        }
    }
}

/// A code or class of `null` is one not stated, as every property of the envelope may be.
#[test]
fn a_null_code_is_no_code() {
    let body = changed("refusal_plain", |v| v["code"] = Value::Null);
    let refused = refusal(RejectKind::Other, "BAD_REQUEST", &body);
    assert_eq!(only(&place(), 400, &body), refused);
}

#[test]
fn no_answer_is_what_the_failure_says_of_the_request() {
    for cmd in each_command() {
        for (failure, expected) in [
            (
                HttpFailure::NotSent,
                SubmitOutcome::NotSent(NotSentReason::Disconnected),
            ),
            (
                HttpFailure::Stale,
                SubmitOutcome::NotSent(NotSentReason::StaleAuthorization),
            ),
            (HttpFailure::TimedOut, SubmitOutcome::Unknown),
            (HttpFailure::Lost, SubmitOutcome::Unknown),
        ] {
            let mut desk = Desk::new();
            let (tag, _) = desk.send(RPC, &cmd);
            let read = desk.take(tag, Err(failure));
            assert_eq!(read.events, [outcome(item(&cmd), expected)], "{failure:?}");
            assert!(read.effects.is_empty() && read.refused.is_none());
        }
    }
}

/// `Unknown` for a whole request, as one nothing is held of gets.
fn whole() -> ExecEvent {
    ExecEvent::Outcome {
        rpc: RpcId(RPC),
        item: None,
        outcome: SubmitOutcome::Unknown,
    }
}

#[test]
fn a_late_answer_after_a_timeout_is_unknown_again_and_never_a_success() {
    let bodies = ["place_resting", "cancel", "dead_man", "order_resting"];
    for (cmd, body) in each_command().iter().zip(bodies) {
        let mut desk = Desk::new();
        let (tag, _) = desk.send(RPC, cmd);
        let mut sink = orders::Sink::default();
        desk.orders.on_rpc_timeout(RpcId(RPC), &mut sink);
        assert_eq!(sink.0, [(VenueMeta::NONE, whole())]);
        let read = desk.take(tag, answer(200, reply(body).as_bytes()));
        assert_eq!(read.events, [whole()], "{body}");
        // A request is answered once: a second answer to one is to nothing held.
        let (tag, _) = desk.send(RPC, cmd);
        assert_ne!(
            desk.take(tag, answer(200, reply(body).as_bytes())).events,
            [whole()]
        );
        assert_eq!(
            desk.take(tag, answer(200, reply(body).as_bytes())).events,
            [whole()]
        );
    }
    // One whose connection never opened still says so, held or not: nothing of it was written.
    let mut desk = Desk::new();
    let (tag, _) = desk.send(RPC, &place());
    desk.orders.on_new_connection();
    let read = desk.take(tag, Err(HttpFailure::NotSent));
    let ExecEvent::Outcome { item, outcome, .. } = &read.events[0] else {
        panic!("{:?}", read.events);
    };
    assert_eq!(*item, None);
    assert_eq!(
        *outcome,
        SubmitOutcome::NotSent(NotSentReason::Disconnected)
    );
}

/// The session may refuse a command after its encode and tell the codec nothing. What was kept of
/// it goes at the next opening, and a timeout still answers for it.
#[test]
fn a_new_connection_forgets_what_was_awaited() {
    let mut desk = Desk::new();
    let (tag, _) = desk.send(RPC, &place());
    desk.orders.on_new_connection();
    let read = desk.take(tag, answer(200, reply("place_resting").as_bytes()));
    assert_eq!(read.events, [whole()]);
    let mut sink = orders::Sink::default();
    desk.orders.on_rpc_timeout(RpcId(RPC), &mut sink);
    assert_eq!(sink.0, [(VenueMeta::NONE, whole())]);
}

/// One the session refused after its encode is never answered, and Monaco states no end to a
/// connection that would clear it. So it is forgotten at a later encode, once it was asked longer
/// ago than any answer to it could come: past twice the time a request waits.
#[test]
fn a_request_no_answer_can_come_to_is_forgotten() {
    let moment = Duration::from_nanos(1);
    for (age, forgotten) in [(2 * TIMEOUT, false), (2 * TIMEOUT + moment, true)] {
        let mut desk = Desk::new();
        let (first, _) = desk.send(1, &place());
        desk.rig.advance(moment);
        let (second, _) = desk.send(2, &place());
        desk.rig.advance(age - moment);
        let (third, _) = desk.send(3, &place());
        for (tag, gone) in [(first, forgotten), (second, false), (third, false)] {
            let read = desk.take(tag, answer(200, reply("place_resting").as_bytes()));
            let [ExecEvent::Outcome { item, outcome, .. }] = &read.events[..] else {
                panic!("{:?}", read.events);
            };
            let expected = match gone {
                true => (None, SubmitOutcome::Unknown),
                false => (placed_item(), ACCEPTED),
            };
            assert_eq!((item.clone(), outcome.clone()), expected, "{tag:?} {age:?}");
        }
    }
}

/// A tag of the sign-in's, or of nothing, is not this module's to answer.
#[test]
fn an_answer_to_no_order_request_pushes_nothing() {
    let sign_in = Rig::at(Round::Open).sent.unwrap().tag;
    for tag in [sign_in, HttpTag(RPC), HttpTag(0)] {
        let mut desk = Desk::new();
        desk.send(RPC, &place());
        let read = desk.take(tag, answer(451, reply("refusal_region").as_bytes()));
        assert!(read.events.is_empty() && read.effects.is_empty() && read.refused.is_none());
        assert!(!desk.orders.region_refused());
    }
}

// The session.

#[test]
fn a_401_names_the_session_it_refused_unless_only_the_order_is_anothers() {
    for cmd in each_command() {
        // Plain text, which the errors page says not to parse: no code to name.
        let mut desk = Desk::new();
        let number = desk.rig.number();
        let body = fixture("replies/refusal_session.txt");
        let read = desk.ask(RPC, &cmd, 401, &body);
        let refused = SubmitOutcome::Rejected(Reject {
            kind: RejectKind::Other,
            venue_code: None,
            raw: body.as_str().into(),
        });
        assert_eq!(read.events, [outcome(item(&cmd), refused)]);
        assert_eq!(read.refused, Some(number));

        let body = reply("refusal_session_envelope");
        let read = desk.ask(RPC, &cmd, 401, &body);
        let refused = refusal(RejectKind::Other, "UNAUTHORIZED", &body);
        assert_eq!(read.events, [outcome(item(&cmd), refused.clone())]);
        assert_eq!(read.refused, Some(number));

        let body = envelope(401, "UNAUTHORIZED", Some("UNAUTHORIZED"));
        let read = desk.ask(RPC, &cmd, 401, &body);
        let another = refusal(RejectKind::Other, "UNAUTHORIZED", &body);
        assert_eq!(read.events, [outcome(item(&cmd), another)]);
        assert_eq!(read.refused, None, "the session stands");

        // What it did to the request is unknown, and the session was refused all the same.
        for body in [
            envelope(401, "UNAUTHORIZED", Some("A_NEW_CODE")),
            envelope(409, "UNAUTHORIZED", Some("UNAUTHORIZED")),
            envelope(401, "FORBIDDEN", Some("UNAUTHORIZED")),
        ] {
            let read = desk.ask(RPC, &cmd, 401, &body);
            let unknown = outcome(item(&cmd), SubmitOutcome::Unknown);
            assert_eq!(read.events, [unknown]);
            assert_eq!(read.refused, Some(number));
        }
    }
}

/// The number is of the session the request was sent under, not of the live one, so a late 401
/// never ends the session that replaced it.
#[test]
fn a_late_401_names_the_session_the_request_was_sent_under() {
    let mut desk = Desk::new();
    let sent_under = desk.rig.number();
    let (tag, _) = desk.send(RPC, &cancel());
    // Five seconds after the first sign-in, the other instant the signing fixture has keys for.
    desk.rig.advance(Duration::from_secs(2));
    assert_eq!(desk.rig.refuse(sent_under), Step::SignInDue(Duration::ZERO));
    assert_eq!(desk.rig.fire(), Step::SignInDue(Duration::from_secs(3)));
    assert_eq!(desk.rig.fire(), Step::Asked(Round::Challenge));
    desk.rig.reach(Round::Open);
    assert!(matches!(desk.rig.pass(Round::Open), Step::SignedIn(_)));
    let live = desk.rig.number();
    assert_ne!(live, sent_under);
    // Each request goes with the session that signed it, two in flight at once.
    let (later, _) = desk.send(RPC + 1, &cancel());
    let body = fixture("replies/refusal_session.txt");
    let read = desk.take(later, answer(401, body.as_bytes()));
    assert_eq!(read.refused, Some(live));
    let read = desk.take(tag, answer(401, body.as_bytes()));
    assert_eq!(read.refused, Some(sent_under));
    // Of a request nothing is held of, no session can be named.
    let read = desk.take(tag, answer(401, body.as_bytes()));
    assert_eq!((read.refused, &read.events[..]), (None, &[whole()][..]));
}

// The rate.

const CONN: ConnKey = ConnKey { conn: 0, epoch: 1 };

/// The limits of the module in a real limiter, and what an answer's effects did to it.
struct Held {
    limiter: RateLimiter,
    desk: Desk,
}

impl Held {
    fn new() -> Held {
        let reserve = SafetyReserve::percent(20).unwrap();
        Held {
            limiter: RateLimiter::new(&exec::limits(), reserve).unwrap(),
            desk: Desk::new(),
        }
    }

    /// As the runtime applies them, on the order-entry stream alone.
    fn apply(&self, effects: &[Effect]) {
        for effect in effects {
            let Effect::RateLimited {
                stream,
                charge,
                retry_after,
            } = effect
            else {
                panic!("{effect:?}");
            };
            assert_eq!(*stream, ORDER_STREAM);
            let now = tokio::time::Instant::now();
            self.limiter
                .provider_rejected(now, CONN, *charge, *retry_after);
        }
    }

    /// Whether each of [`each_command`] would be sent now: the place, the cancel, the timer, the
    /// query.
    fn admits(&mut self) -> [bool; 4] {
        let now = tokio::time::Instant::now();
        each_command().map(|cmd| {
            let effect = self.desk.try_send(99, &cmd).unwrap();
            let request = Request::of(&effect).unwrap();
            self.limiter.charge(now, CONN, &[request]).is_ok()
        })
    }

    /// Whether a frame the private stream's connection lives on would be sent now.
    fn admits_a_frame(&self) -> bool {
        let ping = Request {
            charge: RateCharge::one(OpKind::Control, None),
            via: fbc_core::Via::Frame,
            class: fbc_core::TrafficClass::Safety,
        };
        let now = tokio::time::Instant::now();
        self.limiter.charge(now, CONN, &[ping]).is_ok()
    }
}

const SECONDS_2: RejectKind = RejectKind::RateLimited {
    retry_after: Some(Duration::from_secs(2)),
};

/// Each command's 429 holds its own budget for the hint, every other budget open and the
/// connection's own frames with it; the timer spends the cancels' budget.
#[tokio::test(start_paused = true)]
async fn a_429_holds_the_refused_requests_budget_for_its_hint() {
    let budgets = [
        [false, true, true, true],
        [true, false, false, true],
        [true, false, false, true],
        [true, true, true, false],
    ];
    let body = reply("refusal_rate");
    for (cmd, open) in each_command().iter().zip(budgets) {
        let mut held = Held::new();
        assert_eq!(held.admits(), [true; 4]);
        let read = held.desk.ask(RPC, cmd, 429, &body);
        let refused = refusal(SECONDS_2, "RATE_LIMIT_EXCEEDED", &body);
        assert_eq!(read.events, [outcome(item(cmd), refused)]);
        assert_eq!(read.effects.len(), 1);
        held.apply(&read.effects);
        assert_eq!(held.admits(), open, "{cmd:?}");
        assert!(held.admits_a_frame());
        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert_eq!(held.admits(), open);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(held.admits(), [true; 4]);
    }
}

/// The hint is the header's seconds, or the body's when there is no header to read one from. One of
/// zero is none, since it would hold nothing, and none is longer than an hour, the longest block
/// Monaco documents ("for an hour if blocked again", its rate-limits page): one answer must not
/// hold every cancel for longer.
#[test]
fn the_hint_is_the_header_then_the_body() {
    let in_body = reply("refusal_rate");
    let bare = envelope(429, "RATE_LIMIT_EXCEEDED", None);
    let stated = |hint: u64| changed("refusal_rate", |v| v["details"]["retryAfter"] = hint.into());
    let (zero, long) = (stated(0), stated(u64::MAX));
    let huge = u64::MAX.to_string();
    let cases = [
        (Some(("Retry-After", "7")), &bare, Some(7)),
        (Some(("retry-after", " 7 ")), &in_body, Some(7)),
        (None, &in_body, Some(2)),
        (Some(("X-Other", "7")), &in_body, Some(2)),
        // A date, which HTTP allows and Monaco does not send, or a sign: not a hint.
        (
            Some(("Retry-After", "Mon, 21 Sep 2026 14:13:20 GMT")),
            &in_body,
            Some(2),
        ),
        (Some(("Retry-After", "-7")), &bare, None),
        (Some(("Retry-After", "+7")), &bare, None),
        (Some(("Retry-After", "")), &bare, None),
        (None, &bare, None),
        (Some(("Retry-After", "0")), &in_body, Some(2)),
        (Some(("Retry-After", "0")), &bare, None),
        (Some(("Retry-After", "000")), &zero, None),
        (None, &zero, None),
        (Some(("Retry-After", "3600")), &bare, Some(3_600)),
        (Some(("Retry-After", "3601")), &bare, Some(3_600)),
        (Some(("Retry-After", &huge)), &bare, Some(3_600)),
        (None, &long, Some(3_600)),
    ];
    for (header, body, seconds) in cases {
        let mut desk = Desk::new();
        let (tag, _) = desk.send(RPC, &place());
        let resp = HttpResponse {
            status: 429,
            headers: header.as_slice(),
            body: body.as_bytes(),
        };
        let read = desk.take(tag, Ok(resp));
        let retry_after = seconds.map(Duration::from_secs);
        let kind = RejectKind::RateLimited { retry_after };
        let refused = refusal(kind, "RATE_LIMIT_EXCEEDED", body);
        assert_eq!(read.events, [outcome(item(&place()), refused)]);
        let hold = Effect::RateLimited {
            stream: ORDER_STREAM,
            charge: Some(RateCharge::one(OpKind::Place, Some(BTC))),
            retry_after,
        };
        assert_eq!(read.effects, [hold]);
    }
    for hint in [json!("2"), json!(-2), json!(2.5), Value::Null] {
        let body = changed("refusal_rate", |v| v["details"]["retryAfter"] = hint);
        let refused = refusal(SLOW_DOWN, "RATE_LIMIT_EXCEEDED", &body);
        assert_eq!(only_outcome(ask(&place(), 429, &body)), refused);
    }
    // The rate-limits page calls the class a code.
    let body = changed("refusal_rate", |v| v["code"] = "RATE_LIMIT_EXCEEDED".into());
    let refused = refusal(SECONDS_2, "RATE_LIMIT_EXCEEDED", &body);
    assert_eq!(only_outcome(ask(&place(), 429, &body)), refused);
}

fn only_outcome(read: Read) -> SubmitOutcome {
    match &read.events[..] {
        [ExecEvent::Outcome { outcome, .. }] => outcome.clone(),
        other => panic!("{other:?}"),
    }
}

/// A block at the edge is of the address, and sending through one lengthens it: whatever request
/// met it, every budget is held.
#[tokio::test(start_paused = true)]
async fn an_edge_block_holds_every_budget() {
    for (cmd, reason) in each_command()
        .iter()
        .zip(["edge_429_flood", "edge_request_flood"].into_iter().cycle())
    {
        let mut held = Held::new();
        let body = changed("refusal_edge", |v| v["details"]["reason"] = reason.into());
        let read = held.desk.ask(RPC, cmd, 429, &body);
        let minute = RejectKind::RateLimited {
            retry_after: Some(Duration::from_secs(60)),
        };
        let refused = refusal(minute, "RATE_LIMIT_EXCEEDED", &body);
        assert_eq!(read.events, [outcome(item(cmd), refused)]);
        held.apply(&read.effects);
        assert_eq!(held.admits(), [false; 4]);
        assert!(held.admits_a_frame(), "the connection is not refused");
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(held.admits(), [true; 4]);
    }
    // Any other reason is of the request's own budget.
    let mut held = Held::new();
    let body = changed("refusal_edge", |v| v["details"]["reason"] = "other".into());
    let read = held.desk.ask(RPC, &place(), 429, &body);
    held.apply(&read.effects);
    assert_eq!(held.admits(), [false, true, true, true]);
}

/// A 429 slows us down whatever its body says, though what it did to the request is then unknown.
#[test]
fn a_429_that_cannot_be_read_still_holds_its_budget() {
    for body in ["", "slow down", &envelope(429, "A_NEW_CLASS", None)] {
        let read = ask(&cancel(), 429, body);
        let unknown = outcome(item(&cancel()), SubmitOutcome::Unknown);
        assert_eq!(read.events, [unknown], "{body}");
        let hold = Effect::RateLimited {
            stream: ORDER_STREAM,
            charge: Some(RateCharge::one(OpKind::Cancel, Some(BTC))),
            retry_after: None,
        };
        assert_eq!(read.effects, [hold]);
    }
    // Of a request nothing is held of, its budget is not known; an edge block is of them all.
    let mut desk = Desk::new();
    let (tag, _) = desk.send(RPC, &place());
    desk.orders.on_new_connection();
    let read = desk.take(tag, answer(429, reply("refusal_rate").as_bytes()));
    assert_eq!((&read.events[..], read.effects.len()), (&[whole()][..], 0));
    let read = desk.take(tag, answer(429, reply("refusal_edge").as_bytes()));
    assert_eq!((&read.events[..], read.effects.len()), (&[whole()][..], 3));
}

/// The hint of a refusal that holds no budget is read the same way, its header included.
#[test]
fn an_overloaded_venue_gives_its_hint_in_the_header_too() {
    let body = envelope(503, "SERVICE_UNAVAILABLE", Some("OVERLOADED"));
    for cmd in each_command() {
        let mut desk = Desk::new();
        let (tag, _) = desk.send(RPC, &cmd);
        let resp = HttpResponse {
            status: 503,
            headers: &[("Retry-After", "2")],
            body: body.as_bytes(),
        };
        let read = desk.take(tag, Ok(resp));
        let refused = refusal(SECONDS_2, "OVERLOADED", &body);
        assert_eq!(read.events, [outcome(item(&cmd), refused)]);
        assert!(read.effects.is_empty() && read.refused.is_none());
    }
}

/// Both say to back off and send again, and neither is of a budget: nothing is held.
#[test]
fn an_overloaded_venue_refuses_with_its_hint_and_holds_nothing() {
    for code in ["OVERLOADED", "ORDER_SUBMISSION_CAPACITY_EXCEEDED"] {
        let mut body: Value =
            serde_json::from_str(&envelope(503, "SERVICE_UNAVAILABLE", Some(code))).unwrap();
        body["details"] = json!({"retryAfter": 2});
        let body = body.to_string();
        let read = ask(&place(), 503, &body);
        let refused = refusal(SECONDS_2, code, &body);
        assert_eq!(read.events, [outcome(item(&place()), refused)]);
        assert!(read.effects.is_empty());
    }
}

// The region.

fn halted() -> ExecEvent {
    ExecEvent::Mode {
        scope: ModeScope::Account,
        mode: VenueMode::Halted,
    }
}

#[test]
fn a_region_refusal_of_any_command_stops_every_later_place_and_nothing_else() {
    let body = reply("refusal_region");
    let refused = refusal(RejectKind::Unsupported, "REGION_RESTRICTED", &body);
    for cmd in each_command() {
        let mut desk = Desk::new();
        assert!(!desk.orders.region_refused());
        let read = desk.ask(RPC, &cmd, 451, &body);
        let told = outcome(item(&cmd), refused.clone());
        assert_eq!(read.events, [halted(), told]);
        assert_eq!(read.metas, [VenueMeta::NONE; 2]);
        assert!(read.effects.is_empty() && read.refused.is_none());
        assert!(desk.orders.region_refused());

        // It lasts, a new connection included, and is told once.
        desk.orders.on_new_connection();
        let [post, cancel, timer, query] = each_command();
        for place in [post, VenueCommand::Place(ioc())] {
            let held = desk.try_send(RPC, &place);
            assert_eq!(held, Err(NotSentReason::Unsupported));
        }
        let reduce = NewOrder {
            tif: Tif::Ioc,
            side: Side::Sell,
            reduce_only: true,
            ..ioc()
        };
        let held = desk.try_send(RPC, &VenueCommand::Place(reduce));
        assert_eq!(held, Err(NotSentReason::Unsupported));
        for cmd in [cancel, timer, query] {
            let read = desk.ask(RPC, &cmd, 451, &body);
            assert_eq!(read.events, [outcome(item(&cmd), refused.clone())]);
        }
    }
}

/// Nothing that comes after a 451 lifts it: not a success of any other request, nor one of a place
/// already sent, a refusal, a failure or a timeout.
#[test]
fn no_later_answer_lifts_a_region_refusal() {
    let mut desk = Desk::new();
    let (sent_before, _) = desk.send(1, &place());
    desk.ask(2, &place(), 451, &reply("refusal_region"));
    let still = |desk: &mut Desk, after: &str| {
        assert!(desk.orders.region_refused(), "after {after}");
        for place in [place(), VenueCommand::Place(ioc())] {
            let held = desk.try_send(9, &place);
            assert_eq!(held, Err(NotSentReason::Unsupported), "after {after}");
        }
    };
    still(&mut desk, "the 451");
    let [_, cancel, timer, query] = each_command();
    for (cmd, body) in [
        (cancel, "cancel"),
        (timer, "dead_man"),
        (query, "order_resting"),
    ] {
        let read = desk.ask(RPC, &cmd, 200, &reply(body));
        let unknown = outcome(item(&cmd), SubmitOutcome::Unknown);
        assert_ne!(read.events, [unknown], "{body} is a success");
        still(&mut desk, body);

        let read = desk.ask(RPC, &cmd, 400, &reply("refusal_plain"));
        let [ExecEvent::Outcome { outcome, .. }] = &read.events[..] else {
            panic!("{:?}", read.events);
        };
        assert!(matches!(outcome, SubmitOutcome::Rejected(_)));
        still(&mut desk, "a refusal");

        let (tag, _) = desk.send(RPC, &cmd);
        desk.take(tag, Err(HttpFailure::Lost));
        still(&mut desk, "a failure");

        desk.send(RPC, &cmd);
        let mut sink = orders::Sink::default();
        desk.orders.on_rpc_timeout(RpcId(RPC), &mut sink);
        still(&mut desk, "a timeout");
    }
    let read = desk.take(sent_before, answer(200, reply("place_resting").as_bytes()));
    assert!(matches!(
        read.events[..],
        [ExecEvent::Outcome {
            outcome: ACCEPTED,
            ..
        }]
    ));
    still(&mut desk, "a place sent before it");
}

/// A 451 whose body cannot be read is still one: no place is encoded after it.
#[test]
fn a_451_that_cannot_be_read_still_stops_every_later_place() {
    let edge = changed("refusal_region", |v| {
        v["details"]["reason"] = "edge_geo_block".into();
    });
    assert_eq!(ask(&place(), 451, &edge).events.len(), 2);
    for held in [true, false] {
        let mut desk = Desk::new();
        let (tag, _) = desk.send(RPC, &place());
        if !held {
            desk.orders.on_new_connection();
        }
        let read = desk.take(tag, answer(451, b"unavailable"));
        let unknown = match held {
            true => outcome(item(&place()), SubmitOutcome::Unknown),
            false => whole(),
        };
        assert_eq!(read.events, [halted(), unknown]);
        assert!(read.effects.is_empty() && read.refused.is_none());
        assert!(desk.orders.region_refused());
    }
}

/// Maintenance refuses a place by its mode, and is not the region's.
#[test]
fn a_venues_mode_is_not_the_region() {
    let mut desk = Desk::new();
    let body = envelope(503, "OPERATIONS_BLOCKED", None);
    desk.ask(RPC, &place(), 503, &body);
    assert!(!desk.orders.region_refused());
    assert!(desk.try_send(RPC, &place()).is_ok());
}
