//! FBC-llua (decisions 0003, 0005, 0030, 0186, 0194, 0196 and 0198): what each answer to one of GRVT's
//! order requests means. The answers are the hand-built ones of `fixtures/grvt/exec/replies/` and
//! changes of them.
//!
//! - Every code GRVT's page lists for a create, a cancel, the timer or an order read maps to one
//!   refusal, or to `Unknown` where the order may rest; the list is written out here from the page
//!   and held to the table both ways. So is every reason an order can end for.
//! - A create's answer is read by its status, and only for the client id that was sent.
//! - A cancel's answer ends no order, and an acknowledgement that is not plainly one is `Unknown`.
//! - A rate refusal holds the budget of the request it refused, through a real rate limiter.
//! - 451, to any request, holds back every later place and nothing else.
//! - An answer GRVT does not document, or that cannot be read, is `Unknown` for each kind of
//!   command, and never a success.
//! - An order's status says that it ended and its reason only why, but for a client id another active
//!   order has. A refusal of a place that comes after its timeout still ends its order.
//! - Through a real fbc-oms registry, the Unknown ladder neither ends an order on a cancel's answer,
//!   whatever it says, nor loses a create that arrives after its cancel expired.
//! - An order GRVT never received is held, whole on both caps, until its signed expiry and GRVT's lag
//!   have passed, then named to be read for, and ended only on the codec's word (decision 0198); one
//!   GRVT was heard to name is never ended so.

mod common;
mod orders;
mod signing_vectors;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::{BTC, ETH, btc_px};
use fbc_core::{
    AccountKey, AckLevel, CancelReason, CidMatch, ConnKey, Effect, EncodeCtx, ExchNs, ExchTsKind,
    ExecEvent, Feature, ItemRef, Lots, MarketLease, ModeScope, MonoNs, NewOrder, NotSentReason,
    OrderRef, OrderUpdate, QueryOrder, RateCharge, Reject, RejectKind, RpcId, Side, SignedLots,
    SubmitOutcome, TerminalReject, Ticks, VenueCommand, VenueConfig, VenueMeta, VenueMode,
    VenueOrderSnapshot, VenueOrderState, WallNs,
};
use fbc_oms::{
    Applied, CapRefusal, ControlCommand, LadderConfig, LeaseKeys, MarketCapsConfig, OmsError,
    OrdState, OrderKey, OrderOp, PreTradeCaps, Registry, ResyncSnapshot, RetentionConfig, Routed,
    TerminalKind,
};
use fbc_runtime::{RateLimiter, Request, SafetyReserve};
use fbc_venue_grvt::exec::{
    self, Ended, Expired, GrvtOrders, Meaning, ORDER_STREAM, REASONS, REFUSALS,
};
use orders::{
    Desk, OID, OTHER, Read, START, SUB_ACCOUNT, Sink, both, cancel, changed, cid, ctx, dead_man,
    each_command, ioc, lots, of_sale, order, ours, query, reply, sale, signer, to, vid,
};
use serde_json::{Value, json};

const RPC: u64 = 41;
const PROVISIONAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Provisional,
};
const FINAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Final,
};

fn place() -> VenueCommand {
    VenueCommand::Place(order())
}

/// What `cmd`'s outcomes name.
fn item(cmd: &VenueCommand) -> ItemRef {
    let (cid, vid) = match cmd {
        VenueCommand::Place(new) => (Some(new.cid), None),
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

/// Our place's outcome under the id the fixtures name.
fn placed(as_: SubmitOutcome) -> ExecEvent {
    let vid = Some(vid(OID));
    outcome(
        ItemRef {
            vid,
            ..item(&place())
        },
        as_,
    )
}

/// What a fresh codec makes of `answer` to `cmd`.
fn ask(cmd: &VenueCommand, answer: &Value) -> Read {
    let read = Desk::new().ask(RPC, cmd, answer);
    assert!(read.held, "{answer}");
    read
}

/// The one outcome of `cmd` answered so, which asks for nothing else.
fn only(cmd: &VenueCommand, answer: &Value) -> SubmitOutcome {
    let read = ask(cmd, answer);
    assert_eq!(read.effects, [], "{answer}");
    match &read.events[..] {
        [
            ExecEvent::Outcome {
                rpc: RpcId(RPC),
                item: Some(of),
                outcome,
            },
        ] => {
            assert_eq!(
                ItemRef {
                    vid: None,
                    ..of.clone()
                }
                .cid,
                item(cmd).cid
            );
            outcome.clone()
        }
        other => panic!("{answer}: {other:?}"),
    }
}

fn failure(code: impl Into<Value>, message: &str) -> Value {
    changed("refused", |v| {
        v["error"] = json!({"code": code.into(), "message": message});
    })
}

/// `cmd`'s place in [`each_command`]'s order, as the lists below write it.
fn letter(cmd: &VenueCommand) -> char {
    match cmd {
        VenueCommand::Place(_) => 'P',
        VenueCommand::Cancel(_) => 'C',
        VenueCommand::RefreshDeadMan { .. } => 'T',
        VenueCommand::Query(_) => 'Q',
        other => panic!("{other:?}"),
    }
}

const HALTED: RejectKind = RejectKind::VenueMode(VenueMode::Halted);
const REDUCE_ONLY: RejectKind = RejectKind::VenueMode(VenueMode::ReduceOnly);
const LIMITED: RejectKind = RejectKind::RateLimited { retry_after: None };

/// Every code of the page's four tables: the code, its status, the requests whose table lists it
/// (a place, a cancel, the timer, a query), and the refusal it is; `None` is `Unknown`, or, for a
/// query's 1004, nothing found.
fn documented() -> Vec<(u16, u16, &'static str, Option<RejectKind>)> {
    use RejectKind::{InvalidPrice, InvalidQty, Margin, MinNotional, Other};
    let mut codes = vec![
        (1000, 401, "PCTQ", Some(Other)),
        (1001, 403, "PCTQ", Some(Other)),
        (1002, 500, "PCTQ", None),
        (1003, 400, "PCTQ", Some(Other)),
        (1004, 404, "P", Some(Other)),
        (1004, 404, "Q", None),
        (1005, 500, "P", None),
        (1006, 429, "PCTQ", Some(LIMITED)),
        (1008, 401, "PCTQ", Some(Other)),
        (1009, 503, "P", None),
        (1014, 504, "Q", None),
        (1015, 503, "Q", None),
        (1400, 403, "P", Some(Other)),
        // An order under our client id is resting.
        (2012, 400, "P", None),
        (2021, 400, "P", Some(InvalidPrice)),
        (2064, 400, "P", Some(InvalidPrice)),
        (2062, 400, "P", Some(InvalidQty)),
        (2063, 400, "P", Some(InvalidQty)),
        (2065, 400, "P", Some(InvalidQty)),
        (2081, 400, "P", Some(InvalidQty)),
        (2083, 400, "P", Some(InvalidQty)),
        (2402, 400, "P", Some(InvalidQty)),
        (2066, 400, "P", Some(MinNotional)),
        (2067, 400, "P", Some(MinNotional)),
        (2080, 400, "P", Some(Margin)),
        // Whether the order stands after its "post-order check" is not said.
        (2084, 400, "P", None),
        (2060, 400, "P", Some(HALTED)),
        (7303, 400, "P", Some(HALTED)),
        (7726, 400, "P", Some(HALTED)),
        (2091, 403, "P", Some(REDUCE_ONLY)),
        (7304, 400, "P", Some(REDUCE_ONLY)),
        // Open orders, not requests.
        (2090, 429, "P", Some(Other)),
        (3004, 500, "P", None),
        (3005, 500, "P", None),
        (3006, 500, "P", None),
        (7701, 403, "P", Some(Other)),
        (2300, 400, "C", Some(Other)),
        (2301, 400, "C", Some(Other)),
        (3021, 400, "CQ", Some(Other)),
        (6000, 400, "T", Some(Other)),
        (
            2032,
            400,
            "P",
            Some(RejectKind::FlagConflict(Feature::PostOnly, Feature::Ioc)),
        ),
    ];
    let others = |status, of: &[u16]| {
        let row = |code: &u16| (*code, status, "P", Some(Other));
        of.iter().map(row).collect::<Vec<_>>()
    };
    codes.extend(others(
        403,
        &[2000, 2001, 2002, 2003, 2004, 2005, 2006, 2007],
    ));
    codes.extend(others(
        400,
        &[
            1012, 2010, 2011, 2020, 2030, 2031, 2040, 2041, 2042, 2050, 2051, 2061, 2070, 2082,
            2110, 2111, 2112, 2113, 2114, 2115, 2116, 2117, 2118, 2147, 2148, 2242, 2400, 2401,
            2450, 2451, 2452, 2453, 7600, 7601, 7602, 7603, 7704, 7705, 7706, 7707, 7708, 7709,
            7711, 7712, 7723, 7724,
        ],
    ));
    codes
}

/// The outcome of a refusal by `code`: with the code and the message, or as `kind` says.
fn expected(code: u16, kind: Option<RejectKind>, message: &str) -> SubmitOutcome {
    match kind {
        None => SubmitOutcome::Unknown,
        Some(kind) => SubmitOutcome::Rejected(Reject {
            kind,
            venue_code: Some(code.to_string().into()),
            raw: message.into(),
        }),
    }
}

/// The message is the same for each, so nothing but the code tells one from another.
#[test]
fn every_documented_code_is_one_outcome_for_the_requests_it_is_listed_for() {
    const SAME: &str = "Order filled";
    let all = documented();
    let mut tried = 0;
    for (code, status, of, kind) in &all {
        for cmd in &each_command() {
            let bare = failure(*code, SAME);
            if !of.contains(letter(cmd)) {
                // Unless another row lists it for this request, it is not documented for it.
                let elsewhere =
                    |(c, _, of, _): &(u16, u16, &str, _)| c == code && of.contains(letter(cmd));
                if !all.iter().any(elsewhere) {
                    assert_eq!(only(cmd, &bare), SubmitOutcome::Unknown, "{code} {cmd:?}");
                }
                continue;
            }
            // Over a WebSocket an error states no status; one that agrees changes nothing.
            let mut stated = bare.clone();
            stated["error"]["status"] = (*status).into();
            for answer in [bare, stated] {
                let read = ask(cmd, &answer);
                if (*code, letter(cmd)) == (1004, 'Q') {
                    let [ExecEvent::QueryResult(nothing)] = &read.events[..] else {
                        panic!("{:?}", read.events);
                    };
                    assert_eq!(nothing.rpc(), RpcId(RPC));
                    assert_eq!((nothing.target(), nothing.found()), (&both(), None));
                } else {
                    let expected = expected(*code, *kind, SAME);
                    assert_eq!(read.events, [outcome(item(cmd), expected)], "{code}");
                }
                assert_eq!(read.effects.len(), usize::from(*code == 1006), "{code}");
                tried += 1;
            }
        }
    }
    assert_eq!(tried, 2 * (88 + 9 + 7 + 10), "each row of the four tables");
}

/// A code that names one table's row under another status is not that row, and no status of its own
/// decides anything.
#[test]
fn a_code_under_another_status_is_unknown() {
    for (code, status, of, _) in documented() {
        for cmd in each_command().iter().filter(|c| of.contains(letter(c))) {
            for other in [
                json!(if status == 400 { 500 } else { 400 }),
                json!("400"),
                json!(null),
            ] {
                let mut answer = failure(code, "");
                answer["error"]["status"] = other;
                let read = ask(cmd, &answer);
                assert_eq!(read.events, [outcome(item(cmd), SubmitOutcome::Unknown)]);
            }
        }
    }
}

#[test]
fn the_refusal_table_is_the_pages_lists() {
    let letters = |of: &[exec::Request]| -> String {
        use exec::Request::{Cancel, Create, Read, Timer};
        let one = |r: &exec::Request| match r {
            Create => 'P',
            Cancel => 'C',
            Timer => 'T',
            Read => 'Q',
        };
        of.iter().map(one).collect()
    };
    let table: BTreeSet<_> = REFUSALS
        .iter()
        .map(|r| (r.code, r.status, letters(r.of)))
        .collect();
    let page: BTreeSet<_> = documented()
        .iter()
        .map(|(code, status, of, _)| (*code, *status, (*of).to_owned()))
        .collect();
    assert_eq!(table, page);
    assert_eq!(table.len(), REFUSALS.len(), "no row twice");
    for row in &REFUSALS {
        let Meaning::Refused(kind) = row.means else {
            continue;
        };
        // The region's alone, and none that ends an order by its cancel's refusal.
        assert_ne!(kind, RejectKind::Unsupported, "{}", row.code);
        assert!(TerminalReject::new(kind).is_some(), "{}", row.code);
        assert!(row.status < 500, "{}", row.code);
    }
}

const WITHHELD: &str = "a message that may name an account, not shown";

/// What a consumer logs of a refusal is GRVT's message, but for one that may name an account.
#[test]
fn a_refusals_text_is_grvts_message_unless_it_names_the_account() {
    let raw = |message: &str| match only(&place(), &failure(2064, message)) {
        SubmitOutcome::Rejected(reject) => {
            assert_eq!(reject.kind, RejectKind::InvalidPrice);
            reject.raw.to_string()
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(raw("Invalid limit price tick"), "Invalid limit price tick");
    let address = signer().address().as_str().to_owned();
    for named in [
        format!("sub account {SUB_ACCOUNT} is unknown"),
        format!("{address} may not trade"),
        address.to_uppercase(),
        address.trim_start_matches("0x").to_lowercase(),
    ] {
        assert_eq!(raw(&named), WITHHELD);
    }
    // Another account's address or number, which nothing here knows, however it is written.
    let forty = "c4".repeat(20);
    for named in [
        format!("0x{forty} may not trade"),
        format!("signer 0X{}, please", forty.to_uppercase()),
        format!("0x12 and 0x{forty}ff"),
        "sub account 2345123 is unknown".into(),
        "id:98765432109".into(),
    ] {
        assert_eq!(raw(&named), WITHHELD, "{named}");
    }
    // Ours is known however short it is.
    let mut desk = Desk::new();
    let short = fbc_venue_grvt::sign::SubAccountId::parse("40961").unwrap();
    desk.orders = GrvtOrders::new(&orders::config(), signer(), short).unwrap();
    let read = desk.ask(RPC, &place(), &failure(2064, "account 40961 is unknown"));
    let withheld = expected(2064, Some(RejectKind::InvalidPrice), WITHHELD);
    assert_eq!(read.events, [outcome(item(&place()), withheld)]);
    for plain in [
        format!("0x{} is no order", &forty[1..]),
        "size 234512 is above 100000.250000".into(),
        "0x and 0x".into(),
    ] {
        assert_eq!(raw(&plain), plain);
    }
    for unread in [Value::Null, json!(7)] {
        let answer = changed("refused", |v| v["error"]["message"] = unread);
        assert_eq!(
            only(&place(), &answer),
            expected(2064, Some(RejectKind::InvalidPrice), "")
        );
    }
}

// Creates.

#[test]
fn a_create_is_read_by_its_status() {
    for (answer, as_) in [
        // "Pending a transition to open/filled/rejected."
        ("create_pending", vec![outcome(item(&place()), PROVISIONAL)]),
        // "Once an order is open, it cannot be rejected."
        ("create_open", vec![placed(FINAL)]),
        ("create_nested", vec![placed(FINAL)]),
        // It has ended, so it ends here too.
        (
            "create_filled",
            vec![placed(FINAL), ended(VenueOrderState::Filled, "0.25")],
        ),
        (
            "create_rejected",
            vec![placed(SubmitOutcome::Rejected(Reject {
                kind: RejectKind::PostOnlyWouldCross,
                venue_code: Some("FAIL_POST_ONLY".into()),
                raw: "".into(),
            }))],
        ),
    ] {
        let read = ask(&place(), &reply(answer));
        assert_eq!(read.events, as_, "{answer}");
        assert_eq!(read.effects, []);
    }
    // Said to have filled, and not that it did so whole, or when: taken, and not ended here.
    for (path, value) in [
        ("/state/traded_size", json!(["0.248"])),
        ("/state/traded_size", json!(["0.252"])),
        ("/state/traded_size", json!([])),
        ("/state/update_time", json!("0")),
    ] {
        let answer = with("create_filled", path, &value);
        assert_eq!(ask(&place(), &answer).events, [placed(FINAL)], "{value}");
    }
    // A pending order GRVT has numbered keeps its number.
    let numbered = changed("create_pending", |v| v["result"]["order_id"] = OID.into());
    assert_eq!(ask(&place(), &numbered).events, [placed(PROVISIONAL)]);
    // The page's own example gives a pending order a reason: it is read for an ended one alone.
    let reasoned = changed("create_pending", |v| {
        v["result"]["state"]["reject_reason"] = "CLIENT_CANCEL".into();
    });
    assert_eq!(
        ask(&place(), &reasoned).events,
        [outcome(item(&place()), PROVISIONAL)]
    );
}

/// "The exchange can only assign order_ids to already-processed order creations": an order with
/// none is given none, and may still be refused.
#[test]
fn a_create_with_no_real_id_gives_the_order_none_and_is_not_final() {
    let none = [
        json!("0x00"),
        json!("0x"),
        json!("0"),
        json!(""),
        json!(null),
        json!(format!("0x{}", "0".repeat(32))),
    ];
    for id in none {
        let taken = outcome(item(&place()), PROVISIONAL);
        let open = with("create_open", "/order_id", &id);
        assert_eq!(
            ask(&place(), &open).events,
            std::slice::from_ref(&taken),
            "{id}"
        );
        let filled = with("create_filled", "/order_id", &id);
        let end = numbered(None, VenueOrderState::Filled, "0.25");
        assert_eq!(ask(&place(), &filled).events, [taken, end], "{id}");
    }
    let left_out = changed("create_open", |v| {
        v["result"].as_object_mut().unwrap().remove("order_id");
    });
    assert_eq!(
        ask(&place(), &left_out).events,
        [outcome(item(&place()), PROVISIONAL)]
    );
}

fn ended(state: VenueOrderState, cum: &str) -> ExecEvent {
    numbered(Some(OID), state, cum)
}

/// Our order's event under the id `id`, or none.
fn numbered(id: Option<&str>, state: VenueOrderState, cum: &str) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: id.map(vid),
        inst: BTC,
        side: Side::Buy,
        state,
        cum_filled: lots(cum),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    })
}

fn updated(ns: i64) -> VenueMeta {
    VenueMeta {
        exch_ts: Some(ExchNs(ns)),
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: None,
    }
}

/// It ends even if its own events are lost, with what it filled.
#[test]
fn a_create_answered_cancelled_is_accepted_then_ended() {
    let cmd = VenueCommand::Place(ioc());
    let read = ask(&cmd, &reply("create_cancelled"));
    let unfilled = VenueOrderState::Canceled(CancelReason::Unfilled);
    assert_eq!(read.events, [placed(FINAL), ended(unfilled.clone(), "0.1")]);
    assert_eq!(read.metas[1], updated(START + 76_543_212));

    let expired = changed("create_cancelled", |v| {
        v["result"]["state"]["reject_reason"] = "EXPIRED".into();
        v["result"]["state"]["traded_size"] = json!(["0.25"]);
    });
    assert_eq!(
        ask(&cmd, &expired).events,
        [placed(FINAL), ended(VenueOrderState::Expired, "0.25")]
    );
    // Cancelled once it had filled whole, it says so.
    let whole = with("create_cancelled", "/state/traded_size", &json!(["0.25"]));
    assert_eq!(
        ask(&cmd, &whole).events,
        [placed(FINAL), ended(unfilled, "0.25")]
    );
    // What it filled, or when, that cannot be read: it is neither ended nor said to rest.
    for (key, value) in [
        ("traded_size", json!([])),
        ("traded_size", json!(["0.1", "0.1"])),
        ("traded_size", json!([0.1])),
        ("traded_size", json!(["0.101"])),
        ("traded_size", json!(["0.252"])),
        ("traded_size", json!(["-0.1"])),
        ("traded_size", Value::Null),
        ("update_time", Value::Null),
        ("update_time", json!("0")),
        ("update_time", json!("9223372036854775808")),
        ("update_time", json!("soon")),
    ] {
        let answer = changed("create_cancelled", |v| {
            v["result"]["state"][key] = value.clone()
        });
        assert_eq!(only(&cmd, &answer), SubmitOutcome::Unknown, "{key} {value}");
    }
}

/// With no id of GRVT's it ends by ours, on its own market and side, with what it filled.
#[test]
fn a_create_cancelled_under_no_id_ends_by_ours() {
    let cmd = VenueCommand::Place(sale());
    for (id, ack) in [("0x00", PROVISIONAL), (OTHER, FINAL)] {
        let mut answer = of_sale(&reply("create_cancelled"));
        answer["result"]["order_id"] = id.into();
        answer["result"]["state"]["traded_size"] = json!(["0.07"]);
        let read = ask(&cmd, &answer);
        let vid = (id == OTHER).then(|| vid(id));
        let taken = ItemRef {
            vid: vid.clone(),
            ..item(&cmd)
        };
        let end = OrderUpdate {
            cid: Some(CidMatch::Ours(cid(1))),
            vid,
            inst: ETH,
            side: Side::Sell,
            state: VenueOrderState::Canceled(CancelReason::Unfilled),
            cum_filled: Lots::new(7).unwrap(),
            px: None,
            qty: None,
            post_only: None,
            reduce_only: None,
        };
        assert_eq!(read.events, [outcome(taken, ack), ExecEvent::Order(end)]);
        assert_eq!(read.metas, [VenueMeta::NONE, updated(START + 76_543_212)]);
    }
}

/// Every reason the page lists: how an order `CANCELLED` for it ended, and why one `REJECTED` for
/// it was refused; `None`, one alone, is `Unknown` under either.
fn reasons() -> Vec<(&'static str, Option<(VenueOrderState, RejectKind)>)> {
    use CancelReason as C;
    use RejectKind::{InvalidQty, Margin, Other, PostOnlyWouldCross};
    let ended = |name, why, kind| (name, Some((VenueOrderState::Canceled(why), kind)));
    let mut all = vec![
        ("OVERLAPPING_CLIENT_ORDER_ID", None),
        ("EXPIRED", Some((VenueOrderState::Expired, Other))),
        ended("CLIENT_CANCEL", C::Requested, Other),
        ended("CLIENT_BULK_CANCEL", C::Requested, Other),
        ended("CLIENT_REPLACE", C::Requested, Other),
        ended("CLIENT_SESSION_END", C::Disconnect, Other),
        ended(
            "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED",
            C::Disconnect,
            Other,
        ),
        ended("MARKET_CANCEL", C::Unfilled, Other),
        ended("IOC_CANCEL", C::Unfilled, Other),
        ended("AON_CANCEL", C::Unfilled, Other),
        ended("FOK_CANCEL", C::Unfilled, Other),
        ended("FAIL_POST_ONLY", C::PostOnly, PostOnlyWouldCross),
        ended("RESTING_ORDER_WOULD_CROSS", C::PostOnly, PostOnlyWouldCross),
        ended("FAIL_REDUCE_ONLY", C::ReduceOnly, Other),
        ended("REDUCE_ONLY_LIMIT", C::ReduceOnly, Other),
        ended("SELF_TRADE_PROTECTION", C::SelfTrade, Other),
        ended("SELF_MATCHED_SUBACCOUNT", C::SelfTrade, Other),
        ended("LIQUIDATION", C::Liquidation, Other),
        ended("LIQUIDATION_AUTO_EXCHANGE", C::Liquidation, Other),
        ended("BELOW_MARGIN", C::Venue, Margin),
        ended("BELOW_MARGIN_WITH_PENALTY_DEVIATION", C::Venue, Margin),
        ended("INSUFFICIENT_BALANCE", C::Venue, Margin),
        ended("EXCEED_MAX_POSITION_SIZE", C::Venue, InvalidQty),
        ended("INSTRUMENT_DEACTIVATED", C::Venue, HALTED),
        ended("SESSION_CLOSED", C::Venue, HALTED),
    ];
    let others = [
        "UNSPECIFIED",
        "SYSTEM_FAILOVER",
        "MM_PROTECTION",
        "INSTRUMENT_INVALID",
        "UNAUTHORISED",
        "SESSION_KEY_EXPIRED",
        "SUB_ACCOUNT_NOT_FOUND",
        "NO_TRADE_PERMISSION",
        "UNSUPPORTED_TIME_IN_FORCE",
        "MULTI_LEGGED_ORDER",
        "EXCEED_MAX_SIGNATURE_EXPIRATION",
        "MARKET_ORDER_WITH_LIMIT_PRICE",
        "OCO_COUNTER_PART_TRIGGERED",
        "DERISK_MUST_BE_IOC",
        "DERISK_MUST_BE_REDUCE_ONLY",
        "DERISK_NOT_SUPPORTED",
        "INVALID_ORDER_TYPE",
        "CURRENCY_NOT_DEFINED",
        "INVALID_CHAIN_ID",
        "BUILDER_ORDER_FEE_EXCEED",
        "BUILDER_ORDER_FEE_NEGATIVE",
        "BUILDER_ORDER_BUILDER_NOT_AUTHORIZED",
        "BUILDER_ORDER_BUILDER_NOT_EXIST",
        "TRADE_PRICE_WORSE_THAN_BANKRUPTCY_PRICE",
        "TOO_MANY_MAKER_ORDERS",
        "REDUCE_ONLY_NOT_SUPPORTED_FOR_SPOT_ORDER",
        "TPSL_NOT_SUPPORTED_FOR_SPOT_ORDER",
        "SPOT_ORDER_NOT_SUPPORTED",
        "SPOT_TRADING_BLOCKED_DURING_SOCIALIZED_LOSS",
        "CORPORATE_ACTION",
        "NOT_QUALIFIED_MAKER",
        "PRIVATE_QUOTE_REQUIRES_RFQ",
        "STABLE_PERP_REQUIRES_PRICE_BOUND",
        "UNSUPPORTED_TRIGGER_BY",
        "RFQ_NOT_FOUND",
        "RFQ_TERMINATED",
        "STABLE_PERP_REQUIRES_MULTI_ASSET_MODE",
        "BORROW_LIMIT_EXCEEDED_AFTER_TRADE",
        "UNDEPLOYED_LOAN_AUTO_EXCHANGE",
        "USDC_COLLATERAL_DISABLED",
        "SFP_POST_ONLY_NOT_ALLOWED",
        "VAULT_NON_QUOTE_INVESTMENT_CURRENCY",
        "RFQ_ID_REQUIRES_STABLE_PERP",
        "RFQ_PRIVATE_POOL_NOT_SUPPORTED",
        "RFQ_REQUIRES_IOC",
        "RFQ_MISMATCH",
        "RFQ_ALREADY_BOUND",
        "RFQ_MAKER_MUST_BE_ECN",
        "FOK_NOT_SUPPORTED",
        "MARKET_ORDER_NOT_SUPPORTED",
        "STABLE_PERP_ORDER_NOT_SUPPORTED",
    ];
    all.extend(others.map(|name| ended(name, C::Venue, Other)));
    all
}

/// On a create's answer and on an order read alike.
#[test]
fn every_documented_reason_says_how_an_order_ended() {
    let listed: BTreeSet<_> = reasons().iter().map(|(name, _)| *name).collect();
    let table: BTreeSet<_> = REASONS.iter().map(|r| r.name).collect();
    assert_eq!(listed, table);
    assert_eq!(table.len(), REASONS.len(), "no reason twice");
    let unknown = REASONS.iter().filter(|r| r.means == Ended::Unknown);
    assert_eq!(unknown.count(), 1);

    let state = |fixture, status: &str, reason: &str, traded: &str| {
        changed(fixture, |v| {
            let state = &mut v["result"]["state"];
            state["status"] = status.into();
            state["reject_reason"] = reason.into();
            state["traded_size"] = json!([traded]);
        })
    };
    // One the page does not list ended the order all the same.
    let other = (
        VenueOrderState::Canceled(CancelReason::Venue),
        RejectKind::Other,
    );
    let long = "A".repeat(65);
    let unlisted = ["A_REASON_GRVT_ADDS", "", "expired", "0xA1", &long];
    let unlisted = unlisted.map(|name| (name, Some(other.clone())));
    for (name, means) in reasons().into_iter().chain(unlisted) {
        let canceled = |fixture| state(fixture, "CANCELLED", name, "0.1");
        let rejected = |fixture| state(fixture, "REJECTED", name, "0.0");
        let Some((end, kind)) = means else {
            for answer in [canceled("create_open"), rejected("create_open")] {
                assert_eq!(only(&place(), &answer), SubmitOutcome::Unknown, "{name}");
            }
            for answer in [canceled("order_open"), rejected("order_open")] {
                assert_eq!(only(&query(both()), &answer), SubmitOutcome::Unknown);
            }
            continue;
        };
        assert_eq!(
            ask(&place(), &canceled("create_open")).events,
            [placed(FINAL), ended(end.clone(), "0.1")],
            "{name}"
        );
        let refused = SubmitOutcome::Rejected(Reject {
            kind,
            // One not written as GRVT writes its own could be anything, so it is not given.
            venue_code: (!["", "expired", "0xA1", &long].contains(&name)).then(|| name.into()),
            raw: "".into(),
        });
        assert_eq!(
            ask(&place(), &rejected("create_open")).events,
            [placed(refused)]
        );
        let read = ask(&query(both()), &canceled("order_open"));
        assert_eq!(found(&read).state, end);
        let read = ask(&query(both()), &rejected("order_open"));
        let end = VenueOrderState::Rejected(TerminalReject::new(kind).unwrap());
        assert_eq!(found(&read).state, end);
    }
}

/// `name` with the member at `path` of its `result` set to `value`.
fn with(name: &str, path: &str, value: &Value) -> Value {
    changed(name, |v| {
        *v["result"]
            .pointer_mut(path)
            .unwrap_or_else(|| panic!("{path}")) = value.clone();
    })
}

/// Never a success, and never an order said to be gone.
#[test]
fn a_create_that_is_not_plainly_ours_and_documented_is_unknown() {
    for (path, value) in [
        // Another order's client id, one not in our form, and none.
        ("/metadata/client_order_id", json!("9224360184359421055")),
        ("/metadata/client_order_id", json!("7")),
        // A number a reader of 53 bits may have changed: never taken for ours.
        (
            "/metadata/client_order_id",
            json!(9_224_360_184_359_419_904_u64),
        ),
        ("/metadata/client_order_id", json!(7)),
        ("/metadata/client_order_id", Value::Null),
        ("/metadata", Value::Null),
        ("/order_id", json!("a1")),
        ("/order_id", json!("0xg1")),
        ("/order_id", json!(7)),
        ("/order_id", json!(format!("0x{}", "1".repeat(33)))),
        ("/state", Value::Null),
        ("/state/status", Value::Null),
        ("/state/status", json!("open")),
        ("/state/status", json!("UNSPECIFIED")),
        ("/state/status", json!("A_STATUS_GRVT_ADDS")),
        ("/state/status", json!(2)),
    ] {
        for name in [
            "create_open",
            "create_rejected",
            "create_pending",
            "create_cancelled",
        ] {
            let answer = with(name, path, &value);
            assert_eq!(
                only(&place(), &answer),
                SubmitOutcome::Unknown,
                "{name} {path} {value}"
            );
        }
    }
    // One rejected after it traded, or that does not say it did not, may have done something.
    for traded in [json!(["0.1"]), json!([]), json!(["none"]), Value::Null] {
        let answer = with("create_rejected", "/state/traded_size", &traded);
        assert_eq!(only(&place(), &answer), SubmitOutcome::Unknown, "{traded}");
    }
    // With no reason given it is refused for none.
    for reason in [Value::Null, json!(7)] {
        let answer = with("create_rejected", "/state/reject_reason", &reason);
        let refused = SubmitOutcome::Rejected(Reject {
            kind: RejectKind::Other,
            venue_code: None,
            raw: "".into(),
        });
        assert_eq!(ask(&place(), &answer).events, [placed(refused)]);
    }
}

// Cancels and the timer.

/// GRVT writes `"true"`. That a cancel is received is no end of the order (decision 0194 item 5);
/// that a timer is received is its acceptance (decision 0196 item 7).
#[test]
fn an_acknowledgement_is_provisional_for_a_cancel_and_final_for_the_timer() {
    let timer = dead_man(30_000);
    for (cmd, name, as_) in [
        (cancel(both()), "cancel", PROVISIONAL),
        (cancel(ours()), "cancel", PROVISIONAL),
        (timer, "dead_man", FINAL),
    ] {
        let plain = |ack: Value| changed(name, |v| v["result"]["ack"] = ack);
        let nested = |ack: Value| changed(name, |v| v["result"] = json!({"result": {"ack": ack}}));
        for yes in [json!("true"), json!(true)] {
            for answer in [plain(yes.clone()), nested(yes)] {
                assert_eq!(
                    ask(&cmd, &answer).events,
                    [outcome(item(&cmd), as_.clone())]
                );
            }
        }
        for no in [
            json!("false"),
            json!(false),
            json!("TRUE"),
            json!("yes"),
            json!(1),
            json!(""),
            Value::Null,
        ] {
            for answer in [plain(no.clone()), nested(no)] {
                assert_eq!(only(&cmd, &answer), SubmitOutcome::Unknown, "{answer}");
            }
        }
        let empty = changed(name, |v| v["result"] = json!({}));
        assert_eq!(only(&cmd, &empty), SubmitOutcome::Unknown);
        // A denial is not overruled by what lies beneath it.
        let twice = changed(name, |v| {
            v["result"] = json!({"ack": "false", "result": {"ack": "true"}});
        });
        assert_eq!(only(&cmd, &twice), SubmitOutcome::Unknown);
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

#[test]
fn a_query_shows_the_order_and_when_it_was_updated() {
    let resting = VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: vid(OID),
        inst: BTC,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(btc_px("62000.4")),
        qty: lots("0.25"),
        cum_filled: lots("0.1"),
        post_only: Some(true),
        reduce_only: Some(false),
    };
    let read = ask(&query(both()), &reply("order_open"));
    assert_eq!(found(&read), &resting);
    assert_eq!(read.metas, [updated(1_790_000_001_200_000_001)]);

    let read = ask(&query(both()), &reply("order_cancelled"));
    let gone = VenueOrderSnapshot {
        state: VenueOrderState::Canceled(CancelReason::Requested),
        ..resting.clone()
    };
    assert_eq!(found(&read), &gone);

    // Cancelled once it had filled whole.
    let whole = with("order_cancelled", "/state/traded_size", &json!(["0.25"]));
    let whole = ask(&query(both()), &whole);
    let read = found(&whole);
    assert_eq!((&read.state, read.cum_filled), (&gone.state, lots("0.25")));

    // Another order, on another market, by our id alone.
    let VenueCommand::Query(ask_btc) = query(ours()) else {
        unreachable!()
    };
    let eth = VenueCommand::Query(QueryOrder {
        target: OrderRef::Client(cid(1)),
        inst: ETH,
        ..ask_btc
    });
    // Ended with no id of GRVT's, it ends by ours, on its own market and side, when GRVT says.
    let mut gone = of_sale(&reply("order_cancelled"));
    gone["result"]["order_id"] = "0x00".into();
    gone["result"]["state"]["traded_size"] = json!(["0.07"]);
    let read = ask(&eth, &gone);
    let end = OrderUpdate {
        cid: Some(CidMatch::Ours(cid(1))),
        vid: None,
        inst: ETH,
        side: Side::Sell,
        state: CANCELED,
        cum_filled: Lots::new(7).unwrap(),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    };
    assert_eq!(
        read.events,
        [
            ExecEvent::Order(end),
            outcome(item(&eth), SubmitOutcome::Unknown)
        ]
    );
    let at = gone["result"]["state"]["update_time"].as_str().unwrap();
    assert_eq!(read.metas, [updated(at.parse().unwrap()), VenueMeta::NONE]);

    let read = ask(&eth, &of_sale(&reply("order_open")));
    let [ExecEvent::QueryResult(answer)] = &read.events[..] else {
        panic!("{:?}", read.events);
    };
    let sold = VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid(1))),
        vid: vid(OTHER),
        inst: ETH,
        side: Side::Sell,
        px: Some(Ticks(56_001)),
        qty: Lots::new(30).unwrap(),
        cum_filled: Lots::new(10).unwrap(),
        ..resting.clone()
    };
    assert_eq!(answer.target(), &OrderRef::Client(cid(1)));
    assert_eq!(answer.found(), Some(&sold));
    // Asked of the wrong market, it is unread.
    let mixed = of_sale(&reply("order_open"));
    assert_eq!(only(&query(ours()), &mixed), SubmitOutcome::Unknown);

    // A reduce-only sell that filled, in the nested form.
    let answer = changed("order_open", |v| {
        let order = &mut v["result"];
        order["state"]["status"] = "FILLED".into();
        order["state"]["traded_size"] = json!(["0.250"]);
        order["legs"][0]["is_buying_asset"] = false.into();
        order["post_only"] = false.into();
        order["reduce_only"] = true.into();
        let inner = order.take();
        *order = json!({"result": inner});
    });
    let filled = VenueOrderSnapshot {
        side: Side::Sell,
        state: VenueOrderState::Filled,
        cum_filled: lots("0.25"),
        post_only: Some(false),
        reduce_only: Some(true),
        ..resting
    };
    assert_eq!(found(&ask(&query(both()), &answer)), &filled);
}

#[test]
fn a_row_that_is_another_orders_or_not_exact_is_unknown() {
    let cases = [
        // `PENDING` decides nothing yet.
        ("/state/status", json!("PENDING")),
        ("/state/status", json!("A_STATUS_GRVT_ADDS")),
        ("/state/status", Value::Null),
        // Two sizes that deny the status.
        ("/state/status", json!("FILLED")),
        ("/state/status", json!("REJECTED")),
        ("/state/traded_size", json!(["0.25"])),
        ("/state/traded_size", json!(["0.252"])),
        ("/state/traded_size", json!(["0.1", "0.0"])),
        ("/state/traded_size", json!(["0.0001"])),
        ("/state/traded_size", Value::Null),
        ("/state/update_time", Value::Null),
        ("/state/update_time", json!("0")),
        ("/order_id", json!(OTHER)),
        ("/order_id", json!("0x00")),
        ("/order_id", json!("a1")),
        ("/order_id", Value::Null),
        ("/metadata/client_order_id", json!("9224360184359421055")),
        ("/metadata/client_order_id", Value::Null),
        ("/legs", json!([])),
        ("/legs/0", Value::Null),
        ("/legs/0/instrument", json!("ETH_USDT_Perp")),
        ("/legs/0/instrument", Value::Null),
        ("/legs/0/size", json!("0.2501")),
        ("/legs/0/size", json!(0.25)),
        ("/legs/0/limit_price", json!("62000.5")),
        ("/legs/0/limit_price", json!("0")),
        ("/legs/0/limit_price", Value::Null),
        ("/legs/0/is_buying_asset", json!("true")),
        ("/legs/0/is_buying_asset", Value::Null),
        ("/post_only", Value::Null),
        ("/reduce_only", json!(0)),
    ];
    for (path, value) in cases {
        let answer = with("order_open", path, &value);
        assert_eq!(
            only(&query(both()), &answer),
            SubmitOutcome::Unknown,
            "{path} {value}"
        );
    }
    // Ended with no id of GRVT's, it ends by ours, and the read says no more; another order's ends
    // nothing.
    let mut gone = reply("order_cancelled");
    gone["result"]["order_id"] = "0x00".into();
    let read = ask(&query(ours()), &gone);
    let filled = gone["result"]["state"]["traded_size"][0].as_str().unwrap();
    let end = numbered(None, CANCELED, filled);
    assert_eq!(
        read.events,
        [end, outcome(item(&query(ours())), SubmitOutcome::Unknown)]
    );
    assert_eq!(only(&query(both()), &gone), SubmitOutcome::Unknown);
    gone["result"]["metadata"]["client_order_id"] = "9224360184359421055".into();
    assert_eq!(only(&query(ours()), &gone), SubmitOutcome::Unknown);
    let two = changed("order_open", |v| {
        let leg = v["result"]["legs"][0].clone();
        v["result"]["legs"] = json!([leg, leg]);
    });
    assert_eq!(only(&query(both()), &two), SubmitOutcome::Unknown);
    // One cancelled for more than it was for.
    let over = with("order_cancelled", "/state/traded_size", &json!(["0.252"]));
    assert_eq!(only(&query(both()), &over), SubmitOutcome::Unknown);
    // One rejected for a known reason, yet traded in part.
    let traded = changed("order_open", |v| {
        v["result"]["state"]["status"] = "REJECTED".into();
        v["result"]["state"]["reject_reason"] = "FAIL_POST_ONLY".into();
    });
    assert_eq!(only(&query(both()), &traded), SubmitOutcome::Unknown);
    // A market the table no longer holds cannot be read.
    let mut desk = Desk::new();
    desk.send(RPC, &query(both()));
    desk.specs = fbc_core::SpecTable::new();
    let read = desk.take(&to(RPC, &reply("order_open")));
    assert_eq!(
        read.events,
        [outcome(item(&query(both())), SubmitOutcome::Unknown)]
    );
}

// Answers of any kind.

#[test]
fn an_undocumented_or_unreadable_answer_is_unknown_for_every_command() {
    let envelope = |members: Value| {
        let mut answer = json!({"jsonrpc": "2.0"});
        for (key, value) in members.as_object().unwrap() {
            answer[key] = value.clone();
        }
        answer
    };
    let answers = vec![
        envelope(json!({})),
        envelope(json!({"result": null})),
        envelope(json!({"result": null, "error": null})),
        envelope(json!({"result": []})),
        envelope(json!({"result": "true"})),
        envelope(json!({"result": true})),
        envelope(json!({"result": {}})),
        envelope(json!({"result": {"result": {}}})),
        envelope(json!({"error": "refused"})),
        envelope(json!({"error": []})),
        envelope(json!({"error": {}})),
        // One request's answer is no other's.
        envelope(json!({"result": {"stream": "v1.state", "subs": []}})),
        failure(4_242, "Order created"),
        failure(200, ""),
        failure(json!("2064"), ""),
        failure(json!(2064.5), ""),
        failure(json!(-2064), ""),
        failure(Value::Null, ""),
        // A documented refusal beside a result that is no order.
        envelope(json!({"result": [], "error": {"code": 2010, "message": ""}})),
        envelope(json!({"result": [], "error": {"code": 1003, "message": ""}})),
    ];
    // Said to be both done and refused.
    let done = ["create_open", "cancel", "dead_man", "order_open"];
    for (cmd, name) in each_command().iter().zip(done) {
        for error in [
            json!({"code": 2064, "message": ""}),
            json!({"code": 1003, "message": ""}),
            json!("refused"),
        ] {
            let both = changed(name, |v| v["error"] = error.clone());
            assert_eq!(only(cmd, &both), SubmitOutcome::Unknown, "{both}");
        }
        // The default, `null`, is no error.
        let quiet = changed(name, |v| v["error"] = Value::Null);
        assert_eq!(ask(cmd, &quiet).events, ask(cmd, &reply(name)).events);
        // Another request's answer: an acknowledgement is no order, and an order no
        // acknowledgement. The two that acknowledge, and the two that give an order, are alike.
        let acks = |name: &str| matches!(name, "cancel" | "dead_man");
        for other in done.iter().filter(|other| acks(other) != acks(name)) {
            assert_eq!(only(cmd, &reply(other)), SubmitOutcome::Unknown);
        }
    }
    for cmd in &each_command() {
        for answer in &answers {
            assert_eq!(only(cmd, answer), SubmitOutcome::Unknown, "{answer}");
        }
    }
}

/// A member GRVT adds changes nothing, wherever it is (decision 0186).
#[test]
fn a_member_grvt_adds_is_passed_over() {
    fn add(v: &mut Value) {
        match v {
            Value::Object(m) => {
                m.values_mut().for_each(add);
                m.insert("added_later".into(), json!({"order_id": "x"}));
            }
            Value::Array(items) => items.iter_mut().for_each(add),
            _ => {}
        }
    }
    let answers = [
        (place(), "create_open"),
        (place(), "create_nested"),
        (place(), "create_cancelled"),
        (place(), "create_rejected"),
        (place(), "refused"),
        (cancel(both()), "cancel"),
        (dead_man(30_000), "dead_man"),
        (query(both()), "order_open"),
    ];
    for (cmd, name) in answers {
        let more = changed(name, add);
        assert_eq!(ask(&cmd, &more).events, ask(&cmd, &reply(name)).events);
    }
}

/// Every frame that is no answer to a request held is left to the codec, with nothing pushed.
#[test]
fn a_frame_that_answers_no_request_held_is_left_alone() {
    let mut desk = Desk::new();
    desk.send(RPC, &place());
    let answer = reply("create_open");
    let id = |id: Value| changed("create_open", |v| v["id"] = id).to_string();
    let mut without = answer.clone();
    without.as_object_mut().unwrap().remove("id");
    for frame in [
        to(RPC + 1, &answer),
        to(0, &answer),
        id(json!("41")),
        id(json!(41.5)),
        id(json!(-41)),
        id(Value::Null),
        without.to_string(),
        r#"{"stream":"v1.state","selector":"x","sequence_number":"1","feed":{}}"#.into(),
        "[]".into(),
        "".into(),
        "not json".into(),
        to(RPC, &answer)[..60].to_owned(),
        // A rate refusal of a request that is the codec's own.
        to(RPC + 1, &failure(1006, "")),
    ] {
        let read = desk.take(&frame);
        assert!(!read.held, "{frame}");
        assert_eq!((read.events, read.effects), (vec![], vec![]), "{frame}");
    }
    assert!(desk.take(&to(RPC, &answer)).held, "it is still held");
    assert!(!desk.take(&to(RPC, &answer)).held, "and once only");
}

#[test]
fn a_late_answer_after_a_timeout_is_never_a_success() {
    let done = ["create_open", "cancel", "dead_man", "order_open"];
    for (cmd, name) in each_command().iter().zip(done) {
        let mut desk = Desk::new();
        desk.send(RPC, cmd);
        let whole = ExecEvent::Outcome {
            rpc: RpcId(RPC),
            item: None,
            outcome: SubmitOutcome::Unknown,
        };
        assert_eq!(desk.expire(RPC), [whole]);
        let late = desk.take(&to(RPC, &reply(name)));
        assert!(!late.held && late.events.is_empty());

        desk.send(RPC, cmd);
        desk.orders.on_new_connection();
        assert!(!desk.take(&to(RPC, &reply(name))).held);
    }
}

/// The session may refuse a command after its encode and say nothing, so one that no answer can
/// still come to goes: older than twice the timeout, and no sooner.
#[test]
fn a_request_no_answer_can_come_to_is_forgotten() {
    for (secs, held) in [(10, true), (11, false)] {
        let mut desk = Desk::new();
        desk.send(RPC, &place());
        desk.send(RPC + 1, &cancel(both()));
        desk.try_at(RPC + 2, &query(both()), &ctx(secs)).unwrap();
        assert_eq!(desk.take(&to(RPC, &reply("create_open"))).held, held);
        assert_eq!(desk.take(&to(RPC + 1, &reply("cancel"))).held, held);
        assert!(desk.take(&to(RPC + 2, &reply("order_open"))).held);
    }
    // By another timeout, on a clock that did not start at zero.
    let mut cfg = orders::config();
    cfg.insert(exec::KEY_RPC_TIMEOUT, "700ms");
    let from = 1_000 * SEC;
    for (ns, held) in [(1_400_000_000, true), (1_400_000_001, false)] {
        let at = |mono: u64| EncodeCtx {
            mono: MonoNs(mono),
            ..ctx(0)
        };
        let mut desk = Desk::of(&cfg);
        desk.try_at(RPC, &place(), &at(from)).unwrap();
        desk.try_at(RPC + 1, &cancel(both()), &at(from + ns))
            .unwrap();
        assert_eq!(desk.take(&to(RPC, &reply("create_open"))).held, held);
        assert!(desk.take(&to(RPC + 1, &reply("cancel"))).held);
    }
}

/// Three are awaited at once: each answer, and each timeout, is of the request it names.
#[test]
fn each_answer_and_timeout_is_of_its_own_request() {
    let sell = VenueCommand::Place(sale());
    let mut desk = Desk::new();
    desk.send(11, &place());
    desk.send(12, &sell);
    desk.send(13, &cancel(both()));
    let named = |read: Read| match &read.events[..] {
        [
            ExecEvent::Outcome {
                rpc,
                item: Some(item),
                outcome,
            },
        ] => (rpc.0, item.cid, item.vid.clone(), outcome.clone()),
        other => panic!("{other:?}"),
    };
    let last = named(desk.take(&to(13, &reply("cancel"))));
    assert_eq!(last, (13, Some(cid(0)), Some(vid(OID)), PROVISIONAL));
    let middle = ExecEvent::Outcome {
        rpc: RpcId(12),
        item: None,
        outcome: SubmitOutcome::Unknown,
    };
    assert_eq!(desk.expire(12), [middle]);
    let first = named(desk.take(&to(11, &reply("create_open"))));
    assert_eq!(first, (11, Some(cid(0)), Some(vid(OID)), FINAL));
    // The second alone is unsettled, and its late refusal is its own.
    let due = desk.orders.expired(WallNs(i64::MAX));
    assert_eq!(due.iter().map(|of| of.cid).collect::<Vec<_>>(), [cid(1)]);
    let late = desk.take(&to(12, &failure(2010, "no")));
    assert!(late.held);
    assert_eq!(late.events, [refused_late(&sale(), RejectKind::Other)]);
}

/// The end of `order` by a refusal that came after its timeout.
fn refused_late(order: &NewOrder, kind: RejectKind) -> ExecEvent {
    let ExecEvent::Order(end) = never_received(order) else {
        unreachable!()
    };
    ExecEvent::Order(OrderUpdate {
        state: VenueOrderState::Rejected(TerminalReject::new(kind).unwrap()),
        ..end
    })
}

/// A place timed out, with another one before it that did too: each documented refusal that comes
/// after all ends the order it names, holding the budget when it is for the rate, and nothing else
/// that comes does anything.
#[test]
fn a_late_refusal_of_a_place_ends_its_order_and_nothing_else_does() {
    let timed_out = || {
        let mut desk = Desk::new();
        desk.send(1, &place());
        desk.send(RPC, &VenueCommand::Place(sale()));
        desk.expire(1);
        desk.expire(RPC);
        desk
    };
    let left = |desk: &Desk| -> Vec<_> {
        let due = desk.orders.expired(WallNs(i64::MAX)).into_iter();
        due.map(|of| (of.cid, of.named)).collect()
    };
    let (first, second) = ((cid(0), false), (cid(1), false));
    for (code, _, of, kind) in documented() {
        if !of.contains('P') {
            continue;
        }
        let mut desk = timed_out();
        let read = desk.take(&to(RPC, &failure(code, "late")));
        let ends: Vec<_> = kind
            .iter()
            .map(|kind| refused_late(&sale(), *kind))
            .collect();
        assert_eq!((read.held, read.events), (kind.is_some(), ends), "{code}");
        assert_eq!(read.metas.len(), usize::from(kind.is_some()));
        assert_eq!(read.effects.len(), usize::from(code == 1006), "{code}");
        if let [Effect::RateLimited { charge, .. }] = read.effects[..] {
            assert_eq!(
                charge,
                Some(RateCharge::one(fbc_core::OpKind::Place, Some(ETH)))
            );
        }
        let still = if kind.is_some() {
            vec![first]
        } else {
            vec![first, second]
        };
        assert_eq!(left(&desk), still, "{code}");
        // Once.
        if kind.is_some() {
            assert!(!desk.take(&to(RPC, &failure(code, "late"))).held);
        }
    }
    for region in regions() {
        let mut desk = timed_out();
        let read = desk.take(&to(RPC, &region));
        let end = refused_late(&sale(), RejectKind::Unsupported);
        assert_eq!((read.held, read.events), (true, vec![halted(), end]));
        assert_eq!(left(&desk), [first]);
    }
    let row = |status: &str, reason: &str, traded: &str| {
        let mut answer = of_sale(&reply("create_open"));
        let state = &mut answer["result"]["state"];
        state["status"] = status.into();
        state["reject_reason"] = reason.into();
        state["traded_size"] = json!([traded]);
        answer
    };
    let mut desk = timed_out();
    let read = desk.take(&to(RPC, &row("REJECTED", "BELOW_MARGIN", "0.0")));
    let end = refused_late(&sale(), RejectKind::Margin);
    assert_eq!((read.held, read.events), (true, vec![end]));
    assert_eq!(left(&desk), [first]);

    // What GRVT did, told late, is taken for nothing it did, but it has named the order.
    let torn = |mut answer: Value| {
        answer["error"] = json!({"code": 2010, "message": ""});
        answer
    };
    let mut odd = failure(2010, "");
    odd["result"] = json!([]);
    let mut unsaid = row("REJECTED", "BELOW_MARGIN", "0.0");
    unsaid["error"] = json!("x");
    let mut unread = failure(2010, "");
    unread["error"] = "2010".into();
    let mut of_another = reply("create_rejected");
    of_another["result"]["order_id"] = OTHER.into();
    let named = (cid(1), true);
    for (answer, left_) in [
        (row("OPEN", "UNSPECIFIED", "0.0"), vec![first]),
        (row("CANCELLED", "CLIENT_CANCEL", "0.0"), vec![first, named]),
        (row("FILLED", "UNSPECIFIED", "0.3"), vec![first, named]),
        (row("REJECTED", "BELOW_MARGIN", "0.1"), vec![first, named]),
        (
            row("REJECTED", "OVERLAPPING_CLIENT_ORDER_ID", "0.0"),
            vec![first, second],
        ),
        (
            torn(row("REJECTED", "BELOW_MARGIN", "0.0")),
            vec![first, second],
        ),
        (
            torn(row("CANCELLED", "BELOW_MARGIN", "0.0")),
            vec![first, named],
        ),
        // A refusal, beside an error that says nothing.
        (unsaid, vec![first, second]),
        // A result, and no order to be read in it.
        (odd, vec![first, named]),
        (unread, vec![first, second]),
        (failure(4_242, ""), vec![first, second]),
        (of_another, vec![first, second]),
    ] {
        let mut desk = timed_out();
        let read = desk.take(&to(RPC, &answer));
        assert_eq!((read.held, read.events), (false, vec![]), "{answer}");
        assert_eq!(left(&desk), left_, "{answer}");
    }

    // One GRVT has named meanwhile, whose connection closed, or that was never awaited is left.
    let mut desk = timed_out();
    desk.orders.named(cid(1));
    assert!(!desk.take(&to(RPC, &failure(2010, ""))).held);
    assert_eq!(left(&desk), [first, named]);
    // Though a refusal for its rate holds the budget it spent.
    let read = desk.take(&to(RPC, &failure(1006, "")));
    assert_eq!((read.held, read.events), (false, vec![]));
    let held = Effect::RateLimited {
        stream: ORDER_STREAM,
        charge: Some(RateCharge::one(fbc_core::OpKind::Place, Some(ETH))),
        retry_after: None,
    };
    assert_eq!(read.effects, [held]);
    let mut desk = timed_out();
    desk.orders.on_new_connection();
    assert!(!desk.take(&to(RPC, &failure(2010, ""))).held);
    assert!(!desk.take(&to(1, &failure(2010, ""))).held);
    assert_eq!(left(&desk), [first, second]);
    let mut desk = Desk::new();
    desk.send(1, &place());
    desk.send(RPC, &cancel(ours()));
    desk.expire(RPC);
    let read = desk.take(&to(RPC, &failure(2300, "")));
    assert_eq!((read.held, read.events), (false, vec![]));
    assert_eq!(left(&desk), [first]);
}

/// A cancel or a query by GRVT's id alone keeps that id in its outcome, and a query answered so tells
/// the place held of the order it shows.
#[test]
fn a_request_by_grvts_id_alone_is_answered_under_it() {
    let alone = || OrderRef::Venue(vid(OID));
    let named = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid(OID)),
    };
    for (cmd, answer, as_) in [
        (cancel(alone()), reply("cancel"), PROVISIONAL),
        (cancel(alone()), failure(1002, ""), SubmitOutcome::Unknown),
        (query(alone()), failure(1002, ""), SubmitOutcome::Unknown),
        (
            query(alone()),
            failure(3021, "no"),
            expected(3021, Some(RejectKind::Other), "no"),
        ),
    ] {
        assert_eq!(ask(&cmd, &answer).events, [outcome(named.clone(), as_)]);
    }
    for (answer, state) in [
        ("order_open", VenueOrderState::Open),
        ("order_cancelled", CANCELED),
    ] {
        let mut desk = Desk::new();
        desk.send(1, &place());
        desk.send(2, &VenueCommand::Place(sale()));
        desk.expire(1);
        let read = desk.ask(RPC, &query(alone()), &reply(answer));
        let [ExecEvent::QueryResult(shown)] = &read.events[..] else {
            panic!("{:?}", read.events);
        };
        assert_eq!(shown.target(), &alone());
        assert_eq!(shown.found().unwrap().state, state);
        let due = desk.orders.expired(WallNs(i64::MAX));
        assert_eq!(due.iter().map(|of| of.cid).collect::<Vec<_>>(), [cid(1)]);
    }
}

// Rate refusals.

const CONN: ConnKey = ConnKey { conn: 0, epoch: 1 };

/// The limiter the session would run, and a codec.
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

    /// As the runtime applies them.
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
            assert_eq!((*stream, *retry_after), (ORDER_STREAM, None));
            let now = tokio::time::Instant::now();
            self.limiter
                .provider_rejected(now, CONN, *charge, *retry_after);
        }
    }

    /// Whether each of [`each_command`] would be sent now.
    fn admits(&mut self) -> [bool; 4] {
        let now = tokio::time::Instant::now();
        each_command().map(|cmd| {
            let request = Request::of(&self.desk.try_send(99, &cmd).unwrap()).unwrap();
            self.limiter.charge(now, CONN, &[request]).is_ok()
        })
    }
}

/// A refused create never holds back a cancel, and lasts the limit's own window.
#[tokio::test(start_paused = true)]
async fn a_rate_refusal_holds_the_budget_of_the_request_it_refused() {
    let [post, cancel, timer, query] = each_command();
    for (cmd, admitted, window) in [
        (post, [false, true, true, true], 10),
        (cancel, [true, false, false, true], 10),
        (timer, [true, false, false, true], 10),
        (query, [true, true, true, false], 10),
    ] {
        let mut held = Held::new();
        assert_eq!(held.admits(), [true; 4]);
        let read = held.desk.ask(RPC, &cmd, &failure(1006, "slow down"));
        let limited = expected(1006, Some(LIMITED), "slow down");
        assert_eq!(read.events, [outcome(item(&cmd), limited)]);
        held.apply(&read.effects);
        assert_eq!(held.admits(), admitted, "{cmd:?}");
        tokio::time::advance(Duration::from_secs(window) - Duration::from_millis(1)).await;
        assert_eq!(held.admits(), admitted, "{cmd:?}");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(held.admits(), [true; 4], "{cmd:?}");
    }
}

/// The code alone says so: a status that denies it makes the outcome unknown, and the budget is
/// held all the same. 2090 has the status of a rate refusal and counts open orders.
#[test]
fn only_the_rate_code_holds_a_budget() {
    let mut odd = failure(1006, "");
    odd["error"]["status"] = 500.into();
    let read = ask(&place(), &odd);
    assert_eq!(
        read.events,
        [outcome(item(&place()), SubmitOutcome::Unknown)]
    );
    let charge = RateCharge::one(fbc_core::OpKind::Place, Some(BTC));
    assert_eq!(
        read.effects,
        [Effect::RateLimited {
            stream: ORDER_STREAM,
            charge: Some(charge),
            retry_after: None,
        }]
    );
    let mut open = failure(2090, "");
    open["error"]["status"] = 429.into();
    assert!(matches!(only(&place(), &open), SubmitOutcome::Rejected(_)));
}

// The region.

fn halted() -> ExecEvent {
    ExecEvent::Mode {
        scope: ModeScope::Account,
        mode: VenueMode::Halted,
    }
}

/// As a code, as a status, or as both.
fn regions() -> [Value; 3] {
    let stated = |code: u16| {
        let mut answer = failure(code, "Not served here");
        answer["error"]["status"] = 451.into();
        answer
    };
    [failure(451, "Not served here"), stated(1001), stated(451)]
}

#[test]
fn a_region_refusal_of_any_command_stops_every_later_place_and_nothing_else() {
    for cmd in &each_command() {
        for answer in regions() {
            let mut desk = Desk::new();
            assert!(!desk.orders.region_refused());
            let read = desk.ask(RPC, cmd, &answer);
            let code = answer["error"]["code"].as_u64().unwrap() as u16;
            let refused = expected(code, Some(RejectKind::Unsupported), "Not served here");
            assert_eq!(read.events, [halted(), outcome(item(cmd), refused)]);
            assert!(desk.orders.region_refused());

            // Neither an answer that succeeds nor a new connection lifts it.
            let taken = desk.ask(RPC, &cancel(both()), &reply("cancel"));
            assert_eq!(taken.events, [outcome(item(&cancel(both())), PROVISIONAL)]);
            desk.orders.on_new_connection();
            let reducing = NewOrder {
                reducing: true,
                reduce_only: true,
                ..ioc()
            };
            for new in [order(), ioc(), reducing] {
                assert_eq!(
                    desk.try_send(RPC, &VenueCommand::Place(new)),
                    Err(NotSentReason::Unsupported)
                );
            }
            let [_, others @ ..] = each_command();
            for other in others {
                assert!(desk.try_send(RPC, &other).is_ok(), "{other:?}");
            }
            // Said once.
            let again = desk.ask(RPC, &cancel(both()), &answer);
            assert_eq!(again.events.len(), 1);
        }
    }
}

/// The account is refused, whichever request says so: one not held here, one with no number at all,
/// or one whose answer says two things at once.
#[test]
fn a_region_refusal_no_request_here_is_held_for_still_stops_every_place() {
    for answer in regions() {
        let mut desk = Desk::new();
        let read = desk.take(&to(7, &answer));
        assert_eq!((read.held, read.events), (false, vec![halted()]));
        assert!(desk.orders.region_refused());

        for unnumbered in [Some(Value::Null), None] {
            let mut answer = answer.clone();
            match unnumbered {
                Some(id) => answer["id"] = id,
                None => drop(answer.as_object_mut().unwrap().remove("id")),
            }
            let mut desk = Desk::new();
            desk.send(RPC, &cancel(both()));
            let read = desk.take(&answer.to_string());
            assert_eq!((read.held, read.events), (false, vec![halted()]));
            assert_eq!(desk.try_send(9, &place()), Err(NotSentReason::Unsupported));
            assert!(desk.take(&to(RPC, &reply("cancel"))).held);
        }
    }
    let mut desk = Desk::new();
    let torn = changed("create_open", |v| v["error"] = json!({"code": 451}));
    let read = desk.ask(RPC, &place(), &torn);
    let unknown = outcome(item(&place()), SubmitOutcome::Unknown);
    assert_eq!(read.events, [halted(), unknown]);
    assert!(desk.orders.region_refused());
}

/// A refusal of the account, a rate refusal and a closed market are not the region's.
#[test]
fn nothing_else_is_the_region() {
    for (code, _, of, _) in documented() {
        for cmd in each_command().iter().filter(|c| of.contains(letter(c))) {
            let mut desk = Desk::new();
            desk.ask(RPC, cmd, &failure(code, "451 region not served"));
            assert!(!desk.orders.region_refused(), "{code}");
        }
    }
    let mut desk = Desk::new();
    let elsewhere = changed("create_open", |v| {
        v["code"] = 451.into();
        v["status"] = 451.into();
        v["result"]["code"] = 451.into();
    });
    desk.ask(RPC, &place(), &elsewhere);
    let text = changed("refused", |v| v["error"]["code"] = "451".into());
    desk.ask(RPC, &place(), &text);
    assert!(!desk.orders.region_refused());
}

// The Unknown ladder, through an fbc-oms registry.

const SEC: u64 = 1_000_000_000;

/// What GRVT's page says a cancel by our id does: it cancels the order if it rests, and otherwise
/// stands for 5 s against a create that arrives, during which a second one counts for nothing
/// ("only the first request will be considered").
#[derive(Default)]
struct Matching {
    stands_from: Option<u64>,
    resting: bool,
}

impl Matching {
    fn stands(&self, secs: u64) -> bool {
        self.stands_from.is_some_and(|from| secs < from + 5)
    }

    /// Whether it cancelled the order.
    fn cancel(&mut self, secs: u64) -> bool {
        let rested = std::mem::take(&mut self.resting);
        if !rested && !self.stands(secs) {
            self.stands_from = Some(secs);
        }
        rested
    }

    /// Whether the create that arrives now rests.
    fn create(&mut self, secs: u64) -> bool {
        self.resting = !self.stands(secs);
        self.resting
    }
}

const ACCT: AccountKey = AccountKey::new(1);

fn market_caps(resting: &str, inventory: &str) -> MarketCapsConfig {
    MarketCapsConfig {
        inventory: Some(lots(inventory)),
        resting: Some(lots(resting)),
    }
}

/// A directory of lease files, removed on drop.
struct Leases(PathBuf);

impl Leases {
    fn new() -> Leases {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-grvt-replies-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        Leases(dir)
    }
}

impl Drop for Leases {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A registry on GRVT's own capabilities under `caps`, seeded with `held` and Started on [`BTC`].
fn quoting(dir: &Leases, caps: MarketCapsConfig, held: SignedLots) -> Registry {
    let venue = exec::caps().order;
    let symbol = common::specs().get(BTC).unwrap().venue_symbol.clone();
    let caps = PreTradeCaps::new().with_market(BTC, caps).unwrap();
    let keys = LeaseKeys::new("grvt", "acct", &venue).with_market(BTC, symbol.clone());
    let mut reg = Registry::with_caps(caps).with_lease_keys(keys);
    let snapshot = ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders: vec![],
        positions: vec![(BTC, held)],
    };
    let sec = Duration::from_secs(1);
    let cfg = LadderConfig::new(sec, sec, sec, 1).unwrap();
    let key = OrderKey {
        venue: None,
        ingest: 1,
    };
    reg.resync(&cfg, &venue, &snapshot, key).unwrap();
    let lease = MarketLease::acquire(&dir.0, "grvt", "acct", &symbol).unwrap();
    reg.start(BTC, fbc_oms::Leases::market(lease)).unwrap();
    reg
}

/// One order of ours, its codec, the registry that holds it, and GRVT, on the consumer's clock.
struct Ladder {
    /// The market's lease files, removed with this.
    _dir: Leases,
    desk: Desk,
    reg: Registry,
    grvt: Matching,
    /// What GRVT answers each cancel: received, unless a test says otherwise.
    cancels: Value,
    /// The ladder asks again after this long, first after the order went Unknown.
    every: Duration,
    /// The consumer's settle time.
    settle: Duration,
    rpc: u64,
    ingest: u64,
}

impl Ladder {
    /// Our order sent at the first second and its answer never heard: `Unknown`, its create still
    /// on its way. The ladder cancels it by our id each `every` seconds.
    fn unanswered(every: u64) -> Ladder {
        Ladder::capped(every, &orders::config(), market_caps("10", "10"))
    }

    /// [`Self::unanswered`] under `cfg` and `caps`.
    fn capped(every: u64, cfg: &VenueConfig, caps: MarketCapsConfig) -> Ladder {
        Ladder::lost(order(), every, cfg, caps)
    }

    /// The same of `order`.
    fn lost(order: NewOrder, every: u64, cfg: &VenueConfig, caps: MarketCapsConfig) -> Ladder {
        Ladder::holding(SignedLots(0), order, every, cfg, caps)
    }

    /// The same on a market that holds `held`.
    fn holding(
        held: SignedLots,
        order: NewOrder,
        every: u64,
        cfg: &VenueConfig,
        caps: MarketCapsConfig,
    ) -> Ladder {
        let mut ladder = Ladder::sent_holding(held, order, every, cfg, caps);
        let events = ladder.desk.expire(1);
        let [ExecEvent::Outcome { outcome, .. }] = &events[..] else {
            panic!("{events:?}");
        };
        ladder.outcome(OrderOp::Place, &item(&place()), outcome, 6);
        assert_eq!(ladder.state(), OrdState::Unknown);
        ladder
    }

    /// Our order sent at the first second, on a market Started flat, and nothing heard yet.
    fn sent(order: NewOrder, every: u64, cfg: &VenueConfig, caps: MarketCapsConfig) -> Ladder {
        Ladder::sent_holding(SignedLots(0), order, every, cfg, caps)
    }

    fn sent_holding(
        held: SignedLots,
        order: NewOrder,
        every: u64,
        cfg: &VenueConfig,
        caps: MarketCapsConfig,
    ) -> Ladder {
        let dir = Leases::new();
        let mut ladder = Ladder {
            desk: Desk::of(cfg),
            reg: quoting(&dir, caps, held),
            _dir: dir,
            grvt: Matching::default(),
            cancels: reply("cancel"),
            every: Duration::from_secs(every),
            settle: Duration::from_secs(1),
            rpc: 100,
            ingest: 1,
        };
        let cmd = ladder.reg.place(order.clone()).unwrap();
        drop(ladder.reg.authorize(ACCT, cmd).unwrap().hand_over());
        ladder.desk.send(1, &VenueCommand::Place(order));
        let sent = MonoNs(SEC);
        ladder
            .reg
            .placement_sent(cid(0), sent, WallNs(START))
            .unwrap();
        ladder
    }

    fn config(&self) -> LadderConfig {
        LadderConfig::new(Duration::from_secs(5), self.settle, self.every, 2).unwrap()
    }

    fn state(&self) -> OrdState {
        self.reg.get(cid(0)).unwrap().state()
    }

    /// Whether it still counts for its whole size, as an order that may rest does.
    fn counts_whole(&self) -> bool {
        let record = self.reg.get(cid(0)).unwrap();
        !record.state().is_terminal() && record.resting() == order().qty
    }

    fn outcome(&mut self, op: OrderOp, item: &ItemRef, outcome: &SubmitOutcome, secs: u64) {
        let at = MonoNs(secs * SEC);
        self.reg.on_outcome(cid(0), op, item, outcome, at).unwrap();
    }

    fn key(&mut self, venue: Option<u64>) -> OrderKey {
        self.ingest += 1;
        OrderKey {
            venue,
            ingest: self.ingest,
        }
    }

    /// One pass at `secs`, everything it asks for sent and answered: the query with `queried`, each
    /// cancel with GRVT's acknowledgement and then, when it found the order, its event. How many of
    /// each went out.
    fn pass(&mut self, secs: u64, queried: Option<&Value>) -> (usize, usize) {
        let caps = exec::caps().order;
        let now = MonoNs(secs * SEC);
        let plan = self.reg.ladder(&self.config(), &caps, now);
        assert_eq!(plan.no_tombstone, []);
        let sent = (plan.queries.len(), plan.tombstones.len());
        for (of, ask) in plan.queries {
            let ControlCommand::Query(ask) = ask else {
                panic!("{ask:?}");
            };
            // GRVT gave no id, so the read names ours.
            assert_eq!(ask.target, ours());
            self.rpc += 1;
            let rpc = self.rpc;
            self.reg.query_sent(of, RpcId(rpc)).unwrap();
            let answer = queried.expect("a query");
            let read = self.desk.ask(rpc, &VenueCommand::Query(ask), answer);
            for (event, meta) in read.events.iter().zip(&read.metas) {
                let key = self.key(meta.exch_ts.map(|at| at.0 as u64));
                match event {
                    ExecEvent::QueryResult(answer) => {
                        self.reg.on_query_answer(&caps, answer, key);
                    }
                    ExecEvent::Outcome { outcome, .. } => {
                        self.reg.on_query_outcome(RpcId(rpc), outcome);
                    }
                    ExecEvent::Order(update) => drop(self.reg.apply_update(update, key)),
                    other => panic!("{other:?}"),
                }
            }
        }
        for (of, stone) in plan.tombstones {
            let cmd = stone.command().clone();
            let VenueCommand::Cancel(asked) = &cmd else {
                panic!("{cmd:?}");
            };
            assert_eq!((&asked.target, asked.inst), (&ours(), BTC));
            self.rpc += 1;
            let rpc = self.rpc;
            assert!(self.reg.tombstone_sent(of, RpcId(rpc), now).unwrap());
            let answer = self.cancels.clone();
            let read = self.desk.ask(rpc, &cmd, &answer);
            // A refusal by region says first that the account is halted.
            let Some(ExecEvent::Outcome { item, outcome, .. }) = read.events.last() else {
                panic!("{:?}", read.events);
            };
            assert_eq!(*outcome == PROVISIONAL, answer == reply("cancel"));
            let before = self.state();
            let item = item.clone().unwrap();
            self.outcome(OrderOp::Cancel(RpcId(rpc)), &item, outcome, secs);
            assert_eq!(self.state(), before, "a cancel's answer changes nothing");
            if self.grvt.cancel(secs) {
                assert!(self.counts_whole());
                self.streamed(CANCELED, secs);
            }
        }
        sent
    }

    /// Passes each second of `secs`: when its cancels went out.
    fn passes(&mut self, secs: impl Iterator<Item = u64>) -> Vec<u64> {
        secs.filter(|at| self.pass(*at, None).1 == 1).collect()
    }

    /// What the order's own stream reports of it.
    fn streamed(&mut self, state: VenueOrderState, secs: u64) {
        let ExecEvent::Order(update) = ended(state, "0") else {
            unreachable!()
        };
        let key = self.key(Some(secs * SEC));
        self.reg.apply_update(&update, key);
    }

    /// The create reaches GRVT, which reports it if it rests: whether it does.
    fn arrives(&mut self, secs: u64) -> bool {
        let rests = self.grvt.create(secs);
        if rests {
            self.streamed(VenueOrderState::Open, secs);
        }
        rests
    }
}

fn nothing_found() -> Value {
    failure(1004, "Data Not Found")
}

const CANCELED: VenueOrderState = VenueOrderState::Canceled(CancelReason::Requested);

fn gone() -> OrdState {
    OrdState::Terminal(TerminalKind::Canceled(CancelReason::Requested))
}

/// The create reached GRVT after the first cancel's five seconds and rests. Its own event shows it,
/// under GRVT's id; the ladder's next cancel ends it, and only when GRVT says so.
#[test]
fn a_create_that_arrives_after_its_cancel_expired_is_found_and_cancelled() {
    let mut ladder = Ladder::unanswered(20);
    assert_eq!(ladder.pass(7, Some(&nothing_found())), (1, 0));
    assert_eq!(ladder.passes(8..32), [26]);
    assert!(ladder.arrives(32), "past the cancel's time to live");
    let record = ladder.reg.get(cid(0)).unwrap();
    assert_eq!(record.vid(), Some(&vid(OID)));
    assert!(ladder.counts_whole());
    assert!(ladder.passes(33..46).is_empty());
    assert!(ladder.counts_whole());
    assert_eq!(ladder.passes(46..100), [46], "one more, and off the ladder");
    assert_eq!(ladder.state(), gone());
    assert!(!ladder.grvt.resting);
}

/// The ladder cancels each 3 s, so each second cancel falls inside the first one's five seconds,
/// where GRVT gives it no time of its own: a create that arrives 6 s after the first, and 3 s after
/// the second, rests. The second's acknowledgement is told as the first's was, so nothing took the
/// order for covered, and the third cancel finds it.
#[test]
fn a_second_cancel_inside_the_firsts_window_changes_none_of_that() {
    let mut ladder = Ladder::unanswered(3);
    ladder.pass(7, Some(&nothing_found()));
    assert_eq!(ladder.passes(8..15), [9, 12]);
    assert_eq!(
        ladder.grvt.stands_from,
        Some(9),
        "the second counts for nothing"
    );
    assert_eq!(ladder.state(), OrdState::Unknown);
    assert!(ladder.arrives(14), "2 s after the second cancel");
    assert!(ladder.counts_whole());
    assert_eq!(ladder.passes(15..60), [15]);
    assert_eq!(ladder.state(), gone());
    assert!(!ladder.grvt.resting);
}

/// A create that arrives while a cancel stands never rests, and no answer said so, so it stays
/// `Unknown` and counted.
#[test]
fn a_create_that_arrives_while_a_cancel_stands_never_rests() {
    let mut ladder = Ladder::unanswered(20);
    ladder.pass(7, Some(&nothing_found()));
    assert_eq!(ladder.passes(8..28), [26]);
    assert!(!ladder.arrives(28), "2 s after the cancel");
    assert_eq!(ladder.passes(28..50), [46]);
    assert_eq!(ladder.state(), OrdState::Unknown);
    assert!(ladder.counts_whole());
}

/// Whatever GRVT says of a cancel, but that it received it: the order stays `Unknown`, counted whole,
/// and is cancelled again.
#[test]
fn no_refusal_of_a_cancel_ends_the_order() {
    let denied = changed("cancel", |v| v["result"]["ack"] = "false".into());
    let codes = [2300, 2301, 1006, 1002, 1003, 9999, 451];
    for answer in codes
        .map(|code| failure(code, "no"))
        .iter()
        .chain([&denied])
    {
        let mut ladder = Ladder::unanswered(3);
        ladder.cancels = answer.clone();
        ladder.pass(7, Some(&nothing_found()));
        assert_eq!(ladder.passes(8..20), [9, 12, 15, 18], "{answer}");
        assert_eq!(ladder.state(), OrdState::Unknown, "{answer}");
        assert!(ladder.counts_whole(), "{answer}");
        // And it is still held to be read for.
        assert_eq!(ladder.desk.orders.expired(WallNs(i64::MAX)).len(), 1);
    }
}

/// How an order of ours ended by its status, whatever its reason, on the ladder's one read and on its
/// create's own answer: `None` is `Unknown`, still counted whole and cancelled again.
#[test]
fn a_status_ends_the_order_whatever_its_reason() {
    let canceled = |why| Some(TerminalKind::Canceled(why));
    let refused = |kind| Some(TerminalKind::Rejected(kind));
    let venue = canceled(CancelReason::Venue);
    let other = refused(RejectKind::Other);
    let overlaps = "OVERLAPPING_CLIENT_ORDER_ID";
    for (status, reason, traded, id, end) in [
        ("CANCELLED", "A_REASON_GRVT_ADDS", "0.1", OID, venue),
        ("CANCELLED", "SYSTEM_FAILOVER", "0.1", OID, venue),
        ("CANCELLED", "UNSPECIFIED", "0.0", OID, venue),
        ("CANCELLED", "A_REASON_GRVT_ADDS", "0.1", "0x00", venue),
        (
            "CANCELLED",
            "IOC_CANCEL",
            "0.25",
            OID,
            canceled(CancelReason::Unfilled),
        ),
        (
            "CANCELLED",
            "EXPIRED",
            "0.1",
            OID,
            Some(TerminalKind::Expired),
        ),
        ("REJECTED", "A_REASON_GRVT_ADDS", "0.0", OID, other),
        ("REJECTED", "SYSTEM_FAILOVER", "0.0", OID, other),
        ("REJECTED", "UNSPECIFIED", "0.0", "0x00", other),
        (
            "REJECTED",
            "BELOW_MARGIN",
            "0.0",
            "0x00",
            refused(RejectKind::Margin),
        ),
        (
            "FILLED",
            "UNSPECIFIED",
            "0.25",
            OID,
            Some(TerminalKind::Filled),
        ),
        (
            "FILLED",
            "UNSPECIFIED",
            "0.25",
            "0x00",
            Some(TerminalKind::Filled),
        ),
        // One under our id may rest.
        ("REJECTED", overlaps, "0.0", OID, None),
        ("REJECTED", overlaps, "0.0", "0x00", None),
        ("CANCELLED", overlaps, "0.0", OID, None),
        // It did something, and not how much.
        ("REJECTED", "BELOW_MARGIN", "0.1", OID, None),
        ("CANCELLED", "CLIENT_CANCEL", "0.252", OID, None),
        ("CANCELLED", "CLIENT_CANCEL", "0.252", "0x00", None),
    ] {
        let of = |name| {
            changed(name, |v| {
                let order = &mut v["result"];
                order["order_id"] = id.into();
                order["state"]["status"] = status.into();
                order["state"]["reject_reason"] = reason.into();
                order["state"]["traded_size"] = json!([traded]);
            })
        };
        let said = format!("{status} {reason} {traded} {id}");
        let ends = |ladder: &mut Ladder| match end {
            Some(end) => {
                assert_eq!(ladder.state(), OrdState::Terminal(end), "{said}");
                let record = ladder.reg.get(cid(0)).unwrap();
                assert_eq!(record.cum_venue(), lots(traded), "{said}");
                assert!(ladder.passes(8..60).is_empty(), "{said}");
                assert_eq!(ladder.desk.orders.expired(WallNs(i64::MAX)), [], "{said}");
            }
            None => {
                assert_eq!(ladder.state(), OrdState::Unknown, "{said}");
                assert!(ladder.counts_whole(), "{said}");
                let asked = Some(&nothing_found());
                let again: usize = (8..50).map(|at| ladder.pass(at, asked).1).sum();
                assert_eq!(again, 2, "{said}");
                assert_eq!(ladder.desk.orders.expired(WallNs(i64::MAX)).len(), 1);
            }
        };
        let mut read = Ladder::unanswered(20);
        read.pass(7, Some(&of("order_open")));
        ends(&mut read);

        let caps = market_caps("10", "10");
        let mut created = Ladder::sent(order(), 20, &orders::config(), caps);
        let read = created.desk.take(&to(1, &of("create_open")));
        for (event, meta) in read.events.iter().zip(&read.metas) {
            match event {
                ExecEvent::Outcome { item, outcome, .. } => {
                    created.outcome(OrderOp::Place, item.as_ref().unwrap(), outcome, 6);
                }
                ExecEvent::Order(update) => {
                    let key = created.key(meta.exch_ts.map(|at| at.0 as u64));
                    created.reg.apply_update(update, key);
                }
                other => panic!("{other:?}"),
            }
        }
        // A refusal with nothing traded carries no size.
        ends(&mut created);
    }
}

/// A place's refusal that comes after its timeout ends an order the ladder holds.
#[test]
fn a_late_refusal_takes_the_order_off_the_ladder() {
    let mut ladder = Ladder::capped(20, &orders::config(), market_caps("0.25", "0.25"));
    ladder.pass(7, Some(&nothing_found()));
    assert!(ladder.room().is_err());
    let read = ladder.desk.take(&to(1, &failure(2080, "no margin")));
    let [event] = &read.events[..] else {
        panic!("{:?}", read.events);
    };
    assert_eq!(
        ladder.applied(event),
        Routed::Ours(cid(0), Applied::Advanced)
    );
    let refused = TerminalKind::Rejected(RejectKind::Margin);
    assert_eq!(ladder.state(), OrdState::Terminal(refused));
    assert_eq!(ladder.room(), Ok(()));
    assert!(ladder.passes(8..100).is_empty());
}

/// One the first read finds resting, ended or filled needs no cancel at all.
#[test]
fn a_read_that_finds_the_order_settles_it_without_a_cancel() {
    let with_state = |status: &str, reason: &str, traded: &str| {
        changed("order_open", |v| {
            v["result"]["state"]["status"] = status.into();
            v["result"]["state"]["reject_reason"] = reason.into();
            v["result"]["state"]["traded_size"] = json!([traded]);
        })
    };
    for (answer, state) in [
        (with_state("OPEN", "UNSPECIFIED", "0.0"), OrdState::Open),
        (with_state("CANCELLED", "CLIENT_CANCEL", "0.0"), gone()),
        (
            with_state("FILLED", "UNSPECIFIED", "0.25"),
            OrdState::Terminal(TerminalKind::Filled),
        ),
    ] {
        let mut ladder = Ladder::unanswered(20);
        ladder.pass(7, Some(&answer));
        assert_eq!(ladder.state(), state);
        assert!(ladder.passes(8..100).is_empty());
    }
    // One GRVT still holds pending is not settled by the read.
    let mut ladder = Ladder::unanswered(20);
    ladder.pass(7, Some(&with_state("PENDING", "UNSPECIFIED", "0.0")));
    assert_eq!(ladder.state(), OrdState::Unknown);
}

// An order GRVT never received (`exec::unsettled`).

/// `ns` past `secs` after [`START`].
fn wall(secs: i64, ns: i64) -> WallNs {
    WallNs(START + secs * SEC as i64 + ns)
}

/// Orders whose signature lasts a minute, so due strictly past 70 s.
fn a_minute() -> VenueConfig {
    let mut cfg = orders::config();
    cfg.insert(exec::KEY_ORDER_EXPIRY, "60000ms");
    cfg
}

/// Ends our order as never received, on reads asked at `asked`: what it pushed, `None` when refused.
fn end(desk: &mut Desk, asked: WallNs) -> Option<ExecEvent> {
    let mut sink = Sink::default();
    let ended = desk.orders.end_never_received(cid(0), asked, &mut sink);
    let mut pushed = sink.0.into_iter();
    let first = pushed.next();
    assert_eq!(pushed.next(), None);
    assert_eq!(first.is_some(), ended, "refused with nothing pushed");
    first.map(|(meta, event)| {
        assert_eq!(meta, VenueMeta::NONE);
        event
    })
}

fn never_received(order: &NewOrder) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(order.cid)),
        vid: None,
        inst: order.inst,
        side: order.side,
        state: VenueOrderState::Canceled(CancelReason::Venue),
        cum_filled: Lots::ZERO,
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    })
}

const NEVER_RECEIVED: OrdState = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));

impl Ladder {
    /// Whether another order of the same size is admitted.
    fn room(&mut self) -> Result<(), OmsError> {
        let other = NewOrder {
            cid: cid(1),
            ..order()
        };
        let cmd = self.reg.place(other)?;
        let why = NotSentReason::Disconnected;
        assert!(self.reg.place_not_submitted(cmd, why));
        Ok(())
    }

    /// Applies an order event under a key with no venue part, as fbc-live makes one of an event
    /// that states no time.
    fn applied(&mut self, event: &ExecEvent) -> Routed {
        let ExecEvent::Order(update) = event else {
            panic!("{event:?}");
        };
        let key = self.key(None);
        self.reg.apply_update(update, key)
    }
}

/// Every read finds nothing and every cancel is only acknowledged. The order counts for its whole
/// size on both caps through all of them, and through every early attempt to end it. Once its signed
/// expiry and the lag are past, it is named, still counting; the codec's word then ends it, and both
/// caps have its room again.
#[test]
fn an_order_grvt_never_received_is_held_until_its_signature_expired_then_ended() {
    let both_caps = || [market_caps("0.25", "10"), market_caps("10", "0.25")];
    let cases = [order(), ioc()].map(|sent| both_caps().map(|caps| (sent.clone(), caps)));
    for (sent, caps) in cases.into_iter().flatten() {
        let resting = caps.resting == Some(lots("0.25"));
        let full = |room: Result<(), OmsError>| match room {
            Err(OmsError::Capped(CapRefusal::RestingCap { .. })) => resting,
            Err(OmsError::Capped(CapRefusal::InventoryCap { .. })) => !resting,
            _ => false,
        };
        let mut ladder = Ladder::lost(sent.clone(), 20, &a_minute(), caps);
        let mut cancels = 0;
        for secs in 7..=70 {
            cancels += ladder.pass(secs, Some(&nothing_found())).1;
            let now = wall(secs as i64, 0);
            assert_eq!(ladder.desk.orders.expired(now), [], "{secs}");
            assert_eq!(end(&mut ladder.desk, now), None, "{secs}");
            assert_eq!(ladder.state(), OrdState::Unknown);
            assert!(ladder.counts_whole());
            assert!(full(ladder.room()), "{secs}");
        }
        assert_eq!(cancels, 3);

        let due = wall(70, 1);
        let expected = Expired {
            cid: cid(0),
            inst: BTC,
            sent: WallNs(START),
            named: false,
        };
        for _ in 0..2 {
            assert_eq!(ladder.desk.orders.expired(due), [expected]);
        }
        assert!(ladder.counts_whole(), "named, not ended");
        assert!(full(ladder.room()));

        assert_eq!(ladder.desk.orders.never_received(), 0);
        let event = end(&mut ladder.desk, due).expect("due");
        assert_eq!(ladder.desk.orders.never_received(), 1);
        assert_eq!(event, never_received(&sent));
        assert_eq!(
            ladder.applied(&event),
            Routed::Ours(cid(0), Applied::Advanced)
        );
        assert_eq!(ladder.state(), NEVER_RECEIVED);
        let record = ladder.reg.get(cid(0)).unwrap();
        assert_eq!(
            (record.resting(), record.exposure()),
            (Lots::ZERO, Lots::ZERO)
        );
        assert_eq!(ladder.reg.held_unheard(), []);
        assert_eq!(ladder.reg.lost(), 0);
        assert_eq!(ladder.room(), Ok(()));
        // Nothing of it is left, here or on the ladder.
        assert_eq!(ladder.desk.orders.expired(wall(9_999, 0)), []);
        assert_eq!(end(&mut ladder.desk, wall(9_999, 0)), None);
        assert_eq!(
            ladder.desk.orders.never_received(),
            1,
            "a refusal counts none"
        );
        for secs in 71..200 {
            assert_eq!(ladder.pass(secs, None), (0, 0));
        }
    }
}

/// The create arrived late and rests. Its event is heard before the ending, so it is never named or
/// ended here, however long ago its signature expired, and its own events end it.
#[test]
fn an_order_heard_before_its_ending_is_never_ended_as_not_received() {
    // Heard while it could still rest, and heard only once due, as the reads for it were running.
    for heard_at in [32, 75] {
        let mut ladder = Ladder::capped(20, &a_minute(), market_caps("0.25", "0.25"));
        ladder.pass(7, Some(&nothing_found()));
        assert_eq!(ladder.passes(8..32), [26]);
        assert!(ladder.arrives(32));
        let due = wall(75, 0);
        if heard_at == 75 {
            assert_eq!(ladder.desk.orders.expired(due).len(), 1);
        }
        ladder.desk.orders.heard(cid(0));
        assert_eq!(ladder.desk.orders.expired(due), []);
        assert_eq!(end(&mut ladder.desk, due), None);
        assert_eq!(ladder.state(), OrdState::Open);
        assert!(ladder.counts_whole());
        assert!(ladder.room().is_err());
        ladder.streamed(VenueOrderState::Expired, 76);
        assert_eq!(ladder.state(), OrdState::Terminal(TerminalKind::Expired));
        assert_eq!(ladder.room(), Ok(()));
    }
}

/// An end is final in fbc-oms, whatever its key. A real end the codec was not told of stands, and
/// this one changes nothing. The other way round, an order called gone stays gone when a later event
/// shows it open, which is why it is ended only after three whole reads.
#[test]
fn the_first_end_stands() {
    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("10", "10"));
    ladder.streamed(CANCELED, 40);
    let event = end(&mut ladder.desk, wall(71, 0)).unwrap();
    assert_eq!(
        ladder.applied(&event),
        Routed::Ours(cid(0), Applied::IgnoredLate)
    );
    assert_eq!(ladder.state(), gone());

    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("10", "10"));
    let event = end(&mut ladder.desk, wall(71, 0)).unwrap();
    ladder.applied(&event);
    ladder.streamed(VenueOrderState::Open, 72);
    assert_eq!(ladder.state(), NEVER_RECEIVED);
}

/// The session refused the place after it was encoded, which nothing tells the codec. fbc-oms ended
/// it then, so the ending changes nothing, whether fbc-oms still holds the order or forgot it.
#[test]
fn a_place_the_session_never_sent_is_ended_later_and_changes_nothing() {
    for forgotten in [false, true] {
        let mut ladder = Ladder::sent(order(), 20, &a_minute(), market_caps("0.25", "0.25"));
        let unsent = SubmitOutcome::NotSent(NotSentReason::RateBudget);
        ladder.outcome(OrderOp::Place, &item(&place()), &unsent, 1);
        let never = ladder.state();
        assert!(never.is_terminal());
        if forgotten {
            let ms = Duration::from_millis(1);
            let cfg = RetentionConfig::new(1, ms, ms).unwrap();
            let caps = exec::caps().order;
            for secs in [2, 60] {
                ladder.reg.retain_ended(&cfg, &caps, MonoNs(secs * SEC));
            }
            assert!(ladder.reg.get(cid(0)).is_none());
        }
        let due = wall(70, 1);
        assert_eq!(ladder.desk.orders.expired(due).len(), 1);
        let event = end(&mut ladder.desk, due).unwrap();
        let routed = ladder.applied(&event);
        if forgotten {
            assert_eq!(routed, Routed::Untracked);
            assert!(ladder.reg.get(cid(0)).is_none());
        } else {
            assert_eq!(routed, Routed::Ours(cid(0), Applied::IgnoredLate));
            assert_eq!(ladder.state(), never);
        }
        assert!(!ladder.reg.not_ours_resting(BTC));
        assert_eq!(ladder.reg.held_unheard(), []);
        assert_eq!(ladder.room(), Ok(()));
        assert_eq!(ladder.desk.orders.expired(due), []);
    }
}

/// What became of a place held.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Fate {
    /// Settled, so held no more.
    Gone,
    /// GRVT has not named it: it is ended here once due.
    Held,
    /// GRVT has named it: it is still to be read for, and never ended here (decision 0198 item 2).
    Named,
}

fn fate(desk: &mut Desk) -> Fate {
    let late = wall(1_000_000, 0);
    let named: Vec<_> = desk
        .orders
        .expired(late)
        .iter()
        .map(|of| of.named)
        .collect();
    let fate = match named[..] {
        [] => Fate::Gone,
        [false] => Fate::Held,
        [true] => Fate::Named,
        _ => panic!("{named:?}"),
    };
    assert_eq!(end(desk, late).is_some(), fate == Fate::Held);
    fate
}

/// Rows and answers that name the order settle it, or bar it from being ended as never received;
/// a refusal with nothing traded, and one that names no order, do neither.
#[test]
fn a_place_is_held_until_an_answer_settles_it() {
    use Fate::{Gone, Held, Named};
    let state = |status: &str, reason: &str, id: &str| {
        changed("create_open", |v| {
            let order = &mut v["result"];
            order["order_id"] = id.into();
            order["state"]["status"] = status.into();
            order["state"]["reject_reason"] = reason.into();
        })
    };
    let but = |mut answer: Value, key: &str, value: Value| {
        answer["result"]["state"][key] = value;
        answer
    };
    let overlaps = "OVERLAPPING_CLIENT_ORDER_ID";
    let torn = changed("create_open", |v| v["error"] = json!({"code": 2010}));
    // As a create's answer, and as an order read's.
    let rows = [
        ("open", reply("create_open"), Gone),
        (
            "pending under an id",
            state("PENDING", "UNSPECIFIED", OID),
            Gone,
        ),
        (
            "rejected",
            state("REJECTED", "FAIL_POST_ONLY", "0x00"),
            Gone,
        ),
        (
            "rejected for a new reason",
            state("REJECTED", "NEW", OID),
            Gone,
        ),
        ("ended", state("CANCELLED", "CLIENT_CANCEL", "0x00"), Gone),
        ("filled", reply("create_filled"), Gone),
        ("an unknown status", state("NEW", "UNSPECIFIED", OID), Gone),
        ("done and refused", torn, Gone),
        (
            "open under no id",
            state("OPEN", "UNSPECIFIED", "0x00"),
            Named,
        ),
        (
            "pending under no id",
            state("PENDING", "UNSPECIFIED", "0x00"),
            Named,
        ),
        (
            "an id that is none",
            state("OPEN", "UNSPECIFIED", "a1"),
            Named,
        ),
        (
            "ended, not told when",
            but(
                state("CANCELLED", "CLIENT_CANCEL", OID),
                "update_time",
                "0".into(),
            ),
            Named,
        ),
        (
            "ended, not told with what",
            but(
                state("CANCELLED", "CLIENT_CANCEL", "0x00"),
                "traded_size",
                json!([]),
            ),
            Named,
        ),
        (
            "rejected, not told with what",
            but(
                state("REJECTED", "BELOW_MARGIN", OID),
                "traded_size",
                Value::Null,
            ),
            Named,
        ),
        (
            "rejected, and yet traded",
            but(
                state("REJECTED", "BELOW_MARGIN", OID),
                "traded_size",
                json!(["0.1"]),
            ),
            Named,
        ),
        (
            "filled, and not whole",
            but(reply("create_filled"), "traded_size", json!(["0.1"])),
            Named,
        ),
        (
            "no state",
            with("create_open", "/state", &Value::Null),
            Gone,
        ),
        (
            "cancelled over an id in use",
            state("CANCELLED", overlaps, OID),
            Named,
        ),
        (
            "refused over an id in use",
            state("REJECTED", overlaps, OID),
            Held,
        ),
        (
            "refused so, under no id",
            state("REJECTED", overlaps, "0x00"),
            Held,
        ),
        (
            "refused so, not told with what",
            but(state("REJECTED", overlaps, OID), "traded_size", json!([])),
            Named,
        ),
        (
            "another order's",
            with("create_open", "/metadata/client_order_id", &json!("7")),
            Held,
        ),
    ];
    for (name, answer, expected) in rows {
        let mut desk = Desk::new();
        desk.ask(RPC, &place(), &answer);
        assert_eq!(fate(&mut desk), expected, "{name}");

        let mut desk = Desk::new();
        desk.send(1, &place());
        desk.expire(1);
        desk.ask(RPC, &query(ours()), &answer);
        assert_eq!(fate(&mut desk), expected, "{name}, read");

        // An answer to a request not held here names it all the same, and settles no end.
        let mut desk = Desk::new();
        desk.send(1, &place());
        let read = desk.take(&to(RPC, &answer));
        assert_eq!((read.held, read.events), (false, vec![]), "{name}");
        let ends = matches!(
            answer["result"]["state"]["status"].as_str(),
            Some("CANCELLED" | "FILLED")
        );
        let expected = match (expected, name) {
            (_, "rejected" | "rejected for a new reason") => Held,
            (Gone, _) if ends => Named,
            (expected, _) => expected,
        };
        assert_eq!(fate(&mut desk), expected, "{name}, not asked for here");
    }
    for (name, answer, expected) in [
        ("refused", failure(2010, "no"), Gone),
        ("over the rate", failure(1006, "slow"), Gone),
        ("the region", regions()[0].clone(), Gone),
        ("refused over an id in use", failure(2012, "overlaps"), Held),
        ("an unknown code", failure(9999, "?"), Held),
        (
            "a server error",
            failure(1002, "Internal Server Error"),
            Held,
        ),
    ] {
        let mut desk = Desk::new();
        desk.ask(RPC, &place(), &answer);
        assert_eq!(fate(&mut desk), expected, "{name}");
    }

    // No answer to a cancel, nor a read that finds nothing or is refused.
    for (cmd, answer) in [
        (query(ours()), nothing_found()),
        (query(ours()), failure(3021, "no")),
        (query(ours()), failure(451, "no")),
        (cancel(ours()), reply("cancel")),
        (cancel(ours()), failure(1006, "slow")),
    ] {
        let mut desk = Desk::new();
        desk.send(1, &place());
        desk.expire(1);
        desk.ask(RPC, &cmd, &answer);
        assert_eq!(fate(&mut desk), Held, "{cmd:?} {answer}");
    }

    // Nor does losing its answer, in each way it can be lost.
    let lost: [fn(&mut Desk); 3] = [
        |desk| drop(desk.expire(1)),
        |desk| desk.orders.on_new_connection(),
        |desk| drop(desk.try_at(2, &dead_man(30_000), &ctx(1_000)).unwrap()),
    ];
    for lose in lost {
        let mut desk = Desk::new();
        desk.send(1, &place());
        lose(&mut desk);
        assert_eq!(fate(&mut desk), Held);
    }
}

/// A place's own answer, in time or late, whose result names no order that can be read: GRVT has
/// answered for the place, so it is never ended as not received, unless the result plainly refuses it
/// with nothing traded or names another order.
#[test]
fn a_places_own_answer_names_it_whatever_its_metadata_says() {
    use Fate::{Held, Named};
    let over = |name: &str, path: &str, value: Value| with(name, path, &value);
    let id = "/metadata/client_order_id";
    let whole = |result: Value| changed("create_open", |v| v["result"] = result);
    let mut traded = over("create_rejected", "/metadata", Value::Null);
    traded["result"]["state"]["traded_size"] = json!(["0.1"]);
    let mut nested = reply("create_nested");
    nested["result"]["result"]["metadata"] = Value::Null;
    let mut nested_refusal = nested.clone();
    nested_refusal["result"]["result"]["state"] =
        reply("create_rejected")["result"]["state"].clone();
    let mut torn = failure(2012, "overlaps");
    torn["result"] = json!({});
    for (answer, expected) in [
        (over("create_open", "/metadata", Value::Null), Named),
        (over("create_open", id, Value::Null), Named),
        (over("create_open", id, json!("")), Named),
        (over("create_open", id, json!("0")), Named),
        (over("create_open", id, json!("0x7")), Named),
        (over("create_pending", id, Value::Null), Named),
        (over("create_filled", "/metadata", Value::Null), Named),
        (over("create_cancelled", id, json!([])), Named),
        (traded, Named),
        (nested, Named),
        (whole(json!({})), Named),
        (whole(json!([])), Named),
        (whole(json!("done")), Named),
        (torn, Named),
        // Refused with nothing traded, or another's.
        (over("create_rejected", "/metadata", Value::Null), Held),
        (over("create_rejected", id, json!(7)), Held),
        (nested_refusal, Held),
        (over("create_open", id, json!("7")), Held),
        (over("create_open", id, json!(7)), Held),
        (over("create_filled", id, json!("7")), Held),
        // No result at all.
        (whole(Value::Null), Held),
        (failure(2012, "overlaps"), Held),
    ] {
        let mut desk = Desk::new();
        let read = desk.ask(RPC, &place(), &answer);
        let unknown = outcome(item(&place()), SubmitOutcome::Unknown);
        assert_eq!(read.events, [unknown], "{answer}");
        assert_eq!(fate(&mut desk), expected, "{answer}");

        // Late, and only of the place it was for.
        let mut desk = Desk::new();
        desk.send(1, &place());
        desk.send(RPC, &VenueCommand::Place(sale()));
        desk.expire(1);
        desk.expire(RPC);
        let read = desk.take(&to(RPC, &answer));
        assert_eq!((read.held, read.events), (false, vec![]), "{answer}");
        let due = desk.orders.expired(WallNs(i64::MAX));
        let named: Vec<_> = due.iter().map(|of| of.named).collect();
        assert_eq!(named, [false, expected == Named], "{answer}");
        let mut sink = Sink::default();
        let far = WallNs(i64::MAX);
        let ended = desk.orders.end_never_received(cid(1), far, &mut sink);
        assert_eq!(ended, expected == Held, "{answer}");

        // The answer to a cancel, or to a request not known here, is of no place.
        for known in [true, false] {
            let mut desk = Desk::new();
            desk.send(1, &place());
            if known {
                desk.send(RPC, &cancel(ours()));
            }
            desk.take(&to(RPC, &answer));
            assert_eq!(fate(&mut desk), Held, "{answer}");
        }
    }
}

/// A number a reader of 53 bits may have changed is taken for no order of ours. But GRVT may have the
/// place it could be, so that one is not ended as never received, and no other is held back by it.
#[test]
fn a_rounded_client_id_names_the_place_it_could_be() {
    let id = "/metadata/client_order_id";
    let rounded = json!(9_224_360_184_359_419_904_u64);
    let mut desk = Desk::new();
    desk.send(1, &place());
    desk.send(2, &VenueCommand::Place(sale()));
    desk.expire(1);
    desk.expire(2);
    desk.send(3, &query(ours()));
    let read = desk.take(&to(3, &with("order_open", id, &rounded)));
    assert!(
        matches!(&read.events[..], [ExecEvent::Outcome { .. }]),
        "no order was found: {:?}",
        read.events
    );
    let due = desk.orders.expired(WallNs(i64::MAX));
    let named: Vec<_> = due.iter().map(|of| of.named).collect();
    assert_eq!(named, [true, false]);
}

/// GRVT named the order and then lost it, or its end cannot be read: every later read finds nothing,
/// and it is still not ended here. It stays counted, and is still named to be read for.
#[test]
fn an_order_grvt_named_is_never_ended_as_not_received() {
    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("0.25", "0.25"));
    let unread = with("order_cancelled", "/state/update_time", &json!("0"));
    ladder.pass(7, Some(&unread));
    for secs in 8..200 {
        ladder.pass(secs, Some(&nothing_found()));
    }
    let due = wall(200, 0);
    let expected = Expired {
        cid: cid(0),
        inst: BTC,
        sent: WallNs(START),
        named: true,
    };
    assert_eq!(ladder.desk.orders.expired(due), [expected]);
    assert_eq!(end(&mut ladder.desk, due), None);
    assert_eq!(ladder.desk.orders.expired(due), [expected]);
    assert_eq!(ladder.desk.orders.never_received(), 0);
    assert_eq!(ladder.state(), OrdState::Unknown);
    assert!(ladder.counts_whole());
    assert!(ladder.room().is_err());
}

/// Three of them, on two markets: each is named and ended as itself, whatever became of the others,
/// and each is counted.
#[test]
fn each_order_never_received_is_ended_as_itself() {
    let mut desk = Desk::new();
    let third = NewOrder {
        cid: cid(2),
        ..order()
    };
    for (rpc, new) in [(1, order()), (2, sale()), (3, third.clone())] {
        desk.send(rpc, &VenueCommand::Place(new));
    }
    desk.orders.named(cid(0));
    let far = WallNs(i64::MAX);
    let held = |cid, inst, named| Expired {
        cid,
        inst,
        sent: WallNs(START),
        named,
    };
    let (first, last) = (held(cid(0), BTC, true), held(cid(2), BTC, false));
    assert_eq!(
        desk.orders.expired(far),
        [first, held(cid(1), ETH, false), last]
    );
    let mut sink = Sink::default();
    assert!(!desk.orders.end_never_received(cid(0), far, &mut sink));
    assert!(desk.orders.end_never_received(cid(1), far, &mut sink));
    assert_eq!(desk.orders.expired(far), [first, last]);
    assert!(desk.orders.end_never_received(cid(2), far, &mut sink));
    let ends = [sale(), third].map(|new| (VenueMeta::NONE, never_received(&new)));
    assert_eq!(sink.0, ends);
    assert_eq!(desk.orders.never_received(), 2);
    assert_eq!(desk.orders.expired(far), [first]);
}

/// Refusing the region stops new places. An order already `Unknown` is still named and ended.
#[test]
fn a_region_refusal_leaves_the_orders_held() {
    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("0.25", "0.25"));
    ladder.desk.ask(RPC, &query(both()), &failure(451, "no"));
    assert!(ladder.desk.orders.region_refused());
    assert!(ladder.desk.try_send(9, &place()).is_err());
    assert!(ladder.counts_whole());
    let due = wall(70, 1);
    assert_eq!(ladder.desk.orders.expired(due).len(), 1);
    let event = end(&mut ladder.desk, due).expect("due");
    ladder.applied(&event);
    assert_eq!(ladder.state(), NEVER_RECEIVED);
}

/// A place refused before it was sent is not held, each order is its own, and one whose time cannot
/// be told is never due.
#[test]
fn only_an_encoded_place_is_held_and_each_by_its_own_time() {
    let far = WallNs(i64::MAX);
    let mut desk = Desk::new();
    let conflict = NewOrder {
        post_only: true,
        ..ioc()
    };
    assert!(desk.try_send(1, &VenueCommand::Place(conflict)).is_err());
    desk.send(2, &query(both()));
    desk.send(3, &cancel(both()));
    assert_eq!(desk.orders.expired(far), []);

    // Encoded 5 s apart, so due 5 s apart, an hour and 10 s after.
    let second = NewOrder {
        cid: cid(1),
        side: Side::Sell,
        ..order()
    };
    desk.send(4, &place());
    desk.try_at(5, &VenueCommand::Place(second.clone()), &ctx(5))
        .unwrap();
    let due = |desk: &Desk, now| -> Vec<_> {
        let due = desk.orders.expired(now).into_iter();
        due.map(|of| (of.cid, of.sent)).collect()
    };
    let (first, other) = ((cid(0), wall(0, 0)), (cid(1), wall(5, 0)));
    assert_eq!(due(&desk, wall(3_610, 1)), [first]);
    assert_eq!(due(&desk, wall(3_615, 0)), [first]);
    assert_eq!(due(&desk, wall(3_615, 1)), [first, other]);
    // Hearing of one, either of them, says nothing of the other.
    let mut second_heard = Desk::new();
    second_heard.send(4, &place());
    second_heard.send(5, &VenueCommand::Place(second.clone()));
    second_heard.orders.named(cid(1));
    let named: Vec<_> = second_heard
        .orders
        .expired(far)
        .iter()
        .map(|of| of.named)
        .collect();
    assert_eq!(named, [false, true]);
    second_heard.orders.heard(cid(1));
    assert_eq!(due(&second_heard, far), [first]);
    desk.orders.heard(cid(0));
    assert_eq!(due(&desk, far), [other]);
    let mut sink = Sink::default();
    assert!(desk.orders.end_never_received(cid(1), far, &mut sink));
    assert_eq!(sink.0, [(VenueMeta::NONE, never_received(&second))]);
    assert_eq!(desk.orders.never_received(), 1);
    assert_eq!(due(&desk, far), []);

    let mut desk = Desk::new();
    let mut last = ctx(0);
    last.wall = WallNs(i64::MAX - 3_600 * SEC as i64);
    desk.try_at(1, &place(), &last).unwrap();
    assert_eq!(due(&desk, far), []);
    assert_eq!(end(&mut desk, far), None);
}

/// Passes each second to the 70th with nothing found and an empty snapshot each 30 s, then the codec's
/// word that GRVT never received the order: what the event did, and its state before it.
fn never_received_among_snapshots(ladder: &mut Ladder) -> (OrdState, Routed) {
    let caps = exec::caps().order;
    ladder.pass(7, Some(&nothing_found()));
    for secs in 8..=70 {
        ladder.pass(secs, Some(&nothing_found()));
        if secs % 30 == 0 {
            let watermark = wall(secs as i64 - 1, 0);
            let (cfg, key) = (ladder.config(), ladder.key(None));
            ladder.reg.on_resync(&cfg, &caps, watermark, &[], key);
        }
    }
    let before = ladder.state();
    let event = end(&mut ladder.desk, wall(71, 0)).unwrap();
    (before, ladder.applied(&event))
}

/// Why a consumer's settle time must outlast its orders' signed expiry (decision 0201 item 2). With a
/// shorter one the order's absence from GRVT's trusted lists ends it `Lost` first, which keeps what it may
/// have filled on the inventory cap until a read shows it ended (decision 0187). No read ever shows an
/// order GRVT never received, and the codec's word on it then comes too late to release it.
#[test]
fn an_absence_that_counts_before_the_expiry_holds_a_never_received_order_for_ever() {
    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("10", "0.25"));
    let (before, routed) = never_received_among_snapshots(&mut ladder);
    assert_eq!(before, OrdState::Terminal(TerminalKind::Lost));
    assert_eq!(routed, Routed::Ours(cid(0), Applied::IgnoredLate));
    let unheard = ladder.reg.held_unheard();
    assert_eq!((unheard.len(), unheard[0].qty), (1, order().qty));
    assert!(ladder.room().is_err());
}

/// With a settle time past the expiry the codec's word comes first, and the order's room is free again.
#[test]
fn a_settle_time_past_the_expiry_lets_a_never_received_order_go() {
    let mut ladder = Ladder::capped(20, &a_minute(), market_caps("10", "0.25"));
    ladder.settle = Duration::from_secs(120);
    let (before, routed) = never_received_among_snapshots(&mut ladder);
    assert_eq!(before, OrdState::Unknown);
    assert_eq!(routed, Routed::Ours(cid(0), Applied::Advanced));
    assert_eq!(ladder.state(), NEVER_RECEIVED);
    assert_eq!(ladder.reg.held_unheard(), []);
    assert_eq!(ladder.room(), Ok(()));
}

/// The same of a reduce-only order that would have closed the whole position: held for ever, it keeps the
/// owner's Flatten from sending another. With the longer settle time the position can be closed.
#[test]
fn a_never_received_close_blocks_the_next_one_unless_the_settle_time_outlasts_it() {
    let close = |n| NewOrder {
        cid: cid(n),
        side: Side::Sell,
        reduce_only: true,
        ..ioc()
    };
    for (settle, closes) in [(1, false), (120, true)] {
        let long = SignedLots(order().qty.get());
        let mut ladder = Ladder::holding(long, close(0), 20, &a_minute(), market_caps("10", "10"));
        ladder.settle = Duration::from_secs(settle);
        never_received_among_snapshots(&mut ladder);
        ladder.reg.disarm(BTC);
        let symbol = common::specs().get(BTC).unwrap().venue_symbol.clone();
        let lease = MarketLease::acquire(&ladder._dir.0, "grvt", "acct", &symbol).unwrap();
        ladder
            .reg
            .flatten(BTC, fbc_oms::Leases::market(lease))
            .unwrap();
        let next = ladder.reg.place(close(1));
        assert_eq!(next.is_ok(), closes, "{settle} s: {next:?}");
        if !closes {
            let err = format!("{:?}", next.unwrap_err());
            assert!(err.contains("CrossesZero"), "{err}");
        }
    }
}
