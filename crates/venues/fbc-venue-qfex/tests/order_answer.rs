//! FBC-1ef2: QFEX's answer to a `get_order` query, `get_order_response`, in every mode that
//! decodes QFEX's frames: `production_supervised`, no probe mode, `preprod_probe`, and
//! `production_probe` with the place stages' key and without it.
//!
//! The shape is QFEX's pages' alone, read 2026-12-11: the
//! [get_order page](https://docs.qfex.com/websocket/channels/trade/get_order)'s example, an
//! excerpt that names no `status`, and the trade AsyncAPI
//! (<https://docs.qfex.com/websocket/trade.yaml>), which gives the answer the members of an
//! `order_response`. No capture shows one: the probe, which took the captures, sends no
//! `get_order`. Every frame here is synthetic.
//!
//! The answer is read, counted and pushes nothing (decision 0156's Consequences), so the query
//! ends `Unknown` at its deadline and the epoch stays open:
//!
//! - **It changes nothing.** One script of places, queries, cancels and an order's fill is run
//!   with the answers and without them, live and replayed from its journal. The answers are of an
//!   order of ours open, part filled, not held by the codec and on a symbol not held, of orders
//!   not ours, of one not found and of a query refused, with no query in flight, with two, and
//!   beside a place and a cancel awaiting theirs. Every other step gives the same either way.
//! - **The query stays in flight**, answered or not, until its deadline (decision 0132 item 8): a
//!   cancel of the same order sent before then is accepted by the order's `CANCELLED`, while a
//!   `NO_SUCH_ORDER` settles neither and leaves the cancel to end `Unknown` (decision 0177).
//! - **A fill's status** is read as decision 0176 reads an `order_response`'s: its `quantity` may
//!   be its trade's, less than what is left of the order.
//! - **A malformed answer** is a decode error that leaves the epoch open, as an
//!   `order_response`'s is.
//! - **A resync's pages and the history's read** (decisions 0132 item 5, 0164 and 0174) go on
//!   around it (`tests/unprobed_resync.rs` holds the history's), and while the resync's order
//!   pages run a query is still refused.
//! - **A status of `RATE_LIMITED`** holds every frame budget, as an `order_response`'s does.
//!
//! `tests/supervised_session.rs` runs the same on the wire, through fbc-live's link and its
//! Unknown ladder; `tests/private_codec.rs` holds the recording-only codec, which still ends its
//! epoch on the answer; `tests/signing.rs` what the journal blanks of it.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
mod unprobed_venue;

use fbc_core::{
    AckLevel, DecodeError, Effect, ExecEvent, InstrumentSpec, Lots, NewOrder, NotSentReason,
    RejectKind, SpecTable, SubmitOutcome, VenueCommand, VenueOrderState,
};
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::{ARM, QfexExec, QfexExecCounts, REJECTS, TRADE};
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES, PRODUCTION_RECONNECTING,
    PRODUCTION_SUPERVISED,
};

use probe_harness::{
    ARM_ON, ORDER_ROW, Out, SUB, Step, ack, answer_frame, cancel, cids, epoch, fill_frame, fixture,
    gtc, held, loopback, position_frame, probe_on, production_loopback, query, quoted, refused,
    row, run_twice_on, secrets, spec, unknown, wire_cid, with,
};
use unprobed_venue::{unprobed, unprobed_codec};

/// Builds one mode's codec.
type Make = fn() -> QfexExec;

fn supervised() -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, PRODUCTION_SUPERVISED);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

fn reconnecting() -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, PRODUCTION_RECONNECTING);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

fn no_mode() -> QfexExec {
    unprobed_codec(&unprobed(SUB))
}

fn preprod() -> QfexExec {
    probe_on(&loopback(SUB))
}

fn place_stages() -> QfexExec {
    let cfg = production_loopback(SUB);
    probe_on(&with(cfg, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES))
}

fn unplaced() -> QfexExec {
    probe_on(&production_loopback(SUB))
}

/// Every mode that decodes QFEX's frames, by name, and whether it places.
const DECODING: [(&str, Make, bool); 6] = [
    ("production_supervised", supervised, true),
    ("production_reconnecting", reconnecting, true),
    ("no probe mode", no_mode, true),
    ("preprod_probe", preprod, true),
    ("production_probe's place stages", place_stages, true),
    ("production_probe with no place key", unplaced, false),
];

/// The venue order ids of the orders below: two the codec places, one it never does, and one
/// not ours.
const ORDERS: [&str; 4] = [
    "2f05173c-992a-426b-bcaf-6b341644bb62",
    "3a16284d-0a3b-437c-8d0b-7c452755cc73",
    "4b27395e-1b4c-448d-9e1c-8d563866dd84",
    "5c384a6f-2c5d-459e-af3d-9e674977ee95",
];

/// `GET /user/positions`: the account flat.
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;
/// An empty `get_user_orders` page.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;
/// An empty `get_user_trades` page.
const NO_TRADES: &str = r#"{"user_trades":[],"count":0}"#;

/// `AAPL-USD`, its smallest order 0.10, so the place stages' one size can fill in part.
fn table() -> SpecTable {
    let mut specs = SpecTable::new();
    specs.insert(InstrumentSpec {
        min_size: Lots::new(10).unwrap(),
        ..spec()
    });
    specs
}

/// Our `n`th post-only GTC buy, of 0.10 at 200.50: the place stages' shape, which every mode
/// that places takes.
fn quote(n: usize) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid: cids()[n],
        qty: Lots::new(10).unwrap(),
        post_only: true,
        ..gtc()
    })
}

/// Our `n`th order under its venue id, with `remaining` of its 0.10 left and `status`, in
/// `envelope`.
fn ours(envelope: &str, n: usize, status: &str, remaining: &str) -> String {
    let order = row(
        ORDER_ROW,
        &[
            ("client_order_id", Some(&quoted(&wire_cid(n)))),
            ("order_id", Some(&quoted(ORDERS[n]))),
            ("type", Some(r#""ALO""#)),
            ("status", Some(&quoted(status))),
            ("price", Some("200.5")),
            ("quantity", Some("0.1")),
            ("quantity_remaining", Some(remaining)),
        ],
    );
    format!(r#"{{"{envelope}":{order}}}"#)
}

/// An `order_response` of our `n`th order.
fn pulse(n: usize, status: &str, remaining: &str) -> Step {
    Step::Frame(ours("order_response", n, status, remaining))
}

/// A `get_order_response` of our `n`th order.
fn answer(n: usize, status: &str, remaining: &str) -> String {
    ours("get_order_response", n, status, remaining)
}

/// Epoch 1 authenticated, armed, its arm answered and its resync ended on a flat account.
fn started() -> Vec<Step> {
    let mut steps = epoch(1);
    steps.extend([
        Step::Encode(ARM_ON, 1),
        Step::frame(&ack(ARM)),
        Step::Resync(2),
        Step::Http {
            nth: 0,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    steps
}

/// One step of a script run with the answers and without them.
enum Line {
    /// What the session does or hears either way.
    Always(Step),
    /// A `get_order_response`, and what it is.
    Answer(&'static str, String),
}

use Line::{Always, Answer};

/// The codec's counts with nothing of the `n` answers it read: `order_answers` and the frames of
/// private state they are.
fn without(mut counts: QfexExecCounts, n: u64) -> QfexExecCounts {
    assert_eq!(counts.order_answers, n);
    counts.order_answers = 0;
    counts.private_state -= n;
    counts
}

/// Runs `lines` through `make`'s codec with their answers and again without them, each live and
/// replayed from its journal. Each answer must give nothing, no event, effect or decode error,
/// and every other step must give the same either way. Returns what those other steps gave, and
/// what the codec that heard no answer counted.
fn unchanged_and_counted(say: &str, make: Make, lines: &[Line]) -> (Vec<Out>, QfexExecCounts) {
    let step = |line: &Line| match line {
        Always(step) => step.clone(),
        Answer(_, frame) => Step::frame(frame),
    };
    let all: Vec<Step> = lines.iter().map(step).collect();
    let (codec, outs, _) = run_twice_on(&table(), make, &all);
    let mut others = Vec::new();
    for (line, out) in lines.iter().zip(outs) {
        match line {
            Always(_) => others.push(out),
            Answer(what, _) => assert_eq!(out, Out::quiet(), "{say}: {what}"),
        }
    }
    let alone: Vec<Step> = (lines.iter())
        .filter_map(|line| match line {
            Always(step) => Some(step.clone()),
            Answer(..) => None,
        })
        .collect();
    let (plain, outs, _) = run_twice_on(&table(), make, &alone);
    assert_eq!(others, outs, "{say}");
    let answers = (lines.len() - alone.len()) as u64;
    assert_eq!(without(codec.counts(), answers), plain.counts(), "{say}");
    (others, plain.counts())
}

/// [`unchanged_and_counted`], for what the other steps gave alone.
fn unchanged_by_the_answers(say: &str, make: Make, lines: &[Line]) -> Vec<Out> {
    unchanged_and_counted(say, make, lines).0
}

/// Whether `out` ends an order.
fn ended(out: &Out) -> bool {
    out.events.iter().any(|(_, e)| {
        matches!(e, ExecEvent::Order(u) if matches!(u.state, VenueOrderState::Canceled(_)))
    })
}

/// Whether `out` encoded one frame and nothing else: a command sent, so the epoch is open.
fn sent_one(out: &Out) -> bool {
    out.result.is_ok() && matches!(out.effects.as_slice(), [Effect::Send { stream: TRADE, .. }])
}

/// The outcome of request `rpc` in `out`.
fn outcome(out: &Out, rpc: u64) -> &SubmitOutcome {
    (out.events.iter())
        .find_map(|(_, e)| match e {
            ExecEvent::Outcome {
                rpc: r, outcome, ..
            } if r.0 == rpc => Some(outcome),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no outcome of request {rpc}: {out:?}"))
}

fn accepted(ack: AckLevel) -> SubmitOutcome {
    SubmitOutcome::Accepted { ack }
}

/// Statuses an answer could carry beside the order's members: those that end an order, one of a
/// modify, one of a refusal, and one no page describes. None ends, settles or refuses anything.
const STATUSES: [&str; 8] = [
    "FILLED",
    "IOC_PARTIALLY_FILLED",
    "IOC_CANCELLED",
    "CANCELLED",
    "CANCELLED_STP",
    "MODIFIED",
    "REJECTED",
    "EXPIRED",
];

/// The documented answer, in every mode that decodes, is read and pushes nothing: each query ends
/// `Unknown` at its deadline, a later cancel is sent on the same epoch and settles by its own
/// reply, and nothing the codec gives of any other input differs from a run with no answer.
#[test]
fn an_answer_is_read_pushes_nothing_and_leaves_the_epoch_and_every_other_step_as_they_were() {
    let our_fill = fill_frame(&[
        ("client_order_id", Some(&quoted(&wire_cid(1)))),
        ("order_id", Some(&quoted(ORDERS[1]))),
        ("side", Some(r#""BUY""#)),
        ("quantity", Some("0.04")),
    ]);
    let not_ours = [("order_id", Some(quoted(ORDERS[3])))];
    let not_ours: Vec<(&str, Option<&str>)> =
        (not_ours.iter()).map(|(k, v)| (*k, v.as_deref())).collect();
    let foreign = |changes: &[(&'static str, Option<&'static str>)]| {
        answer_frame(&[not_ours.as_slice(), changes].concat())
    };
    let short = |status: &str| {
        let order = ORDERS[0];
        format!(r#"{{"get_order_response":{{"order_id":"{order}","status":"{status}"}}}}"#)
    };
    // The get_order page's example, its order id replaced: no status, no client id.
    let example = format!(
        concat!(
            r#"{{"get_order_response":{{"order_id":"{}","symbol":"AAPL-USD","type":"LIMIT","#,
            r#""time_in_force":"GTC","side":"BUY","price":100.05,"quantity":10,"#,
            r#""quantity_remaining":10,"dark":true,"reduce_only":false}}}}"#
        ),
        ORDERS[0]
    );

    let mut lines: Vec<Line> = started().into_iter().map(Always).collect();
    let at = lines.len();
    lines.extend([
        // Our first order, its place awaiting its second phase as the first answer comes.
        Always(Step::Encode(quote(0), 3)),
        Answer(
            "a place in flight, its client id echoed",
            answer(0, "ACK", "0.1"),
        ),
        Always(pulse(0, "ACK", "0.1")),
        Answer(
            "a place awaiting its second phase",
            answer(0, "FILLED", "0"),
        ),
        Always(Step::Frame(position_frame(&[("position", Some("0"))]))),
        // Our second, filled in part.
        Always(Step::Encode(quote(1), 4)),
        Always(pulse(1, "ACK", "0.1")),
        Always(Step::Frame(our_fill)),
        Always(pulse(1, "FILLED", "0.06")),
        // One query in flight, then two.
        Always(Step::Encode(query(ORDERS[0]), 5)),
        Answer("ours, open", answer(0, "ACK", "0.1")),
        Always(Step::Encode(query(ORDERS[1]), 6)),
        Answer(
            "ours, part filled, two queries",
            answer(1, "FILLED", "0.06"),
        ),
        Answer("ours, open, two queries", answer(0, "ACK", "0.1")),
        Answer(
            "ours, a part stated nothing else said",
            answer(0, "ACK", "0.03"),
        ),
        Answer("ours, not one the codec holds", answer(2, "ACK", "0.1")),
        Answer("not ours", foreign(&[])),
        Answer(
            "not ours, no client id",
            foreign(&[("client_order_id", None)]),
        ),
        Answer(
            "not ours, a null client id",
            foreign(&[("client_order_id", Some("null"))]),
        ),
        Answer(
            "a symbol the spec table does not hold",
            foreign(&[("symbol", Some(r#""ZZZZ-USD""#))]),
        ),
        Answer(
            "a price off the grid, which nothing rounds",
            foreign(&[("price", Some("200.005"))]),
        ),
        Answer("the page's example", example),
        Answer("the fixture", fixture("get_order_response.json")),
    ]);
    for status in STATUSES {
        lines.push(Answer(status, answer(0, status, "0")));
    }
    lines.extend([
        Answer("an order not found, its id alone", short("NOT_FOUND")),
        Answer("no such order, its id alone", short("NO_SUCH_ORDER")),
    ]);
    for (status, _) in REJECTS {
        lines.push(Answer(
            status,
            format!(r#"{{"get_order_response":{{"status":"{status}"}}}}"#),
        ));
    }
    lines.extend([
        Always(Step::Deadline(5)),
        Always(Step::Deadline(6)),
        Answer("no query in flight", answer(0, "ACK", "0.1")),
        // A cancel in flight: no answer settles it, and its own reply does.
        Always(Step::Encode(cancel(ORDERS[0]), 7)),
        Answer("a cancel in flight", answer(0, "CANCELLED", "0.1")),
        Answer("a cancel in flight, no such order", short("NO_SUCH_ORDER")),
        Always(pulse(0, "CANCELLED", "0.1")),
        Answer("an order seen ended, shown open", answer(0, "ACK", "0.1")),
        Always(Step::Encode(cancel(ORDERS[1]), 8)),
        Always(pulse(1, "CANCELLED", "0.06")),
    ]);

    for (mode, make, places) in DECODING {
        let outs = unchanged_by_the_answers(mode, make, &lines);
        let outs = &outs[at..];
        if places {
            assert!(sent_one(&outs[0]), "{mode}: {:?}", outs[0]);
            assert_eq!(
                *outcome(&outs[1], 3),
                accepted(AckLevel::Provisional),
                "{mode}"
            );
            assert_eq!(*outcome(&outs[2], 3), accepted(AckLevel::Final), "{mode}");
        } else {
            assert_eq!(outs[0], refused(NotSentReason::Unsupported), "{mode}");
        }
        assert!(sent_one(&outs[7]) && sent_one(&outs[8]), "{mode}");
        assert_eq!(outs[9], Out::events(vec![unknown(5)]), "{mode}");
        assert_eq!(outs[10], Out::events(vec![unknown(6)]), "{mode}");
        for (sent, rpc) in [(11, 7), (13, 8)] {
            assert!(sent_one(&outs[sent]), "{mode}: {:?}", outs[sent]);
            let reply = &outs[sent + 1];
            assert_eq!(*outcome(reply, rpc), accepted(AckLevel::Final), "{mode}");
            assert!(ended(reply), "{mode}: {reply:?}");
        }
        assert!(!outs.iter().any(Out::asks_to_reconnect), "{mode}");
    }
}

/// Decision 0176 in an answer, in every mode that decodes: an order placed for 1.00 has traded
/// 0.20, and a `FILLED` or an `IOC_PARTIALLY_FILLED` answer states that trade's quantity and the
/// 0.80 left of the order. Each is counted and pushes nothing, with no decode error, and the epoch
/// stays open, so a cancel of the order is sent on it and settles.
#[test]
fn an_answer_of_a_fills_status_may_leave_more_than_its_trade() {
    let mut whole = SpecTable::new();
    whole.insert(InstrumentSpec {
        min_size: Lots::new(100).unwrap(),
        ..spec()
    });
    let place = VenueCommand::Place(NewOrder {
        post_only: true,
        ..gtc()
    });
    let traded = |envelope: &str, status: &str, quantity: &str| {
        let order = row(
            ORDER_ROW,
            &[
                ("client_order_id", Some(&quoted(&wire_cid(0)))),
                ("order_id", Some(&quoted(ORDERS[0]))),
                ("type", Some(r#""ALO""#)),
                ("status", Some(&quoted(status))),
                ("price", Some("200.5")),
                ("quantity", Some(quantity)),
                ("quantity_remaining", Some("0.8")),
            ],
        );
        Step::Frame(format!(r#"{{"{envelope}":{order}}}"#))
    };
    for (mode, make, _) in DECODING {
        let mut steps = started();
        let at = steps.len();
        steps.extend([
            Step::Encode(place.clone(), 3),
            traded("order_response", "FILLED", "0.2"),
            Step::Encode(query(ORDERS[0]), 4),
            traded("get_order_response", "FILLED", "0.2"),
            traded("get_order_response", "IOC_PARTIALLY_FILLED", "0.2"),
            Step::Deadline(4),
            Step::Encode(cancel(ORDERS[0]), 5),
            traded("order_response", "CANCELLED", "1.0"),
        ]);
        let (codec, outs, _) = run_twice_on(&whole, make, &steps);
        let outs = &outs[at..];
        assert!(sent_one(&outs[2]), "{mode}: {:?}", outs[2]);
        assert_eq!(outs[3..5], [Out::quiet(), Out::quiet()], "{mode}");
        assert_eq!(codec.counts().order_answers, 2, "{mode}");
        assert_eq!(outs[5], Out::events(vec![unknown(4)]), "{mode}");
        assert!(sent_one(&outs[6]), "{mode}: {:?}", outs[6]);
        assert_eq!(*outcome(&outs[7], 5), accepted(AckLevel::Final), "{mode}");
    }
}

/// A `get_order_response` not as documented is a decode error, in every mode that decodes: it
/// pushes nothing and the epoch stays open, so the next cancel is sent and settles. One beside
/// another private envelope, whichever comes first, is refused the same way, and neither is read.
#[test]
fn a_malformed_answer_is_a_decode_error_and_the_epoch_stays_open() {
    let bad = |changes: &[(&str, Option<&str>)]| answer_frame(changes);
    let fill = |status: &str, changes: &[(&'static str, Option<&'static str>)]| {
        let status = quoted(status);
        let traded = [
            ("status", Some(status.as_str())),
            ("quantity", Some("0.2")),
            ("quantity_remaining", Some("0.8")),
        ];
        answer_frame(&[&traded[..], changes].concat())
    };
    let wrap = |body: &str| format!(r#"{{"get_order_response":{body}}}"#);
    let both = |first: &str, second: &str| {
        let (first, second) = (first.strip_suffix('}'), second.strip_prefix('{'));
        format!("{},{}", first.unwrap(), second.unwrap())
    };
    let open = answer(0, "ACK", "0.1");
    let ended = ours("order_response", 0, "CANCELLED", "0.1");
    let malformed = [
        wrap("{}"),
        wrap("[]"),
        wrap("null"),
        wrap(r#""ACK""#),
        bad(&[("order_id", None)]),
        bad(&[("order_id", Some(r#""not-a-uuid""#))]),
        bad(&[("symbol", None)]),
        bad(&[("symbol", Some(r#""""#))]),
        bad(&[("side", None)]),
        bad(&[("side", Some(r#""HOLD""#))]),
        bad(&[("price", None)]),
        bad(&[("price", Some("0"))]),
        bad(&[("quantity", Some("0"))]),
        bad(&[("quantity", Some(r#""1.0""#))]),
        bad(&[("quantity_remaining", None)]),
        bad(&[("quantity_remaining", Some("-0.1"))]),
        bad(&[("quantity_remaining", Some("1.1"))]),
        // A fill's status frees what is left from the quantity (decision 0176), and no more.
        fill("FILLED", &[("quantity", None)]),
        fill("FILLED", &[("quantity_remaining", None)]),
        fill("IOC_PARTIALLY_FILLED", &[("quantity", Some("0"))]),
        fill(
            "IOC_PARTIALLY_FILLED",
            &[("quantity_remaining", Some("-0.8"))],
        ),
        bad(&[
            ("status", Some(r#""CANCELLED""#)),
            ("quantity", Some("0.2")),
            ("quantity_remaining", Some("0.8")),
        ]),
        bad(&[("client_order_id", Some("7"))]),
        bad(&[("trade_id", Some("7"))]),
        bad(&[("status", Some("7"))]),
        wrap(r#"{"status":"FILLED"}"#),
        wrap(r#"{"status":"MODIFIED"}"#),
        wrap(r#"{"status":"NOT_FOUND"}"#),
        wrap(r#"{"status":"NO_SUCH_ORDER","order_id":"not-a-uuid"}"#),
        both(&open, &ended),
        both(&ended, &open),
    ];
    let invalid = Out {
        result: Err(format!(
            "{:?}",
            DecodeError::Malformed("invalid QFEX private state")
        )),
        ..Out::quiet()
    };
    for (mode, make, _) in DECODING {
        let mut steps = started();
        steps.push(Step::Encode(query(ORDERS[0]), 3));
        let at = steps.len();
        steps.extend(malformed.iter().map(|frame| Step::frame(frame)));
        steps.extend([
            Step::Deadline(3),
            Step::Encode(cancel(ORDERS[0]), 4),
            pulse(0, "CANCELLED", "0.1"),
        ]);
        let (codec, outs, _) = run_twice_on(&table(), make, &steps);
        for (frame, out) in malformed.iter().zip(&outs[at..]) {
            assert_eq!(*out, invalid, "{mode}: {frame}");
        }
        let after = &outs[at + malformed.len()..];
        assert_eq!(after[0], Out::events(vec![unknown(3)]), "{mode}");
        assert!(sent_one(&after[1]), "{mode}: {:?}", after[1]);
        assert_eq!(*outcome(&after[2], 4), accepted(AckLevel::Final), "{mode}");
        assert_eq!(codec.counts().order_answers, 0, "{mode}");
        assert_eq!(codec.counts().unmapped_statuses, 0, "{mode}");
    }
}

/// Until its deadline a query counts as in flight, answered or not, beside a cancel of the same
/// order sent meanwhile, in every mode that decodes (decision 0177 items 4 and 5): a `CANCELLED`
/// accepts the cancel and ends the order, the query ending at its deadline as before; a
/// `NO_SUCH_ORDER`, which does not say which of the two it answers, gives nothing, and the cancel
/// ends `Unknown` at its own. Once the query has ended, the next cancel settles by its own reply
/// either way.
#[test]
fn a_query_in_flight_holds_back_a_cancels_no_such_order_and_not_its_cancelled() {
    let no_such = |envelope: &str| {
        let order = ORDERS[0];
        format!(r#"{{"{envelope}":{{"order_id":"{order}","status":"NO_SUCH_ORDER"}}}}"#)
    };
    for (mode, make, _) in DECODING {
        for (what, reply, ends) in [
            (
                "CANCELLED",
                ours("order_response", 0, "CANCELLED", "0.1"),
                true,
            ),
            ("NO_SUCH_ORDER", no_such("order_response"), false),
        ] {
            let say = format!("{mode}, {what}");
            let mut lines: Vec<Line> = started().into_iter().map(Always).collect();
            let at = lines.len();
            lines.extend([
                Always(Step::Encode(query(ORDERS[0]), 3)),
                Answer("the query's answer", answer(0, "ACK", "0.1")),
                Always(Step::Encode(cancel(ORDERS[0]), 4)),
                Answer("the cancel sent", answer(0, "ACK", "0.1")),
                Answer(
                    "no such order, the cancel sent",
                    no_such("get_order_response"),
                ),
                Always(Step::Frame(reply.clone())),
                Always(Step::Deadline(3)),
            ]);
            // An answered cancel has no deadline left.
            lines.extend((!ends).then(|| Always(Step::Deadline(4))));
            lines.extend([
                Always(Step::Encode(cancel(ORDERS[0]), 5)),
                Always(Step::Frame(reply)),
            ]);
            let (outs, counts) = unchanged_and_counted(&say, make, &lines);
            let [asked, sent, replied, late, unsettled @ .., again, settled] = &outs[at..] else {
                panic!("{say}: {outs:?}");
            };
            assert!(
                sent_one(asked) && sent_one(sent) && sent_one(again),
                "{say}"
            );
            assert_eq!(*late, Out::events(vec![unknown(3)]), "{say}");
            if ends {
                for (out, rpc) in [(replied, 4), (settled, 5)] {
                    assert_eq!(*outcome(out, rpc), accepted(AckLevel::Final), "{say}");
                    assert!(out.events.len() == 2 && ended(out), "{say}: {out:?}");
                }
            } else {
                assert_eq!(*replied, Out::quiet(), "{say}");
                assert_eq!(*unsettled, [Out::events(vec![unknown(4)])], "{say}");
                let outcome = outcome(settled, 5);
                assert!(
                    matches!(outcome, SubmitOutcome::Rejected(r) if r.kind == RejectKind::NotFound),
                    "{say}: {outcome:?}"
                );
            }
            let settled = (
                counts.cancels_accepted,
                counts.cancels_not_found,
                counts.replies_naming_several,
            );
            assert_eq!(settled, if ends { (2, 0, 0) } else { (0, 1, 1) }, "{say}");
        }
    }
}

/// An answer whose status is `RATE_LIMITED` is QFEX's refusal for its rate: it holds every frame
/// budget, as an `order_response` with that status does (decision 0126), in every mode that
/// decodes, and answers no query and is counted as no answer.
#[test]
fn a_rate_limited_answer_holds_every_frame_budget() {
    let limited = r#"{"get_order_response":{"status":"RATE_LIMITED"}}"#;
    for (mode, make, _) in DECODING {
        let mut steps = started();
        let at = steps.len();
        steps.extend([
            Step::Encode(query(ORDERS[0]), 3),
            Step::frame(limited),
            Step::Frame(answer(0, "RATE_LIMITED", "0.1")),
            Step::Deadline(3),
            Step::Encode(cancel(ORDERS[0]), 4),
        ]);
        let (codec, outs, _) = run_twice_on(&table(), make, &steps);
        assert_eq!(outs[at + 1], held(None), "{mode}");
        assert_eq!(outs[at + 2], held(None), "{mode}");
        assert_eq!(outs[at + 3], Out::events(vec![unknown(3)]), "{mode}");
        assert!(sent_one(&outs[at + 4]), "{mode}");
        let counts = codec.counts();
        assert_eq!((counts.rate_holds, counts.order_answers), (2, 0), "{mode}");
    }
}

/// An answer that comes while a resync's reads run is no page of it (decision 0132 item 5): the
/// resync ends as it would have. While its order pages run a query is still refused unsent, as
/// the record says, though QFEX's pages now give a query and a page each an envelope of its own;
/// once they end, one is sent, while the trades read still runs too.
#[test]
fn a_resyncs_pages_go_on_around_an_answer_and_still_refuse_a_query() {
    let open = || answer(0, "ACK", "0.1");
    for (mode, make, places) in DECODING {
        let mut lines: Vec<Line> = epoch(1).into_iter().map(Always).collect();
        lines.extend([
            Always(Step::Encode(ARM_ON, 1)),
            Always(Step::frame(&ack(ARM))),
            Always(Step::Resync(2)),
            Answer("the positions and the first page asked", open()),
            Always(Step::Encode(query(ORDERS[0]), 3)),
            Always(Step::Http {
                nth: 0,
                status: 200,
                body: FLAT.to_owned(),
            }),
            Answer("the first page still asked", open()),
            Always(Step::frame(EMPTY_PAGE)),
            Always(Step::Encode(query(ORDERS[0]), 4)),
        ]);
        let outs = unchanged_by_the_answers(mode, make, &lines);
        let [.., asked, _, ended, after] = outs.as_slice() else {
            panic!("{outs:?}");
        };
        assert_eq!(*asked, refused(NotSentReason::Backpressure), "{mode}");
        let last = ended.events.last().map(|(_, e)| e);
        assert_eq!(last, Some(&ExecEvent::ResyncEnd), "{mode}");
        assert!(sent_one(after), "{mode}: {after:?}");

        // A second epoch, whose resync reads the trades of the order left open on the first:
        // not under production_supervised, which serves one (decision 0166's fence (a)), nor
        // under production_reconnecting, whose second forgot that order (decision 0175 item 2),
        // nor where nothing is placed.
        if !places || mode == "production_supervised" || mode == "production_reconnecting" {
            continue;
        }
        let mut lines: Vec<Line> = started().into_iter().map(Always).collect();
        lines.extend([
            Always(Step::Encode(quote(0), 3)),
            Always(pulse(0, "ACK", "0.1")),
        ]);
        lines.extend(epoch(2).into_iter().map(Always));
        lines.extend([
            Always(Step::Resync(5)),
            Always(Step::Http {
                nth: 1,
                status: 200,
                body: FLAT.to_owned(),
            }),
            Always(Step::frame(EMPTY_PAGE)),
            Answer("a trades page asked", open()),
            Always(Step::Encode(query(ORDERS[0]), 6)),
            Answer("a trades page asked and a query sent", open()),
            Always(Step::frame(NO_TRADES)),
            Always(Step::Deadline(6)),
        ]);
        let outs = unchanged_by_the_answers(mode, make, &lines);
        let [.., page, asked, ended, late] = outs.as_slice() else {
            panic!("{outs:?}");
        };
        assert!(sent_one(page), "{mode}: the trades read, {page:?}");
        assert!(sent_one(asked), "{mode}: {asked:?}");
        let last = ended.events.last().map(|(_, e)| e);
        assert_eq!(last, Some(&ExecEvent::ResyncEnd), "{mode}");
        assert_eq!(*late, Out::events(vec![unknown(6)]), "{mode}");
    }
}
