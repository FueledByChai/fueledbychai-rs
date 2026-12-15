//! FBC-zvaz, decision 0177: what a `CANCELLED` says of its order's place and of the cancels of
//! ours that name the order, and what a `NO_SUCH_ORDER` does, in every mode that decodes QFEX's
//! frames. Each script runs live and replayed from its journal, which must give the same events,
//! effects and counts (`probe_harness::run_twice_on`).
//!
//! - **The place's refusal** (items 1 and 3): a post-only's `CANCELLED` carrying the
//!   `request_id` of its `ACK`, nothing filled, refuses it as a crossing one, whatever positions
//!   and cancel of ours came between, once.
//! - **A cancel** (item 2): one carrying another `request_id`, or where either frame carries
//!   none, is the order's end alone, however soon after the `ACK`, a place still provisional
//!   accepted at Final first.
//! - **Something filled** is no refusal, whatever the ids (item 1).
//! - **A reject status** echoing a place exactly refuses it after a position too, and one a
//!   `fill_response` named only until the place is final (item 3).
//! - **The cancels** (items 4 and 5): one `CANCELLED` accepts each cancel in flight of its order
//!   and no other's, a query of it in flight or not; one `NO_SUCH_ORDER` rejects the earliest
//!   sent, and none while such a query is in flight.
//!
//! Every frame, order and id here is synthetic: QFEX's captures hold one placeholder for every
//! `request_id`. `tests/supervised_session.rs` runs the same on the wire, through fbc-live's
//! link.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
mod unprobed_venue;

use fbc_core::{
    AckLevel, CancelReason, CidMatch, ExecEvent, InstrumentSpec, ItemRef, Lots, NewOrder, OpKind,
    OrderRef, OrderUpdate, Reject, RejectKind, RpcId, Side, SpecTable, SubmitOutcome, Ticks,
    VenueCommand, VenueOrderState,
};
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::{ARM, QfexExec, QfexExecCounts};
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES, PRODUCTION_RECONNECTING,
    PRODUCTION_SUPERVISED,
};

use probe_harness::{
    AAPL, ARM_ON, Out, SUB, Step, ack, cancel, cids, epoch, fill_frame, gtc, loopback, order_frame,
    position_frame, probe_on, production_loopback, query, quoted, run_twice_on, secrets, spec,
    unknown, venue_id, wire_cid, with,
};
use unprobed_venue::{unprobed, unprobed_codec};

/// Builds one mode's codec.
type Make = fn() -> QfexExec;

fn production(mode: &str) -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, mode);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

fn place_stages() -> QfexExec {
    let cfg = production_loopback(SUB);
    probe_on(&with(cfg, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES))
}

/// Every mode that decodes QFEX's frames and places, by name.
const PLACING: [(&str, Make); 5] = [
    (PRODUCTION_SUPERVISED, || production(PRODUCTION_SUPERVISED)),
    (PRODUCTION_RECONNECTING, || {
        production(PRODUCTION_RECONNECTING)
    }),
    ("no probe mode", || unprobed_codec(&unprobed(SUB))),
    ("preprod_probe", || probe_on(&loopback(SUB))),
    ("production_probe's place stages", place_stages),
];

/// The one mode that decodes and places nothing.
const UNPLACED: (&str, Make) = ("production_probe with no place key", || {
    probe_on(&production_loopback(SUB))
});

/// The venue order ids of our two orders.
const ORDERS: [&str; 2] = [
    "2f05173c-992a-426b-bcaf-6b341644bb62",
    "3a16284d-0a3b-437c-8d0b-7c452755cc73",
];

/// Two `request_id`s as QFEX writes one.
const OURS: &str = r#""0000ffff-0000-4000-8000-0000000000a1""#;
const THEIRS: &str = r#""0000ffff-0000-4000-8000-0000000000b2""#;

/// `AAPL-USD`, its smallest order 0.10, so the place stages' one size can fill in part.
fn table() -> SpecTable {
    let mut specs = SpecTable::new();
    specs.insert(InstrumentSpec {
        min_size: Lots::new(10).unwrap(),
        ..spec()
    });
    specs
}

/// Our `n`th post-only GTC buy, of 0.10 at 200.50.
fn quote(n: usize) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid: cids()[n],
        qty: Lots::new(10).unwrap(),
        post_only: true,
        ..gtc()
    })
}

/// An `order_response` of our `n`th order, `left` of its 0.10 left, its `request_id` the JSON
/// `id`, or no such member.
fn ours(n: usize, status: &str, left: &str, id: Option<&str>) -> Step {
    Step::Frame(order_frame(&[
        ("request_id", id),
        ("client_order_id", Some(&quoted(&wire_cid(n)))),
        ("order_id", Some(&quoted(ORDERS[n]))),
        ("type", Some(r#""ALO""#)),
        ("status", Some(&quoted(status))),
        ("price", Some("200.5")),
        ("quantity", Some("0.1")),
        ("quantity_remaining", Some(left)),
    ]))
}

fn acked(n: usize, id: Option<&str>) -> Step {
    ours(n, "ACK", "0.1", id)
}

fn cancelled(n: usize, left: &str, id: Option<&str>) -> Step {
    ours(n, "CANCELLED", left, id)
}

/// A `NO_SUCH_ORDER` of our `n`th order: its id, and a `request_id` no other frame carries.
fn no_such(n: usize) -> Step {
    let order = ORDERS[n];
    Step::Frame(format!(
        r#"{{"order_response":{{"request_id":"0000ffff-0000-4000-8000-0000000000c3","order_id":"{order}","status":"NO_SUCH_ORDER"}}}}"#
    ))
}

/// The account's position in the instrument, flat: what another order's change sends too.
fn position() -> Step {
    Step::Frame(position_frame(&[("position", Some("0"))]))
}

/// A `fill_response` of 0.04 of our `n`th order.
fn fill(n: usize) -> Step {
    Step::Frame(fill_frame(&[
        ("client_order_id", Some(&quoted(&wire_cid(n)))),
        ("order_id", Some(&quoted(ORDERS[n]))),
        ("side", Some(r#""BUY""#)),
        ("quantity", Some("0.04")),
    ]))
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
            body: r#"{"balance":{},"positions":[]}"#.to_owned(),
        },
        Step::frame(r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#),
    ]);
    steps
}

/// What each step of `rest` gave after [`started`] under `make`'s codec, live as replayed, and
/// what the codec counted.
fn run(make: Make, rest: Vec<Step>) -> (Vec<Out>, QfexExecCounts) {
    let mut steps = started();
    let at = steps.len();
    steps.extend(rest);
    let (codec, outs, _) = run_twice_on(&table(), make, &steps);
    (outs[at..].to_vec(), codec.counts())
}

/// The events `out` pushed, the account's position left out.
fn told(out: &Out) -> Vec<ExecEvent> {
    (out.events.iter())
        .map(|(_, e)| e.clone())
        .filter(|e| !matches!(e, ExecEvent::Position { .. }))
        .collect()
}

/// Our `n`th place, sent as `rpc`, accepted at `level`.
fn placed(rpc: u64, n: usize, level: AckLevel) -> ExecEvent {
    ExecEvent::Outcome {
        rpc: RpcId(rpc),
        item: Some(ItemRef {
            idx: 0,
            cid: Some(cids()[n]),
            vid: Some(venue_id(ORDERS[n])),
        }),
        outcome: SubmitOutcome::Accepted { ack: level },
    }
}

/// Our cancel of our `n`th order, sent as `rpc`, answered `outcome`.
fn answered(rpc: u64, n: usize, outcome: SubmitOutcome) -> ExecEvent {
    ExecEvent::Outcome {
        rpc: RpcId(rpc),
        item: Some(ItemRef {
            idx: 0,
            cid: None,
            vid: Some(venue_id(ORDERS[n])),
        }),
        outcome,
    }
}

fn accepted(rpc: u64, n: usize) -> ExecEvent {
    let ack = AckLevel::Final;
    answered(rpc, n, SubmitOutcome::Accepted { ack })
}

fn rejected(rpc: u64, n: usize) -> ExecEvent {
    let reject = Reject {
        kind: RejectKind::NotFound,
        venue_code: Some("NO_SUCH_ORDER".into()),
        raw: "NO_SUCH_ORDER".into(),
    };
    answered(rpc, n, SubmitOutcome::Rejected(reject))
}

/// QFEX's `REJECTED`, as the codec gives it.
fn rejection() -> Reject {
    Reject {
        kind: RejectKind::Other,
        venue_code: Some("REJECTED".into()),
        raw: "REJECTED".into(),
    }
}

/// Our `n`th place refused after its `ACK`, as a crossing post-only.
fn refused(n: usize) -> ExecEvent {
    ExecEvent::AsyncReject {
        target: OrderRef::Both(cids()[n], venue_id(ORDERS[n])),
        op: OpKind::Place,
        reject: Reject {
            kind: RejectKind::PostOnlyWouldCross,
            venue_code: None,
            raw: "CANCELLED".into(),
        },
    }
}

/// Our `n`th order ended by the venue with `cum` lots of it filled.
fn gone(n: usize, cum: i64) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(cids()[n])),
        vid: Some(venue_id(ORDERS[n])),
        inst: AAPL,
        side: Side::Buy,
        state: VenueOrderState::Canceled(CancelReason::Venue),
        cum_filled: Lots::new(cum).unwrap(),
        px: Some(Ticks(20_050)),
        qty: Some(Lots::new(10).unwrap()),
        post_only: Some(true),
        reduce_only: None,
    })
}

/// Whether `outs` refuse a place after its `ACK`.
fn any_refusal(outs: &[Out]) -> bool {
    (outs.iter().flat_map(|out| &out.events))
        .any(|(_, e)| matches!(e, ExecEvent::AsyncReject { .. }))
}

/// Items 1 and 3: the `CANCELLED` of a post-only carrying its `ACK`'s `request_id`, nothing
/// filled, refuses it as a crossing one before the order's update, with another order of ours
/// resting, whether none, one or two positions came since the `ACK`, and whether or not a cancel
/// of ours is in flight, which it accepts too. It refuses it once: the same frame again is an
/// update alone.
#[test]
fn a_cancelled_carrying_its_acks_request_id_refuses_the_place_whatever_came_between() {
    for (mode, make) in PLACING {
        for positions in 0..3 {
            for cancels in [false, true] {
                let say = format!("{mode}, {positions} positions, our cancel: {cancels}");
                let mut steps = vec![
                    Step::Encode(quote(1), 3),
                    acked(1, Some(THEIRS)),
                    position(),
                    Step::Encode(quote(0), 4),
                    acked(0, Some(OURS)),
                ];
                steps.extend((0..positions).map(|_| position()));
                if cancels {
                    steps.push(Step::Encode(cancel(ORDERS[0]), 5));
                }
                let at = steps.len();
                steps.extend((0..2).map(|_| cancelled(0, "0.1", Some(OURS))));
                let (outs, counts) = run(make, steps);
                assert_eq!(
                    told(&outs[4])[0],
                    placed(4, 0, AckLevel::Provisional),
                    "{say}"
                );
                for (n, out) in outs[5..5 + positions].iter().enumerate() {
                    let first = placed(4, 0, AckLevel::Final);
                    let want = if n == 0 { vec![first] } else { Vec::new() };
                    assert_eq!(told(out), want, "{say}");
                }
                let mut want = vec![refused(0)];
                want.extend(cancels.then(|| accepted(5, 0)));
                want.push(gone(0, 0));
                assert_eq!(told(&outs[at]), want, "{say}");
                assert_eq!(told(&outs[at + 1]), [gone(0, 0)], "{say}: refused once");
                let finals = 1 + u64::from(positions > 0);
                assert_eq!(
                    (counts.places_refused, counts.places_final),
                    (1, finals),
                    "{say}"
                );
                assert_eq!(counts.cancels_accepted, u64::from(cancels), "{say}");
            }
        }
    }
}

/// Item 2: a `CANCELLED` whose `request_id` is another than its `ACK`'s, or one of which carries
/// none, as a non-empty string written with no escape, is a cancel: the order's update alone,
/// right after the `ACK`, the place accepted at Final first, and after a position alike.
#[test]
fn a_cancelled_carrying_another_request_id_or_none_is_a_cancel_however_soon_it_comes() {
    let upper = OURS.to_uppercase();
    let escaped = OURS.replacen('0', r"\u0030", 1);
    let ids: [(Option<&str>, Option<&str>); 11] = [
        (Some(OURS), Some(THEIRS)),
        (Some(OURS), Some(&upper)),
        (Some(OURS), Some(&escaped)),
        (Some(&escaped), Some(&escaped)),
        (Some(OURS), None),
        (None, Some(OURS)),
        (None, None),
        (Some("null"), Some("null")),
        (Some(r#""""#), Some(r#""""#)),
        (Some("17"), Some("17")),
        (Some(OURS), Some("{}")),
    ];
    for (mode, make) in PLACING {
        for (of_ack, of_end) in ids {
            for between in [false, true] {
                let say = format!("{mode}, {of_ack:?} then {of_end:?}, a position: {between}");
                let mut steps = vec![Step::Encode(quote(0), 3), acked(0, of_ack)];
                steps.extend(between.then(position));
                steps.push(cancelled(0, "0.1", of_end));
                let (outs, counts) = run(make, steps);
                assert!(!any_refusal(&outs), "{say}");
                let mut want = vec![gone(0, 0)];
                if !between {
                    want.insert(0, placed(3, 0, AckLevel::Final));
                }
                assert_eq!(told(outs.last().unwrap()), want, "{say}");
                assert_eq!(
                    (counts.places_refused, counts.places_final),
                    (0, 1),
                    "{say}"
                );
            }
        }
    }
}

/// Item 1: with something filled, a `CANCELLED` carrying its `ACK`'s `request_id` refuses
/// nothing, before a position and after it: a `fill_response` of the order heard since its
/// `ACK`, a `FILLED` stating a part, or the `CANCELLED` itself stating one. A fill of another
/// order is none of this one's.
#[test]
fn a_place_something_filled_is_refused_by_no_cancelled() {
    let part = || ours(0, "FILLED", "0.06", Some(THEIRS));
    let ids = Some(OURS);
    for (mode, make) in PLACING {
        // The production modes' cancels state no filled part (decisions 0166 and 0175).
        let production = [PRODUCTION_SUPERVISED, PRODUCTION_RECONNECTING].contains(&mode);
        let stated = if production { 0 } else { 4 };
        for between in [false, true] {
            for (what, before, left, cum, filled) in [
                ("a fill heard", vec![fill(0)], "0.1", 0, true),
                ("a part stated filled", vec![part()], "0.1", 0, true),
                ("a part stated by the end", vec![], "0.06", stated, true),
                ("another order's fill", vec![fill(1)], "0.1", 0, false),
            ] {
                let say = format!("{mode}, {what}, a position: {between}");
                let mut steps = vec![Step::Encode(quote(0), 3), acked(0, ids)];
                steps.extend(between.then(position));
                steps.extend(before);
                steps.push(cancelled(0, left, ids));
                let (outs, counts) = run(make, steps);
                assert_eq!(any_refusal(&outs), !filled, "{say}: {outs:#?}");
                let finals = (outs.iter().flat_map(told))
                    .filter(|e| *e == placed(3, 0, AckLevel::Final))
                    .count();
                let passed = usize::from(between || filled);
                assert_eq!(finals, passed, "{say}: accepted at Final once");
                let last = told(outs.last().unwrap());
                assert_eq!(last.last(), Some(&gone(0, cum)), "{say}");
                let counts = (counts.places_refused, counts.places_final);
                assert_eq!(counts, (u64::from(!filled), passed as u64), "{say}");
            }
        }
    }
}

/// Item 3: a reject status echoing a place exactly refuses it, a position since its `ACK` or not.
/// One a `fill_response` named is refused so only until it is final, and one an executed status
/// named is not: the status then answers no place, and is told as such.
#[test]
fn a_reject_status_refuses_a_place_until_it_is_final_with_something_filled() {
    let part = || ours(0, "FILLED", "0.06", Some(THEIRS));
    let refused = || ExecEvent::AsyncReject {
        target: OrderRef::Both(cids()[0], venue_id(ORDERS[0])),
        op: OpKind::Place,
        reject: rejection(),
    };
    let unmatched = || ExecEvent::UncorrelatedError(rejection());
    for (mode, make) in PLACING {
        for (what, between, want) in [
            ("nothing between", vec![], refused()),
            ("a position", vec![position()], refused()),
            ("a fill", vec![fill(0)], refused()),
            ("a position, a fill", vec![position(), fill(0)], unmatched()),
            ("a fill, a position", vec![fill(0), position()], unmatched()),
            ("a part stated filled", vec![part()], unmatched()),
        ] {
            let say = format!("{mode}, {what}");
            let mut steps = vec![Step::Encode(quote(0), 3), acked(0, Some(OURS))];
            steps.extend(between);
            steps.push(ours(0, "REJECTED", "0.1", Some(OURS)));
            let (outs, counts) = run(make, steps);
            let matched = u64::from(want == refused());
            assert_eq!(told(outs.last().unwrap()), [want], "{say}");
            assert_eq!(
                (counts.places_refused, counts.rejects_unmatched),
                (matched, 1 - matched),
                "{say}"
            );
        }
    }
}

/// Item 3: a place is held for its refusal until its epoch ends, no longer: on the next one the
/// same `CANCELLED` is the order's update alone, though no position had come. Each mode but
/// `production_supervised`, which serves one epoch.
#[test]
fn a_new_epoch_forgets_what_an_ack_carried() {
    for (mode, make) in PLACING {
        if mode == PRODUCTION_SUPERVISED {
            continue;
        }
        for between in [false, true] {
            let mut steps = vec![Step::Encode(quote(0), 3), acked(0, Some(OURS))];
            steps.extend(between.then(position));
            steps.extend(epoch(2));
            steps.push(cancelled(0, "0.1", Some(OURS)));
            let (outs, counts) = run(make, steps);
            assert_eq!(told(outs.last().unwrap()), [gone(0, 0)], "{mode}");
            assert_eq!(counts.places_refused, 0, "{mode}");
        }
    }
}

/// Item 4: one `CANCELLED` accepts at Final each cancel in flight that names its order, in the
/// order sent, each under its own request, before the order's update, and no cancel of another
/// order; the query of the order in flight beside them, when there is one, goes on to its
/// deadline. QFEX's `NO_SUCH_ORDER` behind it then answers nothing (item 5).
#[test]
fn one_cancelled_accepts_every_cancel_in_flight_of_its_order_and_no_other() {
    for (mode, make) in PLACING.into_iter().chain([UNPLACED]) {
        for queried in [false, true] {
            let say = format!("{mode}, a query in flight: {queried}");
            let mut steps = vec![
                Step::Encode(cancel(ORDERS[0]), 3),
                Step::Encode(cancel(ORDERS[1]), 4),
            ];
            steps.extend(queried.then(|| Step::Encode(query(ORDERS[0]), 5)));
            steps.push(Step::Encode(cancel(ORDERS[0]), 6));
            let at = steps.len();
            steps.extend([
                cancelled(0, "0.1", Some(THEIRS)),
                no_such(0),
                no_such(1),
                Step::Deadline(5),
            ]);
            let steps = if queried {
                steps
            } else {
                steps[..at + 3].to_vec()
            };
            let (outs, counts) = run(make, steps);
            let want = [accepted(3, 0), accepted(6, 0), gone(0, 0)];
            assert_eq!(told(&outs[at]), want, "{say}");
            assert_eq!(outs[at + 1], Out::quiet(), "{say}");
            assert_eq!(told(&outs[at + 2]), [rejected(4, 1)], "{say}");
            if queried {
                assert_eq!(told(&outs[at + 3]), [unknown(5)], "{say}");
            }
            assert_eq!(
                (
                    counts.cancels_accepted,
                    counts.cancels_not_found,
                    counts.replies_naming_several
                ),
                (2, 1, 0),
                "{say}"
            );
        }
    }
}

/// Item 5: each `NO_SUCH_ORDER` rejects the earliest sent of the cancels in flight that name its
/// order, so two reject the two, one each, and a third nothing; a `CANCELLED` after the first
/// accepts the one left. While a query of the order is in flight too it settles none, counted,
/// and a `CANCELLED` still accepts them both.
#[test]
fn each_no_such_order_rejects_the_earliest_cancel_of_its_order() {
    let two = || {
        vec![
            Step::Encode(cancel(ORDERS[0]), 3),
            Step::Encode(cancel(ORDERS[0]), 4),
        ]
    };
    let settled = |c: QfexExecCounts| {
        (
            c.cancels_accepted,
            c.cancels_not_found,
            c.replies_naming_several,
        )
    };
    let end = || cancelled(0, "0.1", Some(THEIRS));
    for (mode, make) in PLACING.into_iter().chain([UNPLACED]) {
        let mut steps = two();
        steps.extend([no_such(0), no_such(0), no_such(0)]);
        let (outs, counts) = run(make, steps);
        assert_eq!(told(&outs[2]), [rejected(3, 0)], "{mode}");
        assert_eq!(told(&outs[3]), [rejected(4, 0)], "{mode}");
        assert_eq!(outs[4], Out::quiet(), "{mode}");
        assert_eq!(settled(counts), (0, 2, 0), "{mode}");

        let mut steps = two();
        steps.extend([no_such(0), end()]);
        let (outs, counts) = run(make, steps);
        assert_eq!(told(&outs[2]), [rejected(3, 0)], "{mode}");
        assert_eq!(told(&outs[3]), [accepted(4, 0), gone(0, 0)], "{mode}");
        assert_eq!(settled(counts), (1, 1, 0), "{mode}");

        let mut steps = two();
        steps.extend([Step::Encode(query(ORDERS[0]), 5), no_such(0), end()]);
        let (outs, counts) = run(make, steps);
        assert_eq!(outs[3], Out::quiet(), "{mode}");
        let want = [accepted(3, 0), accepted(4, 0), gone(0, 0)];
        assert_eq!(told(&outs[4]), want, "{mode}");
        assert_eq!(settled(counts), (2, 0, 1), "{mode}");
    }
}
