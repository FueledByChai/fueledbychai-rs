//! What an order that ends with no final fill count from the venue may have filled unheard
//! (decision 0187): an order ended Lost by absence, Lost by a tombstone refused as already ended,
//! or Canceled by a tombstone accepted is kept, counting on the inventory cap and every other
//! sum of exposure the most the venue could have filled less the fills counted, while its
//! resting quantity is zero. The Unknown ladder stamps an absence and plans a query of each kept
//! order, the first the venue's lag bound after the stamp, then each maximum time unknown after
//! the last, never while one is awaited, by client id alone when an amend unanswered, or
//! confirmed naming no new id, may have moved its venue id; a query planned before it ended is
//! none of its unless reported sent after a pass planned its own and before that one's report,
//! the registry telling an order's queries apart by the order of their reports alone. Only an
//! answer showing the order ended with its cumulative fill (under a venue id it never held,
//! when an amend may have moved its id), or its fills heard up to the most it may have filled,
//! releases it: no order event after its end, snapshot, position check or time does, but a
//! resync showing an order ended Lost open again registers it live (decision 0108).
//! `Registry::held_unheard` names what is kept.

#[path = "common/arm.rs"]
mod arm;
mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::{cid, fill, fill_id, lots, order_caps, placement, rejected, vid};
use fbc_core::{
    AckLevel, AmendAck, AmendCaps, AmendQty, CancelReason, ChosenRef, CidMatch, ClientOrderId,
    ExchNs, ExchTsKind, FillEvent, FillIdent, InstrumentId, ItemRef, Lots, MonoNs, NewOrder,
    NotSentReason, OrderCaps, OrderRef, QueryAnswer, QueryOrder, RefKind, Reject, RejectKind,
    RpcId, Side, SignedLots, SnapshotReads, SnapshotSource, SubmitOutcome, Support, TagSet,
    TerminalHint, Ticks, VenueOrderSnapshot, VenueOrderState, WallNs,
};
use fbc_oms::{
    Admission, CapRefusal, ControlCommand, ExitRefusal, FillApplied, FillLedger, FillRouted,
    FillTime, HeldUnheard, LadderConfig, LadderPlan, LadderResolution, Leases, LedgerConfig,
    MarketCapsConfig, OmsError, OrdState, OrderKey, OrderOp, OutcomeApplied, PositionCheck,
    PreTradeCaps, Registry, ResyncReport, ResyncSnapshot, StateRefusal, TerminalKind,
};

const INST: InstrumentId = InstrumentId::new(1);
const OTHER: InstrumentId = InstrumentId::new(2);
/// The owner's first test values, in lots of $1: a $50 inventory cap and one $11 L0 order.
const CAP: i64 = 50;
const L0: i64 = 11;
/// A resting cap an L0 order and a bid of `FREED` together pass, and a bid of `CAP - L0`
/// alone does not.
const RESTING: i64 = 45;
/// A bid the resting cap refuses while an L0 order rests, and admits once it no longer does.
const FREED: i64 = 35;
/// A resting cap no order of these tests reaches.
const WIDE: i64 = 1_000_000;
/// The venue's declared snapshot lag bound (decision 0109).
const LAG: Duration = Duration::from_millis(500);
/// The ladder's intent timeout and maximum time unknown ([`cfg`]).
const INTENT: Duration = Duration::from_millis(100);
const MAX_UNKNOWN: Duration = Duration::from_secs(1);
/// When the ladder's tombstone answer arrives: the ending's stamp for both tombstone endings.
const TOMBSTONE_ANSWERED: u64 = 1_030;
/// When the ladder pass after an absence runs: the absence's stamp.
const ABSENCE_STAMPED: u64 = 700;

/// `n` milliseconds on the shard's monotonic clock.
fn at(n: u64) -> MonoNs {
    MonoNs(n * 1_000_000)
}

/// `n` milliseconds on the wall clock.
fn wall(n: i64) -> WallNs {
    WallNs(n * 1_000_000)
}

/// `t` plus `d`, less `less` nanoseconds.
fn after(t: MonoNs, d: Duration, less: u64) -> MonoNs {
    MonoNs(t.0 + u64::try_from(d.as_nanos()).unwrap() - less)
}

/// `stamp` plus the lag bound, less `less` nanoseconds.
fn due(stamp: MonoNs, less: u64) -> MonoNs {
    after(stamp, LAG, less)
}

/// The consumer's numbers: escalation after 100 ms, no settle of its own (the venue's lag bound
/// governs), a tombstone a second after the order went on the ladder, Lost on one absence.
fn cfg() -> LadderConfig {
    LadderConfig::new(INTENT, Duration::ZERO, MAX_UNKNOWN, 1).unwrap()
}

/// A venue like the one the ticket's case needs: a trustworthy snapshot read in separate
/// requests, lagging by up to `LAG`, served on demand, cancels naming a client id, so the
/// ladder tombstones, and queries naming the venue id alone.
fn venue() -> OrderCaps {
    let caps = OrderCaps {
        cancel_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
        snapshot_source: SnapshotSource::Trustworthy,
        snapshot_reads: SnapshotReads::Separate,
        snapshot_lag_bound: LAG,
        resync_on_demand: Support::Native,
        ..order_caps()
    };
    assert_eq!(caps.query_refs, TagSet::of(&[RefKind::Venue]));
    caps
}

/// [`venue`] amending price and total by venue id, keeping it, partly filled orders included,
/// an amend stating `semantics`.
fn amending(semantics: AmendQty) -> OrderCaps {
    OrderCaps {
        amend: Some(AmendCaps {
            refs: TagSet::of(&[RefKind::Venue]),
            price: true,
            qty: true,
            flags: false,
            when_partially_filled: true,
            reject_keeps_original: true,
            keeps_venue_id: true,
            ack: AmendAck::ReplacedEvent,
            qty_semantics: semantics,
            keeps_priority: None,
        }),
        ..venue()
    }
}

fn key() -> OrderKey {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    OrderKey {
        venue: None,
        ingest: NEXT.fetch_add(1, Ordering::Relaxed),
    }
}

/// A registry under the inventory cap `CAP` and the resting cap `resting` on `INST` and
/// `OTHER`, seeded at `positions` and Started on both.
fn quoting_at(resting: i64, positions: &[(InstrumentId, i64)]) -> Registry {
    let market = MarketCapsConfig {
        inventory: Some(lots(CAP)),
        resting: Some(lots(resting)),
    };
    let caps = PreTradeCaps::new()
        .with_market(INST, market)
        .unwrap()
        .with_market(OTHER, market)
        .unwrap();
    let mut reg = arm::named(Registry::with_caps(caps));
    arm::seed(&mut reg, positions);
    arm::start(&mut reg, INST);
    arm::start(&mut reg, OTHER);
    reg
}

/// [`quoting_at`] with the resting cap `RESTING`, both markets flat.
fn quoting() -> Registry {
    quoting_at(RESTING, &[(INST, 0), (OTHER, 0)])
}

/// [`quoting_at`] with a resting cap no order reaches, both markets flat.
fn quoting_wide() -> Registry {
    quoting_at(WIDE, &[(INST, 0), (OTHER, 0)])
}

fn item(c: ClientOrderId, v: Option<&str>) -> ItemRef {
    ItemRef {
        idx: 0,
        cid: Some(c),
        vid: v.map(vid),
    }
}

fn accepted() -> SubmitOutcome {
    SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    }
}

fn refused_ended() -> SubmitOutcome {
    SubmitOutcome::Rejected(Reject {
        kind: RejectKind::AlreadyTerminal(TerminalHint::Unspecified),
        venue_code: None,
        raw: "already closed".into(),
    })
}

/// Places `order` (admitted), sends it at 10 ms (wall 10 ms) and acknowledges it at 11 ms under
/// the venue id `v`: Open.
fn open(reg: &mut Registry, order: NewOrder, v: &str) -> ClientOrderId {
    let c = order.cid;
    arm::place_issued(reg, order);
    reg.placement_sent(c, at(10), wall(10)).unwrap();
    reg.on_outcome(c, OrderOp::Place, &item(c, Some(v)), &accepted(), at(11))
        .unwrap();
    assert_eq!(reg.get(c).unwrap().state(), OrdState::Open);
    c
}

/// [`open`], then the cancel of it sent under `rpc` at 20 ms, which goes unanswered at 25 ms:
/// the order rests, on the Unknown ladder.
fn on_ladder(reg: &mut Registry, order: NewOrder, v: &str, rpc: RpcId) -> ClientOrderId {
    let c = open(reg, order, v);
    reg.cancel_sent(c, rpc, at(20)).unwrap();
    unanswered(reg, c, OrderOp::Cancel(rpc));
    c
}

/// `op` on `c` goes unanswered at 25 ms: the order is on the Unknown ladder.
fn unanswered(reg: &mut Registry, c: ClientOrderId, op: OrderOp) {
    reg.on_outcome(c, op, &item(c, None), &SubmitOutcome::Unknown, at(25))
        .unwrap();
    assert!(
        reg.get(c).unwrap().unknown_since().is_some(),
        "on the ladder"
    );
}

/// Our bid of `L0` on `INST` at 100, on the ladder ([`on_ladder`]).
fn bid_on_ladder(reg: &mut Registry) -> ClientOrderId {
    on_ladder(reg, placement(cid(), 100, L0), "v-bid", RpcId(1))
}

/// A bid of `qty` on `INST` under a fresh client id.
fn bid(qty: i64) -> NewOrder {
    placement(cid(), 100, qty)
}

/// Whether `reg` admits `order`, judged as a place is and then reported not sent, so it ends
/// never sent and counts on neither cap afterwards.
fn admits(reg: &mut Registry, order: NewOrder) -> Result<(), OmsError> {
    let cmd = reg.place(order)?;
    assert!(reg.place_not_submitted(cmd, NotSentReason::Disconnected));
    Ok(())
}

fn inventory_capped(inst: InstrumentId, side: Side, worst: i64) -> OmsError {
    OmsError::Capped(CapRefusal::InventoryCap {
        inst,
        side,
        worst: Some(lots(worst)),
        cap: lots(CAP),
    })
}

fn resting_capped(resting: i64) -> OmsError {
    OmsError::Capped(CapRefusal::RestingCap {
        inst: INST,
        side: Side::Buy,
        resting: Some(lots(resting)),
        cap: lots(RESTING),
    })
}

/// The bid side's room under the inventory cap is exactly `room`: a bid of `room + 1` is past
/// it, by the worst case `worst_past`, and one of `room` passes it (on a resting cap no order
/// reaches).
fn bid_room(reg: &mut Registry, room: i64, worst_past: i64, why: &str) {
    assert_eq!(
        admits(reg, bid(room + 1)),
        Err(inventory_capped(INST, Side::Buy, worst_past)),
        "{why}"
    );
    assert_eq!(admits(reg, bid(room)), Ok(()), "{why}");
}

/// A snapshot requested at `req`, its watermark the same number on the wall clock, of `orders`
/// and these positions.
fn snapshot_of(
    req: MonoNs,
    orders: Vec<VenueOrderSnapshot>,
    positions: &[(InstrumentId, i64)],
) -> ResyncSnapshot {
    ResyncSnapshot {
        watermark: WallNs(i64::try_from(req.0).unwrap()),
        requested_at: req,
        orders,
        positions: positions.iter().map(|&(m, p)| (m, SignedLots(p))).collect(),
    }
}

/// [`snapshot_of`] showing no order.
fn snapshot(req: MonoNs, positions: &[(InstrumentId, i64)]) -> ResyncSnapshot {
    snapshot_of(req, Vec::new(), positions)
}

/// Which resync applies a snapshot: an epoch's own or one the consumer asked mid-epoch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Read {
    Own,
    OnDemand,
}

const READS: [Read; 2] = [Read::Own, Read::OnDemand];

/// Applies `snap` through the resync `how` names, on the venue `caps` describe.
fn read_on(reg: &mut Registry, how: Read, caps: &OrderCaps, snap: &ResyncSnapshot) -> ResyncReport {
    match how {
        Read::Own => reg.resync(&cfg(), caps, snap, key()),
        Read::OnDemand => reg.resync_on_demand(&cfg(), caps, snap, key()),
    }
    .unwrap()
}

/// [`read_on`] on [`venue`].
fn read(reg: &mut Registry, how: Read, snap: &ResyncSnapshot) -> ResyncReport {
    read_on(reg, how, &venue(), snap)
}

/// The position check `report` holds for `inst`.
fn check_of(report: &ResyncReport, inst: InstrumentId) -> PositionCheck {
    *report
        .checks
        .iter()
        .find(|check| match check {
            PositionCheck::Agrees { inst: i, .. } | PositionCheck::Desync { inst: i, .. } => {
                *i == inst
            }
            PositionCheck::Stale(i) | PositionCheck::Unsettled(i) => *i == inst,
        })
        .expect("a check of the market")
}

fn agrees(inst: InstrumentId, position: i64) -> PositionCheck {
    PositionCheck::Agrees {
        inst,
        position: SignedLots(position),
    }
}

/// The three endings that carry no final fill count from the venue (decision 0187).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Ending {
    /// Lost by absence from a trustworthy snapshot.
    Absence,
    /// Lost by a tombstone refused as already ended.
    TombstoneRefused,
    /// Canceled by a tombstone accepted for good.
    TombstoneAccepted,
}

const ENDINGS: [Ending; 3] = [
    Ending::Absence,
    Ending::TombstoneRefused,
    Ending::TombstoneAccepted,
];

impl Ending {
    /// The state the ending leaves the order in.
    fn state(self) -> OrdState {
        OrdState::Terminal(match self {
            Ending::Absence | Ending::TombstoneRefused => TerminalKind::Lost,
            Ending::TombstoneAccepted => TerminalKind::Canceled(CancelReason::Requested),
        })
    }
}

/// Ends `c`, on the ladder since 25 ms on `INST`, as `ending` says, on the venue `caps`
/// describe, while the venue's position on `INST` is `venue_pos` (a fill of it unheard
/// included): an absence through a read of kind `how` requested at 600 ms (its watermark
/// 600 ms, past the order's send plus the lag bound), leaving it unstamped; a tombstone sent at
/// 1,026 ms and answered at 1,030 ms, its stamp.
fn end_unstamped_on(
    reg: &mut Registry,
    caps: &OrderCaps,
    c: ClientOrderId,
    (ending, how): (Ending, Read),
    venue_pos: i64,
) {
    let lost_before = reg.lost();
    match ending {
        Ending::Absence => {
            let report = read_on(reg, how, caps, &snapshot(at(600), &[(INST, venue_pos)]));
            assert_eq!(report.ladder.lost, vec![c], "{ending:?} {how:?}");
        }
        Ending::TombstoneRefused | Ending::TombstoneAccepted => {
            let plan = reg.ladder(&cfg(), caps, at(1_025));
            assert!(plan.tombstones.iter().any(|(t, _)| *t == c), "{plan:?}");
            drop(plan);
            assert_eq!(reg.tombstone_sent(c, RpcId(9), at(1_026)), Ok(true));
            let answer = if ending == Ending::TombstoneRefused {
                refused_ended()
            } else {
                accepted()
            };
            assert_eq!(
                reg.on_outcome(
                    c,
                    OrderOp::Cancel(RpcId(9)),
                    &item(c, None),
                    &answer,
                    at(TOMBSTONE_ANSWERED)
                ),
                Ok(OutcomeApplied::TombstoneResolved)
            );
        }
    }
    assert_eq!(reg.get(c).unwrap().state(), ending.state(), "{ending:?}");
    let lost = u64::from(ending != Ending::TombstoneAccepted);
    assert_eq!(
        reg.lost(),
        lost_before + lost,
        "{ending:?}: counted as before"
    );
}

/// [`end_unstamped_on`] on [`venue`].
fn end_unstamped(reg: &mut Registry, c: ClientOrderId, ending: Ending, how: Read, venue_pos: i64) {
    end_unstamped_on(reg, &venue(), c, (ending, how), venue_pos);
}

/// [`end_unstamped_on`], then, for an absence, the ladder pass at `ABSENCE_STAMPED` that stamps
/// it and, the lag bound not yet past, plans no query of it; the ending's stamp.
fn end_on(
    reg: &mut Registry,
    caps: &OrderCaps,
    c: ClientOrderId,
    (ending, how): (Ending, Read),
    venue_pos: i64,
) -> MonoNs {
    end_unstamped_on(reg, caps, c, (ending, how), venue_pos);
    match ending {
        Ending::Absence => {
            let plan = reg.ladder(&cfg(), caps, at(ABSENCE_STAMPED));
            assert_eq!(asked(&plan, c), None, "not queried at its own stamp");
            at(ABSENCE_STAMPED)
        }
        Ending::TombstoneRefused | Ending::TombstoneAccepted => at(TOMBSTONE_ANSWERED),
    }
}

/// [`end_on`] on [`venue`].
fn end(reg: &mut Registry, c: ClientOrderId, ending: Ending, how: Read, venue_pos: i64) -> MonoNs {
    end_on(reg, &venue(), c, (ending, how), venue_pos)
}

/// The query `plan` holds for `c`, if any.
fn asked(plan: &LadderPlan, c: ClientOrderId) -> Option<QueryOrder> {
    plan.queries.iter().find_map(|(q, cmd)| match cmd {
        ControlCommand::Query(query) if *q == c => Some(query.clone()),
        _ => None,
    })
}

/// Whether the ladder's pass at `now` plans a query of `c`.
fn plans(reg: &mut Registry, c: ClientOrderId, now: MonoNs) -> bool {
    asked(&reg.ladder(&cfg(), &venue(), now), c).is_some()
}

/// The query of our bid `c` acknowledged under `v` the ladder plans: by both ids, its venue id
/// the reference the venue's queries take.
fn query_of_bid(c: ClientOrderId, v: &str) -> QueryOrder {
    QueryOrder {
        target: OrderRef::Both(c, vid(v)),
        inst: INST,
        placement_nonce: None,
    }
}

/// Runs the ladder's pass at `now`, which plans the query of our bid `c` (venue id `v-bid`),
/// and records it sent under `rpc`.
fn ask(reg: &mut Registry, c: ClientOrderId, now: MonoNs, rpc: RpcId) {
    let plan = reg.ladder(&cfg(), &venue(), now);
    assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{plan:?}");
    reg.query_sent(c, rpc).unwrap();
    assert!(reg.awaits_query(rpc));
}

/// Our bid `c` of `L0` on `INST` as the venue shows it under `v`, in `state` with `cum` filled.
fn shown(c: ClientOrderId, v: &str, state: VenueOrderState, cum: i64) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(c)),
        vid: vid(v),
        inst: INST,
        side: Side::Buy,
        state,
        px: Some(Ticks(100)),
        qty: lots(L0),
        cum_filled: lots(cum),
        post_only: None,
        reduce_only: None,
    }
}

/// The answer to our query `rpc` of the bid `c` (venue id `v-bid`), the venue showing `found`.
fn answer(rpc: RpcId, c: ClientOrderId, found: Option<VenueOrderSnapshot>) -> QueryAnswer {
    QueryAnswer::new(rpc, OrderRef::Both(c, vid("v-bid")), found).unwrap()
}

/// What `Registry::held_unheard` names for our bid `c` keeping `qty`.
fn held_bid(c: ClientOrderId, qty: i64) -> HeldUnheard {
    HeldUnheard {
        cid: c,
        inst: INST,
        side: Side::Buy,
        qty: lots(qty),
    }
}

fn ledger() -> FillLedger {
    FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3_600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap()
}

/// A fill of `qty` on `side` of our order `c` (venue id `v`), named `fid`, bringing the order's
/// cumulative fill to `cum`.
fn fill_on(c: ClientOrderId, side: Side, v: &str, fid: &str, (qty, cum): (i64, i64)) -> FillEvent {
    let ident = FillIdent::Venue {
        fill: fill_id(fid),
        vid: Some(vid(v)),
        cum_after: Some(lots(cum)),
    };
    fill(Some(c), ident, side, qty, false)
}

/// A buy fill of `qty` of our order `c` (venue id `v`), named `fid`, bringing the order's
/// cumulative fill to `cum`.
fn order_fill(c: ClientOrderId, v: &str, fid: &str, qty: i64, cum: i64) -> FillEvent {
    fill_on(c, Side::Buy, v, fid, (qty, cum))
}

/// Hands `f`, timed `time`, to `l` arriving at `now` and applies it.
fn apply(
    reg: &mut Registry,
    l: &mut FillLedger,
    f: &FillEvent,
    time: Option<FillTime>,
    now: MonoNs,
) -> FillRouted {
    match l.admit(f, time, now) {
        Admission::Apply(a) => reg.apply_fill(a).unwrap(),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

/// Whether the inventory on `INST` and our bid `c`'s fills counted are `inventory` and
/// `cum_fills`, and its exposure `exposure`.
fn counted(reg: &Registry, c: ClientOrderId, (inventory, cum_fills, exposure): (i64, i64, i64)) {
    assert_eq!(reg.inventory(INST), SignedLots(inventory));
    let rec = reg.get(c).unwrap();
    assert_eq!(
        (rec.cum_fills(), rec.exposure()),
        (lots(cum_fills), lots(exposure))
    );
}

// ---- kept on the inventory cap, freed on the resting cap ----

#[test]
fn each_ending_filled_unheard_still_refuses_what_the_inventory_cap_refuses_with_the_fill_counted() {
    for ending in ENDINGS {
        for how in READS {
            let mut reg = quoting();
            let c = bid_on_ladder(&mut reg);
            // Resting in full on the ladder: the resting cap refuses a bid of 35 (11 + 35).
            assert_eq!(
                admits(&mut reg, bid(FREED)),
                Err(resting_capped(L0 + FREED))
            );
            // The order fills whole, and nobody hears the fill: the venue's position is L0, the
            // inventory holds none of it.
            let stamp = end(&mut reg, c, ending, how, L0);
            let rec = reg.get(c).unwrap();
            assert!(rec.state().is_terminal());
            assert_eq!(
                (rec.resting(), rec.exposure(), rec.cum_fills()),
                (lots(0), lots(L0), lots(0)),
                "{ending:?} {how:?}"
            );
            assert_eq!(reg.inventory(INST), SignedLots(0));
            assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(0)));
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)]);
            // A snapshot of that read kind, the lag bound after the stamp, shows the fill in
            // the venue's position: a desync, which releases nothing.
            let report = read(&mut reg, how, &snapshot(due(stamp, 0), &[(INST, L0)]));
            assert_eq!(
                check_of(&report, INST),
                PositionCheck::Desync {
                    inst: INST,
                    venue: SignedLots(L0),
                    ledger: Some(SignedLots(0)),
                },
                "{ending:?} {how:?}"
            );
            // The worst case on the bid side counts the fill: 11 + 40 is past the cap of 50.
            assert_eq!(
                admits(&mut reg, bid(40)),
                Err(inventory_capped(INST, Side::Buy, L0 + 40)),
                "{ending:?} {how:?}"
            );
            assert_eq!(
                admits(&mut reg, bid(CAP - L0)),
                Ok(()),
                "{ending:?} {how:?}"
            );
            // The venue no longer holds the order: the resting cap is freed.
            assert_eq!(admits(&mut reg, bid(FREED)), Ok(()), "{ending:?} {how:?}");
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)]);
        }
    }
}

#[test]
fn the_tickets_case_a_buy_of_11_filled_unheard_ends_lost_and_a_place_of_50_is_refused() {
    // Decision 0187's context: our bid of 11 rests, its cancel goes unanswered, it fills while
    // the stream is dead, and an on-demand resync read long after leaves it out: Lost. A place
    // of 50 under an inventory cap of 50 is refused, its worst case 61, until the fill is heard
    // or the answer to a query of the order states it.
    let mut reg = quoting_wide();
    let c = bid_on_ladder(&mut reg);
    let report = read(
        &mut reg,
        Read::OnDemand,
        &snapshot(at(60_000), &[(INST, L0)]),
    );
    assert!(report.on_demand);
    assert_eq!(report.ladder.lost, vec![c]);
    assert_eq!(
        check_of(&report, INST),
        PositionCheck::Desync {
            inst: INST,
            venue: SignedLots(L0),
            ledger: Some(SignedLots(0)),
        }
    );
    assert_eq!(
        reg.get(c).unwrap().state(),
        OrdState::Terminal(TerminalKind::Lost)
    );
    assert_eq!(
        admits(&mut reg, bid(50)),
        Err(inventory_capped(INST, Side::Buy, 61))
    );
}

#[test]
fn exits_admission_counts_a_reducing_order_kept_unheard() {
    // Long 20; our reduce-only offer of 11 is lost filled unheard (the venue holds 9). In Exit,
    // an offer of 10 with it counted would take the position past zero (11 + 10 > 20): refused;
    // one of 9 is admitted (decision 0063 rule 4, 0187 item 1).
    let mut reg = quoting_at(WIDE, &[(INST, 20), (OTHER, 0)]);
    let offer = |qty: i64| NewOrder {
        side: Side::Sell,
        reduce_only: true,
        reducing: true,
        ..placement(cid(), 101, qty)
    };
    let c = on_ladder(&mut reg, offer(L0), "v-offer", RpcId(1));
    let report = read(&mut reg, Read::Own, &snapshot(at(600), &[(INST, 20 - L0)]));
    assert_eq!(report.ladder.lost, vec![c]);
    reg.flatten(INST, Leases::none()).unwrap();
    assert_eq!(
        admits(&mut reg, offer(10)),
        Err(OmsError::State(StateRefusal::Exit(
            ExitRefusal::CrossesZero {
                inst: INST,
                side: Side::Sell,
                total: Some(lots(L0 + 10)),
                position: lots(20),
            }
        )))
    );
    assert_eq!(admits(&mut reg, offer(9)), Ok(()));
}

#[test]
fn each_ending_keeps_the_larger_total_of_an_amend_in_flight_as_it_ended() {
    // Our bid of 11 is amended to a total of 20 and the amend goes unanswered: the venue may
    // hold 20, all of which may fill. Ending the order clears the amend from its record, but
    // what it keeps is still 20: a bid of 31 is past the cap (20 + 31), one of 30 is not.
    let caps = amending(AmendQty::TotalIncludingFilled);
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = open(&mut reg, bid_with(L0), "v-bid");
        let amend = reg
            .live(c)
            .unwrap()
            .amend(&caps, Ticks(101), lots(20), false)
            .unwrap();
        drop(amend);
        assert!(
            reg.amend_sent(c, Ticks(101), lots(20), RpcId(3), at(20))
                .unwrap()
        );
        unanswered(&mut reg, c, OrderOp::Amend(RpcId(3)));
        assert_eq!(reg.get(c).unwrap().exposure(), lots(20));
        let stamp = end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
        assert_eq!(reg.held_unheard(), vec![held_bid(c, 20)], "{ending:?}");
        // The venue keeps the order's venue id through an amend: asked about by both ids.
        let plan = reg.ladder(&cfg(), &caps, due(stamp, 0));
        assert_eq!(
            asked(&plan, c),
            Some(query_of_bid(c, "v-bid")),
            "{ending:?}"
        );
        bid_room(&mut reg, CAP - 20, CAP + 1, &format!("{ending:?}"));
    }
}

/// A bid of `qty` on `INST` at 100 under a fresh client id.
fn bid_with(qty: i64) -> NewOrder {
    placement(cid(), 100, qty)
}

#[test]
fn each_ending_keeps_the_wire_of_a_remaining_quantity_amend_and_the_venues_larger_count() {
    // Our bid of 11, nothing filled, amended to a total of 10 on a venue whose amend states the
    // quantity still to fill: the wire carries 10, which the venue may rest whole on top of
    // whatever filled first (decision 0064). Unanswered, then ended: it keeps 11 + 10.
    let caps = amending(AmendQty::Remaining);
    for ending in ENDINGS {
        let why = format!("{ending:?}");
        let mut reg = quoting_wide();
        let c = open(&mut reg, bid_with(L0), "v-bid");
        let amend = reg
            .live(c)
            .unwrap()
            .amend(&caps, Ticks(101), lots(10), false)
            .unwrap();
        drop(amend);
        assert!(
            reg.amend_sent(c, Ticks(101), lots(10), RpcId(3), at(20))
                .unwrap()
        );
        unanswered(&mut reg, c, OrderOp::Amend(RpcId(3)));
        assert_eq!(reg.get(c).unwrap().exposure(), lots(L0 + 10));
        end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0 + 10)], "{why}");
        bid_room(&mut reg, CAP - L0 - 10, CAP + 1, &why);
        // A fill of 13 heard, the venue's count past the order's first total: the most it may
        // have filled is that count plus the wire, 23, so it keeps 10 beside the 13 held.
        let mut l = ledger();
        apply(
            &mut reg,
            &mut l,
            &order_fill(c, "v-bid", "past-total", 13, 13),
            None,
            at(1_100),
        );
        counted(&reg, c, (13, 13, 10));
        assert_eq!(reg.held_unheard(), vec![held_bid(c, 10)], "{why}");
        bid_room(&mut reg, CAP - 13 - 10, CAP + 1, &why);
    }
}

#[test]
fn an_ordinary_cancel_accepted_then_the_venues_cancel_keeps_nothing() {
    // Only the ladder's tombstone ends an order with no final fill count. Our own cancel,
    // accepted for good, waits for the venue's event, which states the cumulative fill: the
    // order then keeps nothing, and a bid of the whole cap is refused by the resting cap alone.
    let mut reg = quoting();
    let c = open(&mut reg, bid_with(L0), "v-bid");
    reg.cancel_sent(c, RpcId(2), at(20)).unwrap();
    reg.on_outcome(
        c,
        OrderOp::Cancel(RpcId(2)),
        &item(c, None),
        &accepted(),
        at(21),
    )
    .unwrap();
    assert_eq!(reg.get(c).unwrap().state(), OrdState::Open);
    assert!(reg.held_unheard().is_empty());
    let mut u = common::update(
        Some(c),
        VenueOrderState::Canceled(CancelReason::Requested),
        0,
    );
    u.vid = Some(vid("v-bid"));
    reg.apply_update(&u, key());
    let rec = reg.get(c).unwrap();
    assert!(rec.state().is_terminal());
    assert_eq!((rec.resting(), rec.exposure()), (lots(0), lots(0)));
    assert!(reg.held_unheard().is_empty());
    assert_eq!(admits(&mut reg, bid(CAP)), Err(resting_capped(CAP)));
    assert!(!plans(&mut reg, c, at(60_000)));
}

#[test]
fn a_kept_order_a_later_snapshot_shows_open_is_registered_again_keeping_nothing() {
    // Decision 0108: a Lost order a later snapshot shows open rests at the venue, and is
    // registered again as live from the snapshot. What the ended record kept is not carried
    // over: the live order rests, counted as resting, and once the venue cancels it with
    // nothing filled it counts nothing.
    let mut reg = quoting_wide();
    let c = bid_on_ladder(&mut reg);
    end(&mut reg, c, Ending::Absence, Read::Own, 0);
    assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)]);
    let open_again = shown(c, "v-bid", VenueOrderState::Open, 0);
    let report = read(
        &mut reg,
        Read::Own,
        &snapshot_of(at(1_500), vec![open_again], &[(INST, 0)]),
    );
    assert_eq!(report.untracked, vec![(c, vid("v-bid"))], "{report:?}");
    let rec = reg.get(c).unwrap();
    assert!(!rec.state().is_terminal());
    assert_eq!((rec.resting(), rec.exposure()), (lots(L0), lots(L0)));
    assert!(reg.held_unheard().is_empty());
    let mut u = common::update(
        Some(c),
        VenueOrderState::Canceled(CancelReason::Requested),
        0,
    );
    u.vid = Some(vid("v-bid"));
    reg.apply_update(&u, key());
    let rec = reg.get(c).unwrap();
    assert!(rec.state().is_terminal());
    assert_eq!((rec.resting(), rec.exposure()), (lots(0), lots(0)));
    assert!(reg.held_unheard().is_empty());
    assert!(!plans(&mut reg, c, at(60_000)));
}

// ---- no snapshot or position check releases it ----

#[test]
fn an_agreeing_position_check_releases_nothing_whatever_makes_it_agree() {
    for ending in ENDINGS {
        for how in READS {
            let why = format!("{ending:?} {how:?}");
            // Nothing filled: a trustworthy snapshot the lag bound after the stamp, and one
            // long after, agree, and release nothing.
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let stamp = end(&mut reg, c, ending, how, 0);
            for req in [due(stamp, 0), at(60_000)] {
                let report = read(&mut reg, how, &snapshot(req, &[(INST, 0)]));
                assert_eq!(check_of(&report, INST), agrees(INST, 0), "{why}");
                assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
            }
            bid_room(&mut reg, CAP - L0, CAP + 1, &why);

            // Filled unheard, and an offer of ours of 11 filled at the venue before the read
            // and heard just after its request, timed after its watermark: the venue's position
            // holds both fills, the inventory as of the watermark neither, so they agree at 0.
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let stamp = end(&mut reg, c, ending, how, L0);
            let offer = NewOrder {
                side: Side::Sell,
                ..placement(cid(), 101, L0)
            };
            let o = open(&mut reg, offer, "v-offer");
            let req = due(stamp, 0);
            let heard = MonoNs(req.0 + 1_000_000);
            let time = FillTime {
                exch: ExchNs(i64::try_from(heard.0).unwrap()),
                kind: ExchTsKind::MatchingEngine,
                aligned: WallNs(i64::try_from(heard.0).unwrap()),
            };
            let mut l = ledger();
            let f = fill_on(o, Side::Sell, "v-offer", "offer-11", (L0, L0));
            apply(&mut reg, &mut l, &f, Some(time), heard);
            assert_eq!(reg.inventory(INST), SignedLots(-L0));
            let report = read(&mut reg, how, &snapshot(req, &[(INST, 0)]));
            assert_eq!(check_of(&report, INST), agrees(INST, 0), "{why}");
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
            // Short 11, the bid's 11 still counted: a bid of 51 is past the cap (-11 + 11 + 51).
            bid_room(&mut reg, CAP, CAP + 1, &why);

            // Filled unheard, and another bid of ours of 11 filled and heard before the request
            // that the venue's position, lagging, does not hold yet: they agree at 11.
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let stamp = end(&mut reg, c, ending, how, L0);
            let b = open(&mut reg, bid_with(L0), "v-other");
            let mut l = ledger();
            let f = order_fill(b, "v-other", "other-11", L0, L0);
            apply(&mut reg, &mut l, &f, None, stamp);
            assert_eq!(reg.inventory(INST), SignedLots(L0));
            let report = read(&mut reg, how, &snapshot(due(stamp, 0), &[(INST, L0)]));
            assert_eq!(check_of(&report, INST), agrees(INST, L0), "{why}");
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
            // Long 11 and the bid's 11 counted: a bid of 29 is past the cap (11 + 11 + 29).
            bid_room(&mut reg, CAP - 2 * L0, CAP + 1, &why);
        }
    }
}

// ---- the venue states its fill ----

#[test]
fn an_answer_showing_the_order_ended_releases_it_and_raises_the_venues_count() {
    let ended = [
        (VenueOrderState::Canceled(CancelReason::Requested), 4),
        (VenueOrderState::Filled, L0),
        (VenueOrderState::Expired, 0),
        (rejected(RejectKind::Margin), 0),
    ];
    for ending in ENDINGS {
        for (state, cum) in ended.clone() {
            let why = format!("{ending:?} {state:?}");
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let stamp = end(&mut reg, c, ending, Read::Own, cum);
            let rpc = RpcId(60);
            ask(&mut reg, c, due(stamp, 0), rpc);
            let shows = answer(rpc, c, Some(shown(c, "v-bid", state.clone(), cum)));
            assert_eq!(
                reg.on_query_answer(&venue(), &shows, key()),
                LadderResolution::Released,
                "{why}"
            );
            assert!(!reg.awaits_query(rpc));
            assert_eq!(reg.queries_awaited(), 0);
            // Released: it keeps what the venue reported, its ending unchanged.
            assert!(reg.held_unheard().is_empty(), "{why}");
            let rec = reg.get(c).unwrap();
            assert_eq!(rec.state(), ending.state(), "{why}");
            assert_eq!(rec.cum_venue(), lots(cum), "{why}");
            counted(&reg, c, (0, 0, cum));
            assert_eq!(reg.lost(), u64::from(ending != Ending::TombstoneAccepted));
            bid_room(&mut reg, CAP - cum, CAP + 1, &why);
            // The same answer again changes nothing, and no query follows.
            assert_eq!(
                reg.on_query_answer(&venue(), &shows, key()),
                LadderResolution::Ignored
            );
            assert!(!plans(&mut reg, c, after(due(stamp, 0), MAX_UNKNOWN, 0)));
            if cum == 0 {
                continue;
            }
            // Its fill, heard now, counts once on the inventory and takes as much off it.
            let mut l = ledger();
            let f = order_fill(c, "v-bid", "late", cum, cum);
            apply(&mut reg, &mut l, &f, None, at(5_000));
            counted(&reg, c, (cum, cum, 0));
            assert!(matches!(l.admit(&f, None, at(5_001)), Admission::Duplicate));
            counted(&reg, c, (cum, cum, 0));
            bid_room(&mut reg, CAP - cum, CAP + 1, &why);
        }
    }
}

#[test]
fn an_answer_showing_it_open_not_finding_it_or_naming_another_order_releases_nothing() {
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let other = open(&mut reg, bid_with(1), "v-other");
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        let rest = |reg: &Registry, why: &str| {
            assert_eq!(
                reg.held_unheard(),
                vec![held_bid(c, L0)],
                "{ending:?} {why}"
            );
            let rec = reg.get(c).unwrap();
            assert_eq!(rec.state(), ending.state(), "{ending:?} {why}");
            assert_eq!(rec.cum_venue(), lots(0), "{ending:?} {why}");
            let held = reg.get(other).unwrap();
            assert_eq!(
                (held.state(), held.cum_venue()),
                (OrdState::Open, lots(0)),
                "{ending:?} {why}"
            );
        };
        let other_answer = |rpc| {
            QueryAnswer::new(
                rpc,
                OrderRef::Both(other, vid("v-other")),
                Some(VenueOrderSnapshot {
                    cid: Some(CidMatch::Ours(other)),
                    qty: lots(1),
                    ..shown(other, "v-other", VenueOrderState::Filled, 1)
                }),
            )
            .unwrap()
        };
        let mine_under_its_id = |rpc| {
            QueryAnswer::new(
                rpc,
                OrderRef::Both(c, vid("v-other")),
                Some(shown(c, "v-other", VenueOrderState::Filled, L0)),
            )
            .unwrap()
        };
        let answers = [
            (
                "open",
                answer(
                    RpcId(0),
                    c,
                    Some(shown(c, "v-bid", VenueOrderState::Open, 3)),
                ),
                LadderResolution::Inconclusive,
            ),
            (
                "amended",
                answer(
                    RpcId(0),
                    c,
                    Some(shown(
                        c,
                        "v-bid",
                        VenueOrderState::Amended { new_vid: None },
                        0,
                    )),
                ),
                LadderResolution::Inconclusive,
            ),
            (
                "not found",
                answer(RpcId(0), c, None),
                LadderResolution::Inconclusive,
            ),
            (
                "another order",
                other_answer(RpcId(0)),
                LadderResolution::TargetMismatch,
            ),
            (
                "another order's venue id",
                mine_under_its_id(RpcId(0)),
                LadderResolution::TargetMismatch,
            ),
        ];
        let mut planned = due(stamp, 0);
        for (n, (why, template, resolution)) in answers.into_iter().enumerate() {
            let rpc = RpcId(70 + n as u64);
            ask(&mut reg, c, planned, rpc);
            let reply = QueryAnswer::new(rpc, template.target().clone(), template.found().cloned())
                .unwrap();
            assert_eq!(
                reg.on_query_answer(&venue(), &reply, key()),
                resolution,
                "{ending:?} {why}"
            );
            // Spent: no longer awaited, and nothing of it applied to either order.
            assert!(!reg.awaits_query(rpc), "{ending:?} {why}");
            assert_eq!(reg.queries_awaited(), 0);
            rest(&reg, why);
            // The next is planned a maximum time unknown after this one was, not sooner.
            assert!(!plans(&mut reg, c, after(planned, MAX_UNKNOWN, 1)));
            planned = after(planned, MAX_UNKNOWN, 0);
        }
        bid_room(&mut reg, CAP - L0 - 1, CAP + 1, &format!("{ending:?}"));
    }
}

#[test]
fn an_unanswered_unsent_or_refused_query_releases_nothing_and_the_next_comes_a_maximum_later() {
    let outcomes = [
        SubmitOutcome::Unknown,
        SubmitOutcome::NotSent(NotSentReason::Disconnected),
        SubmitOutcome::Rejected(Reject {
            kind: RejectKind::Other,
            venue_code: None,
            raw: "no".into(),
        }),
    ];
    for ending in ENDINGS {
        for outcome in outcomes.clone() {
            let why = format!("{ending:?} {outcome:?}");
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let stamp = end(&mut reg, c, ending, Read::Own, 0);
            let planned = due(stamp, 0);
            ask(&mut reg, c, planned, RpcId(80));
            assert_eq!(
                reg.on_query_outcome(RpcId(80), &outcome),
                LadderResolution::Inconclusive,
                "{why}"
            );
            assert!(!reg.awaits_query(RpcId(80)));
            assert_eq!(reg.queries_awaited(), 0);
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
            assert!(!plans(&mut reg, c, after(planned, MAX_UNKNOWN, 1)), "{why}");
            ask(&mut reg, c, after(planned, MAX_UNKNOWN, 0), RpcId(81));
        }

        // Accepted, its answer still to come: awaited, until the pass the intent timeout after
        // its planning gives it up; its answer then changes nothing.
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        let planned = due(stamp, 0);
        ask(&mut reg, c, planned, RpcId(90));
        assert_eq!(
            reg.on_query_outcome(RpcId(90), &accepted()),
            LadderResolution::Ignored
        );
        assert!(reg.awaits_query(RpcId(90)));
        assert!(!plans(&mut reg, c, after(planned, INTENT, 1)));
        assert!(reg.awaits_query(RpcId(90)));
        assert!(!plans(&mut reg, c, after(planned, INTENT, 0)));
        assert!(!reg.awaits_query(RpcId(90)), "{ending:?}: given up");
        let late = answer(
            RpcId(90),
            c,
            Some(shown(c, "v-bid", VenueOrderState::Filled, L0)),
        );
        assert_eq!(
            reg.on_query_answer(&venue(), &late, key()),
            LadderResolution::Ignored
        );
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{ending:?}");
        assert_eq!(reg.get(c).unwrap().cum_venue(), lots(0));
        assert!(!plans(&mut reg, c, after(planned, MAX_UNKNOWN, 1)));
        ask(&mut reg, c, after(planned, MAX_UNKNOWN, 0), RpcId(91));
    }
}

// ---- the ladder asks the venue ----

#[test]
fn the_ladder_plans_the_first_query_the_lag_bound_after_the_stamp_and_the_next_a_maximum_after() {
    // The stamp of a tombstone ending is its answer's time (1,030 ms), after the pass that
    // built it (1,025 ms) and its send (1,026 ms); an absence's is the pass after it (700 ms),
    // not its snapshot's request (600 ms).
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        // Nothing is on the ladder any more: only the kept order is queried.
        assert!(reg.get(c).unwrap().ladder_step().is_none());
        assert!(!plans(&mut reg, c, due(stamp, 1)), "{ending:?}");
        let plan = reg.ladder(&cfg(), &venue(), due(stamp, 0));
        assert_eq!(
            plan.queries,
            vec![(c, ControlCommand::Query(query_of_bid(c, "v-bid")))],
            "{ending:?}"
        );
        assert!(!plan.resync && plan.tombstones.is_empty());
        // Not sent: the next is planned a maximum time unknown after it, on every such pass.
        let mut planned = due(stamp, 0);
        for _ in 0..3 {
            assert!(!plans(&mut reg, c, after(planned, MAX_UNKNOWN, 1)));
            planned = after(planned, MAX_UNKNOWN, 0);
            assert!(plans(&mut reg, c, planned), "{ending:?}");
        }
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)]);
    }
}

#[test]
fn no_query_of_a_kept_order_is_planned_while_one_is_awaited() {
    // An intent timeout longer than the maximum time unknown: a query sent and acknowledged is
    // awaited past the maximum, and none is planned beside it until the pass that gives it up.
    let slow = LadderConfig::new(Duration::from_secs(5), Duration::ZERO, MAX_UNKNOWN, 1).unwrap();
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        let planned = due(stamp, 0);
        assert!(asked(&reg.ladder(&slow, &venue(), planned), c).is_some());
        reg.query_sent(c, RpcId(40)).unwrap();
        reg.on_query_outcome(RpcId(40), &accepted());
        for later in [
            after(planned, MAX_UNKNOWN, 0),
            after(planned, Duration::from_secs(5), 1),
        ] {
            let plan = reg.ladder(&slow, &venue(), later);
            assert_eq!(asked(&plan, c), None, "{ending:?}: awaited");
            assert!(reg.awaits_query(RpcId(40)));
            assert_eq!(reg.queries_awaited(), 1);
        }
        let plan = reg.ladder(&slow, &venue(), after(planned, Duration::from_secs(5), 0));
        assert!(asked(&plan, c).is_some(), "{ending:?}: given up, then due");
        assert!(!reg.awaits_query(RpcId(40)));
        let planned = after(planned, Duration::from_secs(5), 0);
        reg.query_sent(c, RpcId(41)).unwrap();

        // Answered not found, the query is spent: the next comes the maximum time unknown after
        // it was planned, long before the intent timeout; refused, likewise.
        let not_found = answer(RpcId(41), c, None);
        assert_eq!(
            reg.on_query_answer(&venue(), &not_found, key()),
            LadderResolution::Inconclusive
        );
        let planned = after(planned, MAX_UNKNOWN, 0);
        assert!(
            asked(&reg.ladder(&slow, &venue(), planned), c).is_some(),
            "{ending:?}"
        );
        reg.query_sent(c, RpcId(42)).unwrap();
        let refused = SubmitOutcome::Rejected(Reject {
            kind: RejectKind::Other,
            venue_code: None,
            raw: "no".into(),
        });
        reg.on_query_outcome(RpcId(42), &refused);
        let next = after(planned, MAX_UNKNOWN, 0);
        assert!(
            asked(&reg.ladder(&slow, &venue(), next), c).is_some(),
            "{ending:?}"
        );
    }
}

#[test]
fn an_absence_is_queried_by_the_pass_that_stamps_it_only_where_the_lag_bound_is_zero() {
    for how in READS {
        // A lag bound: the stamping pass plans nothing, and a later pass, however late, plans
        // the first the bound after the stamp.
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        end_unstamped(&mut reg, c, Ending::Absence, how, 0);
        let first = at(10_000);
        assert!(!plans(&mut reg, c, first), "{how:?}");
        assert!(!plans(&mut reg, c, at(10_300)), "{how:?}: the stamp stays");
        assert!(!plans(&mut reg, c, due(first, 1)));
        assert!(plans(&mut reg, c, due(first, 0)));

        // No lag bound: the pass that stamps it plans its query.
        let caps = OrderCaps {
            snapshot_lag_bound: Duration::ZERO,
            ..venue()
        };
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        end_unstamped_on(&mut reg, &caps, c, (Ending::Absence, how), 0);
        let plan = reg.ladder(&cfg(), &caps, at(ABSENCE_STAMPED));
        assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{how:?}");
    }
}

#[test]
fn an_order_no_declared_reference_names_is_never_queried_and_its_fills_heard_release_it() {
    // Our bid of 11 is sent and never answered: it has no venue id, and the venue's queries name
    // the venue id alone. Kept, it is never queried; its fills, heard up to 11, release it.
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let order = bid_with(L0);
        let c = order.cid;
        arm::place_issued(&mut reg, order);
        reg.placement_sent(c, at(10), wall(10)).unwrap();
        unanswered(&mut reg, c, OrderOp::Place);
        assert_eq!(reg.get(c).unwrap().vid(), None);
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{ending:?}");
        for now in [due(stamp, 0), at(60_000), at(600_000)] {
            let plan = reg.ladder(&cfg(), &venue(), now);
            assert!(plan.queries.is_empty(), "{ending:?}: {plan:?}");
        }
        let mut l = ledger();
        let untied = |fid: &str, qty: i64| {
            let ident = FillIdent::Venue {
                fill: fill_id(fid),
                vid: None,
                cum_after: None,
            };
            fill(Some(c), ident, Side::Buy, qty, false)
        };
        apply(&mut reg, &mut l, &untied("first-6", 6), None, at(60_001));
        assert_eq!(reg.held_unheard(), vec![held_bid(c, 5)], "{ending:?}");
        apply(&mut reg, &mut l, &untied("last-5", 5), None, at(60_002));
        assert!(reg.held_unheard().is_empty(), "{ending:?}");
        counted(&reg, c, (L0, L0, 0));
        assert_eq!(reg.get(c).unwrap().state(), ending.state());
    }
}

// ---- a fill heard counts once ----

#[test]
fn a_fill_heard_before_the_release_counts_once_and_takes_the_same_off_what_is_kept() {
    for ending in ENDINGS {
        let mut reg = quoting();
        let c = bid_on_ladder(&mut reg);
        // 4 of 11 filled unheard: the venue holds 4.
        let stamp = end(&mut reg, c, ending, Read::Own, 4);
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)]);
        assert_eq!(
            admits(&mut reg, bid(40)),
            Err(inventory_capped(INST, Side::Buy, 51))
        );
        // Heard now: on the inventory once, off what is kept, the worst case unchanged.
        let mut l = ledger();
        let f = order_fill(c, "v-bid", "late-4", 4, 4);
        apply(&mut reg, &mut l, &f, None, due(stamp, 2));
        counted(&reg, c, (4, 4, L0 - 4));
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0 - 4)], "{ending:?}");
        assert_eq!(
            admits(&mut reg, bid(40)),
            Err(inventory_capped(INST, Side::Buy, 51))
        );
        assert_eq!(admits(&mut reg, bid(39)), Ok(()));
        // The same fill again changes nothing.
        assert!(matches!(
            l.admit(&f, None, due(stamp, 1)),
            Admission::Duplicate
        ));
        counted(&reg, c, (4, 4, L0 - 4));
        // Released by the answer stating the fill: what the venue reported is all, and the
        // inventory holds it.
        ask(&mut reg, c, due(stamp, 0), RpcId(50));
        let canceled = VenueOrderState::Canceled(CancelReason::Requested);
        assert_eq!(
            reg.on_query_answer(
                &venue(),
                &answer(RpcId(50), c, Some(shown(c, "v-bid", canceled, 4))),
                key()
            ),
            LadderResolution::Released
        );
        assert!(reg.held_unheard().is_empty(), "{ending:?}");
        counted(&reg, c, (4, 4, 0));
        room_after_four(&mut reg);
    }
}

/// With 4 held and nothing kept, the bid side's room under the inventory cap is 46: a bid of
/// 47 is past it, and one of 46 passes it, the resting cap alone refusing it.
fn room_after_four(reg: &mut Registry) {
    assert_eq!(
        admits(reg, bid(47)),
        Err(inventory_capped(INST, Side::Buy, 51))
    );
    assert_eq!(admits(reg, bid(46)), Err(resting_capped(46)));
}

#[test]
fn fills_heard_up_to_the_most_it_may_have_filled_release_it_with_no_query() {
    for ending in ENDINGS {
        let mut reg = quoting();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, L0);
        let mut l = ledger();
        apply(
            &mut reg,
            &mut l,
            &order_fill(c, "v-bid", "first-7", 7, 7),
            None,
            due(stamp, 3),
        );
        assert_eq!(reg.held_unheard(), vec![held_bid(c, 4)], "{ending:?}");
        apply(
            &mut reg,
            &mut l,
            &order_fill(c, "v-bid", "last-4", 4, L0),
            None,
            due(stamp, 2),
        );
        // All of it heard: released before any query, and none is planned.
        assert!(reg.held_unheard().is_empty(), "{ending:?}");
        counted(&reg, c, (L0, L0, 0));
        assert!(!plans(&mut reg, c, due(stamp, 0)), "{ending:?}");
        assert!(!plans(&mut reg, c, at(600_000)), "{ending:?}");
        assert_eq!(reg.get(c).unwrap().state(), ending.state());
        assert_eq!(
            admits(&mut reg, bid(CAP - L0 + 1)),
            Err(inventory_capped(INST, Side::Buy, CAP + 1))
        );
        assert_eq!(admits(&mut reg, bid(CAP - L0)), Ok(()));
    }
}

#[test]
fn the_venues_count_reaching_the_most_it_may_have_filled_leaves_nothing_kept() {
    for ending in ENDINGS {
        let why = format!("{ending:?}");
        // Reported filled whole on an order event while on the ladder, its cancel unanswered:
        // the ending keeps nothing beyond what the venue reported, and no query follows.
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let mut whole = common::update(Some(c), VenueOrderState::Open, L0);
        whole.vid = Some(vid("v-bid"));
        reg.apply_update(&whole, key());
        assert!(reg.get(c).unwrap().unknown_since().is_some(), "{why}");
        let stamp = end(&mut reg, c, ending, Read::Own, L0);
        assert_eq!(reg.get(c).unwrap().state(), ending.state());
        assert!(reg.held_unheard().is_empty(), "{why}");
        counted(&reg, c, (0, 0, L0));
        assert!(!plans(&mut reg, c, due(stamp, 0)), "{why}");
        bid_room(&mut reg, CAP - L0, CAP + 1, &why);

        // Kept, then a fill of 4 heard whose cumulative count says the whole 11 filled: released
        // with 4 counted, the 7 the venue reported beyond them still on its exposure.
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, L0);
        let mut l = ledger();
        let four = order_fill(c, "v-bid", "four-of-11", 4, L0);
        apply(&mut reg, &mut l, &four, None, due(stamp, 1));
        assert!(reg.held_unheard().is_empty(), "{why}");
        counted(&reg, c, (4, 4, L0 - 4));
        assert!(!plans(&mut reg, c, due(stamp, 0)), "{why}");
        bid_room(&mut reg, CAP - L0, CAP + 1, &why);
    }
}

// ---- what the consumer sees ----

#[test]
fn held_unheard_names_each_kept_order_in_client_id_order_with_its_market_side_and_quantity() {
    // Eight orders, their client ids minted in one order and placed in another, the registry's
    // map in neither: bids on INST of 1 to 6, the venue reporting 1 lot of each of even size,
    // and two offers on OTHER of 1 and 2. All end Lost on one snapshot; the bid of 1 is then
    // heard filled whole and leaves the list, and the rest are named by client id.
    let mut reg = quoting_wide();
    let cids: Vec<ClientOrderId> = (0..8).map(|_| cid()).collect();
    let placed = [5, 2, 7, 0, 3, 6, 1, 4];
    for (n, &i) in placed.iter().enumerate() {
        let qty = i64::try_from(i).unwrap() % 6 + 1;
        let (inst, side) = if i < 6 {
            (INST, Side::Buy)
        } else {
            (OTHER, Side::Sell)
        };
        let order = NewOrder {
            inst,
            side,
            ..placement(cids[i], 100, qty)
        };
        let v = format!("v-{i}");
        let c = on_ladder(&mut reg, order, &v, RpcId(100 + n as u64));
        if inst == INST && qty % 2 == 0 {
            let mut partial = common::update(Some(c), VenueOrderState::Open, 1);
            partial.vid = Some(vid(&v));
            reg.apply_update(&partial, key());
        }
    }
    assert!(reg.held_unheard().is_empty(), "nothing has ended");
    let report = read(
        &mut reg,
        Read::Own,
        &snapshot(at(600), &[(INST, 0), (OTHER, 0)]),
    );
    let mut lost = cids.clone();
    lost.sort();
    assert_eq!(report.ladder.lost, lost);
    let mut l = ledger();
    let whole = fill_on(cids[0], Side::Buy, "v-0", "one", (1, 1));
    apply(&mut reg, &mut l, &whole, None, at(650));
    let named = |i: usize, qty: i64| {
        let (inst, side) = if i < 6 {
            (INST, Side::Buy)
        } else {
            (OTHER, Side::Sell)
        };
        HeldUnheard {
            cid: cids[i],
            inst,
            side,
            qty: lots(qty),
        }
    };
    let mut expected = vec![
        named(1, 1),
        named(2, 3),
        named(3, 3),
        named(4, 5),
        named(5, 5),
        named(6, 1),
        named(7, 2),
    ];
    expected.sort_by_key(|h| h.cid);
    assert_eq!(expected.first().map(|h| h.cid), Some(cids[1]));
    assert_eq!(reg.held_unheard(), expected);
    // The bid of 2 keeps 1 beyond the 1 the venue reported, and counts 2 on the inventory cap.
    assert_eq!(reg.get(cids[1]).unwrap().exposure(), lots(2));
    let total: Lots = expected
        .iter()
        .filter(|h| h.inst == INST)
        .map(|h| reg.get(h.cid).unwrap().exposure())
        .try_fold(Lots::ZERO, Lots::checked_add)
        .unwrap();
    assert_eq!(total, lots(2 + 3 + 4 + 5 + 6));
    assert_eq!(reg.inventory(INST), SignedLots(1));
}

// ---- the query a pass planned of it kept, by the reference it still has ----

/// [`amending`] with an amend that gives the order a new venue id, queries naming `refs`.
fn moving(refs: &[RefKind]) -> OrderCaps {
    let caps = amending(AmendQty::TotalIncludingFilled);
    OrderCaps {
        amend: caps.amend.map(|a| AmendCaps {
            keeps_venue_id: false,
            ..a
        }),
        query_refs: TagSet::of(refs),
        ..caps
    }
}

/// The tombstone endings: an unconfirmed amend that may have moved the order's venue id keeps
/// an absence from counting (FBC-wua8), so only a tombstone ends such an order.
const TOMBSTONES: [Ending; 2] = [Ending::TombstoneRefused, Ending::TombstoneAccepted];

#[test]
fn a_kept_order_an_unanswered_amend_may_have_moved_is_asked_about_by_its_client_id_alone() {
    // On a venue whose amend gives the order a new venue id, our bid of 11 acknowledged as
    // v-bid is amended to 20, and the amend goes unanswered: the venue may hold a new leg of 20
    // under an id we never learnt, v-bid naming the leg the amend retired. A tombstone by
    // client id ends it, kept at 20. A query by v-bid would be answered about the retired leg
    // (canceled, nothing filled), so none is built: where the venue's queries name a client id
    // it is asked about by that alone, neither its venue id nor its placement nonce, and
    // otherwise not at all (decision 0187 item 4).
    let by_client = |c| QueryOrder {
        target: OrderRef::Client(c),
        inst: INST,
        placement_nonce: None,
    };
    for ending in TOMBSTONES {
        for refs in [
            &[RefKind::Venue][..],
            &[RefKind::Venue, RefKind::PlacementNonce],
            &[RefKind::Venue, RefKind::Client, RefKind::PlacementNonce],
        ] {
            let caps = moving(refs);
            let declared = refs.contains(&RefKind::Client);
            let why = format!("{ending:?} {refs:?}");
            let mut reg = quoting_wide();
            let c = open(&mut reg, bid_with(L0), "v-bid");
            reg.placement_nonce_used(c, 77).unwrap();
            let amend = reg
                .live(c)
                .unwrap()
                .amend(&caps, Ticks(101), lots(20), false)
                .unwrap();
            drop(amend);
            assert!(
                reg.amend_sent(c, Ticks(101), lots(20), RpcId(3), at(20))
                    .unwrap()
            );
            unanswered(&mut reg, c, OrderOp::Amend(RpcId(3)));
            let stamp = end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
            assert_eq!(reg.held_unheard(), vec![held_bid(c, 20)], "{why}");
            // No pass names the order by v-bid: by client id alone where that is declared.
            for n in 0..3 {
                let now = after(due(stamp, 0), MAX_UNKNOWN * n, 0);
                let plan = reg.ladder(&cfg(), &caps, now);
                let expected = if declared {
                    vec![(c, ControlCommand::Query(by_client(c)))]
                } else {
                    vec![]
                };
                assert_eq!(plan.queries, expected, "{why} {n}");
            }
            assert_eq!(
                by_client(c).reference(caps.query_refs),
                declared.then_some(ChosenRef::Client(c)),
                "{why}"
            );
            if declared {
                reg.query_sent(c, RpcId(60)).unwrap();
                assert!(reg.awaits_query(RpcId(60)), "{why}");
            }
            // The retired leg's answer, as a query by v-bid would get it: no such query is
            // recorded, so it is ignored, and nothing is released.
            let retired = shown(
                c,
                "v-bid",
                VenueOrderState::Canceled(CancelReason::Venue),
                0,
            );
            let old = QueryAnswer::new(RpcId(61), OrderRef::Both(c, vid("v-bid")), Some(retired))
                .unwrap();
            assert_eq!(
                reg.on_query_answer(&caps, &old, key()),
                LadderResolution::Ignored,
                "{why}"
            );
            assert_eq!(reg.held_unheard(), vec![held_bid(c, 20)], "{why}");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(0), "{why}");
            // The new leg of 20 may have filled: a bid of the whole cap is past it by 20.
            assert_eq!(
                admits(&mut reg, bid(CAP)),
                Err(inventory_capped(INST, Side::Buy, CAP + 20)),
                "{why}"
            );
            bid_room(&mut reg, CAP - 20, CAP + 1, &why);
            if declared {
                // The answer by client id, about the leg it names now, ended with 5 filled:
                // released, the venue's 5 all it keeps.
                let new_leg = VenueOrderSnapshot {
                    qty: lots(20),
                    ..shown(
                        c,
                        "v-new",
                        VenueOrderState::Canceled(CancelReason::Requested),
                        5,
                    )
                };
                let reply =
                    QueryAnswer::new(RpcId(60), OrderRef::Client(c), Some(new_leg)).unwrap();
                assert_eq!(
                    reg.on_query_answer(&caps, &reply, key()),
                    LadderResolution::Released,
                    "{why}"
                );
                assert!(reg.held_unheard().is_empty(), "{why}");
                bid_room(&mut reg, CAP - 5, CAP + 1, &why);
            }
        }
    }
    // With no amend unanswered as it ended, the venue id it holds names it on the same venue:
    // asked about by both ids, the venue id the reference, after each ending.
    for ending in ENDINGS {
        let caps = moving(&[RefKind::Venue, RefKind::Client]);
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
        let plan = reg.ladder(&cfg(), &caps, due(stamp, 0));
        assert_eq!(
            asked(&plan, c),
            Some(query_of_bid(c, "v-bid")),
            "{ending:?}"
        );
    }
}

#[test]
fn a_kept_order_whose_amend_was_confirmed_naming_no_new_id_is_asked_about_by_client_id_alone() {
    // On a venue whose amend gives the order a new venue id, our bid of 11 acknowledged as
    // v-bid is amended to 20, and the venue's update confirms the amend without naming the new
    // id: v-bid may name the leg the amend retired, as commands already assume. Its cancel goes
    // unanswered and a tombstone ends it, kept at 20: asked about by its client id alone where
    // the venue's queries name one, and otherwise not at all (decision 0187 item 4).
    for ending in TOMBSTONES {
        for refs in [&[RefKind::Venue][..], &[RefKind::Venue, RefKind::Client]] {
            let caps = moving(refs);
            let why = format!("{ending:?} {refs:?}");
            let mut reg = quoting_wide();
            let c = open(&mut reg, bid_with(L0), "v-bid");
            let amend = reg
                .live(c)
                .unwrap()
                .amend(&caps, Ticks(101), lots(20), false)
                .unwrap();
            drop(amend);
            assert!(
                reg.amend_sent(c, Ticks(101), lots(20), RpcId(3), at(12))
                    .unwrap()
            );
            let mut confirmed =
                common::update(Some(c), VenueOrderState::Amended { new_vid: None }, 0);
            (confirmed.px, confirmed.qty) = (Some(Ticks(101)), Some(lots(20)));
            reg.apply_update(&confirmed, key());
            let rec = reg.get(c).unwrap();
            assert!(!rec.amend_unconfirmed() && rec.vid_retired(), "{why}");
            reg.cancel_sent(c, RpcId(1), at(20)).unwrap();
            unanswered(&mut reg, c, OrderOp::Cancel(RpcId(1)));
            let stamp = end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
            assert_eq!(reg.held_unheard(), vec![held_bid(c, 20)], "{why}");
            let expected = if refs.contains(&RefKind::Client) {
                let by_client = QueryOrder {
                    target: OrderRef::Client(c),
                    inst: INST,
                    placement_nonce: None,
                };
                vec![(c, ControlCommand::Query(by_client))]
            } else {
                vec![]
            };
            let plan = reg.ladder(&cfg(), &caps, due(stamp, 0));
            assert_eq!(plan.queries, expected, "{why}");
        }
    }
}

/// Plans the query of the kept bid `c` by its client id alone on the venue `caps` describe, at
/// `now`, and records it sent under `rpc`.
fn ask_by_client(reg: &mut Registry, caps: &OrderCaps, c: ClientOrderId, now: MonoNs, rpc: RpcId) {
    let by_client = QueryOrder {
        target: OrderRef::Client(c),
        inst: INST,
        placement_nonce: None,
    };
    let plan = reg.ladder(&cfg(), caps, now);
    assert_eq!(asked(&plan, c), Some(by_client), "{plan:?}");
    reg.query_sent(c, rpc).unwrap();
    assert!(reg.awaits_query(rpc));
}

/// The answer to our query `rpc` of the bid `c` by its client id alone, the venue showing it
/// ended under `v` with a total of 20 and `cum` filled.
fn ended_under(rpc: RpcId, c: ClientOrderId, v: &str, cum: i64) -> QueryAnswer {
    let canceled = VenueOrderState::Canceled(CancelReason::Requested);
    let found = VenueOrderSnapshot {
        qty: lots(20),
        ..shown(c, v, canceled, cum)
    };
    QueryAnswer::new(rpc, OrderRef::Client(c), Some(found)).unwrap()
}

/// On the venue `caps` describe, whose amend gives the order a new venue id, our bid acknowledged
/// as v-bid, amended to 15 and confirmed as v-two, then amended to 20 unanswered, ended by
/// `ending`, a tombstone: kept at 20, its venue id possibly moved. The bid and the ending's
/// stamp.
fn moved_kept(reg: &mut Registry, caps: &OrderCaps, ending: Ending) -> (ClientOrderId, MonoNs) {
    let c = open(reg, bid_with(L0), "v-bid");
    let first = reg
        .live(c)
        .unwrap()
        .amend(caps, Ticks(101), lots(15), false)
        .unwrap();
    drop(first);
    assert!(
        reg.amend_sent(c, Ticks(101), lots(15), RpcId(3), at(12))
            .unwrap()
    );
    let new_vid = Some(vid("v-two"));
    let mut confirmed = common::update(Some(c), VenueOrderState::Amended { new_vid }, 0);
    confirmed.vid = Some(vid("v-bid"));
    (confirmed.px, confirmed.qty) = (Some(Ticks(101)), Some(lots(15)));
    reg.apply_update(&confirmed, key());
    assert_eq!(reg.get(c).unwrap().vid(), Some(&vid("v-two")));
    let second = reg
        .live(c)
        .unwrap()
        .amend(caps, Ticks(102), lots(20), false)
        .unwrap();
    drop(second);
    assert!(
        reg.amend_sent(c, Ticks(102), lots(20), RpcId(4), at(20))
            .unwrap()
    );
    unanswered(reg, c, OrderOp::Amend(RpcId(4)));
    let stamp = end_on(reg, caps, c, (ending, Read::Own), 0);
    assert_eq!(reg.held_unheard(), vec![held_bid(c, 20)]);
    (c, stamp)
}

#[test]
fn a_moved_kept_order_shown_ended_under_a_venue_id_it_held_is_not_released() {
    // On a venue whose amend gives the order a new venue id, our bid acknowledged as v-bid is
    // amended to 15, confirmed as v-two, then to 20, unanswered: the venue may hold a leg of 20
    // under an id we never learnt. A tombstone ends it, kept at 20. An answer to its query by
    // client id showing it ended under v-two or v-bid, ids it held, may be a retired leg's: it
    // releases nothing, only its 3 filled raising the venue's count, the query spent and the
    // order kept, the inventory cap still refusing at its total of 20. The next query's answer,
    // ended under v-new, an id it never held, releases it; so does one under an id it held
    // whose count reaches the most it may have filled (decision 0187 items 2 and 4).
    let caps = moving(&[RefKind::Venue, RefKind::Client]);
    for ending in TOMBSTONES {
        for held in ["v-two", "v-bid"] {
            let why = format!("{ending:?} {held}");
            let mut reg = quoting_wide();
            let (c, stamp) = moved_kept(&mut reg, &caps, ending);
            let first_ask = due(stamp, 0);
            ask_by_client(&mut reg, &caps, c, first_ask, RpcId(60));
            assert_eq!(
                reg.on_query_answer(&caps, &ended_under(RpcId(60), c, held, 3), key()),
                LadderResolution::Inconclusive,
                "{why}"
            );
            assert!(!reg.awaits_query(RpcId(60)), "{why}: spent");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(3), "{why}");
            assert_eq!(reg.held_unheard(), vec![held_bid(c, 17)], "{why}");
            assert_eq!(
                admits(&mut reg, bid(CAP)),
                Err(inventory_capped(INST, Side::Buy, CAP + 20)),
                "{why}"
            );
            bid_room(&mut reg, CAP - 20, CAP + 1, &why);
            // Still kept: asked again a maximum time unknown after; ended under v-new, it is
            // released, keeping the 5 the venue reported.
            let next = after(first_ask, MAX_UNKNOWN, 0);
            ask_by_client(&mut reg, &caps, c, next, RpcId(62));
            assert_eq!(
                reg.on_query_answer(&caps, &ended_under(RpcId(62), c, "v-new", 5), key()),
                LadderResolution::Released,
                "{why}"
            );
            assert!(reg.held_unheard().is_empty(), "{why}");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(5), "{why}");
            bid_room(&mut reg, CAP - 5, CAP + 1, &why);
            // Shown ended under an id it held with all 20 filled: its count reaches the most it
            // may have filled, which releases it as its fills heard would (item 2).
            let mut reg = quoting_wide();
            let (c, stamp) = moved_kept(&mut reg, &caps, ending);
            ask_by_client(&mut reg, &caps, c, due(stamp, 0), RpcId(60));
            assert_eq!(
                reg.on_query_answer(&caps, &ended_under(RpcId(60), c, held, 20), key()),
                LadderResolution::Released,
                "{why}"
            );
            assert!(reg.held_unheard().is_empty(), "{why}");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(20), "{why}");
        }
    }
    // Not moved, on the same venue: no amend in flight as it ended, so an answer showing it
    // ended under the venue id it holds is its own and releases it.
    for ending in ENDINGS {
        let why = format!("{ending:?} not moved");
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end_on(&mut reg, &caps, c, (ending, Read::Own), 0);
        let plan = reg.ladder(&cfg(), &caps, due(stamp, 0));
        assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{why}");
        reg.query_sent(c, RpcId(60)).unwrap();
        let canceled = VenueOrderState::Canceled(CancelReason::Requested);
        let shows = answer(RpcId(60), c, Some(shown(c, "v-bid", canceled, 3)));
        assert_eq!(
            reg.on_query_answer(&caps, &shows, key()),
            LadderResolution::Released,
            "{why}"
        );
        assert!(reg.held_unheard().is_empty(), "{why}");
        bid_room(&mut reg, CAP - 3, CAP + 1, &why);
    }
}

#[test]
fn a_ladder_query_reported_sent_after_its_order_ended_kept_is_recorded_nowhere() {
    // The ladder plans the query of our bid at 30 ms; before it is reported sent, an absence or
    // a tombstone ends the bid, kept. Reported before a pass plans the kept query, that query is
    // no query a pass planned of it kept (decision 0187 item 4): recorded nowhere, nothing awaits
    // it, its answer and outcome are ignored and release nothing, and the kept order's own query
    // comes the lag bound after its stamp.
    for ending in ENDINGS {
        for how in READS {
            let why = format!("{ending:?} {how:?}");
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let plan = reg.ladder(&cfg(), &venue(), at(30));
            assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{why}");
            drop(plan);
            end_unstamped(&mut reg, c, ending, how, 0);
            assert_eq!(reg.query_sent(c, RpcId(50)), Ok(()), "{why}");
            assert!(!reg.awaits_query(RpcId(50)), "{why}");
            assert_eq!(reg.queries_awaited(), 0, "{why}");
            let canceled = VenueOrderState::Canceled(CancelReason::Requested);
            let reply = answer(RpcId(50), c, Some(shown(c, "v-bid", canceled, 0)));
            assert_eq!(
                reg.on_query_answer(&venue(), &reply, key()),
                LadderResolution::Ignored,
                "{why}"
            );
            assert_eq!(
                reg.on_query_outcome(RpcId(50), &SubmitOutcome::Unknown),
                LadderResolution::Ignored,
                "{why}"
            );
            assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(0), "{why}");
            bid_room(&mut reg, CAP - L0, CAP + 1, &why);
            // Its own query: an absence is stamped by the next pass, which plans nothing.
            let stamp = match ending {
                Ending::Absence => {
                    assert!(!plans(&mut reg, c, at(ABSENCE_STAMPED)), "{why}");
                    at(ABSENCE_STAMPED)
                }
                Ending::TombstoneRefused | Ending::TombstoneAccepted => at(TOMBSTONE_ANSWERED),
            };
            assert!(!plans(&mut reg, c, due(stamp, 1)), "{why}");
            ask(&mut reg, c, due(stamp, 0), RpcId(51));
            assert_eq!(reg.queries_awaited(), 1, "{why}");
            // Unanswered, it is given up at the pass the intent timeout after its planning,
            // and nothing awaits either query from then on.
            assert!(
                !plans(&mut reg, c, after(due(stamp, 0), INTENT, 0)),
                "{why}"
            );
            assert!(!reg.awaits_query(RpcId(51)), "{why}");
            assert!(plans(&mut reg, c, at(1_000_000)), "{why}");
            assert_eq!(reg.queries_awaited(), 0, "{why}");
            assert!(!reg.awaits_query(RpcId(50)), "{why}");
        }
    }
}

#[test]
fn a_ladder_query_reported_after_the_kept_query_is_planned_is_taken_as_it() {
    // The registry tells an order's queries apart by the order of their reports alone (decision
    // 0187 item 4). The ladder plans the query of our bid at 30 ms; before it is reported sent,
    // the bid ends kept, and a later pass plans its kept query. Reported sent now, the first is
    // taken as the kept query: awaited, and its answer, the venue's own statement of the order,
    // judged as the kept query's would be. The kept query, reported next, is recorded nowhere.
    for ending in ENDINGS {
        for how in READS {
            let why = format!("{ending:?} {how:?}");
            let mut reg = quoting_wide();
            let c = bid_on_ladder(&mut reg);
            let plan = reg.ladder(&cfg(), &venue(), at(30));
            assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{why}");
            drop(plan);
            end_unstamped(&mut reg, c, ending, how, 0);
            let stamp = match ending {
                Ending::Absence => {
                    assert!(!plans(&mut reg, c, at(ABSENCE_STAMPED)), "{why}");
                    at(ABSENCE_STAMPED)
                }
                Ending::TombstoneRefused | Ending::TombstoneAccepted => at(TOMBSTONE_ANSWERED),
            };
            let plan = reg.ladder(&cfg(), &venue(), due(stamp, 0));
            assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")), "{why}");
            drop(plan);
            assert_eq!(reg.query_sent(c, RpcId(50)), Ok(()), "{why}");
            assert!(reg.awaits_query(RpcId(50)), "{why}");
            assert_eq!(reg.query_sent(c, RpcId(51)), Ok(()), "{why}");
            assert!(!reg.awaits_query(RpcId(51)), "{why}");
            assert_eq!(reg.queries_awaited(), 1, "{why}");
            let canceled = VenueOrderState::Canceled(CancelReason::Requested);
            let reply = answer(RpcId(50), c, Some(shown(c, "v-bid", canceled, 3)));
            assert_eq!(
                reg.on_query_answer(&venue(), &reply, key()),
                LadderResolution::Released,
                "{why}"
            );
            assert!(reg.held_unheard().is_empty(), "{why}");
            assert_eq!(reg.get(c).unwrap().cum_venue(), lots(3), "{why}");
            let shows_again = shown(
                c,
                "v-bid",
                VenueOrderState::Canceled(CancelReason::Requested),
                3,
            );
            let late = answer(RpcId(51), c, Some(shows_again));
            assert_eq!(
                reg.on_query_answer(&venue(), &late, key()),
                LadderResolution::Ignored,
                "{why}"
            );
        }
    }
}

#[test]
fn a_ladder_query_reported_sent_after_the_ladder_gave_it_up_is_recorded_nowhere() {
    // Still on the ladder, but no longer in the step that queries it: the pass the intent
    // timeout after the query's planning gave it up for resyncs. Reported sent then, the query
    // is recorded nowhere, and an answer under it is ignored: the order stays on the ladder.
    let mut reg = quoting_wide();
    let c = bid_on_ladder(&mut reg);
    let plan = reg.ladder(&cfg(), &venue(), at(30));
    assert_eq!(asked(&plan, c), Some(query_of_bid(c, "v-bid")));
    let plan = reg.ladder(&cfg(), &venue(), after(at(30), INTENT, 0));
    assert!(plan.resync && plan.queries.is_empty(), "{plan:?}");
    assert!(reg.get(c).unwrap().ladder_step().is_some());
    assert_eq!(reg.query_sent(c, RpcId(52)), Ok(()));
    assert!(!reg.awaits_query(RpcId(52)));
    assert_eq!(reg.queries_awaited(), 0);
    let reply = answer(
        RpcId(52),
        c,
        Some(shown(c, "v-bid", VenueOrderState::Filled, L0)),
    );
    assert_eq!(
        reg.on_query_answer(&venue(), &reply, key()),
        LadderResolution::Ignored
    );
    let rec = reg.get(c).unwrap();
    assert_eq!((rec.state(), rec.cum_venue()), (OrdState::Open, lots(0)));
    assert!(rec.ladder_step().is_some());
}

#[test]
fn a_kept_query_its_fills_released_the_order_before_it_was_reported_sent_is_recorded_nowhere() {
    // The pass plans the kept bid's query; before the query is reported sent, its fill of 11 is
    // heard, which releases it. Reported sent then, the query is recorded nowhere: no query is
    // awaited, and its answer is ignored.
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, L0);
        let plan = reg.ladder(&cfg(), &venue(), due(stamp, 0));
        assert_eq!(
            asked(&plan, c),
            Some(query_of_bid(c, "v-bid")),
            "{ending:?}"
        );
        drop(plan);
        let mut l = ledger();
        let f = order_fill(c, "v-bid", "f-11", L0, L0);
        apply(&mut reg, &mut l, &f, None, due(stamp, 0));
        assert!(reg.held_unheard().is_empty(), "{ending:?}");
        assert_eq!(reg.query_sent(c, RpcId(62)), Ok(()), "{ending:?}");
        assert!(!reg.awaits_query(RpcId(62)), "{ending:?}");
        assert_eq!(reg.queries_awaited(), 0, "{ending:?}");
        let reply = answer(
            RpcId(62),
            c,
            Some(shown(c, "v-bid", VenueOrderState::Filled, L0)),
        );
        assert_eq!(
            reg.on_query_answer(&venue(), &reply, key()),
            LadderResolution::Ignored,
            "{ending:?}"
        );
        assert!(!plans(&mut reg, c, at(1_000_000)), "{ending:?}");
        assert_eq!(reg.queries_awaited(), 0, "{ending:?}");
        counted(&reg, c, (L0, L0, 0));
    }
}

#[test]
fn a_kept_query_reported_sent_twice_for_one_planning_is_recorded_once() {
    // The second report names no query a pass planned: recorded nowhere, the first still
    // awaited, and an answer under the second ignored.
    for ending in ENDINGS {
        let mut reg = quoting_wide();
        let c = bid_on_ladder(&mut reg);
        let stamp = end(&mut reg, c, ending, Read::Own, 0);
        ask(&mut reg, c, due(stamp, 0), RpcId(63));
        assert_eq!(reg.query_sent(c, RpcId(64)), Ok(()), "{ending:?}");
        assert!(reg.awaits_query(RpcId(63)), "{ending:?}");
        assert!(!reg.awaits_query(RpcId(64)), "{ending:?}");
        assert_eq!(reg.queries_awaited(), 1, "{ending:?}");
        let canceled = VenueOrderState::Canceled(CancelReason::Requested);
        let reply = answer(RpcId(64), c, Some(shown(c, "v-bid", canceled.clone(), 0)));
        assert_eq!(
            reg.on_query_answer(&venue(), &reply, key()),
            LadderResolution::Ignored,
            "{ending:?}"
        );
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{ending:?}");
        let reply = answer(RpcId(63), c, Some(shown(c, "v-bid", canceled, 0)));
        assert_eq!(
            reg.on_query_answer(&venue(), &reply, key()),
            LadderResolution::Released,
            "{ending:?}"
        );
        assert!(reg.held_unheard().is_empty(), "{ending:?}");
    }
}

// ---- the venue id an answer shows names the order ----

/// [`venue`] whose queries name a client id too.
fn queried_by_client() -> OrderCaps {
    OrderCaps {
        query_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
        ..venue()
    }
}

/// On the venue `caps` describe, our bid of `L0` sent and never answered, so with no venue id,
/// ended by `ending`: kept at `L0`. The bid and the ending's stamp.
fn unacked_kept(reg: &mut Registry, caps: &OrderCaps, ending: Ending) -> (ClientOrderId, MonoNs) {
    let order = bid_with(L0);
    let c = order.cid;
    arm::place_issued(reg, order);
    reg.placement_sent(c, at(10), wall(10)).unwrap();
    unanswered(reg, c, OrderOp::Place);
    assert_eq!(reg.get(c).unwrap().vid(), None);
    let stamp = end_on(reg, caps, c, (ending, Read::Own), 0);
    assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{ending:?}");
    (c, stamp)
}

/// A buy fill of `qty` naming no client id, only the venue id `v`, named `fid`, bringing its
/// order's cumulative fill to `cum`.
fn by_vid_alone(v: &str, fid: &str, qty: i64, cum: i64) -> FillEvent {
    let ident = FillIdent::Venue {
        fill: fill_id(fid),
        vid: Some(vid(v)),
        cum_after: Some(lots(cum)),
    };
    fill(None, ident, Side::Buy, qty, false)
}

#[test]
fn a_kept_place_never_acked_shown_ended_under_an_id_takes_a_fill_naming_that_id_alone() {
    // Our bid of 11 is sent and never answered, so it has no venue id, and ends kept. Asked about
    // by its client id, the venue shows it filled whole under v-new: released, the venue's 11 on
    // its exposure. Its fill, naming v-new and no client id, then reaches it: ours, on the
    // inventory once, nothing in view as not ours (decision 0187 item 4).
    let caps = queried_by_client();
    for ending in ENDINGS {
        let why = format!("{ending:?}");
        let mut reg = quoting_wide();
        let (c, stamp) = unacked_kept(&mut reg, &caps, ending);
        ask_by_client(&mut reg, &caps, c, due(stamp, 0), RpcId(60));
        let filled = shown(c, "v-new", VenueOrderState::Filled, L0);
        let reply = QueryAnswer::new(RpcId(60), OrderRef::Client(c), Some(filled)).unwrap();
        assert_eq!(
            reg.on_query_answer(&caps, &reply, key()),
            LadderResolution::Released,
            "{why}"
        );
        assert!(reg.held_unheard().is_empty(), "{why}");
        counted(&reg, c, (0, 0, L0));
        let mut l = ledger();
        let f = by_vid_alone("v-new", "whole", L0, L0);
        assert_eq!(
            apply(&mut reg, &mut l, &f, None, at(5_000)),
            FillRouted::Ours(c, FillApplied::AfterEnd),
            "{why}"
        );
        counted(&reg, c, (L0, L0, 0));
        assert!(!reg.foreign_in_view(INST), "{why}");
        assert!(matches!(l.admit(&f, None, at(5_001)), Admission::Duplicate));
        counted(&reg, c, (L0, L0, 0));
        assert_eq!(reg.get(c).unwrap().state(), ending.state(), "{why}");
    }
}

#[test]
fn a_kept_place_never_acked_shown_open_under_an_id_is_released_by_fills_naming_that_id() {
    // As above, but the venue shows the bid open under v-new: nothing released, the query spent.
    // Its fills, naming v-new and no client id, reach it all the same, and the whole 11 heard
    // releases it (decision 0187 items 2 and 4).
    let caps = queried_by_client();
    for ending in ENDINGS {
        let why = format!("{ending:?}");
        let mut reg = quoting_wide();
        let (c, stamp) = unacked_kept(&mut reg, &caps, ending);
        ask_by_client(&mut reg, &caps, c, due(stamp, 0), RpcId(60));
        let open = shown(c, "v-new", VenueOrderState::Open, 0);
        let reply = QueryAnswer::new(RpcId(60), OrderRef::Client(c), Some(open)).unwrap();
        assert_eq!(
            reg.on_query_answer(&caps, &reply, key()),
            LadderResolution::Inconclusive,
            "{why}"
        );
        assert!(!reg.awaits_query(RpcId(60)), "{why}: spent");
        assert_eq!(reg.held_unheard(), vec![held_bid(c, L0)], "{why}");
        let mut l = ledger();
        let first = by_vid_alone("v-new", "first-6", 6, 6);
        assert_eq!(
            apply(&mut reg, &mut l, &first, None, at(5_000)),
            FillRouted::Ours(c, FillApplied::AfterEnd),
            "{why}"
        );
        assert_eq!(reg.held_unheard(), vec![held_bid(c, 5)], "{why}");
        let last = by_vid_alone("v-new", "last-5", 5, L0);
        assert_eq!(
            apply(&mut reg, &mut l, &last, None, at(5_001)),
            FillRouted::Ours(c, FillApplied::AfterEnd),
            "{why}"
        );
        assert!(reg.held_unheard().is_empty(), "{why}");
        counted(&reg, c, (L0, L0, 0));
        assert!(!reg.foreign_in_view(INST), "{why}");
        assert_eq!(reg.get(c).unwrap().state(), ending.state(), "{why}");
    }
}

#[test]
fn a_moved_kept_order_shown_ended_under_a_new_id_takes_a_fill_naming_that_id_alone() {
    // Our bid, acknowledged as v-bid, confirmed amended as v-two, then amended to 20 unanswered,
    // ends kept, its venue id possibly moved. Asked about by its client id alone, the venue
    // shows it ended under v-new with 5 filled: released. Its fill, naming v-new and no client
    // id, then reaches it: ours, on the inventory once (decision 0187 item 4).
    let caps = moving(&[RefKind::Venue, RefKind::Client]);
    for ending in TOMBSTONES {
        let why = format!("{ending:?}");
        let mut reg = quoting_wide();
        let (c, stamp) = moved_kept(&mut reg, &caps, ending);
        ask_by_client(&mut reg, &caps, c, due(stamp, 0), RpcId(60));
        assert_eq!(
            reg.on_query_answer(&caps, &ended_under(RpcId(60), c, "v-new", 5), key()),
            LadderResolution::Released,
            "{why}"
        );
        assert_eq!(reg.get(c).unwrap().vid(), Some(&vid("v-two")), "{why}");
        counted(&reg, c, (0, 0, 5));
        let mut l = ledger();
        let f = by_vid_alone("v-new", "five", 5, 5);
        assert_eq!(
            apply(&mut reg, &mut l, &f, None, at(5_000)),
            FillRouted::Ours(c, FillApplied::AfterEnd),
            "{why}"
        );
        counted(&reg, c, (5, 5, 0));
        assert!(!reg.foreign_in_view(INST), "{why}");
    }
}

// ---- an orphan's suppression counts it ----

#[test]
fn an_orphan_cooldowns_suppression_counts_an_order_kept_unheard_on_the_reducing_side() {
    // Long 20; our offer of 11 is lost filled unheard (the venue holds 9). A later snapshot
    // shows a bid of ours the registry never held: an orphan, so the market's adding side is
    // suppressed, and on the reducing side only what keeps the side within the position is
    // admitted (decision 0108). With the kept offer counted, an offer of 10 would take the side
    // to 21: refused; one of 9 is admitted (decision 0187 item 1).
    let mut reg = quoting_at(WIDE, &[(INST, 20), (OTHER, 0)]);
    let offer = |qty: i64| NewOrder {
        side: Side::Sell,
        ..placement(cid(), 101, qty)
    };
    let c = on_ladder(&mut reg, offer(L0), "v-offer", RpcId(1));
    let report = read(&mut reg, Read::Own, &snapshot(at(600), &[(INST, 20 - L0)]));
    assert_eq!(report.ladder.lost, vec![c]);
    assert_eq!(admits(&mut reg, offer(10)), Ok(()), "no orphan yet");
    let stray = cid();
    let open_stray = shown(stray, "v-stray", VenueOrderState::Open, 0);
    let report = read(
        &mut reg,
        Read::Own,
        &snapshot_of(at(700), vec![open_stray], &[(INST, 20 - L0)]),
    );
    assert_eq!(report.orphans, vec![INST], "{report:?}");
    assert_eq!(reg.orphans(INST), vec![stray]);
    assert_eq!(
        admits(&mut reg, offer(10)),
        Err(OmsError::OrphanCooldown {
            inst: INST,
            side: Side::Sell,
        })
    );
    assert_eq!(admits(&mut reg, offer(9)), Ok(()));
}
