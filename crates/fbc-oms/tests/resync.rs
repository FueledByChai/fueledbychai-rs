//! Resync snapshots (decision 0055): the first resync of a process seeds each market's position
//! and registers our open orders it shows, the position is unknown until then, a later resync
//! compares and never overwrites the inventory, and a fill straddling the snapshot (executed
//! after the request, reported before or after the answer) is counted exactly once.

#[path = "common/arm.rs"]
mod arm;
mod common;

use std::time::Duration;

use common::{cid, fill, fill_id, lots, order_caps, placement, update, vid};
use fbc_core::{
    AmendAck, AmendCaps, AmendQty, CancelReason, CidMatch, ClientOrderId, ExchNs, ExchTsKind,
    FillEvent, FillIdent, InstrumentId, ItemRef, MonoNs, Namespace, NewOrder, OrderCaps,
    OrderUpdate, RefKind, Reject, RejectKind, RpcId, Side, SignedLots, SnapshotReads,
    SnapshotSource, SubmitOutcome, TagSet, Ticks, VenueCommand, VenueOrderSnapshot,
    VenueOrderState, WallNs,
};
use fbc_oms::{
    AccountView, Admission, Applied, ArmRefusal, CapRefusal, EntryState, FillLedger, FillRouted,
    FillTime, Intent, LadderConfig, LedgerConfig, MarketCapsConfig, OmsError, OrdState, OrderKey,
    OrderOp, PermitRefusal, PositionCheck, PreTradeCaps, Registry, ResyncError, ResyncReport,
    ResyncSnapshot, Routed, StateRefusal, TerminalKind,
};

const INST: InstrumentId = InstrumentId::new(1);
const OTHER: InstrumentId = InstrumentId::new(2);
/// The owner's first test values, in lots of $1: a $50 inventory cap and one $11 L0 order
/// resting per side.
const CAP: i64 = 50;
const L0: i64 = 11;
/// A resting cap past any order of the tests that judge the inventory cap alone.
const WIDE: i64 = 1_000_000;
/// The resync's request: on the wall clock (its watermark) and the monotonic clock.
const W: i64 = 1_000;
const REQ: u64 = 1_000;

/// A registry under the inventory cap `CAP` and a resting cap no test's orders reach.
fn registry() -> Registry {
    registry_resting(WIDE)
}

/// A registry under the inventory cap `CAP` and the resting cap `resting`, not seeded, its
/// markets disarmed and named for their leases.
fn registry_resting(resting: i64) -> Registry {
    arm::named(Registry::with_caps(
        PreTradeCaps::new()
            .with_market(
                INST,
                MarketCapsConfig {
                    inventory: Some(lots(CAP)),
                    resting: Some(lots(resting)),
                },
            )
            .unwrap(),
    ))
}

/// The owner's Start on `INST` (decision 0012), with its leases: its position must be known.
/// Only this call arms a market in this file, once, so no resync, fill or ladder tick before
/// it may have armed or moved the market.
fn arm(reg: &mut Registry) {
    untouched(reg);
    arm::start(reg, INST);
}

/// `INST` is as a fresh registry has it, disarmed in Cancel-only at generation 0: nothing but
/// the owner's Start (`arm`) changes it.
fn untouched(reg: &Registry) {
    let e = reg.entry(INST);
    assert_eq!(
        (e.armed(), e.state(), e.generation().get()),
        (false, EntryState::CancelOnly, 0),
        "a resync, fill or ladder tick moved the market"
    );
}

/// Builds and authorizes the place of `order`, the owner's Start pressed first once `INST`'s position is known
/// (decision 0012): until then nothing is armed, and the market's state refuses it. An armed
/// market must be exactly as `arm` left it, so a resync, fill or ladder tick that armed it, or
/// moved its state, fails here rather than being hidden by the arming.
fn place(reg: &mut Registry, order: NewOrder) -> Result<(), OmsError> {
    let e = reg.entry(INST);
    if e.armed() {
        assert_eq!(
            (e.state(), e.generation().get()),
            (EntryState::Quoting, 1),
            "a resync, fill or ladder tick moved the armed market"
        );
    } else {
        untouched(reg);
        if reg.position_known(INST) {
            arm(reg);
        }
    }
    // Authorized as a gateway is handed it, so it is not a held place its command's drop
    // releases (FBC-657c).
    reg.place(order).map(|cmd| arm::issue(reg, cmd))
}

/// What refuses a place before the first trustworthy resync: the market cannot be armed
/// while its position is unknown, so it stays Cancel-only.
fn held() -> OmsError {
    OmsError::State(StateRefusal::CancelOnly(INST))
}

fn ledger() -> FillLedger {
    FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap()
}

fn cfg() -> LadderConfig {
    LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap()
}

fn caps(source: SnapshotSource) -> OrderCaps {
    OrderCaps {
        snapshot_source: source,
        ..order_caps()
    }
}

fn key(n: u64) -> OrderKey {
    OrderKey {
        venue: None,
        ingest: n,
    }
}

/// Our open buy `c` of `qty` at 100 as the venue shows it, under `v`, filled `cum`.
fn shown(c: ClientOrderId, v: &str, qty: i64, cum: i64) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(c)),
        vid: vid(v),
        inst: INST,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(Ticks(100)),
        qty: lots(qty),
        cum_filled: lots(cum),
        post_only: None,
        reduce_only: None,
    }
}

/// A snapshot requested at the watermark `W` (monotonic `REQ`), of these orders and positions.
fn snapshot(orders: Vec<VenueOrderSnapshot>, pos: &[(InstrumentId, i64)]) -> ResyncSnapshot {
    snapshot_at(W, REQ, orders, pos)
}

fn snapshot_at(
    w: i64,
    req: u64,
    orders: Vec<VenueOrderSnapshot>,
    pos: &[(InstrumentId, i64)],
) -> ResyncSnapshot {
    ResyncSnapshot {
        watermark: WallNs(w),
        requested_at: MonoNs(req),
        orders,
        positions: pos.iter().map(|&(i, p)| (i, SignedLots(p))).collect(),
    }
}

fn resync(reg: &mut Registry, snap: &ResyncSnapshot) -> ResyncReport {
    resync_with(reg, SnapshotSource::Trustworthy, snap)
}

fn resync_with(reg: &mut Registry, source: SnapshotSource, snap: &ResyncSnapshot) -> ResyncReport {
    reg.resync(&cfg(), &caps(source), snap, key(1)).unwrap()
}

/// A buy fill of `qty` of our order `c` (venue id `v`), named `fid`, bringing the order's
/// cumulative fill to `cum` when given, executed at `exec` on the matching engine when given.
fn order_fill(c: ClientOrderId, v: &str, fid: &str, qty: i64, cum: Option<i64>) -> FillEvent {
    let ident = FillIdent::Venue {
        fill: fill_id(fid),
        vid: Some(vid(v)),
        cum_after: cum.map(lots),
    };
    fill(Some(c), ident, Side::Buy, qty, false)
}

fn exec(at: i64) -> Option<FillTime> {
    Some(FillTime {
        exch: ExchNs(at),
        kind: ExchTsKind::MatchingEngine,
        aligned: WallNs(at),
    })
}

/// Hands `f`, timed `time`, to the ledger at `now` and applies it.
fn apply(
    reg: &mut Registry,
    l: &mut FillLedger,
    f: &FillEvent,
    time: Option<FillTime>,
    now: u64,
) -> FillRouted {
    match l.admit(f, time, MonoNs(now)) {
        Admission::Apply(a) => reg.apply_fill(a).unwrap(),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

fn capped(worst: i64) -> OmsError {
    OmsError::Capped(CapRefusal::InventoryCap {
        inst: INST,
        side: Side::Buy,
        worst: Some(lots(worst)),
        cap: lots(CAP),
    })
}

#[test]
fn the_first_resync_seeds_the_positions_and_registers_our_open_orders() {
    let mut reg = registry();
    let (a, gone, other) = (cid(), cid(), cid());
    let mut foreign = shown(cid(), "f", 5, 0);
    foreign.cid = Some(CidMatch::Foreign(Namespace::new(9)));
    let mut ended = shown(gone, "g", 5, 5);
    ended.state = VenueOrderState::Filled;
    let mut elsewhere = shown(other, "o", 3, 0);
    elsewhere.inst = OTHER;
    let snap = snapshot(
        vec![shown(a, "a", 50, 25), foreign, ended, elsewhere],
        &[(INST, 25)],
    );
    let report = resync(&mut reg, &snap);
    // Every market the caps configure, the snapshot names or our orders rest on is seeded;
    // one the snapshot lists no position for is flat.
    assert_eq!(
        report.seeded,
        vec![(INST, SignedLots(25)), (OTHER, SignedLots(0))]
    );
    let mut registered = vec![a, other];
    registered.sort();
    assert_eq!(report.registered, registered);
    assert!(report.checks.is_empty() && report.unsettled.is_empty());
    assert_eq!(reg.position(INST), Some(SignedLots(25)));
    assert_eq!(reg.position(OTHER), Some(SignedLots(0)));
    // Our open order is registered as the venue shows it; another namespace's order and an
    // ended one are not.
    let rec = reg.get(a).unwrap();
    assert_eq!(rec.state(), OrdState::PartiallyFilled);
    assert_eq!(rec.vid(), Some(&vid("a")));
    assert_eq!((rec.cum_venue(), rec.cum_fills()), (lots(25), lots(25)));
    assert!(rec.from_snapshot());
    assert_eq!(reg.cid_of(&vid("a")), Some(a));
    assert!(reg.get(gone).is_none());
    assert_eq!(reg.len(), 2);
    // An earlier run's order is cancelled, never amended: its placement is not fully known.
    assert_eq!(reg.live(a).err(), Some(PermitRefusal::FromSnapshot(a)));
    assert!(reg.cancellable(a).is_ok());
    // Another namespace's open order holds the market's adding side (decision 0158) until an
    // order event ends it under its venue id.
    assert!(reg.not_ours_resting(INST));
    let mut gone_foreign = update(None, common::canceled(), 0);
    gone_foreign.cid = Some(CidMatch::Foreign(Namespace::new(9)));
    gone_foreign.vid = Some(vid("f"));
    reg.apply_update(&gone_foreign, key(2));
    assert!(!reg.not_ours_resting(INST));
    // The inventory cap counts its 25 unfilled lots once beside the seeded 25 (not its 25
    // filled ones again): a bid of one more lot is refused at 51, not 76.
    assert_eq!(place(&mut reg, placement(cid(), 100, 1)), Err(capped(51)));
    // Ended, it counts nothing more: its filled part is in the seeded position.
    let done = update(Some(a), common::canceled(), 25);
    reg.apply_update(&done, key(2));
    place(&mut reg, placement(cid(), 100, 25)).unwrap();
    // A market is seeded once: the next resync compares.
    let report = resync(&mut reg, &snapshot(vec![], &[(INST, 25)]));
    assert!(report.seeded.is_empty() && report.registered.is_empty());
    assert_eq!(
        report.checks,
        vec![
            PositionCheck::Agrees {
                inst: INST,
                position: SignedLots(25)
            },
            PositionCheck::Agrees {
                inst: OTHER,
                position: SignedLots(0)
            },
        ]
    );
}

#[test]
fn an_order_a_resync_registers_counts_against_the_resting_cap() {
    let mut reg = registry_resting(L0);
    let earlier = cid();
    let report = resync(
        &mut reg,
        &snapshot(vec![shown(earlier, "e", L0, 0)], &[(INST, 0)]),
    );
    assert_eq!(report.registered, vec![earlier]);
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(L0)));
    // An earlier run's bid fills the side's one L0 order: one more lot is refused at 12.
    assert_eq!(
        place(&mut reg, placement(cid(), 100, 1)),
        Err(OmsError::Capped(CapRefusal::RestingCap {
            inst: INST,
            side: Side::Buy,
            resting: Some(lots(L0 + 1)),
            cap: lots(L0),
        }))
    );
    // The other side is its own: an L0 offer is admitted.
    let mut offer = placement(cid(), 101, L0);
    offer.side = Side::Sell;
    place(&mut reg, offer).unwrap();
    // Ended, it rests nothing: an L0 bid is admitted.
    reg.apply_update(&update(Some(earlier), common::canceled(), 0), key(2));
    place(&mut reg, placement(cid(), 100, L0)).unwrap();
}

#[test]
fn an_order_a_resync_registers_is_sent_at_its_request_and_leaves_the_ladder_by_absence() {
    // Settle 500 ns, two absent snapshots: an absence counts once a snapshot's watermark is at
    // least the registering request's watermark plus the settle time.
    let ladder = LadderConfig::new(
        Duration::from_secs(1),
        Duration::from_nanos(500),
        Duration::from_secs(10),
        2,
    )
    .unwrap();
    let trustworthy = caps(SnapshotSource::Trustworthy);
    let mut reg = registry_resting(L0);
    let earlier = cid();
    let report = resync(
        &mut reg,
        &snapshot(vec![shown(earlier, "e", L0, 0)], &[(INST, 0)]),
    );
    assert_eq!(report.registered, vec![earlier]);
    // It was at the venue by the request that registered it: sent then (Reviewer B RB80-9).
    assert_eq!(
        reg.get(earlier).unwrap().sent_at(),
        Some((MonoNs(REQ), WallNs(W)))
    );
    // Stop cancels it and the venue does not know it: on the Unknown ladder, fully resting.
    reg.cancel_sent(earlier, RpcId(7), MonoNs(1_100)).unwrap();
    reg.on_outcome(
        earlier,
        OrderOp::Cancel(RpcId(7)),
        &ItemRef {
            idx: 0,
            cid: Some(earlier),
            vid: None,
        },
        &SubmitOutcome::Rejected(Reject {
            kind: RejectKind::NotFound,
            venue_code: None,
            raw: "not found".into(),
        }),
        MonoNs(1_200),
    )
    .unwrap();
    assert!(reg.get(earlier).unwrap().unknown_since().is_some());
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(L0)));
    // Absent before the settle time has passed: not counted.
    let report = reg
        .resync(
            &ladder,
            &trustworthy,
            &snapshot_at(W + 400, 1_400, vec![], &[(INST, 0)]),
            key(2),
        )
        .unwrap();
    assert!(report.ladder.lost.is_empty());
    assert_eq!(reg.get(earlier).unwrap().absent_snapshots(), 0);
    // Absent from two trustworthy snapshots past it: Lost, and the side rests nothing.
    for (n, w) in [(3, W + 500), (4, W + 900)] {
        let report = reg
            .resync(
                &ladder,
                &trustworthy,
                &snapshot_at(w, 2_000 + w as u64, vec![], &[(INST, 0)]),
                key(n),
            )
            .unwrap();
        assert_eq!(report.ladder.lost.is_empty(), n == 3, "resync {n}");
    }
    assert_eq!(
        reg.get(earlier).unwrap().state(),
        OrdState::Terminal(TerminalKind::Lost)
    );
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(0)));
    place(&mut reg, placement(cid(), 100, L0)).unwrap();
}

#[test]
fn the_position_is_unknown_and_nothing_is_built_until_the_first_resync_applies() {
    let mut reg = registry();
    let mut l = ledger();
    let unknown = held();
    assert_eq!(reg.position(INST), None);
    assert!(!reg.position_known(INST));
    // The owner's Start is refused while the position is unknown (decision 0012), so nothing
    // is built.
    let leases = arm::leases(&reg, INST);
    assert_eq!(
        reg.start(INST, leases),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    assert_eq!(
        place(&mut reg, placement(cid(), 100, 1)),
        Err(unknown.clone())
    );
    // A fill before the seed moves no position: it stays unknown, and only a resync's
    // snapshot can place the fill, so a seed by hand is refused.
    let stray = cid();
    let f = order_fill(stray, "s", "early", 4, Some(4));
    assert_eq!(
        apply(&mut reg, &mut l, &f, None, 10),
        FillRouted::OursUntracked(stray)
    );
    assert_eq!(reg.position(INST), None);
    assert_eq!(
        reg.seed_position(INST, SignedLots(4)),
        Err(OmsError::PositionMoved(INST))
    );
    // A resync refused leaves it unknown.
    let twice = snapshot(vec![], &[(INST, 4), (INST, 4)]);
    assert_eq!(
        reg.resync(&cfg(), &caps(SnapshotSource::Trustworthy), &twice, key(1)),
        Err(ResyncError::DuplicatePosition(INST))
    );
    assert_eq!(place(&mut reg, placement(cid(), 100, 1)), Err(unknown));
    // Applied, the position is the venue's and orders are admitted under it.
    let report = resync(&mut reg, &snapshot(vec![], &[(INST, 4)]));
    assert_eq!(report.seeded, vec![(INST, SignedLots(4))]);
    assert_eq!(reg.position(INST), Some(SignedLots(4)));
    assert!(reg.position_known(INST));
    place(&mut reg, placement(cid(), 100, 1)).unwrap();
    assert_eq!(
        reg.seed_position(INST, SignedLots(0)),
        Err(OmsError::PositionSeeded(INST))
    );
}

#[test]
fn a_later_resync_reports_a_desync_and_never_changes_the_inventory() {
    let mut reg = registry();
    let mut l = ledger();
    resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    let a = cid();
    place(&mut reg, placement(a, 100, 20)).unwrap();
    // Before the next request: 5 lots; after it, 3 executed before its watermark and 2 after.
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f1", 5, Some(5)),
        exec(1_500),
        2_000,
    );
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f2", 3, Some(8)),
        exec(2_900),
        3_100,
    );
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f3", 2, Some(10)),
        exec(3_200),
        3_200,
    );
    assert_eq!(reg.inventory(INST), SignedLots(10));
    // As of the watermark the ledger holds 8: a venue showing 8 agrees.
    let report = resync(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 8)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Agrees {
            inst: INST,
            position: SignedLots(8)
        }]
    );
    // A venue showing 6 is a desync, reported; the inventory is unchanged.
    let report = resync(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 6)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Desync {
            inst: INST,
            venue: SignedLots(6),
            ledger: Some(SignedLots(8))
        }]
    );
    assert_eq!(reg.inventory(INST), SignedLots(10));
    assert_eq!(reg.position(INST), Some(SignedLots(10)));
    // A resync requested before one already compared is not compared.
    let report = resync(&mut reg, &snapshot_at(2_500, 2_500, vec![], &[(INST, 5)]));
    assert_eq!(report.checks, vec![PositionCheck::Stale(INST)]);
    // A market not listed is flat; an untimed fill after the request is after the watermark.
    let report = resync(&mut reg, &snapshot_at(4_000, 4_000, vec![], &[]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Desync {
            inst: INST,
            venue: SignedLots(0),
            ledger: Some(SignedLots(10))
        }]
    );
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f4", 1, Some(11)),
        None,
        4_100,
    );
    let report = resync(&mut reg, &snapshot_at(4_050, 4_050, vec![], &[(INST, 10)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Agrees {
            inst: INST,
            position: SignedLots(10)
        }]
    );
    assert_eq!(reg.inventory(INST), SignedLots(11));
}

/// A fill of an earlier run's order resting at the request, executed after the request (at
/// 1 500) and so straddling the snapshot, delivered before the answer (at 900 the request is
/// not yet sent; at 1 100 it is) or after it.
#[test]
fn a_fill_between_the_request_and_the_snapshot_counts_exactly_once() {
    for before in [true, false] {
        // The snapshot shows the order filled 10 of 20 and the position 10: it holds the fill
        // that took the order from 6 to 10.
        let mut reg = registry();
        let mut l = ledger();
        let a = cid();
        let f = order_fill(a, "a", "x", 4, Some(10));
        let snap = snapshot(vec![shown(a, "a", 20, 10)], &[(INST, 10)]);
        if before {
            apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
            let report = resync(&mut reg, &snap);
            assert_eq!(report.seeded, vec![(INST, SignedLots(10))]);
        } else {
            resync(&mut reg, &snap);
            assert_eq!(
                apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
                FillRouted::InSnapshot(a)
            );
        }
        assert_eq!(reg.position(INST), Some(SignedLots(10)), "before: {before}");
        assert_eq!(reg.get(a).unwrap().cum_fills(), lots(10));
        // Delivered again, the ledger holds it.
        assert!(matches!(
            l.admit(&f, exec(1_500), MonoNs(1_200)),
            Admission::Duplicate
        ));

        // The snapshot shows the order filled 6: the fill came after it and counts on top.
        let mut reg = registry();
        let mut l = ledger();
        let snap = snapshot(vec![shown(a, "a", 20, 6)], &[(INST, 6)]);
        if before {
            apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
            let report = resync(&mut reg, &snap);
            assert_eq!(report.seeded, vec![(INST, SignedLots(10))]);
        } else {
            resync(&mut reg, &snap);
            assert!(matches!(
                apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
                FillRouted::Ours(c, _) if c == a
            ));
        }
        assert_eq!(reg.position(INST), Some(SignedLots(10)), "before: {before}");
        assert_eq!(reg.get(a).unwrap().cum_fills(), lots(10));
        // The order's 10 filled lots count once against the cap: 10 resting beside 10 held.
        assert_eq!(place(&mut reg, placement(cid(), 100, 31)), Err(capped(51)));
    }
}

#[test]
fn a_fill_of_an_order_the_snapshot_does_not_show_is_in_it_from_a_trustworthy_source() {
    for before in [true, false] {
        // The order ended between the request and the venue's read: the snapshot shows the
        // position with its fill and not the order.
        let mut reg = registry();
        let mut l = ledger();
        let gone = cid();
        let f = order_fill(gone, "g", "x", 5, Some(5));
        let snap = snapshot(vec![], &[(INST, 5)]);
        if before {
            apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
            resync(&mut reg, &snap);
        } else {
            resync(&mut reg, &snap);
            assert_eq!(
                apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
                FillRouted::InSnapshot(gone)
            );
        }
        assert_eq!(reg.position(INST), Some(SignedLots(5)), "before: {before}");
    }
    // An order placed after the seed is never in it.
    let mut reg = registry();
    let mut l = ledger();
    resync(&mut reg, &snapshot(vec![], &[]));
    let a = cid();
    place(&mut reg, placement(a, 100, 5)).unwrap();
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "x", 5, Some(5)),
        exec(900),
        1_100,
    );
    assert_eq!(reg.position(INST), Some(SignedLots(5)));
}

#[test]
fn a_fill_nothing_places_leaves_the_market_unknown() {
    // A fill of an order the registry held before the seed and the snapshot does not show,
    // executed after the request, may or may not be in it: the order may have reached the
    // venue after its read.
    let mut reg = registry();
    let mut l = ledger();
    let early = cid();
    reg.insert(placement(early, 100, 5)).unwrap();
    let f = order_fill(early, "g", "x", 5, Some(5));
    apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
    let snap = snapshot(vec![], &[(INST, 5)]);
    let report = resync(&mut reg, &snap);
    assert!(report.seeded.is_empty());
    assert_eq!(report.unsettled, vec![(INST, f.key())]);
    assert_eq!(reg.position(INST), None);
    // A resync requested after it arrived places it: the snapshot holds it.
    let later = snapshot_at(2_000, 2_000, vec![], &[(INST, 5)]);
    let report = resync(&mut reg, &later);
    assert_eq!(report.seeded, vec![(INST, SignedLots(5))]);
    assert_eq!(reg.position(INST), Some(SignedLots(5)));
    // Executed at or before the watermark, it is in the snapshot.
    let mut reg = registry();
    let mut l = ledger();
    reg.insert(placement(early, 100, 5)).unwrap();
    apply(&mut reg, &mut l, &f, exec(1_000), 1_100);
    resync(&mut reg, &snap);
    assert_eq!(reg.position(INST), Some(SignedLots(5)));

    // After the seed, such a fill makes the position unknown for the rest of the process.
    let mut reg = registry();
    let mut l = ledger();
    reg.insert(placement(early, 100, 5)).unwrap();
    resync(&mut reg, &snapshot(vec![], &[]));
    arm(&mut reg);
    assert_eq!(
        apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
        FillRouted::Unsettled(early)
    );
    assert_eq!(reg.position(INST), None);
    assert_eq!(
        place(&mut reg, placement(cid(), 100, 1)),
        Err(OmsError::Capped(CapRefusal::PositionUnknown(INST)))
    );
    let report = resync(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 5)]));
    assert!(report.seeded.is_empty());
    assert_eq!(report.checks, vec![PositionCheck::Unsettled(INST)]);
    assert_eq!(
        reg.seed_position(INST, SignedLots(5)),
        Err(OmsError::PositionSeeded(INST))
    );
    // Later fills still count on the ledger, the position staying unknown.
    let g2 = cid();
    apply(
        &mut reg,
        &mut l,
        &order_fill(g2, "h", "y", 1, None),
        None,
        3_100,
    );
    assert_eq!(reg.position(INST), None);
}

#[test]
fn a_fill_without_a_cumulative_fill_is_placed_by_its_time() {
    // The snapshot shows the order; the fill reports no cumulative fill.
    let a = cid();
    let snap = snapshot(vec![shown(a, "a", 20, 10)], &[(INST, 10)]);
    // Executed before the watermark: in the snapshot.
    let mut reg = registry();
    let mut l = ledger();
    resync(&mut reg, &snap);
    let f = order_fill(a, "a", "x", 4, None);
    assert_eq!(
        apply(&mut reg, &mut l, &f, exec(900), 1_100),
        FillRouted::InSnapshot(a)
    );
    assert_eq!(reg.position(INST), Some(SignedLots(10)));
    // Delivered before the request was sent: in the snapshot, whatever its time.
    let mut reg = registry();
    let mut l = ledger();
    apply(&mut reg, &mut l, &f, None, 900);
    resync(&mut reg, &snap);
    assert_eq!(reg.position(INST), Some(SignedLots(10)));
    // Executed after it, or untimed, nothing places it.
    let mut reg = registry();
    let mut l = ledger();
    apply(&mut reg, &mut l, &f, None, 1_100);
    let report = resync(&mut reg, &snap);
    assert_eq!(report.unsettled, vec![(INST, f.key())]);
    assert_eq!(reg.position(INST), None);
    // The order is registered all the same, so a cancel reaches it.
    assert_eq!(report.registered, vec![a]);
    assert!(reg.get(a).unwrap().from_snapshot());
}

#[test]
fn an_order_registered_before_the_seed_counts_the_fill_the_snapshot_shows() {
    // The consumer registered an order before the seed; its fills arrived before the answer.
    let mut reg = registry();
    let mut l = ledger();
    let a = cid();
    reg.insert(placement(a, 100, 20)).unwrap();
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f1", 4, Some(4)),
        exec(900),
        900,
    );
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f2", 6, Some(10)),
        exec(1_500),
        1_100,
    );
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f3", 2, Some(12)),
        exec(1_600),
        1_200,
    );
    // The snapshot shows it filled 10: f3 came after it.
    let report = resync(
        &mut reg,
        &snapshot(vec![shown(a, "a", 20, 10)], &[(INST, 10)]),
    );
    assert_eq!(report.seeded, vec![(INST, SignedLots(12))]);
    assert!(report.registered.is_empty());
    let rec = reg.get(a).unwrap();
    assert_eq!(rec.cum_fills(), lots(12));
    assert!(!rec.from_snapshot());
    assert_eq!(rec.state(), OrdState::PartiallyFilled);
    // Its later fills count; one the snapshot already showed does not.
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f4", 8, Some(20)),
        exec(2_000),
        2_000,
    );
    assert_eq!(reg.position(INST), Some(SignedLots(20)));
    assert_eq!(
        reg.get(a).unwrap().state(),
        OrdState::Terminal(fbc_oms::TerminalKind::Filled)
    );
    // A fill of an order not shown, executed after the watermark and arriving after the seed:
    // the order may have reached the venue after its read, so nothing places the fill.
    let b = cid();
    let mut reg2 = registry();
    let mut l2 = ledger();
    reg2.insert(placement(b, 100, 5)).unwrap();
    resync(&mut reg2, &snapshot(vec![], &[(INST, 5)]));
    assert_eq!(
        apply(
            &mut reg2,
            &mut l2,
            &order_fill(b, "b", "g", 5, Some(5)),
            exec(1_500),
            1_100
        ),
        FillRouted::Unsettled(b)
    );
    assert_eq!(reg2.position(INST), None);
    assert_eq!(reg2.get(b).unwrap().cum_fills(), lots(5));
    // Its seeded fill count covering the order ends it.
    let mut reg3 = registry();
    let mut l3 = ledger();
    let c = cid();
    reg3.insert(placement(c, 100, 10)).unwrap();
    apply(
        &mut reg3,
        &mut l3,
        &order_fill(c, "c", "h", 4, Some(10)),
        exec(1_500),
        1_100,
    );
    resync(
        &mut reg3,
        &snapshot(vec![shown(c, "c", 10, 6)], &[(INST, 6)]),
    );
    assert_eq!(
        reg3.get(c).unwrap().state(),
        OrdState::Terminal(fbc_oms::TerminalKind::Filled)
    );
    assert_eq!(reg3.position(INST), Some(SignedLots(10)));
}

#[test]
fn every_resync_reconciles_the_orders_the_registry_holds() {
    let mut reg = registry();
    resync(&mut reg, &snapshot(vec![], &[]));
    let a = cid();
    place(&mut reg, placement(a, 100, 10)).unwrap();
    // The snapshot shows it resting, filled 3: an order update, which never moves the
    // inventory (decision 0005, I3).
    let report = resync(
        &mut reg,
        &snapshot_at(2_000, 2_000, vec![shown(a, "a", 10, 3)], &[]),
    );
    let rec = reg.get(a).unwrap();
    assert_eq!(rec.state(), OrdState::PartiallyFilled);
    assert_eq!((rec.cum_venue(), rec.cum_fills()), (lots(3), lots(0)));
    assert_eq!(reg.inventory(INST), SignedLots(0));
    assert!(report.untracked.is_empty());
    // An open order of ours the registry does not hold, on a seeded market, is reported for
    // 0005's I7 and registered as an orphan (decision 0108, tests/orphans.rs); one whose venue
    // id another order of ours holds is neither.
    let (orphan, clash) = (cid(), cid());
    let report = resync(
        &mut reg,
        &snapshot_at(
            3_000,
            3_000,
            vec![shown(orphan, "o", 5, 0), shown(clash, "a", 5, 0)],
            &[],
        ),
    );
    assert_eq!(report.untracked, vec![(orphan, vid("o"))]);
    assert!(reg.get(orphan).is_some_and(|rec| rec.from_snapshot()));
    assert!(reg.get(clash).is_none());
    // At the seed, an order whose venue id another order holds is not registered either.
    let mut reg = registry();
    let b = cid();
    reg.insert(placement(b, 100, 5)).unwrap();
    let mut ack = update(Some(b), VenueOrderState::Open, 0);
    ack.vid = Some(vid("b"));
    reg.apply_update(&ack, key(0));
    let report = resync(&mut reg, &snapshot(vec![shown(clash, "b", 5, 0)], &[]));
    assert!(report.registered.is_empty());
    assert!(reg.get(clash).is_none());
}

#[test]
fn a_resync_applies_to_the_unknown_ladder_too() {
    let mut reg = registry();
    resync(&mut reg, &snapshot(vec![], &[]));
    let a = cid();
    place(&mut reg, placement(a, 100, 5)).unwrap();
    reg.placement_sent(a, MonoNs(0), WallNs(0)).unwrap();
    // Unanswered past the intent timeout: on the ladder.
    let plan = reg.ladder(&cfg(), &order_caps(), MonoNs(2_000_000_000));
    assert_eq!(plan.escalated, vec![a]);
    // Absent from a trustworthy snapshot past the settle time: lost.
    let report = resync(&mut reg, &snapshot_at(5_000, 5_000, vec![], &[]));
    assert_eq!(report.ladder.lost, vec![a]);
    // Shown, an order on the ladder is resolved there and not applied a second time.
    let b = cid();
    place(&mut reg, placement(b, 100, 5)).unwrap();
    reg.placement_sent(b, MonoNs(0), WallNs(0)).unwrap();
    reg.ladder(&cfg(), &order_caps(), MonoNs(2_000_000_000));
    let report = resync(
        &mut reg,
        &snapshot_at(6_000, 6_000, vec![shown(b, "b", 5, 0)], &[]),
    );
    assert_eq!(report.ladder.resolved, vec![(b, OrdState::Open)]);
}

#[test]
fn a_resync_that_cannot_be_applied_is_refused_whole() {
    let a = cid();
    let mut reg = registry();
    let twice = snapshot(vec![shown(a, "a", 5, 0), shown(a, "b", 5, 0)], &[]);
    assert_eq!(
        reg.resync(&cfg(), &order_caps(), &twice, key(1)),
        Err(ResyncError::DuplicateOrder(a))
    );
    assert!(reg.is_empty() && reg.position(INST).is_none());
    // A position past a lot count once the fill after the snapshot is added.
    let mut l = ledger();
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "x", 2, Some(i64::MAX)),
        exec(1_500),
        1_100,
    );
    let huge = snapshot(vec![shown(a, "a", 5, 0)], &[(INST, i64::MAX)]);
    assert_eq!(
        reg.resync(&cfg(), &order_caps(), &huge, key(1)),
        Err(ResyncError::Overflow(INST))
    );
    // An order's fill count past a lot count: the cumulative fill shown plus the fill after.
    let near = snapshot(vec![shown(a, "a", i64::MAX, i64::MAX - 1)], &[]);
    assert_eq!(
        reg.resync(&cfg(), &order_caps(), &near, key(1)),
        Err(ResyncError::Overflow(INST))
    );
    assert!(reg.is_empty() && reg.position(INST).is_none());
    // The refusals say what was refused.
    assert!(
        ResyncError::DuplicatePosition(INST)
            .to_string()
            .contains("twice")
    );
    assert!(ResyncError::DuplicateOrder(a).to_string().contains("twice"));
    assert!(
        ResyncError::Overflow(INST)
            .to_string()
            .contains("overflows")
    );
    let err: &dyn std::error::Error = &ResyncError::Overflow(INST);
    assert!(err.source().is_none());
}

#[test]
fn a_ledger_position_past_a_lot_count_is_reported_as_such() {
    // Seeded at the largest position; then a sell of all of it executed after the next
    // watermark and a buy back executed before it, both arriving after its request: as of the
    // watermark the ledger would hold twice the largest position.
    let mut reg = registry();
    let mut l = ledger();
    resync(&mut reg, &snapshot(vec![], &[(INST, i64::MAX)]));
    let (s, b) = (cid(), cid());
    let sell = NewOrder {
        side: Side::Sell,
        ..placement(s, 100, i64::MAX)
    };
    reg.insert(sell).unwrap();
    reg.insert(placement(b, 100, i64::MAX)).unwrap();
    let mut out = order_fill(s, "s", "s", i64::MAX, None);
    out.side = Side::Sell;
    apply(&mut reg, &mut l, &out, exec(3_500), 3_100);
    apply(
        &mut reg,
        &mut l,
        &order_fill(b, "b", "b", i64::MAX, None),
        exec(2_900),
        3_200,
    );
    assert_eq!(reg.position(INST), Some(SignedLots(i64::MAX)));
    let report = resync(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 0)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Desync {
            inst: INST,
            venue: SignedLots(0),
            ledger: None
        }]
    );
}

#[test]
fn an_order_shown_without_our_client_id_is_still_shown() {
    // The venue's snapshot names the order by its venue id only, the venue id the registry
    // holds it by: a fill of it after the read is not in the snapshot, though no order under
    // its client id is shown. (An order shown so that the registry does not hold keeps its
    // market unseeded, decision 0154: the tests below.)
    for before in [true, false] {
        let mut reg = registry();
        let mut l = ledger();
        let a = cid();
        reg.insert(placement(a, 100, 20)).unwrap();
        let mut open = update(Some(a), VenueOrderState::Open, 0);
        open.vid = Some(vid("a"));
        reg.apply_update(&open, key(0));
        let mut bare = shown(a, "a", 20, 6);
        bare.cid = None;
        let snap = snapshot(vec![bare], &[(INST, 6)]);
        let f = order_fill(a, "a", "x", 4, Some(10));
        if before {
            apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
            let report = resync(&mut reg, &snap);
            assert!(report.registered.is_empty() && report.without_cid.is_empty());
        } else {
            resync(&mut reg, &snap);
            assert!(matches!(
                apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
                FillRouted::Ours(c, _) if c == a
            ));
        }
        assert_eq!(reg.position(INST), Some(SignedLots(10)), "before: {before}");
    }
}

/// 0055's rule 2 by venue id alone: a seed that showed an order of ours the registry did not
/// hold under its venue id but not our client id (open under a non-canonical client id, as a
/// venue echoing ours upper-cased or escaped shows it, or ended with no client id) still
/// places a fill of it by what it showed, which decision 0154 leaves as it was.
#[test]
fn an_order_the_seed_showed_by_its_venue_id_alone_has_its_fills_placed_by_what_it_showed() {
    for (shown_cid, state) in [
        (Some(CidMatch::Unparseable), VenueOrderState::Open),
        (None, VenueOrderState::Filled),
    ] {
        let mut reg = registry();
        let mut l = ledger();
        let a = cid();
        let bare = VenueOrderSnapshot {
            cid: shown_cid,
            state: state.clone(),
            ..shown(a, "a", 20, 6)
        };
        let report = resync(&mut reg, &snapshot(vec![bare], &[(INST, 6)]));
        assert!(report.registered.is_empty() && report.without_cid.is_empty());
        assert!(report.seeded.contains(&(INST, SignedLots(6))), "{report:?}");
        // Shown filled 6 and filled to 10 after the read: it moves the seed by 4.
        assert_eq!(
            apply(
                &mut reg,
                &mut l,
                &order_fill(a, "a", "x", 4, Some(10)),
                exec(1_500),
                1_100
            ),
            FillRouted::OursUntracked(a)
        );
        assert_eq!(reg.position(INST), Some(SignedLots(10)), "{state:?}");
    }
}

/// Our open buy `qty` at 100 as the venue shows it under `v` with no client id, which no order
/// the registry holds had: an earlier run's order the venue lists by venue id alone, or one
/// placed in the venue's UI (decision 0154).
fn without_cid(v: &str, qty: i64) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: None,
        ..shown(cid(), v, qty, 0)
    }
}

/// Reviewer B's RB80-1 on PR #80 (FBC-5orj, decision 0154): an open order without a client id
/// that the registry does not hold counts on neither cap, so the first trustworthy resync that
/// shows one seeds nothing on its market, and reports it; the other markets seed, and a later
/// resync not showing it seeds the market.
#[test]
fn a_resync_seeds_no_market_on_which_it_shows_an_open_order_without_a_client_id() {
    let mut reg = registry();
    let a = cid();
    let mut ended = without_cid("e", 5);
    ended.state = VenueOrderState::Filled;
    let mut elsewhere = without_cid("w", 1);
    elsewhere.inst = OTHER;
    elsewhere.state = common::canceled();
    let orders = vec![
        without_cid("u", 5),
        without_cid("t", 2),
        without_cid("u", 5),
        ended,
        elsewhere,
        shown(a, "a", 3, 0),
    ];
    let pos = [(INST, 0), (OTHER, 2)];
    let report = resync(&mut reg, &snapshot(orders.clone(), &pos));
    // Each open one reported once, by instrument then venue id; an ended one is not.
    assert_eq!(report.without_cid, vec![(INST, vid("t")), (INST, vid("u"))]);
    // The other market is seeded; ours is still registered, so a cancel reaches it.
    assert_eq!(report.seeded, vec![(OTHER, SignedLots(2))]);
    assert_eq!(report.registered, vec![a]);
    assert!(report.unsettled.is_empty() && report.checks.is_empty());
    assert_eq!(reg.position(OTHER), Some(SignedLots(2)));
    assert_eq!(reg.cancel_many(&[a], &order_caps()).commands.len(), 1);
    // As on any market not seeded: the position is unknown, the owner's Start, Flatten and
    // Wind-down are refused (decision 0012), so the market stays disarmed and Cancel-only and
    // a place is refused there, before the caps' own refusal of an unknown position is reached.
    assert_eq!(reg.position(INST), None);
    let leases = arm::leases(&reg, INST);
    assert_eq!(
        reg.start(INST, leases),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    let leases = arm::leases(&reg, INST);
    assert_eq!(
        reg.flatten(INST, leases),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    let leases = arm::leases(&reg, INST);
    assert_eq!(
        reg.wind_down(INST, leases),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    assert_eq!(place(&mut reg, placement(cid(), 100, 1)), Err(held()));
    // It is not ours: no order is registered for it, and it is in view as not ours.
    assert!(reg.cid_of(&vid("u")).is_none());
    assert!(reg.foreign_in_view(INST));
    // Shown again, it keeps the market unseeded.
    let report = resync(&mut reg, &snapshot_at(2_000, 2_000, orders, &pos));
    assert!(report.seeded.is_empty());
    assert_eq!(report.without_cid.len(), 2);
    assert_eq!(reg.position(INST), None);
    // An order-entry epoch end stamps the two shown resting (decision 0158 item 5).
    reg.order_entry_epoch_ended(MonoNs(2_000));
    // A resync not showing it, requested at least the lag bound after that stamp, seeds the
    // market and shows both gone, and orders are built on it.
    let report = resync(
        &mut reg,
        &snapshot_at(3_000, 3_000, vec![shown(a, "a", 3, 0)], &pos),
    );
    assert!(report.without_cid.is_empty());
    assert_eq!(report.seeded, vec![(INST, SignedLots(0))]);
    assert_eq!(reg.position(INST), Some(SignedLots(0)));
    assert_eq!(
        report.not_ours_lifted,
        vec![(INST, Some(vid("t"))), (INST, Some(vid("u")))]
    );
    place(&mut reg, placement(cid(), 100, CAP - 3)).unwrap();
}

/// Decision 0154: a resync from a source that is not trustworthy seeds nothing anyway, and
/// still reports such an order.
#[test]
fn an_untrustworthy_resync_reports_an_open_order_without_a_client_id_too() {
    let mut reg = registry();
    let report = resync_with(
        &mut reg,
        SnapshotSource::Untrustworthy,
        &snapshot(vec![without_cid("u", 5)], &[(INST, 0)]),
    );
    assert!(report.untrustworthy && report.seeded.is_empty());
    assert_eq!(report.without_cid, vec![(INST, vid("u"))]);
}

/// Decision 0154: a fill of ours naming the venue id of an order shown without a client id is
/// not placed against what the snapshot showed of that order, since the market is not seeded;
/// a later resync not showing the order places it as any fill before its seed.
#[test]
fn a_fill_naming_an_order_shown_without_a_client_id_is_placed_by_the_seed_that_does_not_show_it() {
    let mut reg = registry();
    let mut l = ledger();
    let a = cid();
    let mut bare = without_cid("a", 20);
    bare.cum_filled = lots(6);
    resync(&mut reg, &snapshot(vec![bare], &[(INST, 6)]));
    assert_eq!(reg.position(INST), None);
    // Shown filled 6 and filled to 10 after the read, it would have moved the seed by 4.
    let f = order_fill(a, "a", "x", 4, Some(10));
    assert_eq!(
        apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
        FillRouted::OursUntracked(a)
    );
    assert_eq!(reg.position(INST), None);
    // The venue's position at the later request holds it: counted once.
    let report = resync(&mut reg, &snapshot_at(2_000, 2_000, vec![], &[(INST, 10)]));
    assert_eq!(report.seeded, vec![(INST, SignedLots(10))]);
    assert_eq!(reg.position(INST), Some(SignedLots(10)));
}

/// Decision 0154's residual, closed by decision 0158: on a market seeded before, a resync
/// showing such an order reports it. The caps still do not count it, but while it is shown
/// resting, with the position flat and a bare bid of `L0` resting, a bid of the whole inventory
/// cap is refused rather than admitted at a worst case past the cap by the bare bid's size
/// (Reviewer B's scratch test on PR #80). A later trustworthy resync not showing it, requested
/// after an epoch end stamped it, shows it gone, and the bid is admitted.
#[test]
fn on_a_seeded_market_an_open_order_without_a_client_id_is_reported_and_holds_places() {
    let mut reg = registry();
    resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    let report = resync(
        &mut reg,
        &snapshot_at(2_000, 2_000, vec![without_cid("u", L0)], &[(INST, 0)]),
    );
    assert_eq!(report.without_cid, vec![(INST, vid("u"))]);
    assert!(report.seeded.is_empty() && report.untracked.is_empty());
    assert_eq!(
        report.checks,
        vec![PositionCheck::Agrees {
            inst: INST,
            position: SignedLots(0)
        }]
    );
    assert_eq!(reg.position(INST), Some(SignedLots(0)));
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(0)));
    assert!(reg.not_ours_resting(INST));
    assert_eq!(
        place(&mut reg, placement(cid(), 100, CAP)),
        Err(OmsError::NotOursResting {
            inst: INST,
            side: Side::Buy
        })
    );
    reg.order_entry_epoch_ended(MonoNs(2_000));
    let report = resync(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 0)]));
    assert_eq!(report.not_ours_lifted, vec![(INST, Some(vid("u")))]);
    assert!(!reg.not_ours_resting(INST));
    place(&mut reg, placement(cid(), 100, CAP)).unwrap();
}

/// Reviewer B's P1 on PR #80: an order the registry held before the first resync may reach the
/// venue after it read the account, so the snapshot not showing it says nothing of its fills
/// executed after the watermark. Counted as in the snapshot, a 50-lot fill would vanish and
/// the $50 inventory cap admit 50 lots more.
#[test]
fn a_fill_of_an_order_registered_before_the_seed_and_not_shown_is_never_assumed_in_it() {
    // Its fill arrives after the answer: the position becomes unknown, nothing is built.
    let mut reg = registry();
    let mut l = ledger();
    let b = cid();
    reg.insert(placement(b, 100, CAP)).unwrap();
    resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    arm(&mut reg);
    let f = order_fill(b, "b", "x", CAP, Some(CAP));
    assert_eq!(
        apply(&mut reg, &mut l, &f, exec(1_500), 1_100),
        FillRouted::Unsettled(b)
    );
    assert_eq!(reg.position(INST), None);
    assert_eq!(
        place(&mut reg, placement(cid(), 100, CAP)),
        Err(OmsError::Capped(CapRefusal::PositionUnknown(INST)))
    );
    // Its fill arrives before the answer: the market is not seeded.
    let mut reg = registry();
    let mut l = ledger();
    reg.insert(placement(b, 100, CAP)).unwrap();
    apply(&mut reg, &mut l, &f, exec(1_500), 1_100);
    let report = resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    assert!(report.seeded.is_empty());
    assert_eq!(report.unsettled, vec![(INST, f.key())]);
    assert_eq!(reg.position(INST), None);
    // Executed by the watermark, the snapshot holds it all the same.
    let mut reg = registry();
    let mut l = ledger();
    reg.insert(placement(b, 100, CAP)).unwrap();
    resync(&mut reg, &snapshot(vec![], &[(INST, CAP)]));
    assert_eq!(
        apply(&mut reg, &mut l, &f, exec(W), 1_100),
        FillRouted::InSnapshot(b)
    );
    assert_eq!(reg.position(INST), Some(SignedLots(CAP)));
}

/// Reviewer A's finding on PR #80: a snapshot source that can be stale or incomplete, or none,
/// seeds no market, so order entry stays held until a trustworthy resync.
#[test]
fn a_resync_seeds_nothing_unless_the_snapshot_source_is_trustworthy() {
    for source in [SnapshotSource::Untrustworthy, SnapshotSource::None] {
        let mut reg = registry();
        let report = resync_with(&mut reg, source, &snapshot(vec![], &[(INST, 0)]));
        assert!(report.untrustworthy, "{source:?}");
        assert!(report.seeded.is_empty() && report.unsettled.is_empty());
        assert_eq!(reg.position(INST), None);
        assert_eq!(place(&mut reg, placement(cid(), 100, 1)), Err(held()));
        // A trustworthy one then seeds it.
        let report = resync(&mut reg, &snapshot_at(2_000, 2_000, vec![], &[(INST, 0)]));
        assert!(!report.untrustworthy);
        assert_eq!(report.seeded, vec![(INST, SignedLots(0))]);
        place(&mut reg, placement(cid(), 100, 1)).unwrap();
    }
}

/// Reviewer B's P2 on PR #80: our open orders on a market the resync does not seed must still
/// be registered, or a Stop's cancel of every order the registry holds cannot reach them.
#[test]
fn our_open_orders_on_a_market_left_unseeded_are_registered_and_cancellable() {
    // Left unseeded by a fill nothing places (shown, no cumulative fill, untimed).
    let mut reg = registry();
    let mut l = ledger();
    let a = cid();
    let f = order_fill(a, "a", "x", 4, None);
    apply(&mut reg, &mut l, &f, None, 1_100);
    let report = resync(
        &mut reg,
        &snapshot(vec![shown(a, "a", 20, 10)], &[(INST, 10)]),
    );
    assert_eq!(report.unsettled, vec![(INST, f.key())]);
    assert_eq!(report.registered, vec![a]);
    assert_eq!(reg.position(INST), None);
    assert_eq!(reg.cid_of(&vid("a")), Some(a));
    assert_eq!(reg.cancel_many(&[a], &order_caps()).commands.len(), 1);
    // A later resync seeds the market, counting the order's shown fill and the one after.
    let report = resync(
        &mut reg,
        &snapshot_at(2_000, 2_000, vec![shown(a, "a", 20, 14)], &[(INST, 14)]),
    );
    assert_eq!(report.seeded, vec![(INST, SignedLots(14))]);
    assert_eq!(reg.get(a).unwrap().cum_fills(), lots(14));

    // Left unseeded by an untrustworthy source.
    let mut reg = registry();
    let b = cid();
    let report = resync_with(
        &mut reg,
        SnapshotSource::Untrustworthy,
        &snapshot(vec![shown(b, "b", 5, 0)], &[]),
    );
    assert_eq!(report.registered, vec![b]);
    assert_eq!(reg.cancel_many(&[b], &order_caps()).commands.len(), 1);

    // On a market whose position a fill made unknown after the seed, an open order of ours
    // the registry does not hold is reported (0005's I7), as on a seeded one.
    let mut reg = registry();
    let mut l = ledger();
    let early = cid();
    reg.insert(placement(early, 100, 5)).unwrap();
    resync(&mut reg, &snapshot(vec![], &[]));
    apply(
        &mut reg,
        &mut l,
        &order_fill(early, "e", "y", 5, Some(5)),
        exec(1_500),
        1_100,
    );
    assert_eq!(reg.position(INST), None);
    let orphan = cid();
    let report = resync(
        &mut reg,
        &snapshot_at(3_000, 3_000, vec![shown(orphan, "o", 5, 0)], &[]),
    );
    assert_eq!(report.untracked, vec![(orphan, vid("o"))]);
}

/// A trustworthy source whose resync reads the account as `reads` declares (decision 0095).
fn resync_reads(reg: &mut Registry, reads: SnapshotReads, snap: &ResyncSnapshot) -> ResyncReport {
    let caps = OrderCaps {
        snapshot_reads: reads,
        ..caps(SnapshotSource::Trustworthy)
    };
    reg.resync(&cfg(), &caps, snap, key(1)).unwrap()
}

/// The instants, on the matching engine's clock and after the request at `W`, the venue read
/// the open orders and the positions at.
#[derive(Copy, Clone, Debug)]
struct Reads {
    orders: i64,
    positions: i64,
}

/// A fill landing around a resync, as a venue reading the account at `reads` would show it.
/// An earlier run's buy `a` (venue id "a") of `qty` lots was filled 6 at the request, the
/// position 6. The fill takes it to 10 at `exec` (after the request): its event reports the
/// cumulative fill when `cum` is set and the matching-engine time when `timed` is, and reaches
/// us after the request was sent, before the answer when `before` is set, after it otherwise.
/// Every fill of it is in the true position, 10, once all of them counted.
#[derive(Copy, Clone, Debug)]
struct Straddle {
    reads: Reads,
    qty: i64,
    exec: i64,
    cum: bool,
    timed: bool,
    before: bool,
}

impl Straddle {
    /// What the venue's two reads show: the order filled 10 (gone when that fills it) if the
    /// fill came before the orders were read, 6 otherwise; the position 10 if it came before
    /// the positions were read, 6 otherwise.
    fn snapshot(&self, a: ClientOrderId) -> ResyncSnapshot {
        let orders = if self.exec < self.reads.orders {
            if self.qty == 10 {
                vec![]
            } else {
                vec![shown(a, "a", self.qty, 10)]
            }
        } else {
            vec![shown(a, "a", self.qty, 6)]
        };
        let pos = if self.exec < self.reads.positions {
            10
        } else {
            6
        };
        snapshot(orders, &[(INST, pos)])
    }

    fn fill(&self, a: ClientOrderId) -> FillEvent {
        order_fill(a, "a", "x", 4, self.cum.then_some(10))
    }

    fn time(&self) -> Option<FillTime> {
        if self.timed { exec(self.exec) } else { None }
    }

    /// Applies the fill and the resync in the order they reach us, returning the registry,
    /// the ledger and the resync's report.
    fn run(&self, reads: SnapshotReads, a: ClientOrderId) -> (Registry, FillLedger, ResyncReport) {
        let mut reg = registry();
        let mut l = ledger();
        let (f, snap) = (self.fill(a), self.snapshot(a));
        let report = if self.before {
            apply(&mut reg, &mut l, &f, self.time(), 1_100);
            resync_reads(&mut reg, reads, &snap)
        } else {
            let report = resync_reads(&mut reg, reads, &snap);
            let routed = apply(&mut reg, &mut l, &f, self.time(), 1_100);
            assert_eq!(routed, FillRouted::Unsettled(a), "{self:?}");
            report
        };
        (reg, l, report)
    }
}

/// Every straddle of a fill around two reads in `reads`, at `execs`.
fn straddles(reads: &[Reads], execs: &[i64], cums: &[bool]) -> Vec<Straddle> {
    let mut all = Vec::new();
    for &reads in reads {
        for &qty in &[20, 10] {
            for &exec in execs {
                for &cum in cums {
                    for timed in [true, false] {
                        for before in [true, false] {
                            all.push(Straddle {
                                reads,
                                qty,
                                exec,
                                cum,
                                timed,
                                before,
                            });
                        }
                    }
                }
            }
        }
    }
    all
}

/// Reviewer B's RB80-2 on PR #80 (FBC-k7t7): a venue whose resync reads the open orders and
/// the positions in two requests, in either order, can have a fill land between them, shown in
/// the order's cumulative fill and not in the position, or the reverse. Declared as two reads,
/// neither the order's shown cumulative fill nor its absence places the fill: only the fill's
/// arrival before the request or its matching-engine time by the watermark would, and here
/// neither does, so the market is left unknown, never seeded short (the fill never counted)
/// or long (counted twice), until a resync requested after the fill arrived seeds it.
#[test]
fn a_snapshot_of_two_reads_never_places_a_fill_by_its_orders_shown_cumulative_fill() {
    let positions_first = Reads {
        positions: 2_000,
        orders: 3_000,
    };
    let orders_first = Reads {
        orders: 2_000,
        positions: 3_000,
    };
    // Before both reads, between them and after both.
    let execs = [1_500, 2_500, 3_500];
    for s in straddles(&[positions_first, orders_first], &execs, &[true, false]) {
        let a = cid();
        let (mut reg, mut l, report) = s.run(SnapshotReads::Separate, a);
        // Never a wrong position: unknown, and nothing built on it.
        assert_eq!(reg.position(INST), None, "{s:?}");
        let fill = s.fill(a);
        if s.before {
            // Not seeded: the fill is held for the next resync.
            assert!(report.seeded.is_empty(), "{s:?}");
            assert_eq!(report.unsettled, vec![(INST, fill.key())], "{s:?}");
            assert_eq!(place(&mut reg, placement(cid(), 100, 1)), Err(held()));
            // A resync requested after it arrived holds it by its arrival: the true position.
            let mut later = s.snapshot(a);
            later.watermark = WallNs(4_000);
            later.requested_at = MonoNs(4_000);
            later.orders = if s.qty == 10 {
                vec![]
            } else {
                vec![shown(a, "a", s.qty, 10)]
            };
            later.positions = vec![(INST, SignedLots(10))];
            let report = resync_reads(&mut reg, SnapshotReads::Separate, &later);
            assert_eq!(report.seeded, vec![(INST, SignedLots(10))], "{s:?}");
            assert_eq!(reg.position(INST), Some(SignedLots(10)), "{s:?}");
            if s.qty == 20 {
                assert_eq!(reg.get(a).unwrap().cum_fills(), lots(10), "{s:?}");
            }
        } else {
            // Seeded from the snapshot, then the fill nothing places makes it unknown for the
            // rest of the process: a later resync compares nothing and seeds nothing.
            assert_eq!(report.seeded.len(), 1, "{s:?}");
            let later = snapshot_at(4_000, 4_000, vec![], &[(INST, 10)]);
            let report = resync_reads(&mut reg, SnapshotReads::Separate, &later);
            assert!(report.seeded.is_empty(), "{s:?}");
            assert_eq!(report.checks, vec![PositionCheck::Unsettled(INST)], "{s:?}");
            assert_eq!(reg.position(INST), None, "{s:?}");
        }
        // Delivered again, the ledger holds it: never counted twice.
        assert!(matches!(
            l.admit(&fill, s.time(), MonoNs(5_000)),
            Admission::Duplicate
        ));
    }
}

/// A venue declaring one read keeps today's placement (decision 0055's rules): a fill before
/// or after the one instant is counted once, whether it arrives before or after the answer.
/// The same two-read histories declared as one read are what the declaration guards against:
/// counted never (positions read first) or twice (orders read first).
#[test]
fn a_venue_declaring_one_read_keeps_the_seeds_placement() {
    let one = Reads {
        orders: 2_000,
        positions: 2_000,
    };
    for s in straddles(&[one], &[1_500, 2_500], &[true]) {
        let a = cid();
        let mut reg = registry();
        let mut l = ledger();
        let (f, snap) = (s.fill(a), s.snapshot(a));
        if s.before {
            apply(&mut reg, &mut l, &f, s.time(), 1_100);
            let report = resync_reads(&mut reg, SnapshotReads::OneInstant, &snap);
            assert_eq!(report.seeded, vec![(INST, SignedLots(10))], "{s:?}");
        } else {
            resync_reads(&mut reg, SnapshotReads::OneInstant, &snap);
            let routed = apply(&mut reg, &mut l, &f, s.time(), 1_100);
            let expected = if s.exec < one.orders {
                FillRouted::InSnapshot(a)
            } else {
                match routed {
                    FillRouted::Ours(c, _) if c == a => routed.clone(),
                    _ => panic!("{s:?}: {routed:?}"),
                }
            };
            assert_eq!(routed, expected, "{s:?}");
        }
        assert_eq!(reg.position(INST), Some(SignedLots(10)), "{s:?}");
        if let Some(rec) = reg.get(a) {
            assert_eq!(rec.cum_fills(), lots(10), "{s:?}");
        }
    }

    // Two reads declared as one: the order's shown cumulative fill places the fill.
    for (reads, seeded) in [
        // Positions read first: the order shows the fill, the position does not; held as in
        // the snapshot, it is never counted.
        (
            Reads {
                positions: 2_000,
                orders: 3_000,
            },
            6,
        ),
        // Orders read first: the position shows the fill, the order does not; counted after
        // the snapshot, it is counted twice.
        (
            Reads {
                orders: 2_000,
                positions: 3_000,
            },
            14,
        ),
    ] {
        let s = Straddle {
            reads,
            qty: 20,
            exec: 2_500,
            cum: true,
            timed: true,
            before: true,
        };
        let a = cid();
        let mut reg = registry();
        let mut l = ledger();
        apply(&mut reg, &mut l, &s.fill(a), s.time(), 1_100);
        let report = resync_reads(&mut reg, SnapshotReads::OneInstant, &s.snapshot(a));
        assert_eq!(report.seeded, vec![(INST, SignedLots(seeded))], "{s:?}");
    }
}

/// On a snapshot of two reads a fill is still placed by its arrival before the request or its
/// matching-engine time by the watermark (both reads came after the request, so it is in
/// both), a fill of an order placed after the seed counts, and a flat account with no fill in
/// flight seeds and Starts.
#[test]
fn a_snapshot_of_two_reads_still_places_a_fill_by_its_arrival_or_time() {
    let two = SnapshotReads::Separate;
    // Flat, nothing in flight: seeded, and the owner's Start then admits a place.
    let mut reg = registry();
    let report = resync_reads(&mut reg, two, &snapshot(vec![], &[(INST, 0)]));
    assert_eq!(report.seeded, vec![(INST, SignedLots(0))]);
    assert!(report.unsettled.is_empty() && !report.untrustworthy);
    place(&mut reg, placement(cid(), 100, 1)).unwrap();
    // An order placed after the seed counts its fills on the inventory.
    let mut l = ledger();
    let b = cid();
    place(&mut reg, placement(b, 100, 5)).unwrap();
    assert!(matches!(
        apply(&mut reg, &mut l, &order_fill(b, "b", "y", 5, Some(5)), None, 1_100),
        FillRouted::Ours(c, _) if c == b
    ));
    assert_eq!(reg.position(INST), Some(SignedLots(5)));

    for shows in [true, false] {
        let a = cid();
        // The order filled 10 by the request, the fill of 4 among them; ended when `shows` is
        // not set.
        let orders = || {
            if shows {
                vec![shown(a, "a", 20, 10)]
            } else {
                vec![]
            }
        };
        let snap = snapshot(orders(), &[(INST, 10)]);
        let f = order_fill(a, "a", "x", 4, Some(10));
        // Arrived before the request was sent, whatever its time: held.
        let mut reg = registry();
        let mut l = ledger();
        apply(&mut reg, &mut l, &f, None, 900);
        let report = resync_reads(&mut reg, two, &snap);
        assert_eq!(report.seeded, vec![(INST, SignedLots(10))], "shows {shows}");
        assert_eq!(reg.position(INST), Some(SignedLots(10)));
        if shows {
            assert_eq!(reg.get(a).unwrap().cum_fills(), lots(10));
        }
        // Executed by the watermark, arriving after the answer: held.
        let mut reg = registry();
        let mut l = ledger();
        resync_reads(&mut reg, two, &snap);
        assert_eq!(
            apply(&mut reg, &mut l, &f, exec(W), 1_100),
            FillRouted::InSnapshot(a),
            "shows {shows}"
        );
        assert_eq!(reg.position(INST), Some(SignedLots(10)));
        // Executed by the watermark, arriving before the answer: held.
        let mut reg = registry();
        let mut l = ledger();
        apply(&mut reg, &mut l, &f, exec(900), 1_100);
        let report = resync_reads(&mut reg, two, &snap);
        assert_eq!(report.seeded, vec![(INST, SignedLots(10))], "shows {shows}");
    }
}

// Decision 0171 item 9: a resync the consumer asks mid-epoch, applied through
// `Registry::resync_on_demand`.

fn resync_on_demand(reg: &mut Registry, snap: &ResyncSnapshot) -> ResyncReport {
    reg.resync_on_demand(&cfg(), &caps(SnapshotSource::Trustworthy), snap, key(1))
        .unwrap()
}

/// A venue whose amend keeps the venue id, stating the order's new total (Paradex's shape).
fn amends_in_place() -> OrderCaps {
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
            qty_semantics: AmendQty::TotalIncludingFilled,
            keeps_priority: None,
        }),
        ..order_caps()
    }
}

/// Our order `c`'s venue update in `state` under `v`, filled `cum`, stating `px` and `qty`.
fn stated(
    c: ClientOrderId,
    v: &str,
    state: VenueOrderState,
    cum: i64,
    px: Option<i64>,
    qty: Option<i64>,
) -> OrderUpdate {
    let mut u = update(Some(c), state, cum);
    u.vid = Some(vid(v));
    u.px = px.map(Ticks);
    u.qty = qty.map(lots);
    u
}

/// An update under the venue's ordering key `seq`, ingested `n`th.
fn keyed(seq: u64, n: u64) -> OrderKey {
    OrderKey {
        venue: Some(seq),
        ingest: n,
    }
}

/// A seeded, armed registry holding our buy of 10 at 100, acknowledged open under `a` by an
/// update under the venue key 5.
fn open_in_place() -> (Registry, ClientOrderId) {
    let mut reg = registry();
    resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    let a = cid();
    place(&mut reg, placement(a, 100, 10)).unwrap();
    let ack = stated(a, "a", VenueOrderState::Open, 0, Some(100), Some(10));
    reg.apply_update(&ack, keyed(5, 2));
    assert_eq!(reg.get(a).unwrap().state(), OrdState::Open);
    (reg, a)
}

/// Applies `row` as an on-demand resync or the epoch's own, under its `ResyncEnd`'s key, ingested
/// after every update the tests below apply before it.
fn apply_row(reg: &mut Registry, row: &ResyncSnapshot, on_demand: bool) {
    let caps = caps(SnapshotSource::Trustworthy);
    if on_demand {
        reg.resync_on_demand(&cfg(), &caps, row, key(ROW)).unwrap();
    } else {
        reg.resync(&cfg(), &caps, row, key(ROW)).unwrap();
    }
}

/// The ingest order of the `ResyncEnd` `apply_row` applies a row under.
const ROW: u64 = 10;

/// Builds the amend of `a` to `px` and the total `qty` on `amends_in_place`, and reports it
/// sent under `rpc`.
fn amend_in_place(reg: &mut Registry, a: ClientOrderId, px: i64, qty: i64, rpc: u64) {
    let built = reg
        .live(a)
        .unwrap()
        .amend(&amends_in_place(), Ticks(px), lots(qty), false)
        .unwrap();
    assert!(matches!(built.command(), VenueCommand::Amend(_)));
    assert!(
        reg.amend_sent(a, Ticks(px), lots(qty), RpcId(rpc), MonoNs(2))
            .unwrap()
    );
}

#[test]
fn an_on_demand_resync_compares_at_its_watermark_as_a_later_resync_does() {
    let a = cid();
    let steps = || {
        let mut reg = registry();
        let mut l = ledger();
        resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
        place(&mut reg, placement(a, 100, 20)).unwrap();
        // Before the ask at 3 000: 5 lots, folded by its arrival. After it: 3 executed at or
        // before its watermark, counted by their time, and 2 executed after it.
        apply(
            &mut reg,
            &mut l,
            &order_fill(a, "a", "f1", 5, None),
            None,
            2_000,
        );
        apply(
            &mut reg,
            &mut l,
            &order_fill(a, "a", "f2", 3, None),
            exec(2_900),
            3_100,
        );
        apply(
            &mut reg,
            &mut l,
            &order_fill(a, "a", "f3", 2, None),
            exec(3_200),
            3_200,
        );
        (reg, l)
    };
    let (mut reg, mut l) = steps();
    let (mut twin, _) = steps();
    assert_eq!(reg.inventory(INST), SignedLots(10));
    // The venue's position holds the first two: it agrees as of the watermark.
    let asked = snapshot_at(3_000, 3_000, vec![], &[(INST, 8)]);
    let report = resync_on_demand(&mut reg, &asked);
    assert!(report.on_demand);
    assert_eq!(
        report.checks,
        vec![PositionCheck::Agrees {
            inst: INST,
            position: SignedLots(8)
        }]
    );
    // Applied as the epoch's own resync would apply it, but for saying it was asked.
    let theirs = resync(&mut twin, &asked);
    assert!(!theirs.on_demand);
    assert_eq!(
        ResyncReport {
            on_demand: false,
            ..report
        },
        theirs
    );
    // All three: the one executed after the watermark is a desync, the inventory unchanged.
    let report = resync_on_demand(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 10)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Desync {
            inst: INST,
            venue: SignedLots(10),
            ledger: Some(SignedLots(8))
        }]
    );
    assert_eq!(reg.inventory(INST), SignedLots(10));
    // The next ask, after the third arrived, agrees.
    let report = resync_on_demand(&mut reg, &snapshot_at(4_000, 4_000, vec![], &[(INST, 10)]));
    assert_eq!(
        report.checks,
        vec![PositionCheck::Agrees {
            inst: INST,
            position: SignedLots(10)
        }]
    );
    // A fill after it, untimed, is past its watermark.
    apply(
        &mut reg,
        &mut l,
        &order_fill(a, "a", "f4", 1, None),
        None,
        4_100,
    );
    assert_eq!(reg.inventory(INST), SignedLots(11));
}

#[test]
fn an_on_demand_resync_never_views_the_account() {
    const LIVE: u64 = 10_000_000_000;
    const BOUND: u64 = 6_000_000_000;
    for bound in [Duration::ZERO, Duration::from_nanos(BOUND)] {
        let caps = OrderCaps {
            snapshot_lag_bound: bound,
            ..caps(SnapshotSource::Trustworthy)
        };
        let at = LIVE + u64::try_from(bound.as_nanos()).unwrap();
        let snap = || ResyncSnapshot {
            watermark: WallNs(i64::try_from(at).unwrap()),
            requested_at: MonoNs(at),
            orders: vec![],
            positions: vec![(INST, SignedLots(0))],
        };
        // Requested the bound after the live report: the epoch's own resync views the account.
        let mut reg = registry();
        reg.order_entry_stream_live(MonoNs(LIVE));
        reg.resync(&cfg(), &caps, &snap(), key(1)).unwrap();
        assert_eq!(reg.account_view(&caps), AccountView::Viewed);
        // An on-demand one requested at the same instant leaves it as it was.
        let mut asked = registry();
        asked.order_entry_stream_live(MonoNs(LIVE));
        let report = asked
            .resync_on_demand(&cfg(), &caps, &snap(), key(1))
            .unwrap();
        assert!(report.on_demand);
        assert_eq!(asked.account_view(&caps), AccountView::From(MonoNs(at)));
        // Nor does it clear a view an earlier resync restored.
        reg.resync_on_demand(&cfg(), &caps, &snap(), key(2))
            .unwrap();
        assert_eq!(reg.account_view(&caps), AccountView::Viewed);
    }
}

#[test]
fn an_on_demand_row_never_sets_back_a_held_orders_price_or_total() {
    for on_demand in [true, false] {
        let (mut reg, a) = open_in_place();
        // Amended to 15 at 101, confirmed by the venue's keyed update.
        amend_in_place(&mut reg, a, 101, 15, 7);
        let done = stated(
            a,
            "a",
            VenueOrderState::Amended { new_vid: None },
            0,
            Some(101),
            Some(15),
        );
        reg.apply_update(&done, keyed(6, 3));
        let rec = reg.get(a).unwrap();
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(15)));
        // A row read before the amend took effect, at the old price and total, filled 2.
        let row = snapshot_at(3_000, 3_000, vec![shown(a, "a", 10, 2)], &[(INST, 0)]);
        apply_row(&mut reg, &row, on_demand);
        let rec = reg.get(a).unwrap();
        assert_eq!(rec.cum_venue(), lots(2));
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        if on_demand {
            // The amended price and total stand, and the last key is the venue's.
            assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(15)));
            assert_eq!(rec.last_key(), Some(keyed(6, 3)));
        } else {
            // The epoch's own resync applies the row as an order update: set back.
            assert_eq!((rec.px(), rec.qty()), (Some(Ticks(100)), lots(10)));
            assert_eq!(rec.last_key(), Some(key(ROW)));
        }
    }
}

#[test]
fn an_amend_confirmed_after_an_on_demand_row_is_tied_to_it() {
    for on_demand in [true, false] {
        let (mut reg, a) = open_in_place();
        // An amend lowering the total to 8, in flight while the read runs.
        amend_in_place(&mut reg, a, 100, 8, 7);
        let row = snapshot_at(3_000, 3_000, vec![shown(a, "a", 10, 0)], &[(INST, 0)]);
        apply_row(&mut reg, &row, on_demand);
        assert!(matches!(
            reg.get(a).unwrap().intent(),
            Intent::PendingAmend { .. }
        ));
        // The stream's confirmation under a later venue key.
        let done = stated(
            a,
            "a",
            VenueOrderState::Amended { new_vid: None },
            0,
            Some(100),
            Some(8),
        );
        reg.apply_update(&done, keyed(6, ROW + 1));
        let rec = reg.get(a).unwrap();
        if on_demand {
            assert_eq!(rec.intent(), Intent::None);
            assert_eq!(rec.qty(), lots(8));
        } else {
            // After the epoch's own path the last key carries no venue key, so the
            // confirmation is not tied to the amend: it stays in flight, the total held at 10.
            assert!(matches!(rec.intent(), Intent::PendingAmend { .. }));
            assert_eq!(rec.qty(), lots(10));
        }
    }
}

#[test]
fn a_delayed_older_update_after_an_on_demand_row_is_still_stale() {
    for on_demand in [true, false] {
        let (mut reg, a) = open_in_place();
        let row = snapshot_at(3_000, 3_000, vec![shown(a, "a", 10, 1)], &[(INST, 0)]);
        apply_row(&mut reg, &row, on_demand);
        // An update the venue keyed 3, before the acknowledgement's 5, delivered late.
        let late = stated(a, "a", VenueOrderState::Open, 0, Some(99), Some(10));
        let routed = reg.apply_update(&late, keyed(3, ROW + 1));
        if on_demand {
            assert_eq!(routed, Routed::Ours(a, Applied::IgnoredStale));
            assert_eq!(reg.get(a).unwrap().px(), Some(Ticks(100)));
        } else {
            // After the epoch's own path the venue-less key orders by ingest alone.
            assert_eq!(routed, Routed::Ours(a, Applied::Advanced));
            assert_eq!(reg.get(a).unwrap().px(), Some(Ticks(99)));
        }
    }
}

#[test]
fn an_on_demand_row_opens_a_pending_order_and_a_terminal_row_ends_one() {
    let mut reg = registry();
    resync(&mut reg, &snapshot(vec![], &[(INST, 0)]));
    let (open, part, gone, amended, moved) = (cid(), cid(), cid(), cid(), cid());
    for c in [open, part, gone, amended, moved] {
        place(&mut reg, placement(c, 100, 10)).unwrap();
        assert_eq!(reg.get(c).unwrap().state(), OrdState::PendingNew);
    }
    // `moved` was acknowledged under m1, then amended to m2 (an amend giving a new venue id).
    let ack = stated(moved, "m1", VenueOrderState::Open, 0, None, None);
    reg.apply_update(&ack, keyed(1, 2));
    let replaced = stated(
        moved,
        "m1",
        VenueOrderState::Amended {
            new_vid: Some(vid("m2")),
        },
        0,
        None,
        None,
    );
    reg.apply_update(&replaced, keyed(2, 3));
    assert!(reg.get(moved).unwrap().is_superseded(&vid("m1")));
    let mut ended = shown(gone, "g", 10, 0);
    ended.state = common::canceled();
    let mut amended_row = shown(amended, "d", 10, 4);
    amended_row.state = VenueOrderState::Amended { new_vid: None };
    let rows = vec![
        shown(open, "o", 10, 0),
        shown(part, "p", 10, 3),
        ended,
        amended_row,
        shown(moved, "m1", 10, 6),
    ];
    let report = resync_on_demand(&mut reg, &snapshot_at(3_000, 3_000, rows, &[(INST, 0)]));
    assert!(report.on_demand && report.untracked.is_empty());
    // Shown resting: Open, or PartiallyFilled with a fill, under the venue id it shows.
    let rec = reg.get(open).unwrap();
    assert_eq!((rec.state(), rec.vid()), (OrdState::Open, Some(&vid("o"))));
    let rec = reg.get(part).unwrap();
    assert_eq!(rec.state(), OrdState::PartiallyFilled);
    assert_eq!((rec.vid(), rec.cum_venue()), (Some(&vid("p")), lots(3)));
    // Shown ended: ended.
    assert_eq!(
        reg.get(gone).unwrap().state(),
        OrdState::Terminal(TerminalKind::Canceled(CancelReason::Requested))
    );
    // Shown amended: its venue id and fill, its state unmoved.
    let rec = reg.get(amended).unwrap();
    assert_eq!(rec.state(), OrdState::PendingNew);
    assert_eq!((rec.vid(), rec.cum_venue()), (Some(&vid("d")), lots(4)));
    // Shown under a venue id an amend replaced: ignored.
    let rec = reg.get(moved).unwrap();
    assert_eq!((rec.vid(), rec.cum_venue()), (Some(&vid("m2")), lots(0)));
    // A terminal record ignores a row, and the venue's own ending under its id is noted.
    let mut again = shown(gone, "g", 10, 5);
    again.state = VenueOrderState::Filled;
    resync_on_demand(
        &mut reg,
        &snapshot_at(4_000, 4_000, vec![again], &[(INST, 0)]),
    );
    let rec = reg.get(gone).unwrap();
    assert_eq!(
        rec.state(),
        OrdState::Terminal(TerminalKind::Canceled(CancelReason::Requested))
    );
    assert_eq!(rec.cum_venue(), lots(0));
}

#[test]
fn an_on_demand_resync_seeds_a_market_left_unseeded() {
    let mut reg = registry();
    let report = resync(&mut reg, &snapshot(vec![without_cid("u", 5)], &[(INST, 0)]));
    assert_eq!(report.without_cid, vec![(INST, vid("u"))]);
    assert_eq!(reg.position(INST), None);
    reg.order_entry_epoch_ended(MonoNs(2_000));
    // An on-demand resync that no longer shows it seeds the market (decision 0154).
    let report = resync_on_demand(&mut reg, &snapshot_at(3_000, 3_000, vec![], &[(INST, 2)]));
    assert!(report.on_demand);
    assert_eq!(report.seeded, vec![(INST, SignedLots(2))]);
    assert_eq!(report.not_ours_lifted, vec![(INST, Some(vid("u")))]);
    assert_eq!(reg.position(INST), Some(SignedLots(2)));
}

#[test]
fn an_on_demand_resync_registers_orphans_and_lifts_sightings_as_resync_does() {
    let (orphan, theirs) = (cid(), cid());
    let mut foreign = shown(theirs, "f", 5, 0);
    foreign.cid = Some(CidMatch::Foreign(Namespace::new(9)));
    let steps = || {
        let mut reg = registry();
        resync(&mut reg, &snapshot(vec![foreign.clone()], &[(INST, 0)]));
        assert!(reg.not_ours_resting(INST));
        reg.order_entry_epoch_ended(MonoNs(2_000));
        reg
    };
    // Requested after the seed's request: an open order of ours the registry does not hold is
    // an orphan, and the order not ours it no longer lists is shown gone.
    let later = snapshot_at(3_000, 3_000, vec![shown(orphan, "o", 5, 0)], &[(INST, 0)]);
    let mut reg = steps();
    let report = resync_on_demand(&mut reg, &later);
    assert_eq!(report.untracked, vec![(orphan, vid("o"))]);
    assert_eq!(report.orphans, vec![INST]);
    assert_eq!(report.not_ours_lifted, vec![(INST, Some(vid("f")))]);
    assert!(reg.get(orphan).is_some_and(|rec| rec.from_snapshot()));
    assert!(!reg.not_ours_resting(INST));
    let mut twin = steps();
    let theirs = resync(&mut twin, &later);
    assert_eq!(
        ResyncReport {
            on_demand: false,
            ..report
        },
        theirs
    );
}
