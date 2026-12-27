//! The DesiredBook's price-capped crossing intent (FBC-7aw4; decisions 0005, 0012, 0013,
//! 0106): a per-side reduce-only exit that crosses, with a price cap and a size, for a
//! consumer's disaster stop, news FLATTEN window or operator Flatten.
//!
//! - It is planned as one reduce-only order priced at its cap: an immediate-or-cancel order
//!   where the venue's `OrderCaps` declare one with reduce-only, otherwise a good-till-cancelled
//!   limit at the cap followed by its cancel (FBC-01w's synthetic IOC).
//! - Its size is clipped so the position never crosses zero (the position less the other
//!   orders resting that reduce it on its side); nothing is planned while the position is flat,
//!   unknown or on the intent's side.
//! - It is refused in Killed and Cancel-only, admitted in Exit and Quoting through FBC-7gl's
//!   admission, and both caps still apply; carrying the venue's reduce-only flag, it passes the
//!   inventory cap while it strictly shrinks the side's worst case, even past the cap
//!   (FBC-ugto), and the resting cap still bounds each cross.
//! - At most one order is planned per attempt: an order that ended (filled, expired, or
//!   refused by the venue, a price band's or a minimum notional's refusal included) is not
//!   crossed again until the consumer names a new attempt.
//!
//! On a venue whose caps declare no reduce-only flag (decision 0156, FBC-a4wm; the QFEX-shaped
//! caps here are built by hand, fbc-oms naming no venue), in Quoting and in Exit:
//!
//! - It is one limit at its cap without the flag, classified reducing and never post-only,
//!   reported `Downgrade::NoReduceOnly`: an IOC where the caps take one, else the synthetic IOC.
//! - It is sized against every other order of ours on its side at its exposure, Exit's
//!   admission's measure (ordinary, PendingNew and Unknown orders and the fills the venue
//!   reported that the inventory does not hold yet), but the emulated ones: one whose exposure,
//!   with the cross's and the others', would pass the position is cancelled and waited for.
//! - A venue IOC's remainder, its intent still wanted, is cancelled once a fill is reported on
//!   it or the risk-reject window has passed since its acknowledgement, never before either but
//!   by Exit's cancel of one its admission refuses as it rests (0168 item 5) or a withdrawal's
//!   cancel; a synthetic one at once; either is built only where one cancel names it by venue or
//!   client id. An intent withdrawn or set to zero has its order cancelled at once with the
//!   side's removal reason, and such a cancel waiting for the order's acknowledgement is carried
//!   through, with no reason, though the intent is wanted again before it comes (0110 point 5,
//!   which 0156 item 7 leaves standing; the owner is asked to confirm this reading).
//! - The state, Exit's admission and both caps judge it with no inventory-cap exemption; after
//!   a fill moved the position it is refused at submit and planned again; at most one is live.
//!
//! The cap values are test inputs only: an inventory cap of 50 lots on a synthetic market, and
//! a wide resting cap unless a test judges it; so is the risk-reject window.

#[path = "common/arm.rs"]
mod arm;
mod common;
#[path = "common/venue.rs"]
mod venue;

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use arm::{leases, place_issued, start};
use common::{
    fill, fill_id, lease_dir, lots, no_fee, no_flag, order_caps, rejected, venue_fill, vid,
};
use fbc_core::{
    AccountKey, AckLevel, AckModel, Bps, CancelReason, Channel, CidMatch, CidMint, ClientOrderId,
    ExchNs, ExchTsKind, Feature, FillIdent, InstrumentId, ItemRef, Lots, MonoNs, Namespace,
    NamespaceLease, NewOrder, NotSentReason, OrderCaps, OrderKind, OrderUpdate, PxExact, RefKind,
    Reject, RejectKind, RpcId, Side, SignedLots, SubmitOutcome, TagSet, Ticks, Tif, TradingStatus,
    VenueCommand, VenueFillKind, VenueMode, VenueOrderState, WallNs,
};
use fbc_oms::{
    Admission, Applied, CROSSING_LEVEL, CapRefusal, CrossingIntent, DesiredBook, DesiredQuote,
    Downgrade, ExecutionPlanner, ExitRefusal, FillLedger, FillTime, HeldReason, LadderConfig,
    LedgerConfig, MarketCapsConfig, OmsError, OrdState, OrderKey, OrderOp, Plan, PlanRefusal,
    PlanVenue, Planned, PlannerConfig, PreTradeCaps, ReduceFallback, Registry, ResyncSnapshot,
    Routed, Stage, StaleAuthorization, StateRefusal,
};

const INST: InstrumentId = InstrumentId::new(1);
const ACCT: AccountKey = AccountKey::new(1);
/// The tests' inventory cap, in lots.
const CAP: i64 = 50;
/// A resting cap past any order of these tests.
const WIDE: i64 = 1_000_000;
const MIN_AGE: Duration = Duration::from_millis(100);
const LATER: MonoNs = MonoNs(1_000_000_000);
const LATER2: MonoNs = MonoNs(2_000_000_000);
const LATER3: MonoNs = MonoNs(3_000_000_000);

fn mint() -> CidMint {
    static NEXT: AtomicU16 = AtomicU16::new(700);
    let ns = Namespace::new(NEXT.fetch_add(1, Ordering::Relaxed));
    let lease = NamespaceLease::acquire(&lease_dir(), AccountKey::new(2), ns).unwrap();
    CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(0))
}

fn planner() -> ExecutionPlanner {
    ExecutionPlanner::new(PlannerConfig::new(Bps(2.0), lots(2), MIN_AGE).unwrap())
}

/// A venue taking GTC and IOC limits on the public book, post-only and reduce-only, refusing
/// each of `conflicts` together; no amend, cancels by venue id once acknowledged.
fn ioc_venue(conflicts: &[(Feature, Feature)]) -> OrderCaps {
    OrderCaps {
        tifs: TagSet::of(&[Tif::Gtc, Tif::Ioc]),
        flag_conflicts: conflicts.to_vec(),
        ..order_caps()
    }
}

/// A venue taking GTC limits only (no IOC), that cancels by client id before the
/// acknowledgement.
fn gtc_venue_cancelling_early() -> OrderCaps {
    let caps = OrderCaps {
        cancel_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
        cancel_before_ack: true,
        ..order_caps()
    };
    assert!(!caps.tifs.contains(Tif::Ioc));
    caps
}

fn ladder_cfg() -> LadderConfig {
    LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap()
}

/// A named registry under the inventory cap and a wide resting cap on `INST`, seeded at `pos`
/// by its first trustworthy resync, armed and Quoting.
fn quoting(pos: i64) -> Registry {
    quoting_resting(pos, WIDE)
}

/// [`quoting`] under the resting cap `resting` per side.
fn quoting_resting(pos: i64, resting: i64) -> Registry {
    quoting_resting_on(true, pos, resting)
}

/// [`quoting_resting`] on the synthetic venue, which declares the reduce-only flag, when
/// `flagged`, and otherwise on a venue declaring none, whose caps a test passes without the
/// flag (decision 0170 item 1).
fn quoting_resting_on(flagged: bool, pos: i64, resting: i64) -> Registry {
    let caps = PreTradeCaps::new()
        .with_market(
            INST,
            MarketCapsConfig {
                inventory: Some(lots(CAP)),
                resting: Some(lots(resting)),
            },
        )
        .unwrap();
    let reg = Registry::with_caps(caps);
    let (mut reg, order) = if flagged {
        (arm::named(reg), order_caps())
    } else {
        (arm::named_without_flag(reg), no_flag(order_caps()))
    };
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: vec![],
        positions: vec![(INST, SignedLots(pos))],
    };
    reg.resync(&ladder_cfg(), &order, &snap, key(1)).unwrap();
    start(&mut reg, INST);
    reg
}

/// Moves the Quoting market `INST` to Exit by the owner's Flatten.
fn flatten(reg: &mut Registry) {
    reg.disarm(INST);
    let given = leases(reg, INST);
    reg.flatten(INST, given).unwrap();
}

fn key(n: u64) -> OrderKey {
    OrderKey {
        venue: None,
        ingest: n,
    }
}

/// A crossing intent of `qty` lots capped at `cap`, tagged 7, for the consumer's `attempt`.
fn cross(cap: i64, qty: i64, attempt: u64) -> CrossingIntent {
    CrossingIntent {
        cap: Ticks(cap),
        qty: lots(qty),
        tag: 7,
        attempt,
    }
}

/// A GTC limit on the public book of `qty` at `px`, neither post-only nor reduce-only.
fn limit(px: i64, qty: i64) -> DesiredQuote {
    DesiredQuote {
        px: Ticks(px),
        qty: lots(qty),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: false,
        reduce_only: false,
        reducing: false,
        tag: 0,
        reduce_fallback: ReduceFallback::KeepReduceOnly,
    }
}

/// `q` reduce-only and classified reducing.
fn reduce_only(q: DesiredQuote) -> DesiredQuote {
    DesiredQuote {
        reduce_only: true,
        reducing: true,
        ..q
    }
}

fn book() -> DesiredBook {
    DesiredBook::new(INST)
}

/// The place `p` carries.
fn placed(p: &Planned) -> &NewOrder {
    match p.auth.command() {
        VenueCommand::Place(o) => o,
        other => panic!("expected a place, got {other:?}"),
    }
}

/// Each command's stage, kind, side, level and whether it is the crossing intent's.
fn shape(plan: &Plan) -> Vec<(Stage, &'static str, Side, u16, bool)> {
    plan.commands
        .iter()
        .map(|p| {
            let kind = match p.auth.command() {
                VenueCommand::Place(_) => "place",
                VenueCommand::Amend(_) => "amend",
                VenueCommand::Cancel(_) => "cancel",
                other => panic!("the planner built {other:?}"),
            };
            (p.stage, kind, p.side, p.level, p.crossing)
        })
        .collect()
}

/// The crossing levels refused this pass, and why.
fn refused_crossing(plan: &Plan) -> Vec<(Side, PlanRefusal)> {
    plan.refused
        .iter()
        .filter(|r| r.crossing)
        .map(|r| {
            assert_eq!(r.level, CROSSING_LEVEL);
            (r.side, r.why.clone())
        })
        .collect()
}

/// Plans `desired` and reports every cancel sent, as a gateway would.
fn plan_and_send(
    planner: &mut ExecutionPlanner,
    desired: &DesiredBook,
    reg: &mut Registry,
    caps: &OrderCaps,
    mint: &mut CidMint,
    now: MonoNs,
) -> Plan {
    let plan = planner
        .plan(desired, reg, &venue::of(caps), ACCT, mint, now)
        .unwrap();
    for (n, p) in plan.commands.iter().enumerate() {
        if let VenueCommand::Cancel(_) = p.auth.command() {
            let rpc = RpcId(1_000 + now.0 + n as u64);
            assert!(reg.cancel_sent(p.cid, rpc, now).unwrap());
        }
    }
    plan
}

/// Hands every authorization of `plan` to a gateway, which takes it over: its orders stay
/// counted until their outcomes (decision 0152).
fn sent(plan: Plan) {
    for p in plan.commands {
        drop(p.auth.hand_over());
    }
}

/// Acknowledges the placement of `c` under the venue id `v`: Open.
fn ack(reg: &mut Registry, c: ClientOrderId, v: &str) {
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid(v)),
    };
    let accepted = SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    };
    reg.on_outcome(c, OrderOp::Place, &item, &accepted, MonoNs(1))
        .unwrap();
}

/// Ends our order `c` on `side` (venue id `v`) in `state`, under the ordering key `n`.
fn ended(
    reg: &mut Registry,
    c: ClientOrderId,
    side: Side,
    v: &str,
    state: VenueOrderState,
    n: u64,
) {
    let u = OrderUpdate {
        cid: Some(CidMatch::Ours(c)),
        vid: Some(vid(v)),
        inst: INST,
        side,
        state,
        cum_filled: reg.get(c).unwrap().filled(),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    };
    reg.apply_update(&u, key(n));
    assert!(reg.get(c).unwrap().state().is_terminal());
}

/// An IOC's unfilled rest, cancelled by the venue.
fn expired() -> VenueOrderState {
    VenueOrderState::Canceled(CancelReason::Unfilled)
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

/// Applies a fill of `qty` on `side` of our order `c`, named `fid`.
fn fill_of(
    reg: &mut Registry,
    l: &mut FillLedger,
    c: ClientOrderId,
    side: Side,
    qty: i64,
    fid: &str,
) {
    let f = fill(
        Some(c),
        FillIdent::Venue {
            fill: fill_id(fid),
            vid: None,
            cum_after: None,
        },
        side,
        qty,
        false,
    );
    let time = Some(FillTime {
        exch: ExchNs(1_500),
        kind: ExchTsKind::MatchingEngine,
        aligned: WallNs(1_500),
    });
    match l.admit(&f, time, MonoNs(1_100)) {
        Admission::Apply(a) => {
            reg.apply_fill(a).unwrap();
        }
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

/// The crossing order's wire shape: a reduce-only limit at `cap` of `qty`, on the public book,
/// never post-only, classified reducing.
fn assert_crossing(o: &NewOrder, side: Side, cap: i64, qty: i64, tif: Tif) {
    assert_eq!(o.side, side);
    assert_eq!(o.kind, OrderKind::Limit { px: Ticks(cap) });
    assert_eq!(o.qty, lots(qty));
    assert_eq!(o.tif, tif);
    assert_eq!(o.channel, Channel::Public);
    assert!(o.reduce_only && o.reducing && !o.post_only, "{o:?}");
}

#[test]
fn a_crossing_intent_is_one_reduce_only_ioc_at_its_cap_where_the_caps_declare_ioc() {
    // Long 10: a sell crossing of 10 capped at 9_900, on a venue taking IOC with reduce-only.
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let caps = ioc_venue(&[]);
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    assert_eq!(desired.crossing(Side::Sell), Some(&cross(9_900, 10, 1)));
    assert_eq!(desired.crossing(Side::Buy), None);
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    let c = plan.commands[0].cid;
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
    assert_eq!(plan.commands[0].tag, Some(7));
    assert!(plan.commands[0].downgrades.is_empty());
    assert!(plan.refused.is_empty() && plan.awaiting_ack.is_empty());
    assert_eq!(p.crossing_order(ACCT, INST, Side::Sell), Some(c));
    assert_eq!(p.crossing_order(ACCT, INST, Side::Buy), None);
    // The levels are untouched: the crossing order is at no level.
    assert_eq!(p.order_at(ACCT, INST, Side::Sell, 0), None);
    // While it is live, nothing more is built for it: never a second order, an amend or a
    // replace, even with its cap moved.
    let moved = book().with_crossing(Side::Sell, cross(9_890, 10, 1));
    let again = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER);
    assert!(again.commands.is_empty(), "{:?}", shape(&again));
    let held: Vec<_> = again
        .held
        .iter()
        .map(|h| (h.side, h.crossing, h.cid))
        .collect();
    assert_eq!(held, vec![(Side::Sell, true, c)]);
    ack(&mut reg, c, "v1");
    let acked = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER2);
    assert!(acked.commands.is_empty(), "{:?}", shape(&acked));
    assert_eq!(acked.held[0].why, HeldReason::Crossing);
    // Its unfilled rest expired, the same attempt is never crossed again.
    ended(&mut reg, c, Side::Sell, "v1", expired(), 2);
    let after = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER3);
    assert!(after.commands.is_empty(), "{:?}", shape(&after));
    assert!(after.refused.is_empty() && after.held.is_empty());
    assert_eq!(p.crossing_order(ACCT, INST, Side::Sell), None);
}

#[test]
fn a_crossing_intent_without_ioc_is_a_limit_at_its_cap_followed_by_its_cancel() {
    // A venue with no IOC at all, and one that refuses IOC with reduce-only: both get the
    // synthetic IOC, a GTC limit at the cap and its cancel in the same pass.
    let no_ioc = gtc_venue_cancelling_early();
    let refuses = OrderCaps {
        cancel_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
        cancel_before_ack: true,
        ..ioc_venue(&[(Feature::ReduceOnly, Feature::Ioc)])
    };
    for caps in [no_ioc, refuses] {
        // Short 6: a buy crossing capped at 10_100.
        let mut reg = quoting(-6);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with_crossing(Side::Buy, cross(10_100, 6, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Reducing, "place", Side::Buy, CROSSING_LEVEL, true),
                (Stage::Cancel, "cancel", Side::Buy, CROSSING_LEVEL, true),
            ]
        );
        assert_crossing(placed(&plan.commands[0]), Side::Buy, 10_100, 6, Tif::Gtc);
        assert_eq!(plan.commands[0].downgrades, vec![Downgrade::SynthIoc]);
        assert_eq!(plan.commands[1].cid, plan.commands[0].cid);
        assert_eq!(plan.commands[1].tag, Some(7));
        assert_eq!(plan.commands[1].removal, None);
    }
}

#[test]
fn a_synthetic_crossing_on_a_venue_cancelling_after_the_ack_is_cancelled_once_acknowledged() {
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let caps = order_caps();
    assert!(!caps.tifs.contains(Tif::Ioc) && !caps.cancel_before_ack);
    let desired = book().with_crossing(Side::Sell, cross(9_900, 4, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    let c = plan.commands[0].cid;
    assert_eq!(plan.awaiting_ack, vec![c]);
    // Acknowledged, the next pass cancels it, the intent still there.
    ack(&mut reg, c, "v1");
    let next = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&next),
        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_eq!(next.commands[0].cid, c);
    // Terminal, the same attempt is not crossed again.
    ended(
        &mut reg,
        c,
        Side::Sell,
        "v1",
        VenueOrderState::Canceled(CancelReason::Requested),
        2,
    );
    let after = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2);
    assert!(after.commands.is_empty(), "{:?}", shape(&after));
}

#[test]
fn a_crossing_intent_is_clipped_so_the_position_never_crosses_zero() {
    let caps = ioc_venue(&[]);
    // Long 4, a sell crossing of 10: 4.
    let mut reg = quoting(4);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 4, Tif::Ioc);
    // Short 3, a buy crossing of 10: 3.
    let mut reg = quoting(-3);
    let mut p = planner();
    let desired = book().with_crossing(Side::Buy, cross(10_100, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_crossing(placed(&plan.commands[0]), Side::Buy, 10_100, 3, Tif::Ioc);
    // Long 10 with a reduce-only ask of 4 resting at level 0: the crossing takes the 6 left,
    // the reducer built first in the same pass counted.
    let mut reg = quoting(10);
    let mut p = planner();
    let desired = book()
        .with(Side::Sell, 0, reduce_only(limit(10_010, 4)))
        .with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Reducing, "place", Side::Sell, 0, false),
            (Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true),
        ]
    );
    assert_crossing(placed(&plan.commands[1]), Side::Sell, 9_900, 6, Tif::Ioc);
    // A crossing smaller than the position is sent at its size.
    let mut reg = quoting(10);
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 3, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 3, Tif::Ioc);
}

#[test]
fn a_crossing_intent_counts_the_fills_the_inventory_does_not_hold_yet() {
    // Long 10, a reduce-only ask of 10 resting; the venue reports 6 filled on an order update
    // before the fill event, and the ask is then cancelled: 4 are left to reduce, not 10.
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let first = book().with(Side::Sell, 0, reduce_only(limit(10_010, 10)));
    let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
    let ask = plan.commands[0].cid;
    ack(&mut reg, ask, "v1");
    let u = OrderUpdate {
        cid: Some(CidMatch::Ours(ask)),
        vid: Some(vid("v1")),
        inst: INST,
        side: Side::Sell,
        state: VenueOrderState::Canceled(CancelReason::Requested),
        cum_filled: lots(6),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    };
    reg.apply_update(&u, key(2));
    assert_eq!(reg.inventory(INST), SignedLots(10));
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 4, Tif::Ioc);
}

#[test]
fn nothing_is_planned_for_a_crossing_intent_while_flat_or_on_the_side_that_adds() {
    let caps = ioc_venue(&[]);
    // Flat: neither side reduces.
    let mut reg = quoting(0);
    let mut mint = mint();
    let mut p = planner();
    let desired = book()
        .with_crossing(Side::Sell, cross(9_900, 5, 1))
        .with_crossing(Side::Buy, cross(10_100, 5, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(
        refused_crossing(&plan),
        vec![
            (Side::Buy, PlanRefusal::NoRoomToReduce),
            (Side::Sell, PlanRefusal::NoRoomToReduce),
        ]
    );
    // Long 10: a buy crossing adds, so nothing is built for it; the sell is.
    let mut reg = quoting(10);
    let mut p = planner();
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_eq!(
        refused_crossing(&plan),
        vec![(Side::Buy, PlanRefusal::NoRoomToReduce)]
    );
    // Long 10 with reduce-only asks resting for all of it: nothing is left to cross.
    let mut reg = quoting(10);
    let mut p = planner();
    let full = book().with(Side::Sell, 0, reduce_only(limit(10_010, 10)));
    sent(plan_and_send(
        &mut p,
        &full,
        &mut reg,
        &caps,
        &mut mint,
        MonoNs(0),
    ));
    let both = full.with_crossing(Side::Sell, cross(9_900, 5, 1));
    let plan = plan_and_send(&mut p, &both, &mut reg, &caps, &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(
        refused_crossing(&plan),
        vec![(Side::Sell, PlanRefusal::NoRoomToReduce)]
    );
    // An intent at zero lots is no intent.
    let mut reg = quoting(10);
    let mut p = planner();
    let zero = book().with_crossing(Side::Sell, cross(9_900, 0, 1));
    let plan = plan_and_send(&mut p, &zero, &mut reg, &caps, &mut mint, MonoNs(0));
    assert!(plan.commands.is_empty() && plan.refused.is_empty());
}

#[test]
fn a_crossing_intent_flat_then_long_is_crossed_once_the_position_has_a_size() {
    // An intent left in the book while flat is planned at the first pass the position reduces:
    // nothing was sent for its attempt.
    let caps = ioc_venue(&[]);
    let mut reg = quoting(0);
    let mut mint = mint();
    let mut p = planner();
    let mut l = ledger();
    let bid = book().with(Side::Buy, 0, limit(10_000, 3));
    let plan = plan_and_send(&mut p, &bid, &mut reg, &caps, &mut mint, MonoNs(0));
    let b = plan.commands[0].cid;
    ack(&mut reg, b, "b1");
    let desired = bid.clone().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let flat = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert!(flat.commands.is_empty(), "{:?}", shape(&flat));
    // The bid fills: long 3, and the consumer stops bidding.
    fill_of(&mut reg, &mut l, b, Side::Buy, 3, "f1");
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let long = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&long),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&long.commands[0]), Side::Sell, 9_900, 3, Tif::Ioc);
}

#[test]
fn a_crossing_intent_is_refused_in_killed_and_cancel_only() {
    for kill in [false, true] {
        let mut reg = quoting(10);
        let mut mint = mint();
        let mut p = planner();
        let state = if kill {
            reg.kill(INST);
            StateRefusal::Killed(INST)
        } else {
            reg.disarm(INST);
            StateRefusal::CancelOnly(INST)
        };
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(
            &mut p,
            &desired,
            &mut reg,
            &ioc_venue(&[]),
            &mut mint,
            LATER,
        );
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::Place(OmsError::State(state)))]
        );
        assert_eq!(p.crossing_order(ACCT, INST, Side::Sell), None);
        assert!(reg.is_empty());
    }
}

#[test]
fn a_crossing_intent_refused_by_the_state_is_crossed_once_the_market_admits_it() {
    // Refused attempts send nothing, so the same attempt is planned once the market is
    // started again.
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    reg.disarm(INST);
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert!(plan.commands.is_empty());
    start(&mut reg, INST);
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
}

#[test]
fn a_crossing_intent_is_admitted_in_exit_on_the_reducing_side_only() {
    let caps = ioc_venue(&[]);
    // Long 10, Flatten: the sell crossing is built; a buy crossing adds and builds nothing.
    let mut reg = quoting(10);
    flatten(&mut reg);
    let mut mint = mint();
    let mut p = planner();
    let desired = book()
        .with_crossing(Side::Sell, cross(9_900, 10, 1))
        .with_crossing(Side::Buy, cross(10_100, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
    assert_eq!(
        refused_crossing(&plan),
        vec![(Side::Buy, PlanRefusal::NoRoomToReduce)]
    );
    // Short 5 in Exit: the buy crossing.
    let mut reg = quoting(-5);
    flatten(&mut reg);
    let mut p = planner();
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Buy, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Buy, 10_100, 5, Tif::Ioc);
}

/// Decision 0168 items 1 and 5 (FBC-mfcm): long 10 while Quoting, an ordinary ask of 8 rests
/// (it adds nothing to the clip, as it is not a reducer). In Exit it is one Exit's admission
/// refuses as it rests, so the first pass cancels it; the crossing of 10 beside it would leave
/// the side's orders crossing zero, so Exit's admission refuses it that pass: Exit's rule is
/// never bypassed. Once the ask has ended, the crossing is built at its full size, and the
/// ordinary level is refused as any ordinary place in Exit is.
#[test]
fn a_crossing_intent_in_exit_beside_an_ordinary_order_is_crossed_once_the_planner_has_cancelled_it()
{
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let ask = book().with(Side::Sell, 0, limit(10_010, 8));
    let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, MonoNs(0));
    let a = plan.commands[0].cid;
    ack(&mut reg, a, "a1");
    flatten(&mut reg);
    let desired = ask.with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)]
    );
    assert_eq!(plan.commands[0].cid, a);
    assert_eq!(
        refused_crossing(&plan),
        vec![(
            Side::Sell,
            PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                ExitRefusal::CrossesZero {
                    inst: INST,
                    side: Side::Sell,
                    total: Some(lots(18)),
                    position: lots(10),
                }
            )))
        )]
    );
    ended(
        &mut reg,
        a,
        Side::Sell,
        "a1",
        VenueOrderState::Canceled(CancelReason::Requested),
        2,
    );
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
    assert!(refused_crossing(&plan).is_empty(), "{:?}", plan.refused);
    let ordinary: Vec<(Side, u16, PlanRefusal)> = plan
        .refused
        .iter()
        .filter(|r| !r.crossing)
        .map(|r| (r.side, r.level, r.why.clone()))
        .collect();
    assert_eq!(
        ordinary,
        vec![(
            Side::Sell,
            0,
            PlanRefusal::Place(OmsError::State(StateRefusal::Exit(ExitRefusal::Ordinary {
                inst: INST,
                side: Side::Sell,
            })))
        )]
    );
}

/// Decision 0168 item 5's last sentence: long 10 while Quoting, an ordinary ask of 2 rests. In
/// Exit the first pass cancels it, and a crossing of 8, whose total with it fits within the
/// position, is built in that same pass beside it, at its full size; nothing is refused.
#[test]
fn a_crossing_intent_in_exit_that_fits_beside_an_ordinary_order_is_built_in_the_pass_that_cancels_it()
 {
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let ask = book().with(Side::Sell, 0, limit(10_010, 2));
    let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, MonoNs(0));
    let a = plan.commands[0].cid;
    ack(&mut reg, a, "a1");
    flatten(&mut reg);
    let desired = ask.with_crossing(Side::Sell, cross(9_900, 8, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Sell, 0, false),
            (Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true),
        ]
    );
    assert_eq!(plan.commands[0].cid, a);
    assert_eq!(plan.commands[0].removal, None);
    assert_crossing(placed(&plan.commands[1]), Side::Sell, 9_900, 8, Tif::Ioc);
    assert!(plan.refused.is_empty(), "{:?}", plan.refused);
}

/// Decision 0168 items 1, 2 and 5, amending 0110 point 5: long 10 in Exit, the crossing IOC of
/// 10 built and acknowledged. A liquidation of 3 (decision 0120) leaves it past the long 7, so
/// Exit's admission refuses it as it rests: `on_fill`, run as the fill lands, or else the next
/// pass cancels it, the intent still wanted; with that cancel in flight the pass builds nothing
/// more. Its attempt stays spent: once it has ended, the same attempt builds nothing.
#[test]
fn in_exit_a_live_crossing_order_a_venue_fill_leaves_past_the_position_is_cancelled() {
    for on_fill in [false, true] {
        let caps = ioc_venue(&[]);
        let mut reg = quoting(10);
        let mut l = ledger();
        let mut mint = mint();
        let mut p = planner();
        flatten(&mut reg);
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
        );
        let x = plan.commands[0].cid;
        sent(plan);
        ack(&mut reg, x, "x1");
        let liq = venue_fill(
            VenueFillKind::Liquidation,
            "LIQUIDATION:1",
            None,
            Side::Sell,
            3,
            PxExact::new(9_950, 0),
            no_fee(),
        );
        let time = Some(FillTime {
            exch: ExchNs(1_500),
            kind: ExchTsKind::MatchingEngine,
            aligned: WallNs(1_500),
        });
        match l.admit(&liq, time, MonoNs(1_100)) {
            Admission::Apply(a) => {
                reg.apply_fill(a).unwrap();
            }
            other => panic!("expected the fill accepted, got {other:?}"),
        }
        assert_eq!(reg.position(INST), Some(SignedLots(7)));
        let plan = if on_fill {
            let plan = p.on_fill(&mut reg, &caps, ACCT, INST).unwrap();
            assert!(reg.cancel_sent(x, RpcId(77), LATER2).unwrap());
            plan
        } else {
            plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2)
        };
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "on_fill {on_fill}"
        );
        assert_eq!(plan.commands[0].cid, x);
        assert_eq!(plan.commands[0].removal, None);
        // Its cancel in flight, nothing more is built, refused or held.
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2);
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert!(plan.refused.is_empty() && plan.held.is_empty(), "{plan:?}");
        ended(
            &mut reg,
            x,
            Side::Sell,
            "x1",
            VenueOrderState::Canceled(CancelReason::Requested),
            3,
        );
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER3);
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert!(plan.refused.is_empty(), "{:?}", plan.refused);
    }
}

#[test]
fn a_crossing_intent_is_refused_by_the_resting_cap_and_the_inventory_cap() {
    let caps = ioc_venue(&[]);
    // The resting cap: 5 lots per side, a crossing of 10 on a long of 10.
    let mut reg = quoting_resting(10, 5);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(
        refused_crossing(&plan),
        vec![(
            Side::Sell,
            PlanRefusal::Place(OmsError::Capped(CapRefusal::RestingCap {
                inst: INST,
                side: Side::Sell,
                resting: Some(lots(10)),
                cap: lots(5),
            }))
        )]
    );
    // Within the resting cap, the same intent sized 5 is built.
    let within = book().with_crossing(Side::Sell, cross(9_900, 5, 1));
    let plan = plan_and_send(&mut p, &within, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    // The inventory cap: long 40 with ordinary asks of 80 resting, the worst case on the ask
    // side is short 40; a crossing of 40 would make it short 80, past the cap of 50.
    let mut reg = quoting(40);
    let mut p = planner();
    let asks = book().with(Side::Sell, 0, limit(10_010, 80));
    sent(plan_and_send(
        &mut p,
        &asks,
        &mut reg,
        &caps,
        &mut mint,
        MonoNs(0),
    ));
    let desired = asks.with_crossing(Side::Sell, cross(9_900, 40, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(
        refused_crossing(&plan),
        vec![(
            Side::Sell,
            PlanRefusal::Place(OmsError::Capped(CapRefusal::InventoryCap {
                inst: INST,
                side: Side::Sell,
                worst: Some(lots(80)),
                cap: lots(CAP),
            }))
        )]
    );
}

/// The state a test judges a market in: Quoting by Start, or Exit by Flatten or Wind-down.
#[derive(Copy, Clone, Debug)]
enum Mode {
    Quoting,
    Flatten,
    WindDown,
}

const MODES: [Mode; 3] = [Mode::Quoting, Mode::Flatten, Mode::WindDown];

/// Moves the Quoting market `INST` to `mode`.
fn enter(reg: &mut Registry, mode: Mode) {
    match mode {
        Mode::Quoting => {}
        Mode::Flatten => flatten(reg),
        Mode::WindDown => {
            reg.disarm(INST);
            let given = leases(reg, INST);
            reg.wind_down(INST, given).unwrap();
        }
    }
}

#[test]
fn a_position_past_the_inventory_cap_by_more_than_the_resting_cap_is_crossed_in_resting_cap_steps()
{
    // FBC-ugto, the owner's answer of 2026-10-19 ("Exempt venue reduce-only"): a venue-flagged
    // reduce-only order that strictly shrinks the side's worst case passes the inventory cap
    // even when the worst case stays past it; the resting cap still applies. Long 62 under an
    // inventory cap of 50 and a resting cap of 11 (test inputs only): a cross of 11 leaves a
    // worst case of 51, past the inventory cap, and is built; the position comes down 62 ->
    // 51 -> 40, in Quoting and in Exit by Flatten or Wind-down alike.
    let caps = ioc_venue(&[]);
    for mode in MODES {
        let mut reg = quoting_resting(62, 11);
        enter(&mut reg, mode);
        let mut mint = mint();
        let mut p = planner();
        let mut l = ledger();
        // A cross past the resting cap is still refused by it, whatever its size.
        for (attempt, qty) in [(1, 12), (2, 62)] {
            let desired = book().with_crossing(Side::Sell, cross(9_900, qty, attempt));
            let now = MonoNs(attempt);
            let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, now);
            assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
            assert_eq!(
                refused_crossing(&plan),
                vec![(
                    Side::Sell,
                    PlanRefusal::Place(OmsError::Capped(CapRefusal::RestingCap {
                        inst: INST,
                        side: Side::Sell,
                        resting: Some(lots(qty)),
                        cap: lots(11),
                    }))
                )],
                "{mode:?}, qty {qty}"
            );
        }
        // Crosses of 11, each authorized (judged against both caps again) and filled.
        for (attempt, now, left) in [(3, LATER, 51), (4, LATER2, 40)] {
            let desired = book().with_crossing(Side::Sell, cross(9_900, 11, attempt));
            let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, now);
            assert_eq!(
                shape(&plan),
                vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
                "{mode:?}, attempt {attempt}"
            );
            assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 11, Tif::Ioc);
            let c = plan.commands[0].cid;
            let v = format!("v{attempt}");
            ack(&mut reg, c, &v);
            fill_of(&mut reg, &mut l, c, Side::Sell, 11, &format!("f{attempt}"));
            ended(
                &mut reg,
                c,
                Side::Sell,
                &v,
                VenueOrderState::Filled,
                attempt,
            );
            assert_eq!(reg.position(INST), Some(SignedLots(left)), "{mode:?}");
        }
    }
}

#[test]
fn past_the_inventory_cap_a_crossing_beside_an_emulated_exit_still_waits_for_its_cancel() {
    // Long 62 under an inventory cap of 50 and a wide resting cap (test inputs): an emulated
    // maker exit of 60 rests (worst case 2). The cross of 11 would leave it overshooting, so it
    // is judged as if that order had ended: a worst case of 51, past the cap but shrinking,
    // with the venue's flag, so it waits for the emulated order's cancel (decision 0106 rule
    // 7) rather than being refused by the inventory cap, then crosses.
    let caps = ioc_venue(&[(Feature::PostOnly, Feature::ReduceOnly)]);
    let mut reg = quoting(62);
    let mut mint = mint();
    let mut p = planner();
    let maker = DesiredQuote {
        post_only: true,
        reduce_fallback: ReduceFallback::EmulateReduceOnly,
        ..reduce_only(limit(10_020, 60))
    };
    let first = book().with(Side::Sell, 0, maker);
    let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
    let emulated = plan.commands[0].cid;
    assert_eq!(
        plan.commands[0].downgrades,
        vec![Downgrade::EmulatedReduceOnly]
    );
    ack(&mut reg, emulated, "e1");
    let escalate = book().with_crossing(Side::Sell, cross(9_900, 11, 1));
    let plan = plan_and_send(&mut p, &escalate, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        refused_crossing(&plan),
        vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)]
    );
    ended(
        &mut reg,
        emulated,
        Side::Sell,
        "e1",
        VenueOrderState::Canceled(CancelReason::Requested),
        2,
    );
    let plan = plan_and_send(&mut p, &escalate, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 11, Tif::Ioc);
}

#[test]
fn past_the_inventory_cap_an_emulated_reducer_and_an_order_that_grows_the_worst_case_stay_refused()
{
    // The exemption is the venue's reduce-only flag's alone (FBC-ugto): an emulated reduce-only
    // order, which goes out without the flag (FBC-01w), passes the inventory cap only by the
    // formula in Quoting, and in Exit is refused before the caps as an order classified without
    // the flag on a venue declaring it (decision 0170 item 2); on a venue declaring none, an
    // order classified reducing passes the inventory cap only by the formula in every state
    // (decision 0112 point 2); and so does any order that would grow the side's worst case.
    let venue = ioc_venue(&[(Feature::PostOnly, Feature::ReduceOnly)]);
    let maker = DesiredQuote {
        post_only: true,
        reduce_fallback: ReduceFallback::EmulateReduceOnly,
        ..reduce_only(limit(10_020, 11))
    };
    let worst = |side, worst| {
        PlanRefusal::Place(OmsError::Capped(CapRefusal::InventoryCap {
            inst: INST,
            side,
            worst: Some(lots(worst)),
            cap: lots(CAP),
        }))
    };
    for mode in MODES {
        let mut reg = quoting_resting(62, 11);
        enter(&mut reg, mode);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with(Side::Sell, 0, maker.clone());
        let plan = plan_and_send(&mut p, &desired, &mut reg, &venue, &mut mint, MonoNs(0));
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        let refused: Vec<_> = plan
            .refused
            .iter()
            .map(|r| (r.side, r.why.clone()))
            .collect();
        let why = match mode {
            Mode::Quoting => worst(Side::Sell, 51),
            Mode::Flatten | Mode::WindDown => PlanRefusal::Place(OmsError::State(
                StateRefusal::Exit(ExitRefusal::Unflagged {
                    inst: INST,
                    side: Side::Sell,
                }),
            )),
        };
        assert_eq!(refused, vec![(Side::Sell, why)], "{mode:?}");
        assert!(reg.is_empty());
    }
    let unflagged_venue = no_flag(ioc_venue(&[]));
    let classified = DesiredQuote {
        post_only: true,
        reducing: true,
        ..limit(10_020, 11)
    };
    for mode in MODES {
        let mut reg = quoting_resting_on(false, 62, 11);
        enter(&mut reg, mode);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with(Side::Sell, 0, classified.clone());
        let plan = plan_and_send(
            &mut p,
            &desired,
            &mut reg,
            &unflagged_venue,
            &mut mint,
            MonoNs(0),
        );
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        let refused: Vec<_> = plan
            .refused
            .iter()
            .map(|r| (r.side, r.why.clone()))
            .collect();
        assert_eq!(
            refused,
            vec![(Side::Sell, worst(Side::Sell, 51))],
            "{mode:?}, no flag"
        );
        assert!(reg.is_empty());
    }
    // A buy on the long grows the buy side's worst case: refused by the inventory cap in
    // Quoting, the venue's reduce-only flag making no difference, and by Exit's admission in
    // Exit.
    let caps = ioc_venue(&[]);
    for bid in [limit(9_990, 1), reduce_only(limit(9_990, 1))] {
        for mode in MODES {
            let mut reg = quoting_resting(62, 11);
            enter(&mut reg, mode);
            let mut mint = mint();
            let mut p = planner();
            let desired = book().with(Side::Buy, 0, bid.clone());
            let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
            assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
            let why = match mode {
                Mode::Quoting => worst(Side::Buy, 63),
                Mode::Flatten | Mode::WindDown => PlanRefusal::Place(OmsError::State(
                    StateRefusal::Exit(ExitRefusal::Increasing {
                        inst: INST,
                        side: Side::Buy,
                    }),
                )),
            };
            let refused: Vec<_> = plan
                .refused
                .iter()
                .map(|r| (r.side, r.why.clone()))
                .collect();
            assert_eq!(refused, vec![(Side::Buy, why)], "{mode:?} {bid:?}");
        }
    }
}

/// Decision 0156 items 1, 2 and 6 (FBC-a4wm): on QFEX-shaped caps, which declare no reduce-only
/// flag, a crossing intent is one IOC at its cap without the flag, classified reducing and
/// reported `NoReduceOnly`, in Quoting and in Exit by Flatten or Wind-down alike, on the side
/// that reduces alone. The inventory cap judges it with no exemption: long 62 under the cap of
/// 50, a cross of 11 leaving a worst case of 51 is refused, one of 12 is built.
#[test]
fn on_a_venue_without_reduce_only_a_crossing_intent_is_one_unflagged_ioc_at_its_cap() {
    let caps = unflagged();
    let both = book()
        .with_crossing(Side::Sell, cross(9_900, 10, 1))
        .with_crossing(Side::Buy, cross(10_100, 10, 1));
    for mode in MODES {
        let mut mint = mint();
        // Long 10: the sell crossing of 10; the buy crossing adds, so nothing is built for it.
        let mut reg = quoting_unflagged(10);
        enter(&mut reg, mode);
        let mut p = planner();
        let plan = plan_and_send(&mut p, &both, &mut reg, &caps, &mut mint, MonoNs(0));
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
        assert_eq!(plan.commands[0].downgrades, vec![Downgrade::NoReduceOnly]);
        assert_eq!(plan.commands[0].tag, Some(7));
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Buy, PlanRefusal::NoRoomToReduce)]
        );
        assert!(plan.awaiting_ack.is_empty() && plan.held.is_empty());
        assert_eq!(
            p.crossing_order(ACCT, INST, Side::Sell),
            Some(plan.commands[0].cid)
        );
        sent(plan);
        // Short 5: the buy crossing, of 5.
        let mut reg = quoting_unflagged(-5);
        enter(&mut reg, mode);
        let mut p = planner();
        let plan = plan_and_send(&mut p, &both, &mut reg, &caps, &mut mint, MonoNs(0));
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Buy, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Buy, 10_100, 5, Tif::Ioc);
        assert_eq!(plan.commands[0].downgrades, vec![Downgrade::NoReduceOnly]);
        sent(plan);
        // Long 62: no inventory-cap exemption without the flag (decision 0112 point 2).
        let mut reg = quoting_unflagged(62);
        enter(&mut reg, mode);
        let mut p = planner();
        let past = book().with_crossing(Side::Sell, cross(9_900, 11, 1));
        let plan = plan_and_send(&mut p, &past, &mut reg, &caps, &mut mint, MonoNs(0));
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        assert_eq!(
            refused_crossing(&plan),
            vec![(
                Side::Sell,
                PlanRefusal::Place(OmsError::Capped(CapRefusal::InventoryCap {
                    inst: INST,
                    side: Side::Sell,
                    worst: Some(lots(51)),
                    cap: lots(CAP),
                }))
            )],
            "{mode:?}"
        );
        assert!(reg.is_empty());
        let within = book().with_crossing(Side::Sell, cross(9_900, 12, 2));
        let plan = plan_and_send(&mut p, &within, &mut reg, &caps, &mut mint, LATER);
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 12, Tif::Ioc);
        sent(plan);
    }
    // Killed and Cancel-only refuse it, nothing registered.
    for kill in [false, true] {
        let mut reg = quoting_unflagged(10);
        let mut mint = mint();
        let mut p = planner();
        let state = if kill {
            reg.kill(INST);
            StateRefusal::Killed(INST)
        } else {
            reg.disarm(INST);
            StateRefusal::CancelOnly(INST)
        };
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::Place(OmsError::State(state)))]
        );
        assert!(reg.is_empty());
    }
}

#[test]
fn a_crossing_order_refused_by_the_venue_is_not_crossed_again_until_a_new_attempt() {
    // Decisions 0093 and 0096: a venue refuses an IOC priced past its price band, or a small
    // residual below its minimum notional judged at the mark, after accepting it; the order
    // ends with nothing filled. The same attempt is not sent again, so a refusal never loops;
    // a new attempt is crossed again.
    for kind in [RejectKind::Other, RejectKind::MinNotional] {
        let caps = ioc_venue(&[]);
        let mut reg = quoting(10);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
        let c = plan.commands[0].cid;
        ack(&mut reg, c, "v1");
        ended(&mut reg, c, Side::Sell, "v1", rejected(kind), 2);
        for now in [LATER, LATER2] {
            let again = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, now);
            assert!(again.commands.is_empty(), "{kind:?}: {:?}", shape(&again));
        }
        let retry = book().with_crossing(Side::Sell, cross(9_950, 10, 2));
        let plan = plan_and_send(&mut p, &retry, &mut reg, &caps, &mut mint, LATER3);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
        );
        assert_ne!(plan.commands[0].cid, c);
        assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_950, 10, Tif::Ioc);
    }
}

#[test]
fn a_new_attempt_waits_for_the_previous_crossing_order_and_is_clipped_to_what_it_left() {
    // Long 10: attempt 1 crosses 10 and fills 4. Attempt 2 waits while that order is live,
    // then crosses the 6 left.
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let mut l = ledger();
    let first = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
    let c = plan.commands[0].cid;
    ack(&mut reg, c, "v1");
    fill_of(&mut reg, &mut l, c, Side::Sell, 4, "f1");
    let second = book().with_crossing(Side::Sell, cross(9_890, 10, 2));
    let wait = plan_and_send(&mut p, &second, &mut reg, &caps, &mut mint, LATER);
    assert!(wait.commands.is_empty(), "{:?}", shape(&wait));
    assert_eq!(wait.held.len(), 1);
    assert_eq!(wait.held[0].why, HeldReason::Crossing);
    ended(&mut reg, c, Side::Sell, "v1", expired(), 3);
    let plan = plan_and_send(&mut p, &second, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_890, 6, Tif::Ioc);
}

#[test]
fn a_crossing_intent_withdrawn_while_its_order_is_live_cancels_it_with_the_sides_reason() {
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
    let c = plan.commands[0].cid;
    ack(&mut reg, c, "v1");
    let mut withdrawn = desired.with_removal(Side::Sell, Some(3));
    withdrawn.set_crossing(Side::Sell, None);
    assert_eq!(withdrawn.crossing(Side::Sell), None);
    let plan = plan_and_send(&mut p, &withdrawn, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_eq!(plan.commands[0].cid, c);
    assert_eq!(plan.commands[0].removal, Some(3));
    assert_eq!(plan.commands[0].tag, Some(7));
}

#[test]
fn a_crossing_intent_beside_an_emulated_exit_waits_for_its_cancel_and_is_not_clipped_by_it() {
    // Decision 0106 rule 7: long 10, an emulated maker exit of 8 resting on a venue refusing
    // post-only with reduce-only. The crossing of 10 is not clipped by the emulated order (a
    // force-close is never starved); it waits for that order's cancel, then crosses the 10.
    let caps = ioc_venue(&[(Feature::PostOnly, Feature::ReduceOnly)]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let maker = DesiredQuote {
        post_only: true,
        reduce_fallback: ReduceFallback::EmulateReduceOnly,
        ..reduce_only(limit(10_020, 8))
    };
    let first = book().with(Side::Sell, 0, maker);
    let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
    let emulated = plan.commands[0].cid;
    assert_eq!(
        plan.commands[0].downgrades,
        vec![Downgrade::EmulatedReduceOnly]
    );
    ack(&mut reg, emulated, "e1");
    // The consumer escalates: the maker exit goes, the crossing comes.
    let escalate = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &escalate, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)]
    );
    assert_eq!(plan.commands[0].cid, emulated);
    assert_eq!(
        refused_crossing(&plan),
        vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)]
    );
    ended(
        &mut reg,
        emulated,
        Side::Sell,
        "e1",
        VenueOrderState::Canceled(CancelReason::Requested),
        2,
    );
    let plan = plan_and_send(&mut p, &escalate, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
}

#[test]
fn a_flagged_crossing_beside_an_ordinary_ask_and_an_emulated_exit_is_built_by_0106s_measure() {
    // Decisions 0110 and 0106 rule 7 on a venue with the flag, unchanged by decision 0156: long
    // 10, an ordinary ask of 3 and an emulated maker exit of 4 resting. The cross of 6 leaves the
    // emulated order within what is left to reduce once ordinary orders are left out (0106 rule
    // 6's measure), so it is built beside both in Quoting, reduce-only, and cancels nothing;
    // decision 0156's measure, every order at its exposure, would cancel the emulated order and
    // wait.
    let caps = ioc_venue(&[(Feature::PostOnly, Feature::ReduceOnly)]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let rests = book()
        .with(Side::Sell, 0, limit(10_010, 3))
        .with(Side::Sell, 1, maker(4));
    let plan = plan_and_send(&mut p, &rests, &mut reg, &caps, &mut mint, MonoNs(0));
    let c = by_level(&plan);
    assert_eq!(c.len(), 2);
    let downgrades: Vec<(u16, Vec<Downgrade>)> = plan
        .commands
        .iter()
        .map(|p| (p.level, p.downgrades.clone()))
        .collect();
    assert_eq!(
        downgrades,
        vec![(1, vec![Downgrade::EmulatedReduceOnly]), (0, vec![])]
    );
    sent(plan);
    ack(&mut reg, c[0], "a0");
    ack(&mut reg, c[1], "e1");
    let desired = rests.with_crossing(Side::Sell, cross(9_900, 6, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 6, Tif::Ioc);
    assert!(plan.refused.is_empty(), "{:?}", plan.refused);
}

#[test]
fn a_crossing_order_never_sent_leaves_its_attempt_to_be_planned_again() {
    // A place built and then not sent (the stream down, the rate budget spent) reached no
    // venue: the same attempt is planned again once the order is terminal, by a pass or after
    // an `on_fill` check freed it.
    for via_on_fill in [false, true] {
        let caps = ioc_venue(&[]);
        let mut reg = quoting(10);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = p
            .plan(
                &desired,
                &mut reg,
                &venue::of(&caps),
                ACCT,
                &mut mint,
                MonoNs(0),
            )
            .unwrap();
        let mut commands = plan.commands;
        let c = commands[0].cid;
        drop(commands.pop());
        let item = ItemRef {
            idx: 0,
            cid: Some(c),
            vid: None,
        };
        let not_sent = SubmitOutcome::NotSent(fbc_core::NotSentReason::Disconnected);
        reg.on_outcome(c, OrderOp::Place, &item, &not_sent, MonoNs(1))
            .unwrap();
        assert!(reg.get(c).unwrap().state().is_terminal());
        if via_on_fill {
            assert!(
                p.on_fill(&mut reg, &caps, ACCT, INST)
                    .unwrap()
                    .commands
                    .is_empty()
            );
            assert_eq!(p.crossing_order(ACCT, INST, Side::Sell), None);
        }
        let again = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&again),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "via on_fill: {via_on_fill}"
        );
        assert_ne!(again.commands[0].cid, c);
    }
}

/// Decisions 0110 and 0157 item 3e: a crossing order that ended never sent is kept by its
/// planner slot through a retention pass at or past its floor before the planner's next plan,
/// which then sees it ended never sent, frees its slot and plans the attempt again; the pass
/// after that may forget it.
#[test]
fn crossing_not_sent_re_arms_after_retention() {
    let caps = OrderCaps {
        snapshot_lag_bound: Duration::from_millis(200),
        ..ioc_venue(&[])
    };
    let keep =
        fbc_oms::RetentionConfig::new(1_000, Duration::from_millis(1), Duration::from_millis(300))
            .unwrap();
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = p
        .plan(
            &desired,
            &mut reg,
            &venue::of(&caps),
            ACCT,
            &mut mint,
            MonoNs(0),
        )
        .unwrap();
    let mut commands = plan.commands;
    let c = commands[0].cid;
    drop(commands.pop());
    let item = ItemRef {
        idx: 0,
        cid: Some(c),
        vid: None,
    };
    let not_sent = SubmitOutcome::NotSent(fbc_core::NotSentReason::Disconnected);
    reg.on_outcome(c, OrderOp::Place, &item, &not_sent, MonoNs(1))
        .unwrap();
    assert!(reg.get(c).unwrap().state().is_terminal());
    // Stamped at the first pass; the second is past its floor and keeps it for its slot.
    assert!(reg.retain_ended(&keep, &caps, LATER).forgotten.is_empty());
    let kept = reg.retain_ended(&keep, &caps, LATER2);
    assert_eq!((kept.pinned.named, kept.forgotten.len()), (1, 0));
    assert_eq!(p.crossing_order(ACCT, INST, Side::Sell), Some(c));
    let again = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER2);
    assert_eq!(
        shape(&again),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_ne!(again.commands[0].cid, c);
    sent(again);
    assert_eq!(reg.retain_ended(&keep, &caps, LATER3).forgotten, vec![c]);
}

#[test]
fn a_crossing_attempt_already_built_or_older_than_the_last_built_is_never_planned_again() {
    // Codex r4317142569: attempts 1, 2, then 1 again, each order terminal before the next: the
    // last is never planned, as an attempt not past the last one built is stale; a NotSent
    // order frees its own attempt only, never an older one.
    let caps = ioc_venue(&[]);
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let mut now = 0;
    let mut cross_once = |attempt: u64, p: &mut ExecutionPlanner, reg: &mut Registry| {
        now += 1_000_000_000;
        let desired = book().with_crossing(Side::Sell, cross(9_900, 2, attempt));
        plan_and_send(p, &desired, reg, &caps, &mut mint, MonoNs(now))
    };
    for (n, attempt) in [1, 2].into_iter().enumerate() {
        let plan = cross_once(attempt, &mut p, &mut reg);
        assert_eq!(plan.commands.len(), 1, "attempt {attempt}");
        let c = plan.commands[0].cid;
        let v = format!("v{attempt}");
        ack(&mut reg, c, &v);
        ended(&mut reg, c, Side::Sell, &v, expired(), 10 + n as u64);
    }
    let stale = cross_once(1, &mut p, &mut reg);
    assert!(stale.commands.is_empty(), "{:?}", shape(&stale));
    assert_eq!(
        refused_crossing(&stale),
        vec![(Side::Sell, PlanRefusal::StaleAttempt { last: 2 })]
    );
    // The last attempt built, standing, is silent: nothing more to do for it.
    let same = cross_once(2, &mut p, &mut reg);
    assert!(same.commands.is_empty() && same.refused.is_empty());
    // Attempt 3 is built and never sent: 3 is planned again, 1 and 2 still are not.
    let plan = cross_once(3, &mut p, &mut reg);
    let c = plan.commands[0].cid;
    drop(plan);
    let item = ItemRef {
        idx: 0,
        cid: Some(c),
        vid: None,
    };
    let not_sent = SubmitOutcome::NotSent(fbc_core::NotSentReason::RateBudget);
    reg.on_outcome(c, OrderOp::Place, &item, &not_sent, MonoNs(1))
        .unwrap();
    for older in [1, 2] {
        let stale = cross_once(older, &mut p, &mut reg);
        assert!(stale.commands.is_empty(), "{older}: {:?}", shape(&stale));
        assert_eq!(
            refused_crossing(&stale),
            vec![(Side::Sell, PlanRefusal::StaleAttempt { last: 3 })]
        );
    }
    let again = cross_once(3, &mut p, &mut reg);
    assert_eq!(
        shape(&again),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
}

#[test]
fn a_crossing_intent_is_never_sent_where_the_venue_can_neither_take_nor_emulate_an_ioc() {
    // Codex r4317142581: a synthetic IOC needs a GTC limit and a cancel that can name the
    // order once acknowledged (its venue id or our client id). Without either, the limit could
    // rest and fill later, so nothing is built.
    let no_gtc = OrderCaps {
        tifs: TagSet::of(&[Tif::Fok]),
        ..order_caps()
    };
    let no_cancel_ref = OrderCaps {
        cancel_refs: TagSet::of(&[]),
        ..order_caps()
    };
    let nonce_only_conflicting = OrderCaps {
        cancel_refs: TagSet::of(&[RefKind::PlacementNonce]),
        ..ioc_venue(&[(Feature::Ioc, Feature::ReduceOnly)])
    };
    for caps in [no_gtc, no_cancel_ref, nonce_only_conflicting] {
        let mut reg = quoting(10);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
        assert!(plan.commands.is_empty(), "{caps:?}: {:?}", shape(&plan));
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::NoSyntheticIoc)]
        );
        assert!(reg.is_empty());
        // A reduce-only IOC quote at a level the venue would take only as a synthetic IOC is
        // refused the same way.
        let level = book().with(
            Side::Sell,
            0,
            DesiredQuote {
                tif: Tif::Ioc,
                ..reduce_only(limit(9_900, 4))
            },
        );
        let caps = OrderCaps {
            tifs: TagSet::of(&caps.tifs.iter().chain([Tif::Ioc]).collect::<Vec<_>>()),
            flag_conflicts: vec![(Feature::Ioc, Feature::ReduceOnly)],
            ..caps
        };
        let plan = plan_and_send(&mut p, &level, &mut reg, &caps, &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{caps:?}: {:?}", shape(&plan));
        assert_eq!(plan.refused.len(), 1);
        assert_eq!(plan.refused[0].why, PlanRefusal::NoSyntheticIoc);
    }
}

/// The risk-reject window of the QFEX-shaped caps' two-phase acknowledgement (a test input).
const WINDOW: Duration = Duration::from_millis(400);

/// `n` milliseconds on the shard clock.
fn ms(n: u64) -> MonoNs {
    MonoNs(n * 1_000_000)
}

/// `d` after `t`.
fn after(t: MonoNs, d: Duration) -> MonoNs {
    MonoNs(t.0 + u64::try_from(d.as_nanos()).unwrap())
}

/// QFEX-shaped order caps (decision 0156; built by hand, as fbc-oms names no venue): GTC and
/// IOC limits, post-only refused with IOC, no reduce-only flag, single cancels by venue id once
/// acknowledged, and a two-phase acknowledgement whose risk-reject window is [`WINDOW`].
fn unflagged() -> OrderCaps {
    OrderCaps {
        tifs: TagSet::of(&[Tif::Gtc, Tif::Ioc]),
        reduce_only: false,
        flag_conflicts: vec![(Feature::PostOnly, Feature::Ioc)],
        cancel_refs: TagSet::of(&[RefKind::Venue]),
        cancel_before_ack: false,
        ack: AckModel::TwoPhase {
            risk_reject_window: WINDOW,
        },
        ..order_caps()
    }
}

/// [`unflagged`] also refusing post-only with reduce-only, so a reduce-only maker quote asking
/// for it is emulated (decision 0106): the only shape that holds an emulated order beside an
/// unflagged cross. No venue reaches it today (decision 0170's Context); it proves decision
/// 0156 item 3's wait.
fn unflagged_emulating() -> OrderCaps {
    OrderCaps {
        flag_conflicts: vec![
            (Feature::PostOnly, Feature::Ioc),
            (Feature::PostOnly, Feature::ReduceOnly),
        ],
        ..unflagged()
    }
}

/// [`quoting`] on a venue declaring no reduce-only flag (decision 0170 item 1).
fn quoting_unflagged(pos: i64) -> Registry {
    quoting_resting_on(false, pos, WIDE)
}

/// Plans `desired` and reports nothing sent.
fn plan_only(
    planner: &mut ExecutionPlanner,
    desired: &DesiredBook,
    reg: &mut Registry,
    caps: &OrderCaps,
    mint: &mut CidMint,
    now: MonoNs,
) -> Plan {
    planner
        .plan(desired, reg, &venue::of(caps), ACCT, mint, now)
        .unwrap()
}

/// The levels held this pass, and why.
fn held_why(plan: &Plan) -> Vec<(u16, HeldReason)> {
    plan.held.iter().map(|h| (h.level, h.why)).collect()
}

/// Acknowledges the placement of `c` under the venue id `v` at `level`, the outcome arriving
/// at `at`.
fn ack_at(reg: &mut Registry, c: ClientOrderId, v: &str, level: AckLevel, at: MonoNs) {
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid(v)),
    };
    let accepted = SubmitOutcome::Accepted { ack: level };
    reg.on_outcome(c, OrderOp::Place, &item, &accepted, at)
        .unwrap();
}

/// An order event showing our sell `c` open under the venue id `v`, `cum` of it filled.
fn open_update(c: ClientOrderId, v: &str, cum: i64) -> OrderUpdate {
    OrderUpdate {
        cid: Some(CidMatch::Ours(c)),
        vid: Some(vid(v)),
        inst: INST,
        side: Side::Sell,
        state: VenueOrderState::Open,
        cum_filled: lots(cum),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    }
}

/// The unflagged crossing order's wire shape (decision 0156 item 2): a limit at `cap` of `qty`
/// on the public book, without the venue's reduce-only flag, classified reducing, never
/// post-only.
fn assert_unflagged(o: &NewOrder, side: Side, cap: i64, qty: i64, tif: Tif) {
    assert_eq!(o.side, side);
    assert_eq!(o.kind, OrderKind::Limit { px: Ticks(cap) });
    assert_eq!(o.qty, lots(qty));
    assert_eq!(o.tif, tif);
    assert_eq!(o.channel, Channel::Public);
    assert!(!o.reduce_only && o.reducing && !o.post_only, "{o:?}");
}

/// A liquidation of `qty` of a long on `INST` (decision 0120), named `fid`: the position moves
/// with no order of ours filled.
fn liquidate(reg: &mut Registry, l: &mut FillLedger, qty: i64, fid: &str) {
    let liq = venue_fill(
        VenueFillKind::Liquidation,
        fid,
        None,
        Side::Sell,
        qty,
        PxExact::new(9_950, 0),
        no_fee(),
    );
    let time = Some(FillTime {
        exch: ExchNs(1_500),
        kind: ExchTsKind::MatchingEngine,
        aligned: WallNs(1_500),
    });
    let Admission::Apply(a) = l.admit(&liq, time, MonoNs(1_100)) else {
        panic!("expected the liquidation accepted");
    };
    reg.apply_fill(a).unwrap();
}

/// Reports the place of `c` not sent at `at`: its authorization went stale before its encode.
fn not_sent_stale(reg: &mut Registry, c: ClientOrderId, at: MonoNs) {
    let item = ItemRef {
        idx: 0,
        cid: Some(c),
        vid: None,
    };
    let not_sent = SubmitOutcome::NotSent(NotSentReason::StaleAuthorization);
    reg.on_outcome(c, OrderOp::Place, &item, &not_sent, at)
        .unwrap();
}

/// A refusal of `kind`.
fn refused_outcome(kind: RejectKind) -> SubmitOutcome {
    SubmitOutcome::Rejected(Reject {
        kind,
        venue_code: None,
        raw: Arc::from("refused"),
    })
}

/// `caps` with the market's trading status `status` and the account in `mode`.
fn venue_at(caps: &OrderCaps, status: TradingStatus, mode: VenueMode) -> PlanVenue<'_> {
    PlanVenue {
        status,
        account_mode: mode,
        ..venue::of(caps)
    }
}

/// A quote of `qty` at `px` classified reducing, without the venue's flag.
fn reducer(px: i64, qty: i64) -> DesiredQuote {
    DesiredQuote {
        reducing: true,
        ..limit(px, qty)
    }
}

/// The orders `plan` built, by level.
fn by_level(plan: &Plan) -> Vec<ClientOrderId> {
    let mut built: Vec<(u16, ClientOrderId)> =
        plan.commands.iter().map(|p| (p.level, p.cid)).collect();
    built.sort_unstable_by_key(|&(level, _)| level);
    built.into_iter().map(|(_, cid)| cid).collect()
}

/// The sum of the exposures of `orders`, the measure of Exit's admission (decision 0063 rule 4).
fn exposure_of(reg: &Registry, orders: &[ClientOrderId]) -> Lots {
    orders
        .iter()
        .map(|&c| reg.get(c).unwrap().exposure())
        .try_fold(Lots::ZERO, Lots::checked_add)
        .unwrap()
}

/// Decision 0156 item 3: long 10, sells of ours at four levels, one acknowledged, one PendingNew
/// and one acknowledged then ended with 1 filled on its order update, its fill event not in yet,
/// each classified reducing, and one Unknown, ordinary. The cross is sized at what is left once
/// each is counted at its exposure, 10 less 4: 6, so every order on the side and it, all filled,
/// take the position to zero at most, in Quoting and in Exit alike, where the ordinary order's
/// cancel waits for its acknowledgement and it still counts (decision 0168 items 1 and 3).
/// Decision 0110's measure, which leaves the ordinary order out, would cross 7.
#[test]
fn an_unflagged_crossing_intent_is_sized_against_every_order_on_its_side_at_its_exposure() {
    let caps = unflagged();
    for mode in MODES {
        let mut reg = quoting_unflagged(10);
        let mut mint = mint();
        let mut p = planner();
        let quotes = book()
            .with(Side::Sell, 0, reducer(10_010, 1))
            .with(Side::Sell, 1, reducer(10_020, 1))
            .with(Side::Sell, 2, limit(10_030, 1));
        let four = quotes.clone().with(Side::Sell, 3, reducer(10_040, 2));
        let plan = plan_and_send(&mut p, &four, &mut reg, &caps, &mut mint, MonoNs(0));
        let c = by_level(&plan);
        assert_eq!(c.len(), 4);
        sent(plan);
        ack_at(&mut reg, c[0], "s0", AckLevel::Final, ms(1));
        let item = ItemRef {
            idx: 0,
            cid: Some(c[2]),
            vid: None,
        };
        reg.on_outcome(c[2], OrderOp::Place, &item, &SubmitOutcome::Unknown, ms(1))
            .unwrap();
        ack_at(&mut reg, c[3], "s3", AckLevel::Final, ms(1));
        let gone = OrderUpdate {
            state: VenueOrderState::Canceled(CancelReason::Requested),
            ..open_update(c[3], "s3", 1)
        };
        reg.apply_update(&gone, key(4));
        let states: Vec<OrdState> = c.iter().map(|&c| reg.get(c).unwrap().state()).collect();
        assert_eq!(
            &states[..3],
            &[OrdState::Open, OrdState::PendingNew, OrdState::Unknown]
        );
        assert!(states[3].is_terminal());
        assert_eq!(exposure_of(&reg, &c), lots(4));
        enter(&mut reg, mode);
        // The level of the order that ended is no longer wanted, so nothing is placed there.
        let desired = quotes.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 6, Tif::Ioc);
        let pending = (1, HeldReason::Unsettled(OrdState::PendingNew));
        let (held, awaiting) = match mode {
            Mode::Quoting => {
                let unknown = (2, HeldReason::Unsettled(OrdState::Unknown));
                (vec![pending, unknown], vec![])
            }
            Mode::Flatten | Mode::WindDown => (vec![pending], vec![c[2]]),
        };
        assert_eq!(held_why(&plan), held, "{mode:?}");
        assert_eq!(plan.awaiting_ack, awaiting, "{mode:?}");
        assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
        let x = plan.commands[0].cid;
        sent(plan);
        let all: Vec<ClientOrderId> = c.iter().copied().chain([x]).collect();
        assert_eq!(exposure_of(&reg, &all), lots(10), "{mode:?}");
    }
}

/// Decision 0187 item 1 beside decision 0156 item 3: long 20, our sell of 11, classified
/// reducing, goes unanswered and a trustworthy snapshot that leaves it out ends it Lost while the
/// venue holds 9: it may have filled whole unheard. Its level is no longer wanted, and the cross
/// is sized at what is left with the 11 it keeps counted, 9, in Quoting and in Exit alike.
#[test]
fn an_unflagged_crossing_intent_counts_an_order_kept_unheard_on_its_side() {
    let caps = unflagged();
    for mode in MODES {
        let mut reg = quoting_unflagged(20);
        let mut mint = mint();
        let mut p = planner();
        let ask = book().with(Side::Sell, 0, reducer(10_010, 11));
        let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, MonoNs(0));
        let c = by_level(&plan)[0];
        sent(plan);
        reg.placement_sent(c, ms(1), WallNs(1)).unwrap();
        let item = ItemRef {
            idx: 0,
            cid: Some(c),
            vid: None,
        };
        reg.on_outcome(c, OrderOp::Place, &item, &SubmitOutcome::Unknown, ms(2))
            .unwrap();
        let snap = ResyncSnapshot {
            watermark: WallNs(500_000_000),
            requested_at: ms(500),
            orders: vec![],
            positions: vec![(INST, SignedLots(9))],
        };
        let report = reg.resync(&ladder_cfg(), &caps, &snap, key(2)).unwrap();
        assert_eq!(report.ladder.lost, vec![c], "{mode:?}");
        let rec = reg.get(c).unwrap();
        assert!(rec.state().is_terminal());
        assert_eq!((rec.resting(), rec.exposure()), (lots(0), lots(11)));
        assert_eq!(reg.position(INST), Some(SignedLots(20)));
        enter(&mut reg, mode);
        let desired = book().with_crossing(Side::Sell, cross(9_900, 20, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 9, Tif::Ioc);
        assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
    }
}

/// Decision 0110's flagged crossing order beside an order kept unheard on its side (decision
/// 0187 item 1). Long 20, our reduce-only ask of 11 goes Unknown and a trustworthy snapshot
/// leaves it out: Lost, its fill unheard (the venue holds 9). The room left to reduce counts it
/// as fills that may have happened, so a crossing of 20 is one reduce-only IOC of 9.
#[test]
fn a_flagged_crossing_intent_counts_an_order_kept_unheard_on_its_side() {
    let caps = ioc_venue(&[]);
    for mode in MODES {
        let mut reg = quoting(20);
        let mut mint = mint();
        let mut p = planner();
        let ask = book().with(Side::Sell, 0, reduce_only(limit(10_010, 11)));
        let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, MonoNs(0));
        let c = by_level(&plan)[0];
        sent(plan);
        reg.placement_sent(c, ms(1), WallNs(1)).unwrap();
        let item = ItemRef {
            idx: 0,
            cid: Some(c),
            vid: None,
        };
        reg.on_outcome(c, OrderOp::Place, &item, &SubmitOutcome::Unknown, ms(2))
            .unwrap();
        let snap = ResyncSnapshot {
            watermark: WallNs(500_000_000),
            requested_at: ms(500),
            orders: vec![],
            positions: vec![(INST, SignedLots(9))],
        };
        let report = reg.resync(&ladder_cfg(), &caps, &snap, key(2)).unwrap();
        assert_eq!(report.ladder.lost, vec![c], "{mode:?}");
        let rec = reg.get(c).unwrap();
        assert_eq!((rec.resting(), rec.exposure()), (lots(0), lots(11)));
        assert_eq!(reg.position(INST), Some(SignedLots(20)));
        enter(&mut reg, mode);
        let desired = book().with_crossing(Side::Sell, cross(9_900, 20, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 9, Tif::Ioc);
        assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
    }
}

/// Decision 0156 item 3 beside orders that do not reduce: on a venue with no flag every order of
/// ours on the side counts, classified reducing or not, held by the planner or not. Long 10:
/// ordinary asks for all of it leave nothing to cross; an ordinary ask of 2 leaves 8, crossed in
/// Quoting beside it and, in Exit, in the pass that cancels it (decision 0168 item 5); a sell of 3
/// the planner does not hold leaves 7, and Exit's pass does not cancel it.
#[test]
fn an_unflagged_crossing_intent_is_clipped_by_every_order_of_ours_on_its_side() {
    let caps = unflagged();
    for mode in MODES {
        // Ordinary asks of 4 and 6: nothing left; in Exit they are cancelled, still counted.
        let mut reg = quoting_unflagged(10);
        let mut mint = mint();
        let mut p = planner();
        let asks =
            book()
                .with(Side::Sell, 0, limit(10_010, 4))
                .with(Side::Sell, 1, limit(10_020, 6));
        let plan = plan_and_send(&mut p, &asks, &mut reg, &caps, &mut mint, MonoNs(0));
        let a: Vec<ClientOrderId> = plan.commands.iter().map(|p| p.cid).collect();
        sent(plan);
        ack_at(&mut reg, a[0], "a0", AckLevel::Final, ms(1));
        ack_at(&mut reg, a[1], "a1", AckLevel::Final, ms(1));
        enter(&mut reg, mode);
        let desired = asks.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        let cancels = match mode {
            Mode::Quoting => vec![],
            Mode::Flatten | Mode::WindDown => vec![
                (Stage::Cancel, "cancel", Side::Sell, 0, false),
                (Stage::Cancel, "cancel", Side::Sell, 1, false),
            ],
        };
        assert_eq!(shape(&plan), cancels, "{mode:?}");
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::NoRoomToReduce)],
            "{mode:?}"
        );
        assert!(plan.commands.iter().all(|c| c.removal.is_none()));

        // An ordinary ask of 2: the cross is of 8, beside it or in the pass that cancels it.
        let mut reg = quoting_unflagged(10);
        let mut p = planner();
        let mut l = ledger();
        let ask = book().with(Side::Sell, 0, limit(10_010, 2));
        let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, MonoNs(0));
        let a = plan.commands[0].cid;
        sent(plan);
        ack_at(&mut reg, a, "a0", AckLevel::Final, ms(1));
        enter(&mut reg, mode);
        let desired = ask.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        let mut expected = match mode {
            Mode::Quoting => vec![],
            Mode::Flatten | Mode::WindDown => {
                vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)]
            }
        };
        expected.push((Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true));
        assert_eq!(shape(&plan), expected, "{mode:?}");
        let x = plan.commands.last().unwrap().cid;
        assert_unflagged(
            placed(plan.commands.last().unwrap()),
            Side::Sell,
            9_900,
            8,
            Tif::Ioc,
        );
        assert!(plan.commands.iter().all(|c| c.removal.is_none()));
        assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
        sent(plan);
        // The cross fills whole and the ask ends: the same attempt builds nothing, the next
        // crosses the 2 left.
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(2));
        fill_of(&mut reg, &mut l, x, Side::Sell, 8, "f1");
        ended(&mut reg, x, Side::Sell, "x1", VenueOrderState::Filled, 3);
        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, a, Side::Sell, "a0", requested, 4);
        assert_eq!(reg.position(INST), Some(SignedLots(2)));
        let same = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &same, &mut reg, &caps, &mut mint, LATER2);
        assert!(
            plan.commands.is_empty() && plan.refused.is_empty(),
            "{plan:?}"
        );
        let next = book().with_crossing(Side::Sell, cross(9_900, 10, 2));
        let plan = plan_and_send(&mut p, &next, &mut reg, &caps, &mut mint, LATER3);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 2, Tif::Ioc);
        sent(plan);

        // A sell of 3 the planner does not hold: the cross is of 7, and it is left resting.
        let mut reg = quoting_unflagged(10);
        let mut p = planner();
        place_issued(
            &mut reg,
            NewOrder {
                cid: common::cid(),
                inst: INST,
                side: Side::Sell,
                qty: lots(3),
                kind: OrderKind::Limit { px: Ticks(10_050) },
                tif: Tif::Gtc,
                channel: Channel::Public,
                post_only: true,
                reduce_only: false,
                reducing: false,
            },
        );
        enter(&mut reg, mode);
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 7, Tif::Ioc);
        sent(plan);
    }
}

/// A registry long `pos` under the resting cap `resting` on [`unflagged_emulating`] caps, an
/// emulated maker exit of 4 acknowledged on the ask, in `mode`: the registry, its planner, a
/// mint and the emulated order.
fn beside_emulated(
    pos: i64,
    resting: i64,
    mode: Mode,
) -> (Registry, ExecutionPlanner, CidMint, ClientOrderId) {
    let mut reg = quoting_resting_on(false, pos, resting);
    let mut mint = mint();
    let mut p = planner();
    let first = book().with(Side::Sell, 0, maker(4));
    let caps = unflagged_emulating();
    let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
    assert_eq!(
        plan.commands[0].downgrades,
        vec![Downgrade::EmulatedReduceOnly]
    );
    assert!(!placed(&plan.commands[0]).reduce_only);
    let e = plan.commands[0].cid;
    sent(plan);
    ack_at(&mut reg, e, "e1", AckLevel::Final, ms(1));
    enter(&mut reg, mode);
    (reg, p, mint, e)
}

/// A post-only reduce-only maker exit of `qty` on the ask, emulated where the venue refuses the
/// two flags together.
fn maker(qty: i64) -> DesiredQuote {
    DesiredQuote {
        post_only: true,
        reduce_fallback: ReduceFallback::EmulateReduceOnly,
        ..reduce_only(limit(10_020, qty))
    }
}

/// Decision 0156 item 3's wait (0106 rule 7 on Exit's measure): long 10, an emulated maker exit
/// of 4 resting. A cross of 6 fits beside it at its exposure and is built; one of 10 would pass
/// the position with it, so the emulated order is cancelled and the cross waits, never clipped
/// by it, then crosses the 10 once it has ended. With 2 of it filled on its order update, the
/// fill event not in, the cross is of 8 and still waits. A cross the resting cap refuses anyway
/// cancels nothing.
#[test]
fn an_unflagged_crossing_intent_waits_for_an_emulated_order_it_would_pass_the_position_with() {
    let caps = unflagged_emulating();
    for mode in MODES {
        let (mut reg, mut p, mut mint, e) = beside_emulated(10, WIDE, mode);
        let rests = book().with(Side::Sell, 0, maker(4));
        let fits = rests.clone().with_crossing(Side::Sell, cross(9_900, 6, 1));
        let plan = plan_and_send(&mut p, &fits, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 6, Tif::Ioc);
        let x = plan.commands[0].cid;
        sent(plan);
        ack_at(&mut reg, x, "x1", AckLevel::Final, LATER);
        ended(&mut reg, x, Side::Sell, "x1", expired(), 2);
        let all = rests.clone().with_crossing(Side::Sell, cross(9_900, 10, 2));
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER2);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)],
            "{mode:?}"
        );
        assert_eq!((plan.commands[0].cid, plan.commands[0].removal), (e, None));
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)]
        );
        // Its cancel in flight, the cross still waits and nothing more is built.
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER2);
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        assert_eq!(held_why(&plan), vec![(0, HeldReason::Replacing)]);
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)]
        );
        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, e, Side::Sell, "e1", requested.clone(), 3);
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER3);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
        let levels: Vec<(u16, PlanRefusal)> = plan
            .refused
            .iter()
            .map(|r| (r.level, r.why.clone()))
            .collect();
        assert_eq!(levels, vec![(0, PlanRefusal::NoRoomToReduce)]);
        sent(plan);

        // 2 of it filled on its order update: the cross of 10 is of 8, and still waits.
        let (mut reg, mut p, mut mint, e) = beside_emulated(10, WIDE, mode);
        reg.apply_update(&open_update(e, "e1", 2), key(3));
        let rests = book().with(Side::Sell, 0, maker(2));
        let all = rests.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)],
            "{mode:?}"
        );
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)]
        );
        ended(&mut reg, e, Side::Sell, "e1", requested, 4);
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER2);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 8, Tif::Ioc);
        sent(plan);

        // Long 12 under a resting cap of 5: the cross of 10 is refused by the cap even with the
        // emulated order ended, so that order is not cancelled.
        let (mut reg, mut p, mut mint, _) = beside_emulated(12, 5, mode);
        let all = book()
            .with(Side::Sell, 0, maker(4))
            .with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        assert_eq!(
            refused_crossing(&plan),
            vec![(
                Side::Sell,
                PlanRefusal::Place(OmsError::Capped(CapRefusal::RestingCap {
                    inst: INST,
                    side: Side::Sell,
                    resting: Some(lots(10)),
                    cap: lots(5),
                }))
            )],
            "{mode:?}"
        );
    }
}

/// A registry long 10 on [`unflagged_emulating`] caps, in `mode`, with an emulated maker exit of
/// 4 acknowledged at level 0 and an ordinary ask of 5 at level 1 left `ordinary`: acknowledged
/// (Open), PendingNew (handed to a gateway, no outcome) or Unknown. Returns the registry, its
/// planner, a mint, the book resting both, the emulated order and the ask.
fn beside_emulated_and_ordinary(
    ordinary: OrdState,
    mode: Mode,
) -> (
    Registry,
    ExecutionPlanner,
    CidMint,
    DesiredBook,
    [ClientOrderId; 2],
) {
    let caps = unflagged_emulating();
    let mut reg = quoting_resting_on(false, 10, WIDE);
    let mut mint = mint();
    let mut p = planner();
    let rests = book()
        .with(Side::Sell, 0, maker(4))
        .with(Side::Sell, 1, limit(10_030, 5));
    let plan = plan_and_send(&mut p, &rests, &mut reg, &caps, &mut mint, MonoNs(0));
    let [e, o] = by_level(&plan)[..] else {
        panic!("expected two places, got {:?}", shape(&plan));
    };
    sent(plan);
    ack_at(&mut reg, e, "e1", AckLevel::Final, ms(1));
    match ordinary {
        OrdState::Open => ack_at(&mut reg, o, "o1", AckLevel::Final, ms(1)),
        OrdState::PendingNew => {}
        OrdState::Unknown => {
            let item = ItemRef {
                idx: 0,
                cid: Some(o),
                vid: None,
            };
            reg.on_outcome(o, OrderOp::Place, &item, &SubmitOutcome::Unknown, ms(1))
                .unwrap();
        }
        other => panic!("no ask is left {other:?} here"),
    }
    assert_eq!(reg.get(o).unwrap().state(), ordinary);
    assert_eq!(exposure_of(&reg, &[e, o]), lots(9));
    enter(&mut reg, mode);
    (reg, p, mint, rests, [e, o])
}

/// Decision 0156 item 3's wait on Exit's measure (0106 rule 7, read on 0063 rule 4's measure, not
/// 0106 rule 6's): long 10, an emulated maker exit of 4 and an ordinary ask of 5 resting, the ask
/// acknowledged, PendingNew or Unknown, each counted at its exposure, its whole 5. A cross of 1
/// fits beside both (5 + 4 + 1) and is built in that pass, cancelling no emulated order. A cross
/// of 10 is clipped to the 5 the ask leaves and would pass the position with the emulated order
/// (5 + 4 + 5), so that order is cancelled and the cross waits; once it has ended (the consumer no
/// longer wanting the maker exit) the cross is built at the 5, the side's exposure with it the
/// position. Decision 0106 rule 6's measure leaves the ask out (4 is within 10 less 5) and would
/// cross beside both. In Exit the ask is one Exit's admission refuses as it rests: cancelled from
/// the first pass, at once if acknowledged, else once it is, and counted until it ends (decision
/// 0168 items 1, 3 and 5); in Quoting an unsettled ask is held.
#[test]
fn an_unflagged_crossing_beside_an_ordinary_order_waits_for_an_emulated_one_by_exits_measure() {
    let caps = unflagged_emulating();
    for ordinary in [OrdState::Open, OrdState::PendingNew, OrdState::Unknown] {
        for mode in MODES {
            let at = format!("{ordinary:?}, {mode:?}");
            let (mut reg, mut p, mut mint, rests, [e, o]) =
                beside_emulated_and_ordinary(ordinary, mode);
            let exit = !matches!(mode, Mode::Quoting);
            // What the first pass does with the ask.
            let ask_cancel = (Stage::Cancel, "cancel", Side::Sell, 1, false);
            let (cancels, held, awaiting) = match (ordinary, exit) {
                (OrdState::Open, false) => (vec![], vec![], vec![]),
                (OrdState::Open, true) => (vec![ask_cancel], vec![], vec![]),
                (unsettled, false) => (vec![], vec![(1, HeldReason::Unsettled(unsettled))], vec![]),
                (_, true) => (vec![], vec![], vec![o]),
            };

            let fits = rests.clone().with_crossing(Side::Sell, cross(9_900, 1, 1));
            let plan = plan_and_send(&mut p, &fits, &mut reg, &caps, &mut mint, LATER);
            let mut built = cancels;
            built.push((Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true));
            assert_eq!(shape(&plan), built, "{at}");
            assert_eq!(held_why(&plan), held, "{at}");
            assert_eq!(plan.awaiting_ack, awaiting, "{at}");
            assert!(plan.refused.is_empty(), "{at}: {:?}", plan.refused);
            let x = plan.commands.last().unwrap();
            assert_unflagged(placed(x), Side::Sell, 9_900, 1, Tif::Ioc);
            let x = x.cid;
            sent(plan);
            assert_eq!(exposure_of(&reg, &[e, o, x]), lots(10), "{at}");
            ack_at(&mut reg, x, "x1", AckLevel::Final, LATER);
            ended(&mut reg, x, Side::Sell, "x1", expired(), 2);

            let all = rests.with_crossing(Side::Sell, cross(9_900, 10, 2));
            let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER2);
            assert_eq!(
                shape(&plan),
                vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)],
                "{at}"
            );
            assert_eq!((plan.commands[0].cid, plan.commands[0].removal), (e, None));
            assert_eq!(
                refused_crossing(&plan),
                vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)],
                "{at}"
            );
            sent(plan);

            let requested = VenueOrderState::Canceled(CancelReason::Requested);
            ended(&mut reg, e, Side::Sell, "e1", requested, 3);
            let ask = book()
                .with(Side::Sell, 1, limit(10_030, 5))
                .with_crossing(Side::Sell, cross(9_900, 10, 2));
            let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, LATER3);
            assert_eq!(
                shape(&plan),
                vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
                "{at}"
            );
            assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 5, Tif::Ioc);
            assert!(plan.refused.is_empty(), "{at}: {:?}", plan.refused);
            let x = plan.commands[0].cid;
            sent(plan);
            assert!(!reg.get(o).unwrap().state().is_terminal(), "{at}");
            assert_eq!(exposure_of(&reg, &[e, o, x]), lots(10), "{at}");
            assert_eq!(reg.position(INST), Some(SignedLots(10)));
        }
    }
}

/// Decision 0156 item 3's wait is on every emulated order on the side, each counted with the
/// cross's exposure and the others': long 10, two emulated maker exits of 3 acknowledged at
/// levels 0 and 1. A cross of 10 is clipped by neither and would pass the position with them
/// (3 + 3 + 10), by 6, which neither covers alone, so both are cancelled in that pass, with no
/// removal reason, and the cross waits. Once both have ended it is one unflagged IOC of 10, and
/// neither maker exit is placed again beside it, nothing being left to reduce.
#[test]
fn an_unflagged_crossing_intent_waits_for_every_emulated_order_on_its_side() {
    let caps = unflagged_emulating();
    for mode in MODES {
        let mut reg = quoting_resting_on(false, 10, WIDE);
        let mut mint = mint();
        let mut p = planner();
        let rests = book()
            .with(Side::Sell, 0, maker(3))
            .with(Side::Sell, 1, maker(3));
        let plan = plan_and_send(&mut p, &rests, &mut reg, &caps, &mut mint, MonoNs(0));
        let [e0, e1] = by_level(&plan)[..] else {
            panic!("expected two places, got {:?}", shape(&plan));
        };
        for c in &plan.commands {
            assert_eq!(c.downgrades, vec![Downgrade::EmulatedReduceOnly]);
        }
        sent(plan);
        ack_at(&mut reg, e0, "e0", AckLevel::Final, ms(1));
        ack_at(&mut reg, e1, "e1", AckLevel::Final, ms(1));
        assert_eq!(exposure_of(&reg, &[e0, e1]), lots(6));
        enter(&mut reg, mode);

        let all = rests.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Cancel, "cancel", Side::Sell, 0, false),
                (Stage::Cancel, "cancel", Side::Sell, 1, false),
            ],
            "{mode:?}"
        );
        let cancelled: Vec<(ClientOrderId, Option<u16>)> =
            plan.commands.iter().map(|c| (c.cid, c.removal)).collect();
        assert_eq!(cancelled, vec![(e0, None), (e1, None)], "{mode:?}");
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)],
            "{mode:?}"
        );
        sent(plan);

        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, e0, Side::Sell, "e0", requested.clone(), 2);
        ended(&mut reg, e1, Side::Sell, "e1", requested, 3);
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER2);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
        let levels: Vec<(u16, PlanRefusal)> = plan
            .refused
            .iter()
            .map(|r| (r.level, r.why.clone()))
            .collect();
        assert_eq!(
            levels,
            vec![
                (0, PlanRefusal::NoRoomToReduce),
                (1, PlanRefusal::NoRoomToReduce)
            ],
            "{mode:?}"
        );
        let x = plan.commands[0].cid;
        sent(plan);
        assert_eq!(exposure_of(&reg, &[e0, e1, x]), lots(10), "{mode:?}");
    }
}

/// Decision 0156 item 3's wait counts the fills the venue reported on an ordinary order's update
/// that the inventory does not hold yet, as Exit's admission does (decision 0063 rule 4; 0156
/// item 8 names unaccounted fills): long 10, an emulated maker exit of 2 and an ordinary ask of
/// 5, both acknowledged, then 2 of the ask filled on its order update with its fill event not in,
/// so it rests 3 and is counted at its exposure, 5. A cross of 10 is clipped to the 5 the ask
/// leaves and would pass the position with the emulated order (5 + 2 + 5), so that order is
/// cancelled and the cross waits, though it rests no more than those fills. Once it has ended the
/// cross is built at the 5, the side's exposure with it the position. In Exit the ask, unmarked,
/// is cancelled in that first pass and still counts until it ends (decision 0168 items 1 and 3).
#[test]
fn an_unflagged_crossing_waits_for_an_emulated_order_by_an_ordinary_orders_unaccounted_fills() {
    let caps = unflagged_emulating();
    for mode in MODES {
        let mut reg = quoting_resting_on(false, 10, WIDE);
        let mut mint = mint();
        let mut p = planner();
        let first = book()
            .with(Side::Sell, 0, maker(2))
            .with(Side::Sell, 1, limit(10_030, 5));
        let plan = plan_and_send(&mut p, &first, &mut reg, &caps, &mut mint, MonoNs(0));
        let [e, o] = by_level(&plan)[..] else {
            panic!("expected two places, got {:?}", shape(&plan));
        };
        sent(plan);
        ack_at(&mut reg, e, "e1", AckLevel::Final, ms(1));
        ack_at(&mut reg, o, "o1", AckLevel::Final, ms(1));
        reg.apply_update(&open_update(o, "o1", 2), key(2));
        let ask = reg.get(o).unwrap();
        assert_eq!(
            (ask.state(), ask.filled(), ask.exposure()),
            (OrdState::PartiallyFilled, lots(2), lots(5))
        );
        assert_eq!(exposure_of(&reg, &[e, o]), lots(7));
        assert_eq!(reg.position(INST), Some(SignedLots(10)));
        enter(&mut reg, mode);
        let exit = !matches!(mode, Mode::Quoting);

        // The consumer wants the ask's 3 left resting, so Quoting leaves it as it is.
        let rests = book()
            .with(Side::Sell, 0, maker(2))
            .with(Side::Sell, 1, limit(10_030, 3));
        let all = rests.with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &all, &mut reg, &caps, &mut mint, LATER);
        let mut cancels = vec![(Stage::Cancel, "cancel", Side::Sell, 0, false)];
        if exit {
            cancels.insert(0, (Stage::Cancel, "cancel", Side::Sell, 1, false));
        }
        assert_eq!(shape(&plan), cancels, "{mode:?}");
        let emulated = plan.commands.iter().find(|c| c.level == 0).unwrap();
        assert_eq!((emulated.cid, emulated.removal), (e, None), "{mode:?}");
        assert_eq!(
            refused_crossing(&plan),
            vec![(Side::Sell, PlanRefusal::AwaitsEmulatedCancel)],
            "{mode:?}"
        );
        sent(plan);

        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, e, Side::Sell, "e1", requested, 3);
        let ask = book()
            .with(Side::Sell, 1, limit(10_030, 3))
            .with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &ask, &mut reg, &caps, &mut mint, LATER2);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 5, Tif::Ioc);
        assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
        let x = plan.commands[0].cid;
        sent(plan);
        assert!(!reg.get(o).unwrap().state().is_terminal(), "{mode:?}");
        assert_eq!(exposure_of(&reg, &[e, o, x]), lots(10), "{mode:?}");
        assert_eq!(reg.position(INST), Some(SignedLots(10)));
    }
}

/// A registry long 10 on `caps` in `mode` with a crossing IOC of 10 built and handed to a
/// gateway at 0 ms: the registry, its planner, a mint, the intent and the order.
fn crossed(
    caps: &OrderCaps,
    mode: Mode,
) -> (
    Registry,
    ExecutionPlanner,
    CidMint,
    DesiredBook,
    ClientOrderId,
) {
    let mut reg = quoting_resting_on(caps.reduce_only, 10, WIDE);
    enter(&mut reg, mode);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, caps, &mut mint, ms(0));
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
        "{mode:?}"
    );
    let x = plan.commands[0].cid;
    assert_eq!(placed(&plan.commands[0]).tif, Tif::Ioc);
    sent(plan);
    (reg, p, mint, desired, x)
}

/// Decision 0156 item 5 on a two-phase venue: the crossing IOC acknowledged with nothing filled
/// is held until the risk-reject window has passed since its acknowledgement arrived (an ACK may
/// precede a speed bump's match), then cancelled at every pass until terminal, the intent still
/// wanted. Before its acknowledgement and inside its window it is held, and a later attempt
/// waits for it. A cancel not
/// reported sent is built again; one in flight builds nothing more. On a venue with the flag the
/// IOC is never cancelled so.
#[test]
fn an_unflagged_crossing_ioc_acknowledged_with_no_fill_is_cancelled_once_its_window_has_passed() {
    let caps = unflagged();
    for mode in MODES {
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let next = book().with_crossing(Side::Sell, cross(9_900, 10, 2));
        for d in [&desired, &next] {
            let plan = plan_and_send(&mut p, d, &mut reg, &caps, &mut mint, ms(50));
            assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
            assert_eq!(
                held_why(&plan),
                vec![(CROSSING_LEVEL, HeldReason::Unsettled(OrdState::PendingNew))]
            );
        }
        assert_eq!(reg.get(x).unwrap().acked_at(), None);
        // Acknowledged provisionally at 100 ms; the final acknowledgement keeps that time.
        ack_at(&mut reg, x, "x1", AckLevel::Provisional, ms(100));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(100)));
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(300));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(100)));
        // Inside the window it is held, and a later attempt, at another cap, still waits for it.
        let passed = after(ms(100), WINDOW);
        let elsewhere = book().with_crossing(Side::Sell, cross(9_890, 8, 2));
        for now in [ms(60), ms(100), MonoNs(passed.0 - 1)] {
            for d in [&desired, &next, &elsewhere] {
                let plan = plan_and_send(&mut p, d, &mut reg, &caps, &mut mint, now);
                assert!(
                    plan.commands.is_empty(),
                    "{mode:?} {now:?}: {:?}",
                    shape(&plan)
                );
                assert_eq!(
                    held_why(&plan),
                    vec![(CROSSING_LEVEL, HeldReason::Crossing)]
                );
                assert!(plan.refused.is_empty(), "{mode:?}: {:?}", plan.refused);
            }
        }
        let plan = plan_only(&mut p, &desired, &mut reg, &caps, &mut mint, passed);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_eq!(plan.commands[0].cid, x);
        assert_eq!(plan.commands[0].removal, None);
        assert_eq!(plan.commands[0].tag, Some(7));
        assert!(plan.held.is_empty() && plan.refused.is_empty());
        drop(plan);
        // Not reported sent, it is built again; reported sent, nothing more is built.
        let t = after(passed, Duration::from_millis(1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, t);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)]
        );
        let later = after(t, Duration::from_millis(1));
        let plan = plan_and_send(&mut p, &next, &mut reg, &caps, &mut mint, later);
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        assert!(plan.held.is_empty() && plan.refused.is_empty(), "{plan:?}");
        // Ended, the same attempt is not crossed again; the next crosses the 10 again.
        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, x, Side::Sell, "x1", requested, 2);
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert!(
            plan.commands.is_empty() && plan.refused.is_empty(),
            "{plan:?}"
        );
        let plan = plan_and_send(&mut p, &next, &mut reg, &caps, &mut mint, LATER2);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
        );
        assert_ne!(plan.commands[0].cid, x);
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
        sent(plan);
    }
    // A venue with the flag, two-phase too: its crossing IOC ends by itself (decision 0110).
    let flagged = OrderCaps {
        ack: AckModel::TwoPhase {
            risk_reject_window: WINDOW,
        },
        ..ioc_venue(&[])
    };
    for mode in MODES {
        let (mut reg, mut p, mut mint, desired, x) = crossed(&flagged, mode);
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        for now in [after(ms(100), WINDOW), LATER3] {
            let plan = plan_and_send(&mut p, &desired, &mut reg, &flagged, &mut mint, now);
            assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
            assert_eq!(
                held_why(&plan),
                vec![(CROSSING_LEVEL, HeldReason::Crossing)]
            );
        }
    }
}

/// `desired` with the sell side's removal reason 3 and its crossing intent withdrawn, or set to
/// quantity zero when `zero`.
fn withdrawn(desired: &DesiredBook, zero: bool) -> DesiredBook {
    let mut withdrawn = desired.clone().with_removal(Side::Sell, Some(3));
    withdrawn.set_crossing(Side::Sell, zero.then(|| cross(9_900, 0, 1)));
    withdrawn
}

/// Asserts `plan` holds the sell crossing order for `why` and builds, refuses and awaits nothing.
fn assert_crossing_held(plan: &Plan, why: HeldReason, at: &str) {
    assert!(plan.commands.is_empty(), "{at}: {:?}", shape(plan));
    assert_eq!(held_why(plan), vec![(CROSSING_LEVEL, why)], "{at}");
    assert!(
        plan.refused.is_empty() && plan.awaiting_ack.is_empty(),
        "{at}: {plan:?}"
    );
}

/// Asserts `plan` is the one cancel of the sell crossing order `x` as a level no longer wanted:
/// the side's removal reason 3 and the intent's tag 7.
fn assert_withdrawal_cancel(plan: &Plan, x: ClientOrderId, at: &str) {
    assert_crossing_cancel(plan, x, Some(3), at);
}

/// Asserts `plan` is the one cancel of the sell crossing order `x`, with `removal` and the
/// intent's tag 7, and holds, refuses and awaits nothing.
fn assert_crossing_cancel(plan: &Plan, x: ClientOrderId, removal: Option<u16>, at: &str) {
    assert_eq!(
        shape(plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
        "{at}"
    );
    let c = &plan.commands[0];
    assert_eq!((c.cid, c.removal, c.tag), (x, removal, Some(7)), "{at}");
    assert!(
        plan.held.is_empty() && plan.refused.is_empty() && plan.awaiting_ack.is_empty(),
        "{at}: {plan:?}"
    );
}

/// Asserts `plan` builds, holds, refuses and awaits nothing.
fn assert_idle(plan: &Plan, at: &str) {
    assert!(plan.commands.is_empty(), "{at}: {:?}", shape(plan));
    assert!(
        plan.held.is_empty() && plan.refused.is_empty() && plan.awaiting_ack.is_empty(),
        "{at}: {plan:?}"
    );
}

/// Decision 0110 point 5 on a venue with no reduce-only flag, as the author reads it beside
/// decision 0156 item 5: item 7 replaces only point 5's "an IOC ends by itself", so its
/// withdrawal sentence stands (the owner is asked to confirm this reading, since 0156's falsifier
/// lists "an IOC cancelled before either"). The crossing IOC of an intent withdrawn, or set to
/// quantity zero, acknowledged and inside its risk-reject window with nothing filled, is
/// cancelled at the next pass with the side's removal reason and the intent's tag, as a level no
/// longer wanted, in Quoting and in Exit alike; once that cancel is sent nothing more is built or
/// held. Withdrawn before its acknowledgement, on caps that cancel only after it, its cancel
/// awaits the acknowledgement (listed in `Plan::awaiting_ack`, nothing built or held) and the
/// first pass after it builds that cancel with the side's reason, still inside the window. A
/// flagged two-phase venue's IOC and a synthetic IOC, withdrawn inside the window, are cancelled
/// so too (decisions 0110 point 5, 0106 rule 4).
#[test]
fn an_unflagged_crossing_ioc_withdrawn_inside_its_window_is_cancelled_with_the_sides_reason() {
    let caps = unflagged();
    let passed = after(ms(100), WINDOW);
    for mode in MODES {
        for zero in [false, true] {
            let at = format!("{mode:?}, zero {zero}");
            // Acknowledged at 100 ms, held while wanted, withdrawn inside its window.
            let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(150));
            assert_crossing_held(&plan, HeldReason::Crossing, &at);
            let gone = withdrawn(&desired, zero);
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(200));
            assert!(ms(200) < passed, "{at}");
            assert_eq!(reg.get(x).unwrap().filled(), Lots::ZERO, "{at}");
            assert_withdrawal_cancel(&plan, x, &at);
            // Its cancel sent, nothing more is built or held.
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(201));
            assert_idle(&plan, &at);

            // Withdrawn before its acknowledgement: its cancel awaits it, then is built with the
            // side's reason by the first pass after it.
            let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
            let gone = withdrawn(&desired, zero);
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(50));
            assert!(
                plan.commands.is_empty() && plan.held.is_empty() && plan.refused.is_empty(),
                "{at}: {plan:?}"
            );
            assert_eq!(plan.awaiting_ack, vec![x], "{at}");
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(101));
            assert_withdrawal_cancel(&plan, x, &at);
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(102));
            assert_idle(&plan, &at);
        }
    }
    // A venue with the flag, two-phase too, and a synthetic IOC without it: withdrawn inside the
    // window, each is cancelled at once with the side's reason.
    let flagged = OrderCaps {
        ack: AckModel::TwoPhase {
            risk_reject_window: WINDOW,
        },
        ..ioc_venue(&[])
    };
    let synthetic = OrderCaps {
        tifs: TagSet::of(&[Tif::Gtc]),
        flag_conflicts: vec![],
        ..unflagged()
    };
    for mode in MODES {
        for zero in [false, true] {
            let at = format!("flagged, {mode:?}, zero {zero}");
            let (mut reg, mut p, mut ids, desired, x) = crossed(&flagged, mode);
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            let gone = withdrawn(&desired, zero);
            let plan = plan_and_send(&mut p, &gone, &mut reg, &flagged, &mut ids, ms(200));
            assert_withdrawal_cancel(&plan, x, &at);

            let at = format!("synthetic, {mode:?}, zero {zero}");
            let mut reg = quoting_unflagged(10);
            enter(&mut reg, mode);
            let mut ids = mint();
            let mut p = planner();
            let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
            let plan = plan_and_send(&mut p, &desired, &mut reg, &synthetic, &mut ids, ms(0));
            assert_eq!(
                shape(&plan),
                vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
                "{at}"
            );
            assert_eq!(
                plan.commands[0].downgrades,
                vec![Downgrade::NoReduceOnly, Downgrade::SynthIoc]
            );
            let x = plan.commands[0].cid;
            assert_eq!(plan.awaiting_ack, vec![x], "{at}");
            sent(plan);
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            let gone = withdrawn(&desired, zero);
            let plan = plan_and_send(&mut p, &gone, &mut reg, &synthetic, &mut ids, ms(200));
            assert_withdrawal_cancel(&plan, x, &at);
        }
    }
}

/// Decision 0156 item 5 with decision 0106 rule 2: an unflagged venue IOC still wanted keeps its
/// window when a later pass fits its intent on caps that no longer take IOC, as a synthetic IOC:
/// the order resting is an IOC, not a synthetic IOC's good-till-cancelled limit, so it never
/// takes that mode. Acknowledged at 100 ms with nothing filled, it is held at 100 ms, 200 ms and
/// 1 ns before its window has passed, and cancelled at the window's edge with no removal reason,
/// the level still wanted; once that cancel is sent nothing more is built or held.
#[test]
fn an_unflagged_crossing_ioc_keeps_its_window_on_caps_that_no_longer_take_ioc() {
    let caps = unflagged();
    let no_ioc = OrderCaps {
        tifs: TagSet::of(&[Tif::Gtc]),
        ..unflagged()
    };
    assert!(no_ioc.cancel_refs.contains(RefKind::Venue));
    let passed = after(ms(100), WINDOW);
    for mode in MODES {
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        for now in [ms(100), ms(200), MonoNs(passed.0 - 1)] {
            let plan = plan_and_send(&mut p, &desired, &mut reg, &no_ioc, &mut mint, now);
            assert_crossing_held(&plan, HeldReason::Crossing, &format!("{mode:?}, {now:?}"));
        }
        let plan = plan_and_send(&mut p, &desired, &mut reg, &no_ioc, &mut mint, passed);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        let c = &plan.commands[0];
        assert_eq!((c.cid, c.removal, c.tag), (x, None, Some(7)), "{mode:?}");
        assert!(plan.held.is_empty() && plan.refused.is_empty(), "{plan:?}");
        let later = after(passed, Duration::from_millis(1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &no_ioc, &mut mint, later);
        assert_idle(&plan, &format!("{mode:?}"));
    }
}

/// Decision 0098 beside decision 0156 item 5: the unflagged crossing IOC's remainder cancel, its
/// intent still wanted, is a level still wanted, so it carries no removal reason though the side
/// has one, in Quoting and in Exit alike: once its window has passed with nothing filled, and
/// once a fill is reported on it inside its window. Only a withdrawn or zeroed intent's cancel
/// carries the side's reason (decision 0110 point 5; the withdrawal test above).
#[test]
fn an_unflagged_crossing_iocs_remainder_cancel_carries_no_removal_reason_while_wanted() {
    let caps = unflagged();
    let passed = after(ms(100), WINDOW);
    for mode in MODES {
        // Its window passed with nothing filled.
        let at = format!("{mode:?}, window");
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let wanted = desired.with_removal(Side::Sell, Some(3));
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        let inside = MonoNs(passed.0 - 1);
        let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, inside);
        assert_crossing_held(&plan, HeldReason::Crossing, &at);
        let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, passed);
        assert_eq!(reg.get(x).unwrap().filled(), Lots::ZERO, "{at}");
        assert_crossing_cancel(&plan, x, None, &at);

        // A fill reported on it inside its window.
        let at = format!("{mode:?}, fill");
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let wanted = desired.with_removal(Side::Sell, Some(3));
        let mut l = ledger();
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        fill_of(&mut reg, &mut l, x, Side::Sell, 4, "f1");
        assert!(ms(101) < passed, "{at}");
        let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, ms(101));
        assert_crossing_cancel(&plan, x, None, &at);
    }
}

/// Decision 0110 point 5 beside decision 0156 item 5, as the author reads them (the owner is
/// asked to confirm this reading with the withdrawal's): a withdrawal's cancel of the unflagged
/// crossing IOC that waits for its acknowledgement is carried through though the intent is
/// wanted again before it comes, in Quoting and in Exit alike, as any cancel decided and waiting
/// so is. Withdrawn at 50 ms on caps that cancel only after the acknowledgement, and wanted again
/// at 60 ms, the cancel still awaits it, nothing built or held; acknowledged at 100 ms, the first
/// pass after it cancels the IOC inside its window with nothing filled, with no removal reason,
/// the level wanted again (0098). Once that cancel is sent the level waits for the order's end.
#[test]
fn an_unflagged_crossing_iocs_withdrawal_cancel_awaiting_its_ack_is_carried_through() {
    let caps = unflagged();
    let passed = after(ms(100), WINDOW);
    for mode in MODES {
        for zero in [false, true] {
            let at = format!("{mode:?}, zero {zero}");
            let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
            let gone = withdrawn(&desired, zero);
            let wanted = desired.with_removal(Side::Sell, Some(3));
            let plan = plan_and_send(&mut p, &gone, &mut reg, &caps, &mut mint, ms(50));
            assert!(
                plan.commands.is_empty() && plan.held.is_empty() && plan.refused.is_empty(),
                "{at}: {plan:?}"
            );
            assert_eq!(plan.awaiting_ack, vec![x], "{at}");
            let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, ms(60));
            assert!(
                plan.commands.is_empty() && plan.held.is_empty() && plan.refused.is_empty(),
                "{at}: {plan:?}"
            );
            assert_eq!(plan.awaiting_ack, vec![x], "{at}");
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            assert!(ms(101) < passed, "{at}");
            let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, ms(101));
            assert_eq!(reg.get(x).unwrap().filled(), Lots::ZERO, "{at}");
            assert_crossing_cancel(&plan, x, None, &at);
            let plan = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, ms(102));
            assert!(plan.commands.is_empty(), "{at}: {:?}", shape(&plan));
            assert_eq!(
                held_why(&plan),
                vec![(CROSSING_LEVEL, HeldReason::Replacing)],
                "{at}"
            );
        }
    }
}

/// Decision 0156 item 5: a remainder cancel the venue refuses for another reason ended nothing,
/// so the next pass builds it again; one the venue does not know is left to the Unknown ladder,
/// and nothing more is built while its fate is awaited.
#[test]
fn an_unflagged_crossing_iocs_remainder_cancel_refused_is_built_again() {
    let caps = unflagged();
    let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, Mode::Quoting);
    ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
    let t1 = after(ms(100), WINDOW);
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, t1);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)]
    );
    let item = ItemRef {
        idx: 0,
        cid: Some(x),
        vid: Some(vid("x1")),
    };
    let op = OrderOp::Cancel(RpcId(1_000 + t1.0));
    reg.on_outcome(x, op, &item, &refused_outcome(RejectKind::Other), t1)
        .unwrap();
    let t2 = after(t1, Duration::from_millis(1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, t2);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)]
    );
    let op = OrderOp::Cancel(RpcId(1_000 + t2.0));
    reg.on_outcome(x, op, &item, &refused_outcome(RejectKind::NotFound), t2)
        .unwrap();
    let t3 = after(t2, Duration::from_millis(1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, t3);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
}

/// Decision 0156 item 5's acknowledgement time, from each source: an order event applied at its
/// receive time (`Registry::apply_update_at`) records it, a later one not moving it; an event
/// applied with no time leaves the first pass that sees the order acknowledged with nothing
/// filled to record its own; a place gone Unknown takes the time of the event that shows it
/// open. On a single-phase venue the remainder is cancelled from the first pass after the
/// acknowledgement.
#[test]
fn an_unflagged_crossing_iocs_acknowledgement_time_is_its_events_or_the_first_pass_that_sees_it() {
    let caps = unflagged();
    let edges = |acked: MonoNs| {
        let passed = after(acked, WINDOW);
        (MonoNs(passed.0 - 1), passed)
    };
    for mode in MODES {
        // An order event applied at its receive time.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let routed = reg.apply_update_at(&open_update(x, "x1", 0), key(5), ms(100));
        assert_eq!(routed, Routed::Ours(x, Applied::Advanced));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(100)));
        reg.apply_update_at(&open_update(x, "x1", 0), key(6), ms(200));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(100)));
        let (inside, passed) = edges(ms(100));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, inside);
        assert_eq!(
            held_why(&plan),
            vec![(CROSSING_LEVEL, HeldReason::Crossing)]
        );
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, passed);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );

        // An order event applied with no time: the first pass to see it records its own.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        reg.apply_update(&open_update(x, "x1", 0), key(5));
        assert_eq!(reg.get(x).unwrap().acked_at(), None);
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(150));
        assert_eq!(
            held_why(&plan),
            vec![(CROSSING_LEVEL, HeldReason::Crossing)]
        );
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(150)));
        let (inside, passed) = edges(ms(150));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, inside);
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, passed);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );

        // A place gone Unknown, then shown open at 300 ms.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let item = ItemRef {
            idx: 0,
            cid: Some(x),
            vid: None,
        };
        reg.on_outcome(x, OrderOp::Place, &item, &SubmitOutcome::Unknown, ms(20))
            .unwrap();
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(100));
        assert_eq!(
            held_why(&plan),
            vec![(CROSSING_LEVEL, HeldReason::Unsettled(OrdState::Unknown))]
        );
        assert_eq!(reg.get(x).unwrap().acked_at(), None);
        reg.apply_update_at(&open_update(x, "x1", 0), key(5), ms(300));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(300)));
        let (inside, passed) = edges(ms(300));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, inside);
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, passed);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );

        // A single-phase venue: held before the acknowledgement, cancelled at the first pass
        // after it.
        let single = no_flag(ioc_venue(&[]));
        assert_eq!(single.ack, AckModel::SinglePhase);
        let (mut reg, mut p, mut mint, desired, x) = crossed(&single, mode);
        let plan = plan_and_send(&mut p, &desired, &mut reg, &single, &mut mint, ms(50));
        assert_eq!(
            held_why(&plan),
            vec![(CROSSING_LEVEL, HeldReason::Unsettled(OrdState::PendingNew))]
        );
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &single, &mut mint, ms(100));
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
    }
}

/// Decision 0156 item 5: once a fill is reported on the crossing IOC, by its fill event or on
/// its order update, its remainder is cancelled at the next pass, inside the window too. A fill
/// before its acknowledgement waits for it to name the order, then cancels. Once it has ended,
/// the next attempt crosses what is left.
#[test]
fn an_unflagged_crossing_iocs_remainder_is_cancelled_once_a_fill_is_reported_on_it() {
    let caps = unflagged();
    let cancel = vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)];
    for mode in MODES {
        // A fill event after the acknowledgement.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let mut l = ledger();
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
        fill_of(&mut reg, &mut l, x, Side::Sell, 4, "f1");
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(101));
        assert_eq!(shape(&plan), cancel, "{mode:?}");
        assert_eq!(plan.commands[0].removal, None);

        // A fill reported on the order update, its fill event not in yet.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        ack_at(&mut reg, x, "x1", AckLevel::Provisional, ms(100));
        reg.apply_update_at(&open_update(x, "x1", 4), key(5), ms(100));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(101));
        assert_eq!(shape(&plan), cancel, "{mode:?}");

        // A fill before the acknowledgement: no venue id to cancel by until it comes.
        let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
        let mut l = ledger();
        fill_of(&mut reg, &mut l, x, Side::Sell, 4, "f1");
        let rec = reg.get(x).unwrap();
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        assert_eq!((rec.vid(), rec.acked_at()), (None, None));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(50));
        assert!(plan.commands.is_empty(), "{mode:?}: {:?}", shape(&plan));
        assert_eq!(plan.awaiting_ack, vec![x]);
        assert_eq!(reg.get(x).unwrap().acked_at(), None);
        ack_at(&mut reg, x, "x1", AckLevel::Final, ms(60));
        assert_eq!(reg.get(x).unwrap().acked_at(), Some(ms(60)));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(61));
        assert_eq!(shape(&plan), cancel, "{mode:?}");
        let requested = VenueOrderState::Canceled(CancelReason::Requested);
        ended(&mut reg, x, Side::Sell, "x1", requested, 6);
        assert_eq!(reg.position(INST), Some(SignedLots(6)));
        let next = book().with_crossing(Side::Sell, cross(9_900, 10, 2));
        let plan = plan_and_send(&mut p, &next, &mut reg, &caps, &mut mint, LATER);
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 6, Tif::Ioc);
        sent(plan);
    }
}

/// Decision 0156 item 6 (0066, 0153): the crossing IOC authorized against long 10 is refused at
/// submit once a liquidation moved the position; reported not sent, its attempt is planned
/// again, against the long 7 left.
#[test]
fn an_unflagged_crossing_intent_refused_at_submit_once_the_position_moved_is_planned_again() {
    let caps = unflagged();
    for mode in MODES {
        let mut reg = quoting_unflagged(10);
        enter(&mut reg, mode);
        let mut mint = mint();
        let mut p = planner();
        let mut l = ledger();
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, ms(0));
        let mut commands = plan.commands;
        assert_eq!(commands.len(), 1);
        let x = commands[0].cid;
        let handed = commands.remove(0).auth.hand_over();
        assert_eq!(handed.check_at_submit(), Ok(()), "{mode:?}");
        liquidate(&mut reg, &mut l, 3, "LIQUIDATION:1");
        assert_eq!(reg.position(INST), Some(SignedLots(7)));
        assert_eq!(
            handed.check_at_submit(),
            Err(StaleAuthorization::PositionMoved(INST)),
            "{mode:?}"
        );
        drop(handed);
        not_sent_stale(&mut reg, x, ms(1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)],
            "{mode:?}"
        );
        assert_ne!(plan.commands[0].cid, x);
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 7, Tif::Ioc);
        sent(plan);
    }
}

/// Decision 0168 item 5(b1) on a venue with no flag: in Exit, the crossing IOC a liquidation
/// leaves past the position is one Exit's admission refuses as it rests, so it is cancelled at
/// once, by `on_fill` or the next pass, inside the window; in Quoting it is held, as no fill was
/// reported on it and the window has not passed.
#[test]
fn an_unflagged_crossing_ioc_a_liquidation_leaves_past_the_position_is_cancelled_in_exit_alone() {
    let caps = unflagged();
    for on_fill in [false, true] {
        for mode in MODES {
            let (mut reg, mut p, mut mint, desired, x) = crossed(&caps, mode);
            let mut l = ledger();
            ack_at(&mut reg, x, "x1", AckLevel::Final, ms(100));
            liquidate(&mut reg, &mut l, 3, "LIQUIDATION:1");
            let plan = if on_fill {
                p.on_fill(&mut reg, &caps, ACCT, INST).unwrap()
            } else {
                plan_only(&mut p, &desired, &mut reg, &caps, &mut mint, ms(101))
            };
            match mode {
                Mode::Quoting => {
                    assert!(plan.commands.is_empty(), "{on_fill}: {:?}", shape(&plan));
                    if !on_fill {
                        assert_eq!(
                            held_why(&plan),
                            vec![(CROSSING_LEVEL, HeldReason::Crossing)]
                        );
                    }
                }
                Mode::Flatten | Mode::WindDown => {
                    assert_eq!(
                        shape(&plan),
                        vec![(Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true)],
                        "{mode:?} {on_fill}"
                    );
                    assert_eq!((plan.commands[0].cid, plan.commands[0].removal), (x, None));
                }
            }
        }
    }
}

/// Decision 0158 beside decision 0156: long 10 in Quoting, ordinary asks of 2 and 2 resting and
/// an order not ours shown resting on the market. The cross is of 6, within the position with
/// every order of ours on its side, so 0158's refusal admits it without the flag, at its build
/// and at submit.
#[test]
fn an_unflagged_crossing_intent_beside_an_order_not_ours_is_admitted_within_the_position() {
    let caps = unflagged();
    let mut reg = quoting_unflagged(10);
    let mut mint = mint();
    let mut p = planner();
    let asks = book()
        .with(Side::Sell, 0, limit(10_010, 2))
        .with(Side::Sell, 1, limit(10_020, 2));
    let plan = plan_and_send(&mut p, &asks, &mut reg, &caps, &mut mint, MonoNs(0));
    let a: Vec<ClientOrderId> = plan.commands.iter().map(|p| p.cid).collect();
    sent(plan);
    ack_at(&mut reg, a[0], "a0", AckLevel::Final, ms(1));
    ack_at(&mut reg, a[1], "a1", AckLevel::Final, ms(1));
    let theirs = OrderUpdate {
        cid: Some(CidMatch::Foreign(Namespace::new(99))),
        vid: Some(vid("n1")),
        side: Side::Buy,
        ..open_update(a[0], "n1", 0)
    };
    assert_eq!(
        reg.apply_update(&theirs, key(3)),
        Routed::Foreign(Namespace::new(99))
    );
    assert!(reg.not_ours_resting(INST));
    let desired = asks.with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true)]
    );
    assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 6, Tif::Ioc);
    assert!(plan.refused.is_empty(), "{:?}", plan.refused);
    for planned in plan.commands {
        assert_eq!(planned.auth.hand_over().check_at_submit(), Ok(()));
    }
}

/// Decision 0156 item 5's last sentence: an unflagged venue IOC is built only where one cancel
/// names it by venue or client id, as a synthetic IOC is; with no IOC, the synthetic IOC
/// without the flag is reported `NoReduceOnly` then `SynthIoc`, its cancel following it. A
/// flagged IOC, which ends by itself, needs no such cancel.
#[test]
fn an_unflagged_crossing_ioc_needs_a_cancel_by_id_and_a_synthetic_one_follows_its_place() {
    for refs in [vec![RefKind::PlacementNonce], vec![]] {
        let caps = OrderCaps {
            cancel_refs: TagSet::of(&refs),
            ..unflagged()
        };
        for mode in MODES {
            let mut reg = quoting_unflagged(10);
            enter(&mut reg, mode);
            let mut mint = mint();
            let mut p = planner();
            let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
            let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, MonoNs(0));
            assert!(plan.commands.is_empty(), "{refs:?}: {:?}", shape(&plan));
            assert_eq!(
                refused_crossing(&plan),
                vec![(Side::Sell, PlanRefusal::NoSyntheticIoc)]
            );
            assert!(reg.is_empty());
        }
    }
    let client = OrderCaps {
        cancel_refs: TagSet::of(&[RefKind::Client]),
        ..unflagged()
    };
    let synthetic = no_flag(gtc_venue_cancelling_early());
    for mode in MODES {
        // A cancel by client id alone names the venue IOC: it is built.
        let (reg, ..) = crossed(&client, mode);
        assert_eq!(reg.len(), 1);
        let mut reg = quoting_unflagged(10);
        enter(&mut reg, mode);
        let mut mint = mint();
        let mut p = planner();
        let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
        let plan = plan_and_send(&mut p, &desired, &mut reg, &synthetic, &mut mint, MonoNs(0));
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Reducing, "place", Side::Sell, CROSSING_LEVEL, true),
                (Stage::Cancel, "cancel", Side::Sell, CROSSING_LEVEL, true),
            ],
            "{mode:?}"
        );
        assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Gtc);
        assert_eq!(
            plan.commands[0].downgrades,
            vec![Downgrade::NoReduceOnly, Downgrade::SynthIoc]
        );
        assert_eq!(plan.commands[1].cid, plan.commands[0].cid);
    }
    let flagged = OrderCaps {
        cancel_refs: TagSet::of(&[]),
        ..ioc_venue(&[])
    };
    let mut reg = quoting(10);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    let plan = plan_and_send(&mut p, &desired, &mut reg, &flagged, &mut mint, MonoNs(0));
    assert_crossing(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
    assert!(plan.commands[0].downgrades.is_empty());
}

/// Decision 0111 beside decision 0156: a market or an account in reduce-only mode admits only
/// orders carrying the venue's flag, so it refuses the unflagged cross (failing closed); back to
/// trading, it is built.
#[test]
fn an_unflagged_crossing_intent_is_refused_where_the_venue_admits_only_reduce_only_orders() {
    let caps = unflagged();
    let mut reg = quoting_unflagged(10);
    let mut mint = mint();
    let mut p = planner();
    let desired = book().with_crossing(Side::Sell, cross(9_900, 10, 1));
    for (venue, why) in [
        (
            venue_at(&caps, TradingStatus::ReduceOnly, VenueMode::Normal),
            PlanRefusal::Status(TradingStatus::ReduceOnly),
        ),
        (
            venue_at(&caps, TradingStatus::Trading, VenueMode::ReduceOnly),
            PlanRefusal::VenueMode(VenueMode::ReduceOnly),
        ),
    ] {
        let plan = p
            .plan(&desired, &mut reg, &venue, ACCT, &mut mint, MonoNs(0))
            .unwrap();
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert_eq!(refused_crossing(&plan), vec![(Side::Sell, why)]);
    }
    assert!(reg.is_empty());
    let trading = venue_at(&caps, TradingStatus::Trading, VenueMode::Normal);
    let plan = p
        .plan(&desired, &mut reg, &trading, ACCT, &mut mint, LATER)
        .unwrap();
    assert_unflagged(placed(&plan.commands[0]), Side::Sell, 9_900, 10, Tif::Ioc);
}
