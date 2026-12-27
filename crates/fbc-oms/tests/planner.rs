//! The execution planner (decision 0005's one planner, 0065): desired books planned against a
//! registry. Its commands come out cancels, then reducing orders, then amends, then adds, each
//! authorized; a change is an amend only where the venue's `OrderCaps` admit that amend, and
//! otherwise a cancel, the level then waiting for the old order's terminal state before the
//! new one is placed, the old order counted as resting and as exposure until it is terminal
//! and the new one from when it is built; a level whose order is PendingNew or Unknown is
//! occupied until it is terminal; and no place or amend is built for a market in Cancel-only
//! or Killed, or for an item over a cap, while cancels still are; and in Exit every order the
//! planner holds that Exit's admission would refuse as it rests is cancelled, at each pass and
//! by `on_fill` (0168).
//!
//! The values are the owner's first test values: a $50 inventory cap on a synthetic market
//! where one lot is worth $1, so 50 lots; the resting cap is $11 per side, 11 lots, where a
//! test judges it, and wide otherwise.

#[path = "common/arm.rs"]
mod arm;
mod common;
#[path = "common/venue.rs"]
mod venue;

use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use arm::{leases, place_issued, start};
use common::{
    cid, fill, fill_id, ident, lease_dir, lots, no_fee, no_flag, order_caps, placement, venue_fill,
    vid,
};
use fbc_core::{
    AccountKey, AckLevel, AmendAck, AmendCaps, AmendQty, Bps, CancelReason, Channel, CidMatch,
    CidMint, ClientOrderId, ExchNs, ExchTsKind, FillEvent, FillIdent, InstrumentId, ItemRef, Lots,
    MonoNs, Namespace, NamespaceLease, NewOrder, NotSentReason, OrderCaps, OrderKind, OrderRef,
    OrderUpdate, PxExact, RefKind, Reject, RejectKind, RpcId, Side, SignedLots, SubmitOutcome,
    TagSet, Ticks, Tif, VenueCommand, VenueFillKind, VenueOrderState, WallNs,
};
use fbc_oms::{
    Admission, AmendRefusal, CapRefusal, CrossingIntent, DesiredBook, DesiredQuote,
    ExecutionPlanner, ExitRefusal, FillLedger, FillRouted, FillTime, HeldReason, Intent,
    LadderConfig, LedgerConfig, MarketCapsConfig, OmsError, OrdState, OrderKey, OrderOp, Plan,
    PlanError, PlanRefusal, PlannerConfig, PlannerConfigError, PreTradeCaps, ReduceFallback,
    Refused, Registry, ResyncSnapshot, Stage, StateRefusal, TestnetRun,
};

const INST: InstrumentId = InstrumentId::new(1);
const ACCT: AccountKey = AccountKey::new(1);
/// The owner's first inventory cap, in lots of $1.
const CAP: i64 = 50;
/// The owner's first resting cap per side, in lots of $1.
const RESTING: i64 = 11;
/// A resting cap past any order of the tests that judge the other rules.
const WIDE: i64 = 1_000_000;
/// The minimum age the tests configure.
const MIN_AGE: Duration = Duration::from_millis(100);
/// An instant past the minimum age of anything placed at `MonoNs(0)`.
const LATER: MonoNs = MonoNs(1_000_000_000);

/// A client-id mint of its own under a namespace lease of its own, so no two tests share one.
fn mint() -> CidMint {
    static NEXT: AtomicU16 = AtomicU16::new(100);
    let ns = Namespace::new(NEXT.fetch_add(1, Ordering::Relaxed));
    let lease = NamespaceLease::acquire(&lease_dir(), AccountKey::new(2), ns).unwrap();
    CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(0))
}

/// Replaced when the price moved 2 basis points (2 ticks at the tests' prices around 10 000)
/// or the resting quantity 2 lots, once 100 ms old.
fn config() -> PlannerConfig {
    PlannerConfig::new(Bps(2.0), lots(2), MIN_AGE).unwrap()
}

fn planner() -> ExecutionPlanner {
    ExecutionPlanner::new(config())
}

/// A venue that amends price and total, partly filled orders included, by venue id, keeping
/// the venue id; single cancels by venue id.
fn amending() -> OrderCaps {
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

fn ladder_cfg() -> LadderConfig {
    LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap()
}

/// A named registry under the inventory cap and the resting cap `resting` on `INST`, whose
/// first trustworthy resync showed no order and seeded `INST` at `pos`, armed and Quoting.
fn quoting(resting: i64, pos: i64) -> Registry {
    quoting_on(true, resting, pos)
}

/// [`quoting`] on the synthetic venue, which declares the reduce-only flag, when `flagged`,
/// and otherwise on a venue declaring none, whose caps a test passes as
/// `no_flag(amending())` (decision 0170 item 1).
fn quoting_on(flagged: bool, resting: i64, pos: i64) -> Registry {
    let reg = Registry::with_caps(market_caps(resting));
    let (mut reg, caps) = if flagged {
        (arm::named(reg), amending())
    } else {
        (arm::named_without_flag(reg), no_flag(amending()))
    };
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: vec![],
        positions: vec![(INST, SignedLots(pos))],
    };
    reg.resync(&ladder_cfg(), &caps, &snap, key(1)).unwrap();
    start(&mut reg, INST);
    reg
}

/// The inventory cap and the resting cap `resting` on `INST`.
fn market_caps(resting: i64) -> PreTradeCaps {
    PreTradeCaps::new()
        .with_market(
            INST,
            MarketCapsConfig {
                inventory: Some(lots(CAP)),
                resting: Some(lots(resting)),
            },
        )
        .unwrap()
}

fn key(n: u64) -> OrderKey {
    OrderKey {
        venue: None,
        ingest: n,
    }
}

/// A post-only GTC limit quote on the public book of `qty` at `px`.
fn quote(px: i64, qty: i64) -> DesiredQuote {
    DesiredQuote {
        px: Ticks(px),
        qty: lots(qty),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
        tag: 0,
        reduce_fallback: ReduceFallback::KeepReduceOnly,
    }
}

/// `q` as an exit sends it: reduce-only and classified reducing.
fn reducing(q: DesiredQuote) -> DesiredQuote {
    DesiredQuote {
        reduce_only: true,
        reducing: true,
        ..q
    }
}

fn book() -> DesiredBook {
    DesiredBook::new(INST)
}

/// Each command's stage, kind and level, in the order planned.
fn shape(plan: &Plan) -> Vec<(Stage, &'static str, Side, u16)> {
    plan.commands
        .iter()
        .map(|p| {
            let kind = match p.auth.command() {
                VenueCommand::Place(_) => "place",
                VenueCommand::Amend(_) => "amend",
                VenueCommand::Cancel(_) => "cancel",
                other => panic!("the planner built {other:?}"),
            };
            assert_eq!(p.auth.market(), INST);
            assert_eq!(p.auth.account(), ACCT);
            (p.stage, kind, p.side, p.level)
        })
        .collect()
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

/// An update of our order `c` on `side`, venue id `v`, in `state` with `cum` filled.
fn update(c: ClientOrderId, side: Side, v: &str, state: VenueOrderState, cum: i64) -> OrderUpdate {
    OrderUpdate {
        cid: Some(CidMatch::Ours(c)),
        vid: Some(vid(v)),
        inst: INST,
        side,
        state,
        cum_filled: lots(cum),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    }
}

/// Ends our order `c` on `side` (venue id `v`) cancelled.
fn cancelled(reg: &mut Registry, c: ClientOrderId, side: Side, v: &str, n: u64) {
    let u = update(
        c,
        side,
        v,
        VenueOrderState::Canceled(CancelReason::Requested),
        0,
    );
    reg.apply_update(&u, key(n));
    assert!(reg.get(c).unwrap().state().is_terminal());
}

/// Plans `desired` and reports every command sent as a gateway would: each cancel sent under a
/// request of its own.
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
        let rpc = RpcId(1_000 + n as u64);
        match p.auth.command() {
            VenueCommand::Cancel(_) => assert!(reg.cancel_sent(p.cid, rpc, now).unwrap()),
            VenueCommand::Amend(a) => {
                assert!(reg.amend_sent(p.cid, a.px, a.qty, rpc, now).unwrap())
            }
            _ => {}
        }
    }
    plan
}

/// Places `desired` at `MonoNs(0)` and acknowledges each order it placed, under venue ids
/// `v-<side>-<level>`.
fn open_book(
    planner: &mut ExecutionPlanner,
    desired: &DesiredBook,
    reg: &mut Registry,
    caps: &OrderCaps,
    mint: &mut CidMint,
) -> Plan {
    let plan = plan_and_send(planner, desired, reg, caps, mint, MonoNs(0));
    for p in &plan.commands {
        assert!(matches!(p.auth.command(), VenueCommand::Place(_)));
        ack(reg, p.cid, &venue_id(p.side, p.level));
    }
    plan
}

fn venue_id(side: Side, level: u16) -> String {
    format!("v-{side:?}-{level}")
}

fn held(plan: &Plan) -> Vec<(Side, u16, HeldReason)> {
    plan.held.iter().map(|h| (h.side, h.level, h.why)).collect()
}

fn refused(plan: &Plan) -> Vec<(Side, u16, PlanRefusal)> {
    plan.refused
        .iter()
        .map(|r: &Refused| (r.side, r.level, r.why.clone()))
        .collect()
}

#[test]
fn the_plan_comes_out_cancels_then_reducing_orders_then_amends_then_adds() {
    // Long 10: asks reduce. Bids at levels 0 and 1, and a reduce-only ask at level 1, resting.
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let first = book()
        .with(Side::Buy, 0, quote(10_000, 5))
        .with(Side::Buy, 1, quote(9_990, 5))
        .with(Side::Sell, 1, reducing(quote(10_020, 3)));
    let opened = open_book(&mut p, &first, &mut reg, &amending(), &mut mint);
    // A first pass is only adds and reducing places, the reducing one first.
    assert_eq!(
        shape(&opened),
        vec![
            (Stage::Reducing, "place", Side::Sell, 1),
            (Stage::Add, "place", Side::Buy, 0),
            (Stage::Add, "place", Side::Buy, 1),
        ]
    );

    // The bid at level 0 moves (an amend), level 1 goes (a cancel), a bid at level 2 comes (an
    // add), a reduce-only ask at level 0 comes (a reducing place) and the reduce-only ask at
    // level 1 moves (a reducing amend).
    let next = book()
        .with(Side::Buy, 0, quote(9_995, 5))
        .with(Side::Buy, 2, quote(9_980, 4))
        .with(Side::Sell, 0, reducing(quote(10_010, 2)))
        .with(Side::Sell, 1, reducing(quote(10_015, 3)));
    let plan = p
        .plan(
            &next,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Buy, 1),
            (Stage::Reducing, "place", Side::Sell, 0),
            (Stage::Reducing, "amend", Side::Sell, 1),
            (Stage::Amend, "amend", Side::Buy, 0),
            (Stage::Add, "place", Side::Buy, 2),
        ]
    );
    assert!(plan.refused.is_empty() && plan.held.is_empty() && plan.awaiting_ack.is_empty());
    // Each command is the level's: the cancel names the old bid at level 1, the amend carries
    // the new price and total, the places the quotes' fields.
    let cmds: Vec<&VenueCommand> = plan.commands.iter().map(|c| c.auth.command()).collect();
    match cmds[0] {
        VenueCommand::Cancel(c) => {
            assert_eq!(
                c.target,
                OrderRef::Both(opened.commands[2].cid, vid("v-Buy-1"))
            );
        }
        other => panic!("expected a cancel, got {other:?}"),
    }
    match cmds[1] {
        VenueCommand::Place(o) => {
            assert_eq!(
                (o.side, o.qty, o.kind),
                (Side::Sell, lots(2), OrderKind::Limit { px: Ticks(10_010) })
            );
            assert!(o.reduce_only && o.reducing);
        }
        other => panic!("expected a place, got {other:?}"),
    }
    match cmds[2] {
        VenueCommand::Amend(a) => {
            assert_eq!((a.px, a.qty, a.reduce_only), (Ticks(10_015), lots(3), true));
        }
        other => panic!("expected an amend, got {other:?}"),
    }
    match cmds[3] {
        VenueCommand::Amend(a) => {
            assert_eq!(
                (a.side, a.px, a.qty, a.reducing),
                (Side::Buy, Ticks(9_995), lots(5), false)
            );
        }
        other => panic!("expected an amend, got {other:?}"),
    }
    match cmds[4] {
        VenueCommand::Place(o) => {
            assert_eq!(
                (o.side, o.qty, o.kind),
                (Side::Buy, lots(4), OrderKind::Limit { px: Ticks(9_980) })
            );
            assert!(o.post_only && !o.reduce_only && !o.reducing);
        }
        other => panic!("expected a place, got {other:?}"),
    }
    // The planner holds the new orders at their levels.
    assert_eq!(
        p.order_at(ACCT, INST, Side::Sell, 0),
        Some(plan.commands[1].cid)
    );
    assert_eq!(
        p.order_at(ACCT, INST, Side::Buy, 2),
        Some(plan.commands[4].cid)
    );
}

#[test]
fn a_change_amends_where_the_venues_order_caps_allow_it() {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let c = opened.commands[0].cid;
    // Price and quantity both moved: one amend to the new price and total.
    let plan = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_004, 8)),
        &mut reg,
        &amending(),
        &mut mint,
        LATER,
    );
    assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert_eq!(plan.commands[0].cid, c);
    // In flight: the level is held, nothing more is built for it.
    let again = p
        .plan(
            &book().with(Side::Buy, 0, quote(10_010, 8)),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert!(again.commands.is_empty());
    assert_eq!(held(&again), vec![(Side::Buy, 0, HeldReason::InFlight)]);
}

#[test]
fn an_order_resting_at_price_zero_is_left_while_unmoved_and_amended_by_any_move() {
    // A market that quotes through zero (a spread or a calendar): a move off a price of zero
    // ticks has no measure in basis points of it, so any move is past the threshold, and an
    // unmoved quote is still left as it is.
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let caps = amending();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(0, 5)),
        &mut reg,
        &caps,
        &mut mint,
    );
    let c = opened.commands[0].cid;
    let unmoved = book().with(Side::Buy, 0, quote(0, 5));
    let left = plan_and_send(&mut p, &unmoved, &mut reg, &caps, &mut mint, LATER);
    assert!(left.commands.is_empty(), "{:?}", shape(&left));
    assert!(left.held.is_empty() && left.refused.is_empty());
    // One tick off zero, far under the 2 bps threshold at the tests' prices around 10 000.
    let moved = book().with(Side::Buy, 0, quote(1, 5));
    let plan = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert_eq!(plan.commands[0].cid, c);
    match plan.commands[0].auth.command() {
        VenueCommand::Amend(a) => assert_eq!((a.px, a.qty), (Ticks(1), lots(5))),
        other => panic!("expected an amend, got {other:?}"),
    }
}

#[test]
fn a_change_the_venue_cannot_amend_is_a_cancel_then_a_place_once_the_old_order_is_terminal() {
    let no_price = OrderCaps {
        amend: amending().amend.map(|a| AmendCaps { price: false, ..a }),
        ..order_caps()
    };
    let no_ref = OrderCaps {
        amend: amending().amend.map(|a| AmendCaps {
            refs: TagSet::of(&[]),
            ..a
        }),
        ..order_caps()
    };
    let cases: [(&str, OrderCaps, DesiredQuote); 4] = [
        ("no amend at all", order_caps(), quote(10_004, 5)),
        ("the price is not amendable", no_price, quote(10_004, 5)),
        ("no reference the amend can name", no_ref, quote(10_000, 8)),
        // The venue amends, but no amend changes an order's flags.
        (
            "the flags changed",
            amending(),
            DesiredQuote {
                tif: Tif::Ioc,
                ..quote(10_000, 5)
            },
        ),
    ];
    for (name, caps, moved) in cases {
        let mut reg = quoting(WIDE, 0);
        let mut mint = mint();
        let mut p = planner();
        let opened = open_book(
            &mut p,
            &book().with(Side::Buy, 0, quote(10_000, 5)),
            &mut reg,
            &caps,
            &mut mint,
        );
        let old = opened.commands[0].cid;
        let desired = book().with(Side::Buy, 0, moved.clone());
        let plan = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Buy, 0)],
            "{name}"
        );
        assert_eq!(plan.commands[0].cid, old, "{name}");
        // Until the old order is terminal the level is replacing: nothing placed, the old order
        // still counted in full.
        let waiting = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert!(waiting.commands.is_empty(), "{name}");
        assert_eq!(
            held(&waiting),
            vec![(Side::Buy, 0, HeldReason::Replacing)],
            "{name}"
        );
        assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(5)), "{name}");
        // Terminal: the new order is placed at the level and counted from its build.
        cancelled(&mut reg, old, Side::Buy, "v-Buy-0", 10);
        let placed = plan_and_send(&mut p, &desired, &mut reg, &caps, &mut mint, LATER);
        assert_eq!(
            shape(&placed),
            vec![(Stage::Add, "place", Side::Buy, 0)],
            "{name}"
        );
        let new = placed.commands[0].cid;
        assert_ne!(new, old, "{name}");
        match placed.commands[0].auth.command() {
            VenueCommand::Place(o) => {
                assert_eq!(
                    (o.kind, o.qty, o.tif),
                    (OrderKind::Limit { px: moved.px }, moved.qty, moved.tif),
                    "{name}"
                );
            }
            other => panic!("{name}: expected a place, got {other:?}"),
        }
        assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), Some(new), "{name}");
        assert_eq!(reg.resting_on(INST, Side::Buy), Some(moved.qty), "{name}");
    }
}

#[test]
fn a_partly_filled_order_is_amended_to_its_fill_plus_the_quote_or_replaced_where_the_venue_cannot()
{
    let no_partial = OrderCaps {
        amend: amending().amend.map(|a| AmendCaps {
            when_partially_filled: false,
            ..a
        }),
        ..order_caps()
    };
    for (caps, amends) in [(amending(), true), (no_partial, false)] {
        let mut reg = quoting(WIDE, 0);
        let mut mint = mint();
        let mut p = planner();
        let opened = open_book(
            &mut p,
            &book().with(Side::Buy, 0, quote(10_000, 5)),
            &mut reg,
            &caps,
            &mut mint,
        );
        let c = opened.commands[0].cid;
        // 3 of 5 filled: 2 rest; the quote asks for 5 resting.
        let fill = update(c, Side::Buy, "v-Buy-0", VenueOrderState::Open, 3);
        reg.apply_update(&fill, key(5));
        assert_eq!(reg.get(c).unwrap().state(), OrdState::PartiallyFilled);
        let plan = plan_and_send(
            &mut p,
            &book().with(Side::Buy, 0, quote(10_000, 5)),
            &mut reg,
            &caps,
            &mut mint,
            LATER,
        );
        if amends {
            assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
            match plan.commands[0].auth.command() {
                VenueCommand::Amend(a) => assert_eq!((a.qty, a.cum_filled), (lots(8), lots(3))),
                other => panic!("expected an amend, got {other:?}"),
            }
        } else {
            assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
        }
    }
}

#[test]
fn a_remaining_quantity_amend_is_counted_as_its_wire_quantity() {
    // FBC-w5n: the venue rests the wire quantity whole on top of fills it takes first.
    let remaining = OrderCaps {
        amend: amending().amend.map(|a| AmendCaps {
            qty_semantics: AmendQty::Remaining,
            ..a
        }),
        ..order_caps()
    };
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &remaining,
        &mut mint,
    );
    let c = opened.commands[0].cid;
    reg.apply_update(
        &update(c, Side::Buy, "v-Buy-0", VenueOrderState::Open, 3),
        key(5),
    );
    let plan = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 6)),
        &mut reg,
        &remaining,
        &mut mint,
        LATER,
    );
    match plan.commands[0].auth.command() {
        VenueCommand::Amend(a) => {
            assert_eq!((a.qty, a.cum_filled), (lots(9), lots(3)));
            assert_eq!(a.wire_qty(AmendQty::Remaining), Some(lots(6)));
        }
        other => panic!("expected an amend, got {other:?}"),
    }
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(6)));
}

#[test]
fn the_old_order_counts_until_terminal_and_the_new_one_from_its_build() {
    // The resting cap of 11 per side: an old bid of 6 being replaced still counts, so a new bid
    // of 6 at another level is refused until the old one is terminal; then the replacement is
    // built first and counts, and the other bid is refused again.
    let mut reg = quoting(RESTING, 0);
    let mut mint = mint();
    let mut p = planner();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 6)),
        &mut reg,
        &order_caps(),
        &mut mint,
    );
    let old = opened.commands[0].cid;
    let desired = book()
        .with(Side::Buy, 0, quote(10_004, 6))
        .with(Side::Buy, 1, quote(9_990, 6));
    let capped = |resting: i64| {
        PlanRefusal::Place(OmsError::Capped(CapRefusal::RestingCap {
            inst: INST,
            side: Side::Buy,
            resting: Some(lots(resting)),
            cap: lots(RESTING),
        }))
    };
    let plan = plan_and_send(&mut p, &desired, &mut reg, &order_caps(), &mut mint, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
    assert_eq!(refused(&plan), vec![(Side::Buy, 1, capped(12))]);
    let waiting = plan_and_send(&mut p, &desired, &mut reg, &order_caps(), &mut mint, LATER);
    assert!(waiting.commands.is_empty());
    assert_eq!(refused(&waiting), vec![(Side::Buy, 1, capped(12))]);
    cancelled(&mut reg, old, Side::Buy, "v-Buy-0", 10);
    let placed = plan_and_send(&mut p, &desired, &mut reg, &order_caps(), &mut mint, LATER);
    assert_eq!(shape(&placed), vec![(Stage::Add, "place", Side::Buy, 0)]);
    assert_eq!(refused(&placed), vec![(Side::Buy, 1, capped(12))]);
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(6)));
}

#[test]
fn nothing_is_placed_at_a_level_whose_order_is_pending_new_or_unknown_until_it_is_terminal() {
    for ends_unknown in [false, true] {
        let mut reg = quoting(WIDE, 0);
        let mut mint = mint();
        let mut p = planner();
        let first = plan_and_send(
            &mut p,
            &book().with(Side::Buy, 0, quote(10_000, 5)),
            &mut reg,
            &amending(),
            &mut mint,
            MonoNs(0),
        );
        let c = first.commands[0].cid;
        let moved = book().with(Side::Buy, 0, quote(10_010, 7));
        // PendingNew: occupied, however long the wait.
        let plan = p
            .plan(
                &moved,
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                LATER,
            )
            .unwrap();
        assert!(plan.commands.is_empty());
        assert_eq!(
            held(&plan),
            vec![(Side::Buy, 0, HeldReason::Unsettled(OrdState::PendingNew))]
        );
        if ends_unknown {
            let item = ItemRef {
                idx: 0,
                cid: Some(c),
                vid: None,
            };
            reg.on_outcome(c, OrderOp::Place, &item, &SubmitOutcome::Unknown, MonoNs(2))
                .unwrap();
            let plan = p
                .plan(
                    &moved,
                    &mut reg,
                    &venue::of(&amending()),
                    ACCT,
                    &mut mint,
                    LATER,
                )
                .unwrap();
            assert!(plan.commands.is_empty());
            assert_eq!(
                held(&plan),
                vec![(Side::Buy, 0, HeldReason::Unsettled(OrdState::Unknown))]
            );
        }
        assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), Some(c));
        // Terminal (the venue ended it): the level is free and the quote is placed.
        cancelled(&mut reg, c, Side::Buy, "v-pending", 10);
        let plan = p
            .plan(
                &moved,
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                LATER,
            )
            .unwrap();
        assert_eq!(shape(&plan), vec![(Stage::Add, "place", Side::Buy, 0)]);
        assert_ne!(plan.commands[0].cid, c);
    }
}

#[test]
fn an_order_on_the_unknown_ladder_holds_its_level() {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let c = opened.commands[0].cid;
    // An amend unanswered: the resting order goes to the ladder.
    let plan = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_004, 5)),
        &mut reg,
        &amending(),
        &mut mint,
        LATER,
    );
    let rpc = RpcId(1_000);
    assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    let item = ItemRef {
        idx: 0,
        cid: Some(c),
        vid: Some(vid("v-Buy-0")),
    };
    reg.on_outcome(
        c,
        OrderOp::Amend(rpc),
        &item,
        &SubmitOutcome::Unknown,
        LATER,
    )
    .unwrap();
    assert!(reg.get(c).unwrap().unknown_since().is_some());
    let plan = p
        .plan(
            &book().with(Side::Buy, 0, quote(10_020, 5)),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty());
    assert_eq!(
        held(&plan),
        vec![(Side::Buy, 0, HeldReason::Unsettled(OrdState::Open))]
    );
}

#[test]
fn a_level_no_longer_wanted_is_cancelled_once_and_its_order_awaits_its_acknowledgement_first() {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let first = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
        MonoNs(0),
    );
    let c = first.commands[0].cid;
    // Not acknowledged, on a venue that cancels by venue id only: the cancel waits.
    let empty = book();
    let plan = plan_and_send(&mut p, &empty, &mut reg, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty());
    assert_eq!(plan.awaiting_ack, vec![c]);
    // A quantity of zero is no order at the level, the same as none.
    let zero = book().with(Side::Buy, 0, quote(10_000, 0));
    assert_eq!(
        p.plan(
            &zero,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER
        )
        .unwrap()
        .awaiting_ack,
        vec![c]
    );
    // Acknowledged: the cancel is built, and once sent not built again.
    ack(&mut reg, c, "v-Buy-0");
    let plan = plan_and_send(&mut p, &empty, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
    let again = plan_and_send(&mut p, &empty, &mut reg, &amending(), &mut mint, LATER);
    assert!(again.commands.is_empty() && again.held.is_empty() && again.awaiting_ack.is_empty());
    // Terminal: the planner forgets the level.
    cancelled(&mut reg, c, Side::Buy, "v-Buy-0", 10);
    assert!(
        p.plan(
            &empty,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER
        )
        .unwrap()
        .commands
        .is_empty()
    );
    assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), None);
}

/// Reviewer A RA103-1, Reviewer B RB-0j3-1 (PR #103): a level pulled before its order's
/// acknowledgement and wanted again has its cancel carried through, then the new quote placed;
/// the order is never left resting at its old price.
#[test]
fn a_level_pulled_before_the_acknowledgement_and_wanted_again_is_cancelled_then_placed() {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let first = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
        MonoNs(0),
    );
    let old = first.commands[0].cid;
    // Pulled before the acknowledgement: the cancel waits for it.
    let pulled = plan_and_send(&mut p, &book(), &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(pulled.awaiting_ack, vec![old]);
    // Wanted again at a new price, still unacknowledged: the cancel still waits.
    let moved = book().with(Side::Buy, 0, quote(10_020, 5));
    let again = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert!(again.commands.is_empty());
    assert_eq!(again.awaiting_ack, vec![old]);
    // Acknowledged: the cancel is built, not an amend and not a hold.
    ack(&mut reg, old, "v-Buy-0");
    let plan = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
    assert_eq!(plan.commands[0].cid, old);
    assert!(plan.held.is_empty() && plan.awaiting_ack.is_empty());
    // Sent: the level is replacing until the old order is terminal.
    let waiting = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert!(waiting.commands.is_empty());
    assert_eq!(held(&waiting), vec![(Side::Buy, 0, HeldReason::Replacing)]);
    // Terminal: the wanted quote is placed.
    cancelled(&mut reg, old, Side::Buy, "v-Buy-0", 10);
    let placed = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&placed), vec![(Stage::Add, "place", Side::Buy, 0)]);
    match placed.commands[0].auth.command() {
        VenueCommand::Place(o) => assert_eq!(o.kind, OrderKind::Limit { px: Ticks(10_020) }),
        other => panic!("expected a place, got {other:?}"),
    }
}

/// FBC-cit6 (Codex P1 on PR #103, r4206969090): an amend sent, then replaced in flight by a
/// cancel when the level is pulled, the cancel then refused (`refused`): nothing is in flight,
/// but the amend may still reach the venue. A level wanted again is held, with no second amend
/// built over the unconfirmed one, whether at a new price or at the order's pre-amend price,
/// until a venue update ordered after it settles the amend; then it is amended.
fn a_level_whose_replaced_amend_is_unconfirmed_is_held_until_it_settles(refused: SubmitOutcome) {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let c = opened.commands[0].cid;
    // Resting, under a venue ordering key.
    let ordered = |venue, ingest| OrderKey {
        venue: Some(venue),
        ingest,
    };
    reg.apply_update(
        &update(c, Side::Buy, "v-Buy-0", VenueOrderState::Open, 0),
        ordered(1, 2),
    );
    // Amended to 10 004 and sent.
    let amended = p
        .plan(
            &book().with(Side::Buy, 0, quote(10_004, 5)),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(shape(&amended), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert!(
        reg.amend_sent(c, Ticks(10_004), lots(5), RpcId(1), LATER)
            .unwrap()
    );
    // Pulled while the amend is in flight: a cancel, sent, then refused or never sent.
    let pulled = p
        .plan(
            &book(),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&pulled),
        vec![(Stage::Cancel, "cancel", Side::Buy, 0)]
    );
    assert!(reg.cancel_sent(c, RpcId(2), LATER).unwrap());
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: None,
    };
    reg.on_outcome(c, OrderOp::Cancel(RpcId(2)), &item, &refused, LATER)
        .unwrap();
    let rec = reg.get(c).unwrap();
    assert_eq!(rec.intent(), Intent::None);
    assert!(rec.amend_unconfirmed());
    // Wanted again, at a new price or at the pre-amend one: held, nothing built.
    let then = MonoNs(LATER.0 * 2);
    for px in [10_020, 10_000] {
        let again = p
            .plan(
                &book().with(Side::Buy, 0, quote(px, 5)),
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                then,
            )
            .unwrap();
        assert!(again.commands.is_empty(), "at {px}: {:?}", shape(&again));
        assert_eq!(held(&again), vec![(Side::Buy, 0, HeldReason::InFlight)]);
    }
    // An update under an earlier venue key settles nothing: still held.
    let mut stated = update(c, Side::Buy, "v-Buy-0", VenueOrderState::Open, 0);
    stated.px = Some(Ticks(10_004));
    stated.qty = Some(lots(5));
    reg.apply_update(&stated, ordered(1, 3));
    let moved = book().with(Side::Buy, 0, quote(10_020, 5));
    let still = p
        .plan(
            &moved,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            then,
        )
        .unwrap();
    assert!(still.commands.is_empty());
    assert_eq!(held(&still), vec![(Side::Buy, 0, HeldReason::InFlight)]);
    // The venue states the amended order under a later key: settled, and amended once more.
    reg.apply_update(&stated, ordered(2, 4));
    assert!(!reg.get(c).unwrap().amend_unconfirmed());
    let settled = p
        .plan(
            &moved,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            then,
        )
        .unwrap();
    assert_eq!(shape(&settled), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert!(settled.held.is_empty());
    match settled.commands[0].auth.command() {
        VenueCommand::Amend(a) => assert_eq!((a.px, a.qty), (Ticks(10_020), lots(5))),
        other => panic!("expected an amend, got {other:?}"),
    }
}

#[test]
fn a_level_whose_replaced_amend_is_unconfirmed_after_a_rejected_cancel_is_held_until_it_settles() {
    a_level_whose_replaced_amend_is_unconfirmed_is_held_until_it_settles(SubmitOutcome::Rejected(
        Reject {
            kind: RejectKind::Other,
            venue_code: None,
            raw: "refused".into(),
        },
    ));
}

#[test]
fn a_level_whose_replaced_amend_is_unconfirmed_after_a_cancel_not_sent_is_held_until_it_settles() {
    a_level_whose_replaced_amend_is_unconfirmed_is_held_until_it_settles(SubmitOutcome::NotSent(
        NotSentReason::Disconnected,
    ));
}

/// Refuses (`refused`) the cancel of `c` sent under `rpc`: the order rests as it was.
fn refuse_cancel(reg: &mut Registry, c: ClientOrderId, rpc: RpcId, refused: &SubmitOutcome) {
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: None,
    };
    reg.on_outcome(c, OrderOp::Cancel(rpc), &item, refused, LATER)
        .unwrap();
    let rec = reg.get(c).unwrap();
    assert_eq!(rec.intent(), Intent::None);
    assert_eq!(rec.state(), OrdState::Open);
}

/// FBC-ubsw, decision 0075 (Codex on PR #103, r4206675085): a replace whose cancel was sent and came back
/// refused or not sent (`refused`) is over; the order still rests, so a later pass wanting a
/// quote equal to it builds nothing and keeps it, and a later change amends it as usual. A
/// replace cancel built and not reported sent is still built again at the next pass (0065
/// rule 7).
fn a_refused_replace_cancel_leaves_the_order_to_be_planned_afresh(refused: SubmitOutcome) {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let resting = quote(10_000, 5);
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, resting.clone()),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let c = opened.commands[0].cid;
    let same = book().with(Side::Buy, 0, resting.clone());
    // Wanted with other flags, which no amend changes: a replace, its cancel built.
    let ioc = book().with(
        Side::Buy,
        0,
        DesiredQuote {
            tif: Tif::Ioc,
            ..resting.clone()
        },
    );
    let replace = p
        .plan(
            &ioc,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&replace),
        vec![(Stage::Cancel, "cancel", Side::Buy, 0)]
    );
    // Not reported sent: built again at the next pass, whatever the level wants.
    let unreported = p
        .plan(
            &same,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&unreported),
        vec![(Stage::Cancel, "cancel", Side::Buy, 0)]
    );
    // Sent, then refused or never sent: the order rests, and nothing is built for a quote
    // equal to it.
    assert!(reg.cancel_sent(c, RpcId(7), LATER).unwrap());
    refuse_cancel(&mut reg, c, RpcId(7), &refused);
    let kept = plan_and_send(&mut p, &same, &mut reg, &amending(), &mut mint, LATER);
    assert!(kept.commands.is_empty(), "{:?}", shape(&kept));
    assert!(kept.held.is_empty() && kept.awaiting_ack.is_empty());
    assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), Some(c));
    // A later change amends it as usual.
    let moved = book().with(Side::Buy, 0, quote(10_004, 5));
    let amended = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&amended), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert_eq!(amended.commands[0].cid, c);
    match amended.commands[0].auth.command() {
        VenueCommand::Amend(a) => assert_eq!((a.px, a.qty), (Ticks(10_004), lots(5))),
        other => panic!("expected an amend, got {other:?}"),
    }
}

/// FBC-ubsw, decision 0075: a cancel carried through after the acknowledgement (the level
/// pulled before it and wanted again; 0065 rule 5), sent and then refused or not sent
/// (`refused`), is over too: the order rests, a quote equal to it builds nothing, and a later
/// change amends it.
fn a_refused_carried_through_cancel_leaves_the_order_to_be_planned_afresh(refused: SubmitOutcome) {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let same = book().with(Side::Buy, 0, quote(10_000, 5));
    let first = plan_and_send(&mut p, &same, &mut reg, &amending(), &mut mint, MonoNs(0));
    let c = first.commands[0].cid;
    let pulled = plan_and_send(&mut p, &book(), &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(pulled.awaiting_ack, vec![c]);
    ack(&mut reg, c, "v-Buy-0");
    let carried = p
        .plan(
            &same,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&carried),
        vec![(Stage::Cancel, "cancel", Side::Buy, 0)]
    );
    assert!(reg.cancel_sent(c, RpcId(7), LATER).unwrap());
    refuse_cancel(&mut reg, c, RpcId(7), &refused);
    let kept = plan_and_send(&mut p, &same, &mut reg, &amending(), &mut mint, LATER);
    assert!(kept.commands.is_empty(), "{:?}", shape(&kept));
    assert!(kept.held.is_empty() && kept.awaiting_ack.is_empty());
    assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), Some(c));
    let moved = book().with(Side::Buy, 0, quote(10_004, 5));
    let amended = plan_and_send(&mut p, &moved, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&amended), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
    assert_eq!(amended.commands[0].cid, c);
}

fn cancel_rejected() -> SubmitOutcome {
    SubmitOutcome::Rejected(Reject {
        kind: RejectKind::Other,
        venue_code: None,
        raw: "refused".into(),
    })
}

#[test]
fn a_rejected_replace_cancel_leaves_the_order_resting_and_planned_afresh() {
    a_refused_replace_cancel_leaves_the_order_to_be_planned_afresh(cancel_rejected());
}

#[test]
fn a_replace_cancel_not_sent_leaves_the_order_resting_and_planned_afresh() {
    a_refused_replace_cancel_leaves_the_order_to_be_planned_afresh(SubmitOutcome::NotSent(
        NotSentReason::Disconnected,
    ));
}

#[test]
fn a_rejected_carried_through_cancel_leaves_the_order_resting_and_planned_afresh() {
    a_refused_carried_through_cancel_leaves_the_order_to_be_planned_afresh(cancel_rejected());
}

#[test]
fn a_carried_through_cancel_not_sent_leaves_the_order_resting_and_planned_afresh() {
    a_refused_carried_through_cancel_leaves_the_order_to_be_planned_afresh(SubmitOutcome::NotSent(
        NotSentReason::Disconnected,
    ));
}

#[test]
fn an_order_is_changed_only_past_a_threshold_and_once_it_is_the_minimum_age() {
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    // 1 tick (1 bp) and 1 lot: under both thresholds, kept, however old.
    let small = book().with(Side::Buy, 0, quote(10_001, 6));
    let plan = p
        .plan(
            &small,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty() && plan.held.is_empty());
    // 2 ticks (2 bp), or 2 lots: changed, but not before the minimum age.
    let young = MonoNs(MIN_AGE.as_nanos() as u64 - 1);
    for desired in [
        book().with(Side::Buy, 0, quote(10_002, 5)),
        book().with(Side::Buy, 0, quote(10_000, 3)),
    ] {
        let plan = p
            .plan(
                &desired,
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                young,
            )
            .unwrap();
        assert!(plan.commands.is_empty());
        assert_eq!(held(&plan), vec![(Side::Buy, 0, HeldReason::Young)]);
    }
    let old_enough = MonoNs(MIN_AGE.as_nanos() as u64);
    let plan = plan_and_send(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 3)),
        &mut reg,
        &amending(),
        &mut mint,
        old_enough,
    );
    assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
}

#[test]
fn a_market_in_cancel_only_or_killed_gets_no_place_or_amend_but_gets_its_cancels() {
    for kill in [false, true] {
        let mut reg = quoting(WIDE, 0);
        let mut mint = mint();
        let mut p = planner();
        open_book(
            &mut p,
            &book()
                .with(Side::Buy, 0, quote(10_000, 5))
                .with(Side::Buy, 1, quote(9_990, 5)),
            &mut reg,
            &amending(),
            &mut mint,
        );
        let state = if kill {
            reg.kill(INST);
            StateRefusal::Killed(INST)
        } else {
            reg.disarm(INST);
            StateRefusal::CancelOnly(INST)
        };
        // Level 0 moves, level 1 goes, level 2 and an ask come.
        let desired = book()
            .with(Side::Buy, 0, quote(9_995, 5))
            .with(Side::Buy, 2, quote(9_980, 5))
            .with(Side::Sell, 0, reducing(quote(10_010, 5)));
        let plan = p
            .plan(
                &desired,
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                LATER,
            )
            .unwrap();
        assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 1)]);
        assert_eq!(
            refused(&plan),
            vec![
                (Side::Sell, 0, PlanRefusal::Place(OmsError::State(state))),
                (Side::Buy, 0, PlanRefusal::Amend(AmendRefusal::State(state))),
                (Side::Buy, 2, PlanRefusal::Place(OmsError::State(state))),
            ]
        );
    }
}

#[test]
fn a_market_in_exit_gets_only_its_exit_orders() {
    // Long 10, Flatten: an ask that reduces is built, a bid is not.
    let mut reg = quoting(WIDE, 10);
    reg.disarm(INST);
    let given = leases(&reg, INST);
    reg.flatten(INST, given).unwrap();
    let mut mint = mint();
    let mut p = planner();
    let desired =
        book()
            .with(Side::Buy, 0, quote(9_990, 5))
            .with(Side::Sell, 0, reducing(quote(10_010, 5)));
    let plan = p
        .plan(
            &desired,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, 0)]
    );
    assert_eq!(
        refused(&plan),
        vec![(
            Side::Buy,
            0,
            PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                ExitRefusal::Increasing {
                    inst: INST,
                    side: Side::Buy
                }
            )))
        )]
    );
}

#[test]
fn a_short_market_in_exit_gets_only_its_reducing_bids_and_a_level_wanting_nothing_builds_nothing() {
    // Short 10, Flatten: a bid that reduces is built, an ask is not; a level asking for zero
    // lots, with no order there, builds nothing.
    let mut reg = quoting(WIDE, -10);
    flatten(&mut reg);
    let mut mint = mint();
    let mut p = planner();
    let desired = book()
        .with(Side::Buy, 0, reducing(quote(9_990, 5)))
        .with(Side::Buy, 1, quote(9_980, 0))
        .with(Side::Sell, 0, quote(10_010, 5));
    let plan = p
        .plan(
            &desired,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(shape(&plan), vec![(Stage::Reducing, "place", Side::Buy, 0)]);
    assert_eq!(
        refused(&plan),
        vec![(
            Side::Sell,
            0,
            PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                ExitRefusal::Increasing {
                    inst: INST,
                    side: Side::Sell
                }
            )))
        )]
    );
}

/// Moves the Quoting market `INST` to Exit by the owner's Flatten.
fn flatten(reg: &mut Registry) {
    reg.disarm(INST);
    let given = leases(reg, INST);
    reg.flatten(INST, given).unwrap();
}

#[test]
fn a_market_in_exit_has_its_order_on_the_side_that_adds_to_the_position_cancelled() {
    // Long 10: a bid and a reduce-only ask placed and acknowledged while Quoting, then Flatten.
    // Whether the desired bid is unchanged or moved, the bid is cancelled, never left resting
    // nor tried as an amend; the ask, which reduces, stays.
    let quoted =
        book()
            .with(Side::Buy, 0, quote(10_000, 5))
            .with(Side::Sell, 0, reducing(quote(10_010, 5)));
    let moved = quoted.clone().with(Side::Buy, 0, quote(9_990, 5));
    for desired in [&quoted, &moved] {
        let mut reg = quoting(WIDE, 10);
        let mut mint = mint();
        let mut p = planner();
        open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
        let bid = p.order_at(ACCT, INST, Side::Buy, 0).unwrap();
        let ask = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
        flatten(&mut reg);
        let plan = plan_and_send(&mut p, desired, &mut reg, &amending(), &mut mint, LATER);
        assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
        assert_eq!(plan.commands[0].cid, bid);
        assert!(refused(&plan).is_empty());
        // Its cancel in flight, nothing more is built for it.
        let plan = plan_and_send(&mut p, desired, &mut reg, &amending(), &mut mint, LATER);
        assert!(plan.commands.is_empty());
        assert!(refused(&plan).is_empty());
        // Once it is terminal, the desired bid is refused as any order adding in Exit is.
        cancelled(&mut reg, bid, Side::Buy, &venue_id(Side::Buy, 0), 10);
        let plan = p
            .plan(
                desired,
                &mut reg,
                &venue::of(&amending()),
                ACCT,
                &mut mint,
                LATER,
            )
            .unwrap();
        assert!(plan.commands.is_empty());
        assert_eq!(
            refused(&plan),
            vec![(
                Side::Buy,
                0,
                PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                    ExitRefusal::Increasing {
                        inst: INST,
                        side: Side::Buy
                    }
                )))
            )]
        );
        assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), None);
        assert_eq!(p.order_at(ACCT, INST, Side::Sell, 0), Some(ask));
        assert_eq!(reg.get(ask).unwrap().state(), OrdState::Open);
    }
}

#[test]
fn a_market_in_exit_has_every_order_cancelled_while_its_position_is_flat() {
    // Flat: every order adds to the position, so Flatten cancels both sides.
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book()
        .with(Side::Buy, 0, quote(10_000, 5))
        .with(Side::Sell, 0, quote(10_010, 5));
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Buy, 0),
            (Stage::Cancel, "cancel", Side::Sell, 0),
        ]
    );
    assert!(refused(&plan).is_empty());
}

#[test]
fn a_market_in_exit_has_every_order_cancelled_while_its_position_is_unknown() {
    // Long 10, a reduce-only ask and a bid resting, then Flatten; a fill that falls between
    // the resync's request and its answer, of an order the snapshot did not show, leaves the
    // position unknown (decision 0055): no side can be said to reduce it, so both are
    // cancelled, by the next pass or by `on_fill` as the fill lands (decision 0168 item 2).
    for on_fill in [false, true] {
        let caps = PreTradeCaps::new()
            .with_market(
                INST,
                MarketCapsConfig {
                    inventory: Some(lots(CAP)),
                    resting: Some(lots(WIDE)),
                },
            )
            .unwrap();
        let mut reg = arm::named(Registry::with_caps(caps));
        let early = cid();
        reg.insert(placement(early, 10_000, 1)).unwrap();
        let snap = ResyncSnapshot {
            watermark: WallNs(1_000),
            requested_at: MonoNs(1_000),
            orders: vec![],
            positions: vec![(INST, SignedLots(10))],
        };
        reg.resync(&ladder_cfg(), &amending(), &snap, key(1))
            .unwrap();
        start(&mut reg, INST);
        let mut mint = mint();
        let mut p = planner();
        let quoted = book().with(Side::Buy, 0, quote(9_990, 5)).with(
            Side::Sell,
            0,
            reducing(quote(10_010, 5)),
        );
        open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
        flatten(&mut reg);
        let straddling = fill(
            Some(early),
            FillIdent::Venue {
                fill: fill_id("x"),
                vid: Some(vid("g")),
                cum_after: Some(lots(1)),
            },
            Side::Buy,
            1,
            false,
        );
        let time = Some(FillTime {
            exch: ExchNs(1_500),
            kind: ExchTsKind::MatchingEngine,
            aligned: WallNs(1_500),
        });
        let mut l = FillLedger::new(
            LedgerConfig {
                max_age: Duration::from_secs(3600),
                max_entries: 1_000,
            },
            WallNs(0),
        )
        .unwrap();
        match l.admit(&straddling, time, MonoNs(1_100)) {
            Admission::Apply(a) => assert_eq!(reg.apply_fill(a), Ok(FillRouted::Unsettled(early))),
            other => panic!("expected the fill accepted, got {other:?}"),
        }
        assert_eq!(reg.position(INST), None);
        let plan = if on_fill {
            p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap()
        } else {
            plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER)
        };
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Cancel, "cancel", Side::Buy, 0),
                (Stage::Cancel, "cancel", Side::Sell, 0),
            ],
            "on_fill {on_fill}"
        );
        assert!(refused(&plan).is_empty());
    }
}

/// Decision 0168 items 1 to 3 (FBC-mfcm), long and short alike: an ordinary order on the side
/// that reduces the position, placed while Quoting before the owner's Flatten, is one Exit's
/// admission refuses as it rests. The first pass in Exit cancels it, though the book still
/// wants its level, so the cancel carries no removal reason; while that cancel is in flight
/// nothing more is built; once the order has ended its level is refused as any ordinary place
/// in Exit is. The marked order beside it, within the position, is left as it is.
#[test]
fn in_exit_an_unmarked_order_from_before_exit_on_the_reducing_side_is_cancelled_at_the_first_pass()
{
    for (pos, side, px0, px1) in [
        (10, Side::Sell, 10_010, 10_020),
        (-10, Side::Buy, 9_990, 9_980),
    ] {
        let mut reg = quoting(WIDE, pos);
        let mut mint = mint();
        let mut p = planner();
        let quoted = book()
            .with(side, 0, quote(px0, 4))
            .with(side, 1, reducing(quote(px1, 3)))
            .with_removal(side, Some(9));
        open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
        let ordinary = p.order_at(ACCT, INST, side, 0).unwrap();
        let marked = p.order_at(ACCT, INST, side, 1).unwrap();
        flatten(&mut reg);
        let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
        assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", side, 0)]);
        assert_eq!(plan.commands[0].cid, ordinary);
        assert_eq!(
            plan.commands[0].removal, None,
            "{side:?}: the level is still wanted"
        );
        assert!(refused(&plan).is_empty(), "{side:?}: {:?}", refused(&plan));
        assert_eq!(p.order_at(ACCT, INST, side, 1), Some(marked));
        // Its cancel in flight, nothing more is built, refused or held.
        let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{side:?}: {:?}", shape(&plan));
        assert!(refused(&plan).is_empty() && held(&plan).is_empty());
        // Ended, its level is refused as any ordinary place in Exit is.
        cancelled(&mut reg, ordinary, side, &venue_id(side, 0), 10);
        let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{side:?}: {:?}", shape(&plan));
        assert_eq!(
            refused(&plan),
            vec![(
                side,
                0,
                PlanRefusal::Place(OmsError::State(StateRefusal::Exit(ExitRefusal::Ordinary {
                    inst: INST,
                    side
                })))
            )]
        );
        assert_eq!(reg.get(marked).unwrap().state(), OrdState::Open);
        assert_eq!(p.order_at(ACCT, INST, side, 1), Some(marked));
    }
}

/// Decision 0168 items 1 to 3 and choice (a1) (FBC-mfcm): long 10, marked asks of 6 and 6
/// placed while Quoting. In Exit each is judged against the side's total of 12, past the
/// position, so the first pass cancels both. Once both have ended, the level that fits is
/// placed again within the position and the other refused, and the pass after builds nothing
/// more: no level is cancelled and placed again while nothing changes.
#[test]
fn in_exit_orders_from_before_exit_whose_side_would_cross_zero_are_all_cancelled_at_the_first_pass_and_placed_again_within_the_position()
 {
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book().with(Side::Sell, 0, reducing(quote(10_010, 6))).with(
        Side::Sell,
        1,
        reducing(quote(10_020, 6)),
    );
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    let a0 = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    let a1 = p.order_at(ACCT, INST, Side::Sell, 1).unwrap();
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Sell, 0),
            (Stage::Cancel, "cancel", Side::Sell, 1),
        ]
    );
    let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
    assert_eq!(cids, vec![a0, a1]);
    assert!(refused(&plan).is_empty(), "{:?}", refused(&plan));
    cancelled(&mut reg, a0, Side::Sell, &venue_id(Side::Sell, 0), 10);
    cancelled(&mut reg, a1, Side::Sell, &venue_id(Side::Sell, 1), 11);
    let crosses = vec![(
        Side::Sell,
        1,
        PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
            ExitRefusal::CrossesZero {
                inst: INST,
                side: Side::Sell,
                total: Some(lots(12)),
                position: lots(10),
            },
        ))),
    )];
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, 0)]
    );
    match plan.commands[0].auth.command() {
        VenueCommand::Place(o) => assert_eq!(o.qty, lots(6)),
        other => panic!("expected a place, got {other:?}"),
    }
    assert_eq!(refused(&plan), crosses);
    ack(&mut reg, plan.commands[0].cid, "v-new");
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(refused(&plan), crosses);
}

/// Decision 0168 items 1 and 7: marked asks of 6 and 4 placed while Quoting, within the long
/// 10, are ones Exit's admission admits as they rest; the first pass in Exit leaves them.
#[test]
fn in_exit_marked_orders_from_before_exit_within_the_position_are_left_as_they_are() {
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book().with(Side::Sell, 0, reducing(quote(10_010, 6))).with(
        Side::Sell,
        1,
        reducing(quote(10_020, 4)),
    );
    let opened = open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert!(refused(&plan).is_empty() && held(&plan).is_empty());
    for c in &opened.commands {
        assert_eq!(reg.get(c.cid).unwrap().state(), OrdState::Open);
    }
}

/// Decision 0168 item 1, the pass's mark, on a venue declaring no reduce-only flag: long 10, an
/// ordinary ask of 4 and an ask of 5 classified reducing placed while Quoting. The Exit book
/// classifies the first's level reducing: the pass marks the order and judges it as any marked
/// order, within the position, so keeps it. A liquidation of 2 then leaves the side's 9 past
/// the long 8, and the next pass cancels both. On a venue declaring the flag, the pass's mark
/// marks nothing (decision 0170 item 6): both orders, placed without the flag, are cancelled at
/// the first pass, and once they have ended their levels are refused as orders classified
/// without it.
#[test]
fn in_exit_an_unmarked_order_whose_level_the_exit_book_classifies_is_kept_within_the_position_and_cancelled_past_it()
 {
    let classified = |q: DesiredQuote| DesiredQuote {
        reducing: true,
        ..q
    };
    let quoted = book().with(Side::Sell, 0, quote(10_010, 4)).with(
        Side::Sell,
        1,
        classified(quote(10_020, 5)),
    );
    let exit = quoted
        .clone()
        .with(Side::Sell, 0, classified(quote(10_010, 4)));

    // A venue declaring no flag.
    let caps = no_flag(amending());
    let mut reg = quoting_on(false, WIDE, 10);
    let mut l = ledger();
    let mut mint = mint();
    let mut p = planner();
    open_book(&mut p, &quoted, &mut reg, &caps, &mut mint);
    let l0 = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    let l1 = p.order_at(ACCT, INST, Side::Sell, 1).unwrap();
    assert!(!reg.get(l0).unwrap().reduces());
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &exit, &mut reg, &caps, &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert!(refused(&plan).is_empty(), "{:?}", refused(&plan));
    assert!(reg.get(l0).unwrap().reduces());
    let routed = apply_after_seed(&mut reg, &mut l, &liquidation("LIQ:4", 2));
    assert!(matches!(routed, FillRouted::Venue { .. }), "{routed:?}");
    assert_eq!(reg.position(INST), Some(SignedLots(8)));
    let plan = plan_and_send(&mut p, &exit, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Sell, 0),
            (Stage::Cancel, "cancel", Side::Sell, 1),
        ]
    );
    let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
    assert_eq!(cids, vec![l0, l1]);

    // A venue declaring the flag.
    let mut reg = quoting(WIDE, 10);
    let mut p = planner();
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    let l0 = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    let l1 = p.order_at(ACCT, INST, Side::Sell, 1).unwrap();
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![
            (Stage::Cancel, "cancel", Side::Sell, 0),
            (Stage::Cancel, "cancel", Side::Sell, 1),
        ]
    );
    let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
    assert_eq!(cids, vec![l0, l1]);
    assert!(refused(&plan).is_empty(), "{:?}", refused(&plan));
    cancelled(&mut reg, l0, Side::Sell, &venue_id(Side::Sell, 0), 10);
    cancelled(&mut reg, l1, Side::Sell, &venue_id(Side::Sell, 1), 11);
    let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    let unflagged = PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
        ExitRefusal::Unflagged {
            inst: INST,
            side: Side::Sell,
        },
    )));
    assert_eq!(
        refused(&plan),
        vec![
            (Side::Sell, 0, unflagged.clone()),
            (Side::Sell, 1, unflagged)
        ]
    );
}

/// Decision 0170 item 6 with 0168 item 1: long 10, an ask of 4 classified reducing without the
/// venue's reduce-only flag, placed while Quoting. On a venue declaring the flag, the order is
/// one Exit's admission refuses as it rests, whatever its classification, so the first pass in
/// Exit, or the first `on_fill`, cancels it though the book still wants its level; once it has
/// ended, its level is refused as an order classified without the flag. On a venue declaring
/// none, its classification marks it and the same order is kept.
#[test]
fn in_exit_on_a_venue_with_the_flag_an_order_classified_without_it_from_before_exit_is_cancelled_at_the_first_pass()
 {
    let quoted = book().with(
        Side::Sell,
        0,
        DesiredQuote {
            reducing: true,
            ..quote(10_010, 4)
        },
    );
    for on_fill in [false, true] {
        let mut reg = quoting(WIDE, 10);
        let mut mint = mint();
        let mut p = planner();
        open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
        let c = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
        assert!(reg.get(c).unwrap().reduces());
        flatten(&mut reg);
        let plan = if on_fill {
            p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap()
        } else {
            plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER)
        };
        assert_eq!(
            shape(&plan),
            vec![(Stage::Cancel, "cancel", Side::Sell, 0)],
            "on_fill {on_fill}"
        );
        assert_eq!(plan.commands[0].cid, c);
        assert_eq!(plan.commands[0].removal, None, "the level is still wanted");
        assert!(refused(&plan).is_empty(), "{:?}", refused(&plan));
        cancelled(&mut reg, c, Side::Sell, &venue_id(Side::Sell, 0), 10);
        let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
        assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
        assert_eq!(
            refused(&plan),
            vec![(
                Side::Sell,
                0,
                PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                    ExitRefusal::Unflagged {
                        inst: INST,
                        side: Side::Sell
                    }
                )))
            )],
            "on_fill {on_fill}"
        );
    }

    // A venue declaring none: the same order is kept, by the pass and by `on_fill`.
    let caps = no_flag(amending());
    let mut reg = quoting_on(false, WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    open_book(&mut p, &quoted, &mut reg, &caps, &mut mint);
    let c = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    flatten(&mut reg);
    let plan = p.on_fill(&mut reg, &caps, ACCT, INST).unwrap();
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &caps, &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert!(refused(&plan).is_empty() && held(&plan).is_empty());
    assert_eq!(reg.get(c).unwrap().state(), OrdState::Open);
}

/// Decision 0170 item 3: a market's orders as they rest are judged under the reduce-only fact
/// it was armed under, not the one of names given since. Long 10, an ask of 4 classified
/// reducing without the venue's flag, placed while Quoting, then the owner's Flatten; then
/// names given again stating the other fact (the planner passed caps built from them). Armed
/// under names declaring the flag, the order is still one Exit's admission refuses as it rests,
/// so the first `on_fill`, or the first pass, cancels it; armed under names declaring none, its
/// classification still marks it, and both keep it.
#[test]
fn in_exit_a_held_order_is_judged_under_the_fact_its_market_was_armed_under() {
    let quoted = book().with(
        Side::Sell,
        0,
        DesiredQuote {
            reducing: true,
            ..quote(10_010, 4)
        },
    );
    let caps_of = |flag: bool| {
        if flag {
            amending()
        } else {
            no_flag(amending())
        }
    };
    for armed in [true, false] {
        for on_fill in [false, true] {
            let case = format!("armed under {armed}, on_fill {on_fill}");
            let mut reg = quoting_on(armed, WIDE, 10);
            let mut mint = mint();
            let mut p = planner();
            open_book(&mut p, &quoted, &mut reg, &caps_of(armed), &mut mint);
            let c = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
            flatten(&mut reg);
            let names = arm::names_again(&reg, !armed);
            let mut reg = reg.with_lease_keys(names);
            assert_eq!(
                reg.lease_keys().unwrap().venue_reduce_only(),
                !armed,
                "{case}"
            );
            let caps = caps_of(!armed);
            let plan = if on_fill {
                p.on_fill(&mut reg, &caps, ACCT, INST).unwrap()
            } else {
                plan_and_send(&mut p, &quoted, &mut reg, &caps, &mut mint, LATER)
            };
            if armed {
                assert_eq!(
                    shape(&plan),
                    vec![(Stage::Cancel, "cancel", Side::Sell, 0)],
                    "{case}"
                );
                assert_eq!(plan.commands[0].cid, c, "{case}");
            } else {
                assert!(plan.commands.is_empty(), "{case}: {:?}", shape(&plan));
                assert_eq!(reg.get(c).unwrap().state(), OrdState::Open, "{case}");
            }
            assert!(refused(&plan).is_empty(), "{case}: {:?}", refused(&plan));
        }
    }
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

/// Admits `f` as a fill matched after the seed's watermark and applies it.
fn apply_after_seed(reg: &mut Registry, l: &mut FillLedger, f: &FillEvent) -> FillRouted {
    let time = Some(FillTime {
        exch: ExchNs(1_500),
        kind: ExchTsKind::MatchingEngine,
        aligned: WallNs(1_500),
    });
    match l.admit(f, time, MonoNs(1_100)) {
        Admission::Apply(a) => reg.apply_fill(a).unwrap(),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

/// The venue's liquidation of `qty` lots of the long (decision 0120), named `fid`.
fn liquidation(fid: &str, qty: i64) -> FillEvent {
    venue_fill(
        VenueFillKind::Liquidation,
        fid,
        None,
        Side::Sell,
        qty,
        PxExact::new(100, 0),
        no_fee(),
    )
}

/// A fill that moves the position while no order of ours on its side held it (decision 0168's
/// Context).
#[derive(Copy, Clone, Debug)]
enum Unheld {
    /// A change the venue made itself to the position (decision 0120).
    Venue,
    /// An own fill under our namespace's client id of an order the registry does not hold.
    Untracked,
    /// A late fill of an order the registry already ended, beyond what its updates stated.
    LateOnEnded,
}

const UNHELD: [Unheld; 3] = [Unheld::Venue, Unheld::Untracked, Unheld::LateOnEnded];

/// [`quoting`] seeded by hand at `pos` on a declared owner-assisted testnet run (decision
/// 0067), the one registry a hand seed arms: every own fill after the seed moves the position,
/// an untracked one included, which a snapshot seed would place in its snapshot by absence
/// (decision 0055).
fn hand_seeded(resting: i64, pos: i64) -> Registry {
    let mut reg = arm::named(
        Registry::with_caps(market_caps(resting)).for_testnet_run(TestnetRun::owner_assisted()),
    );
    reg.seed_position(INST, SignedLots(pos)).unwrap();
    start(&mut reg, INST);
    reg
}

/// A registry long 10 on which `kind`'s fill moves the position: seeded by hand for an
/// untracked own fill, by its first resync otherwise.
fn registry_for(kind: Unheld) -> Registry {
    match kind {
        Unheld::Untracked => hand_seeded(WIDE, 10),
        Unheld::Venue | Unheld::LateOnEnded => quoting(WIDE, 10),
    }
}

/// Prepares `reg` for an unheld fill of `kind` and returns it, a sale of `qty`, with the client
/// id it is routed by: for a late fill, an ordinary ask of `qty` placed while Quoting,
/// acknowledged and then ended cancelled with nothing filled, so it no longer counts on its
/// side.
fn unheld_sell(reg: &mut Registry, kind: Unheld, qty: i64) -> (FillEvent, ClientOrderId) {
    match kind {
        Unheld::Venue => (liquidation("LIQUIDATION:1", qty), cid()),
        Unheld::Untracked => {
            let stray = cid();
            let f = fill(Some(stray), ident("f-stray"), Side::Sell, qty, false);
            (f, stray)
        }
        Unheld::LateOnEnded => {
            let ended = cid();
            let order = NewOrder {
                side: Side::Sell,
                ..placement(ended, 10_030, qty)
            };
            place_issued(reg, order);
            ack(reg, ended, "v-ended");
            cancelled(reg, ended, Side::Sell, "v-ended", 5);
            let f = fill(Some(ended), ident("f-late"), Side::Sell, qty, false);
            (f, ended)
        }
    }
}

/// Whether `kind`'s fill was routed as such a fill is.
fn routed_as(kind: Unheld, routed: &FillRouted, c: ClientOrderId) -> bool {
    match kind {
        Unheld::Venue => {
            *routed
                == FillRouted::Venue {
                    kind: VenueFillKind::Liquidation,
                    in_snapshot: false,
                }
        }
        Unheld::Untracked => *routed == FillRouted::OursUntracked(c),
        Unheld::LateOnEnded => matches!(routed, FillRouted::Ours(o, _) if *o == c),
    }
}

/// Decision 0168 items 2 and 3 (FBC-mfcm): long 10 in Exit, marked asks of 5 and 5 resting,
/// within the position. A fill no order of the side held (the venue's, an own untracked one, or
/// a late one of an ended order) sells 2: the side's 10 is past the long 8. Run as the fill
/// lands, `on_fill` cancels both; with both cancels in flight it builds nothing, and once one
/// is refused it builds that one again. Left to the next pass, the pass cancels both. Either
/// way, once both have ended the level that fits is placed again within the position and the
/// other refused.
#[test]
fn in_exit_marked_orders_an_unheld_fill_leaves_past_the_position_are_cancelled_when_the_fill_lands_and_at_the_next_pass()
 {
    for kind in UNHELD {
        for on_fill in [true, false] {
            let mut reg = registry_for(kind);
            let (f, c) = unheld_sell(&mut reg, kind, 2);
            let mut l = ledger();
            let mut mint = mint();
            let mut p = planner();
            flatten(&mut reg);
            let exit = book().with(Side::Sell, 0, reducing(quote(10_010, 5))).with(
                Side::Sell,
                1,
                reducing(quote(10_020, 5)),
            );
            open_book(&mut p, &exit, &mut reg, &amending(), &mut mint);
            let a0 = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
            let a1 = p.order_at(ACCT, INST, Side::Sell, 1).unwrap();
            let routed = apply_after_seed(&mut reg, &mut l, &f);
            assert!(routed_as(kind, &routed, c), "{kind:?}: {routed:?}");
            assert_eq!(reg.position(INST), Some(SignedLots(8)), "{kind:?}");
            let both = vec![
                (Stage::Cancel, "cancel", Side::Sell, 0),
                (Stage::Cancel, "cancel", Side::Sell, 1),
            ];
            if on_fill {
                let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
                assert_eq!(shape(&plan), both, "{kind:?}");
                let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
                assert_eq!(cids, vec![a0, a1], "{kind:?}");
                for (n, cmd) in plan.commands.iter().enumerate() {
                    assert_eq!(cmd.removal, None);
                    assert!(
                        reg.cancel_sent(cmd.cid, RpcId(50 + n as u64), LATER)
                            .unwrap()
                    );
                }
                // Both cancelling, nothing is built again.
                let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
                assert!(plan.commands.is_empty(), "{kind:?}: {:?}", shape(&plan));
                assert!(plan.awaiting_ack.is_empty());
                // A cancel the venue answered without ending the order is built again.
                refuse_cancel(&mut reg, a0, RpcId(50), &cancel_rejected());
                let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
                assert_eq!(
                    shape(&plan),
                    vec![(Stage::Cancel, "cancel", Side::Sell, 0)],
                    "{kind:?}"
                );
                assert_eq!(plan.commands[0].cid, a0);
                assert!(reg.cancel_sent(a0, RpcId(60), LATER).unwrap());
                let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER);
                assert!(plan.commands.is_empty(), "{kind:?}: {:?}", shape(&plan));
                assert!(
                    refused(&plan).is_empty() && held(&plan).is_empty(),
                    "{kind:?}"
                );
            } else {
                let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER);
                assert_eq!(shape(&plan), both, "{kind:?}");
                let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
                assert_eq!(cids, vec![a0, a1], "{kind:?}");
            }
            cancelled(&mut reg, a0, Side::Sell, &venue_id(Side::Sell, 0), 20);
            cancelled(&mut reg, a1, Side::Sell, &venue_id(Side::Sell, 1), 21);
            let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER);
            assert_eq!(
                shape(&plan),
                vec![(Stage::Reducing, "place", Side::Sell, 0)],
                "{kind:?}"
            );
            assert_eq!(
                refused(&plan),
                vec![(
                    Side::Sell,
                    1,
                    PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                        ExitRefusal::CrossesZero {
                            inst: INST,
                            side: Side::Sell,
                            total: Some(lots(10)),
                            position: lots(8),
                        }
                    )))
                )],
                "{kind:?}"
            );
        }
    }
}

/// Decision 0168 item 2, the same judgement in `on_fill`: long 10 in Exit, marked asks of 4 and
/// 4 resting. An own untracked fill selling 10 flattens the position, and a liquidation selling
/// 12 flips it short 2, the asks then adding to it: either way `on_fill` cancels both.
#[test]
fn on_fill_in_exit_cancels_every_order_once_a_fill_flattens_the_position_and_the_old_reducing_side_once_one_flips_it()
 {
    let exit = book().with(Side::Sell, 0, reducing(quote(10_010, 4))).with(
        Side::Sell,
        1,
        reducing(quote(10_020, 4)),
    );
    for (mut reg, kind, qty, after) in [
        (hand_seeded(WIDE, 10), Unheld::Untracked, 10, 0),
        (quoting(WIDE, 10), Unheld::Venue, 12, -2),
    ] {
        let (f, c) = unheld_sell(&mut reg, kind, qty);
        let mut l = ledger();
        let mut mint = mint();
        let mut p = planner();
        flatten(&mut reg);
        open_book(&mut p, &exit, &mut reg, &amending(), &mut mint);
        let routed = apply_after_seed(&mut reg, &mut l, &f);
        assert!(routed_as(kind, &routed, c), "{kind:?}: {routed:?}");
        assert_eq!(reg.position(INST), Some(SignedLots(after)));
        let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Cancel, "cancel", Side::Sell, 0),
                (Stage::Cancel, "cancel", Side::Sell, 1),
            ],
            "{kind:?}"
        );
    }
}

/// Decision 0168 item 3: long 10 in Exit, marked asks of 6 and 4 built and not yet
/// acknowledged, on a venue that cancels by venue id only. A liquidation of 2 leaves them past
/// the long 8: `on_fill` builds no cancel yet and lists both as waiting for the
/// acknowledgement, and lists them again while it has not landed. Once both are acknowledged,
/// the next pass builds both cancels; and so does `on_fill`, run on a later fill (a
/// liquidation of 1, long 7) before any pass, though the orders' mark that their cancel waited
/// for the acknowledgement is still set: no order Exit refuses is left with no cancel built.
#[test]
fn on_fill_in_exit_lists_a_cancel_that_waits_for_the_acknowledgement() {
    for later_on_fill in [false, true] {
        let mut reg = quoting(WIDE, 10);
        let mut l = ledger();
        let mut mint = mint();
        let mut p = planner();
        flatten(&mut reg);
        let exit = book().with(Side::Sell, 0, reducing(quote(10_010, 6))).with(
            Side::Sell,
            1,
            reducing(quote(10_020, 4)),
        );
        let plan = plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, MonoNs(0));
        let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
        assert_eq!(cids.len(), 2);
        // A gateway takes both over, so they stay counted until their outcomes (decision 0152).
        for c in plan.commands {
            drop(c.auth.hand_over());
        }
        apply_after_seed(&mut reg, &mut l, &liquidation("LIQ:7", 2));
        assert_eq!(reg.position(INST), Some(SignedLots(8)));
        for _ in 0..2 {
            let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
            assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
            assert_eq!(plan.awaiting_ack, cids);
        }
        ack(&mut reg, cids[0], "v-0");
        ack(&mut reg, cids[1], "v-1");
        let plan = if later_on_fill {
            assert!(
                cids.iter()
                    .all(|&c| reg.get(c).unwrap().cancel_awaits_ack())
            );
            apply_after_seed(&mut reg, &mut l, &liquidation("LIQ:8", 1));
            assert_eq!(reg.position(INST), Some(SignedLots(7)));
            p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap()
        } else {
            plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER)
        };
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Cancel, "cancel", Side::Sell, 0),
                (Stage::Cancel, "cancel", Side::Sell, 1),
            ],
            "later on_fill {later_on_fill}"
        );
        let cancels: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
        assert_eq!(cancels, cids);
        assert!(plan.awaiting_ack.is_empty());
        assert!(plan.commands.iter().all(|c| c.removal.is_none()));
    }
}

/// Decision 0168 item 6: long 10, a reduce-only ask of 6 the planner does not hold (placed
/// directly) and the planner's marked ask of 6, both placed while Quoting. In Exit the side's 12
/// is past the position: the planner cancels its own ask and leaves the other, then refuses
/// its level past the position until the other has ended, and places it again after.
#[test]
fn in_exit_an_order_the_planner_does_not_hold_is_left_and_the_planners_order_beside_it_is_cancelled()
 {
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let direct = cid();
    let order = NewOrder {
        side: Side::Sell,
        reduce_only: true,
        reducing: true,
        ..placement(direct, 10_030, 6)
    };
    place_issued(&mut reg, order);
    ack(&mut reg, direct, "v-direct");
    let quoted = book().with(Side::Sell, 0, reducing(quote(10_010, 6)));
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    let ours = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    flatten(&mut reg);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Sell, 0)]);
    assert_eq!(plan.commands[0].cid, ours);
    assert_eq!(reg.get(direct).unwrap().state(), OrdState::Open);
    cancelled(&mut reg, ours, Side::Sell, &venue_id(Side::Sell, 0), 10);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(
        refused(&plan),
        vec![(
            Side::Sell,
            0,
            PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                ExitRefusal::CrossesZero {
                    inst: INST,
                    side: Side::Sell,
                    total: Some(lots(12)),
                    position: lots(10),
                }
            )))
        )]
    );
    cancelled(&mut reg, direct, Side::Sell, "v-direct", 11);
    let plan = plan_and_send(&mut p, &quoted, &mut reg, &amending(), &mut mint, LATER);
    assert_eq!(
        shape(&plan),
        vec![(Stage::Reducing, "place", Side::Sell, 0)]
    );
    assert!(refused(&plan).is_empty(), "{:?}", refused(&plan));
}

/// Decision 0168 item 2 and its Consequences' third cost: long 10, an ordinary ask of 4 placed
/// while Quoting, then the owner's Flatten. `on_fill`, run before any pass, reads no desired
/// book, so judges the order's mark as it stands: unmarked, it is cancelled, with no removal
/// reason, though a pass whose Exit book classified its level would have marked and kept it.
#[test]
fn on_fill_in_exit_before_any_pass_cancels_an_unmarked_order_from_before_exit() {
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book().with(Side::Sell, 0, quote(10_010, 4));
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    let ordinary = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    assert!(!reg.get(ordinary).unwrap().reduces());
    flatten(&mut reg);
    let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Sell, 0)]);
    assert_eq!(plan.commands[0].cid, ordinary);
    assert_eq!(plan.commands[0].removal, None);
}

/// Decision 0168 item 1, what an order brings: its own `OrderRecord::exposure`, the fills its
/// updates reported that the inventory does not hold yet included. Long 10 in Exit, marked asks
/// of 5 and 5 resting. An update of the first reports 2 filled before its fill event, so it
/// rests 3 but may still move the position by 5; a liquidation of 2 then leaves the long 8.
/// Judged at what it rests, the first would fit beside the second (3 + 5); at its exposure the
/// side's 10 is past the position, so `on_fill`, or else the next pass, cancels both.
#[test]
fn in_exit_an_order_is_judged_at_its_exposure_with_the_fills_its_updates_reported_not_at_what_it_rests()
 {
    for on_fill in [false, true] {
        let mut reg = quoting(WIDE, 10);
        let mut l = ledger();
        let mut mint = mint();
        let mut p = planner();
        flatten(&mut reg);
        let exit = book().with(Side::Sell, 0, reducing(quote(10_010, 5))).with(
            Side::Sell,
            1,
            reducing(quote(10_020, 5)),
        );
        open_book(&mut p, &exit, &mut reg, &amending(), &mut mint);
        let a0 = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
        let a1 = p.order_at(ACCT, INST, Side::Sell, 1).unwrap();
        let part = update(
            a0,
            Side::Sell,
            &venue_id(Side::Sell, 0),
            VenueOrderState::Open,
            2,
        );
        reg.apply_update(&part, key(5));
        let rec = reg.get(a0).unwrap();
        assert_eq!((rec.resting(), rec.exposure()), (lots(3), lots(5)));
        assert_eq!(reg.position(INST), Some(SignedLots(10)));
        apply_after_seed(&mut reg, &mut l, &liquidation("LIQ:9", 2));
        assert_eq!(reg.position(INST), Some(SignedLots(8)));
        let plan = if on_fill {
            p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap()
        } else {
            plan_and_send(&mut p, &exit, &mut reg, &amending(), &mut mint, LATER)
        };
        assert_eq!(
            shape(&plan),
            vec![
                (Stage::Cancel, "cancel", Side::Sell, 0),
                (Stage::Cancel, "cancel", Side::Sell, 1),
            ],
            "on_fill {on_fill}"
        );
        let cids: Vec<ClientOrderId> = plan.commands.iter().map(|c| c.cid).collect();
        assert_eq!(cids, vec![a0, a1]);
    }
}

/// Decision 0168 item 7: outside Exit, `on_fill` builds no cancel for Exit's rule, even for
/// marked orders whose side's 12 is past the long 10.
#[test]
fn on_fill_outside_exit_cancels_nothing_for_exit_s_rule() {
    let mut reg = quoting(WIDE, 10);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book().with(Side::Sell, 0, reducing(quote(10_010, 6))).with(
        Side::Sell,
        1,
        reducing(quote(10_020, 6)),
    );
    open_book(&mut p, &quoted, &mut reg, &amending(), &mut mint);
    let plan = p.on_fill(&mut reg, &amending(), ACCT, INST).unwrap();
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert!(plan.awaiting_ack.is_empty());
}

#[test]
fn an_item_over_a_cap_is_never_built() {
    let mut reg = quoting(RESTING, 0);
    let mut mint = mint();
    let mut p = planner();
    // A bid over the resting cap and an ask over the inventory cap: neither is built.
    let over = book().with(Side::Buy, 0, quote(10_000, RESTING + 1)).with(
        Side::Sell,
        0,
        quote(10_010, CAP + 1),
    );
    let plan = p
        .plan(
            &over,
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            MonoNs(0),
        )
        .unwrap();
    assert!(plan.commands.is_empty());
    let why: Vec<_> = refused(&plan)
        .into_iter()
        .map(|(s, l, w)| (s, l, matches!(w, PlanRefusal::Place(OmsError::Capped(_)))))
        .collect();
    assert_eq!(why, vec![(Side::Buy, 0, true), (Side::Sell, 0, true)]);
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(Lots::ZERO));
    // An amend over the resting cap is refused, never built; the order is left as it was.
    let opened = open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let c = opened.commands[0].cid;
    let plan = p
        .plan(
            &book().with(Side::Buy, 0, quote(10_000, RESTING + 1)),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty());
    assert_eq!(
        refused(&plan),
        vec![(
            Side::Buy,
            0,
            PlanRefusal::Amend(AmendRefusal::Capped(CapRefusal::RestingCap {
                inst: INST,
                side: Side::Buy,
                resting: Some(lots(RESTING + 1)),
                cap: lots(RESTING),
            }))
        )]
    );
    assert_eq!(reg.get(c).unwrap().amend_built(), None);
    assert_eq!(reg.resting_on(INST, Side::Buy), Some(lots(5)));
}

#[test]
fn a_planner_config_takes_a_finite_non_negative_price_threshold() {
    for bad in [f64::NAN, f64::INFINITY, -0.5] {
        assert_eq!(
            PlannerConfig::new(Bps(bad), lots(1), MIN_AGE),
            Err(PlannerConfigError::PriceThreshold)
        );
    }
    assert!(
        PlannerConfigError::PriceThreshold
            .to_string()
            .contains("basis points")
    );
    let cfg = PlannerConfig::new(Bps(0.0), Lots::ZERO, Duration::ZERO).unwrap();
    assert_eq!(
        (cfg.px_bps(), cfg.qty(), cfg.min_age()),
        (Bps(0.0), Lots::ZERO, Duration::ZERO)
    );
    // Thresholds of zero change an order on any difference, at once.
    let mut reg = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = ExecutionPlanner::new(cfg);
    open_book(
        &mut p,
        &book().with(Side::Buy, 0, quote(10_000, 5)),
        &mut reg,
        &amending(),
        &mut mint,
    );
    let plan = p
        .plan(
            &book().with(Side::Buy, 0, quote(10_001, 5)),
            &mut reg,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            MonoNs(0),
        )
        .unwrap();
    assert_eq!(shape(&plan), vec![(Stage::Amend, "amend", Side::Buy, 0)]);
}

#[test]
fn a_desired_book_sets_and_removes_quotes_by_side_and_level() {
    let mut b = book().with(Side::Buy, 0, quote(10_000, 5));
    b.set(Side::Sell, 3, quote(10_010, 2));
    assert_eq!(b.market(), INST);
    assert_eq!(b.quote(Side::Buy, 0), Some(&quote(10_000, 5)));
    assert_eq!(b.quote(Side::Sell, 3), Some(&quote(10_010, 2)));
    b.remove(Side::Buy, 0);
    assert_eq!(b.quote(Side::Buy, 0), None);
}

/// Places `desired` for the account `acct` at `MonoNs(0)` and acknowledges each order placed,
/// as [`open_book`] does for `ACCT`.
fn open_book_for(
    planner: &mut ExecutionPlanner,
    desired: &DesiredBook,
    reg: &mut Registry,
    acct: AccountKey,
    mint: &mut CidMint,
) -> Vec<ClientOrderId> {
    let plan = planner
        .plan(desired, reg, &venue::of(&amending()), acct, mint, MonoNs(0))
        .unwrap();
    assert!(refused(&plan).is_empty());
    plan.commands
        .iter()
        .map(|p| {
            assert!(matches!(p.auth.command(), VenueCommand::Place(_)));
            assert_eq!(p.auth.account(), acct);
            ack(reg, p.cid, &venue_id(p.side, p.level));
            p.cid
        })
        .collect()
}

#[test]
fn one_planner_keeps_each_accounts_orders_on_the_same_market() {
    // Codex's P1 on PR #103 (FBC-0qgb): one planner plans account A, then account B, each
    // through its own registry, on the same market, then A again. B's pass never drops A's
    // orders: A's are still diffed (nothing placed again at their levels), a pulled level
    // cancels A's order there, and Exit cancels A's adding orders; B's are untouched.
    const OTHER: AccountKey = AccountKey::new(7);
    let mut a = quoting(WIDE, 0);
    let mut b = quoting(WIDE, 0);
    let (mut mint_a, mut mint_b) = (mint(), mint());
    let mut p = planner();
    let quoted = book()
        .with(Side::Buy, 0, quote(10_000, 5))
        .with(Side::Sell, 0, quote(10_010, 5));
    let ours = open_book_for(&mut p, &quoted, &mut a, ACCT, &mut mint_a);
    let theirs = open_book_for(&mut p, &quoted, &mut b, OTHER, &mut mint_b);
    assert_eq!((ours.len(), theirs.len()), (2, 2));
    let (bid, ask) = (ours[0], ours[1]);

    // A again, the same book: its orders are still the planner's, so nothing is built.
    let plan = plan_and_send(&mut p, &quoted, &mut a, &amending(), &mut mint_a, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert!(held(&plan).is_empty() && refused(&plan).is_empty());
    assert_eq!(a.resting_on(INST, Side::Buy), Some(lots(5)));

    // B again: its orders too.
    let plan = p
        .plan(
            &quoted,
            &mut b,
            &venue::of(&amending()),
            OTHER,
            &mut mint_b,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty());

    // A's bid level pulled: A's bid is cancelled.
    let pulled = book().with(Side::Sell, 0, quote(10_010, 5));
    let plan = plan_and_send(&mut p, &pulled, &mut a, &amending(), &mut mint_a, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Buy, 0)]);
    assert_eq!(plan.commands[0].cid, bid);
    cancelled(&mut a, bid, Side::Buy, &venue_id(Side::Buy, 0), 10);

    // B in between, then Exit on A (flat, so its ask adds): A's ask is cancelled.
    let plan = p
        .plan(
            &quoted,
            &mut b,
            &venue::of(&amending()),
            OTHER,
            &mut mint_b,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty());
    flatten(&mut a);
    let plan = plan_and_send(&mut p, &pulled, &mut a, &amending(), &mut mint_a, LATER);
    assert_eq!(shape(&plan), vec![(Stage::Cancel, "cancel", Side::Sell, 0)]);
    assert_eq!(plan.commands[0].cid, ask);

    // B's orders were never touched.
    for c in theirs {
        assert_eq!(b.get(c).unwrap().state(), OrdState::Open);
    }
}

#[test]
fn a_planner_refuses_an_account_through_a_second_registry() {
    // The same account's book planned through a second registry (rebuilt, say), which does not
    // hold the orders the planner placed through the first: the pass is refused with nothing
    // built or freed, rather than taking the levels for free and placing over orders that
    // still rest. The first registry is planned as before.
    let mut first = quoting(WIDE, 0);
    let mut second = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let quoted = book()
        .with(Side::Buy, 0, quote(10_000, 5))
        .with(Side::Sell, 0, quote(10_010, 5));
    let ours = open_book_for(&mut p, &quoted, &mut first, ACCT, &mut mint);
    let refused = p
        .plan(
            &quoted,
            &mut second,
            &venue::of(&amending()),
            ACCT,
            &mut mint,
            LATER,
        )
        .unwrap_err();
    assert_eq!(refused, PlanError::OtherRegistry { acct: ACCT });
    assert!(refused.to_string().contains("another registry"));
    assert_eq!(second.resting_on(INST, Side::Buy), Some(Lots::ZERO));
    // The first registry: its orders are still the planner's.
    let plan = plan_and_send(&mut p, &quoted, &mut first, &amending(), &mut mint, LATER);
    assert!(plan.commands.is_empty());
    assert_eq!(p.order_at(ACCT, INST, Side::Buy, 0), Some(ours[0]));
    assert_eq!(p.order_at(ACCT, INST, Side::Sell, 0), Some(ours[1]));
}

/// A client-id mint under namespace `ns` leased for the account `acct`: two accounts may lease
/// the same namespace, and their mints then issue the same client ids.
fn mint_for(acct: AccountKey, ns: u16) -> CidMint {
    let lease = NamespaceLease::acquire(&lease_dir(), acct, Namespace::new(ns)).unwrap();
    CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(0))
}

#[test]
fn a_planner_refuses_an_account_planned_through_another_accounts_registry() {
    // Codex's P1 on PR #107: accounts A and B lease the same namespace, so their first orders
    // share a client id. B's book planned by mistake through A's registry, where that client
    // id names A's order, already terminal, must never free B's level: B's next pass through
    // its own registry would place over B's order still resting.
    const OTHER: AccountKey = AccountKey::new(7);
    let mut a = quoting(WIDE, 0);
    let mut b = quoting(WIDE, 0);
    let mut mint_a = mint_for(AccountKey::new(11), 900);
    let mut mint_b = mint_for(AccountKey::new(12), 900);
    let bid = book().with(Side::Buy, 0, quote(10_000, 5));
    let mut p = planner();
    let theirs = open_book_for(&mut p, &bid, &mut b, OTHER, &mut mint_b);
    let ours = open_book_for(&mut p, &bid, &mut a, ACCT, &mut mint_a);
    assert_eq!(ours, theirs, "the two accounts' first client ids collide");
    cancelled(&mut a, ours[0], Side::Buy, &venue_id(Side::Buy, 0), 10);
    // B through A's registry: refused, nothing built or freed.
    let refused = p
        .plan(
            &bid,
            &mut a,
            &venue::of(&amending()),
            OTHER,
            &mut mint_b,
            LATER,
        )
        .unwrap_err();
    assert_eq!(
        refused,
        PlanError::OtherRegistry { acct: OTHER },
        "{refused}"
    );
    assert_eq!(p.order_at(OTHER, INST, Side::Buy, 0), Some(theirs[0]));
    // B through its own registry: its order is still diffed, nothing placed over it.
    let plan = p
        .plan(
            &bid,
            &mut b,
            &venue::of(&amending()),
            OTHER,
            &mut mint_b,
            LATER,
        )
        .unwrap();
    assert!(plan.commands.is_empty(), "{:?}", plan.commands);
    assert_eq!(b.resting_on(INST, Side::Buy), Some(lots(5)));
}

#[test]
fn a_planner_refuses_a_registry_bound_to_another_account() {
    // A registry planned for A, then a pass for an account never planned through it: refused
    // with nothing built, so the account is not bound to A's registry.
    const OTHER: AccountKey = AccountKey::new(7);
    let mut a = quoting(WIDE, 0);
    let mut mint = mint();
    let mut p = planner();
    let bid = book().with(Side::Buy, 0, quote(10_000, 5));
    open_book_for(&mut p, &bid, &mut a, ACCT, &mut mint);
    let refused = p
        .plan(
            &bid,
            &mut a,
            &venue::of(&amending()),
            OTHER,
            &mut mint,
            LATER,
        )
        .unwrap_err();
    assert_eq!(
        refused,
        PlanError::OtherAccount {
            acct: OTHER,
            bound: ACCT
        }
    );
    assert!(refused.to_string().contains("planned for account"));
    assert_eq!(a.resting_on(INST, Side::Buy), Some(lots(5)));
    // OTHER is still unbound: its own registry is accepted.
    let mut b = quoting(WIDE, 0);
    let plan = p
        .plan(
            &bid,
            &mut b,
            &venue::of(&amending()),
            OTHER,
            &mut mint,
            LATER,
        )
        .unwrap();
    assert_eq!(plan.commands.len(), 1);
}

/// Decision 0172 item 2: the planner holds a level's order and a crossing intent's, for the
/// account and on the market it planned them, and no other; it holds each until a pass or
/// `on_fill` frees its slot, its end notwithstanding.
#[test]
fn holds_is_true_of_the_planners_own_orders_until_their_slot_is_freed() {
    for freed_by_on_fill in [false, true] {
        let mut reg = quoting(WIDE, 20);
        let mut mint = mint();
        let (mut p, mut other) = (planner(), planner());
        let caps = OrderCaps {
            tifs: TagSet::of(&[Tif::Gtc, Tif::Ioc]),
            ..amending()
        };
        let wanted = book()
            .with(Side::Sell, 0, reducing(quote(10_010, 5)))
            .with_crossing(
                Side::Sell,
                CrossingIntent {
                    cap: Ticks(10_000),
                    qty: lots(5),
                    tag: 7,
                    attempt: 1,
                },
            );
        let placed = plan_and_send(&mut p, &wanted, &mut reg, &caps, &mut mint, MonoNs(0));
        assert_eq!(placed.commands.len(), 2, "{:?}", shape(&placed));
        let level = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
        let crossing = p.crossing_order(ACCT, INST, Side::Sell).unwrap();
        // The consumer's own order, and one another planner placed through another registry.
        let direct = cid();
        place_issued(&mut reg, placement(direct, 9_000, 1));
        let mut theirs = quoting(WIDE, 20);
        let quoted = book().with(Side::Buy, 0, quote(9_990, 1));
        let placed = plan_and_send(&mut other, &quoted, &mut theirs, &caps, &mut mint, LATER);
        let elsewhere = placed.commands[0].cid;

        for c in [level, crossing] {
            assert!(p.holds(ACCT, INST, c));
            assert!(!p.holds(AccountKey::new(7), INST, c));
            assert!(!p.holds(ACCT, InstrumentId::new(2), c));
            assert!(!other.holds(ACCT, INST, c));
        }
        assert!(other.holds(ACCT, INST, elsewhere));
        for c in [direct, elsewhere] {
            assert!(!p.holds(ACCT, INST, c));
        }

        ack(&mut reg, level, "v-level");
        ack(&mut reg, crossing, "v-cross");
        cancelled(&mut reg, level, Side::Sell, "v-level", 10);
        cancelled(&mut reg, crossing, Side::Sell, "v-cross", 11);
        assert!(p.holds(ACCT, INST, level) && p.holds(ACCT, INST, crossing));
        if freed_by_on_fill {
            p.on_fill(&mut reg, &caps, ACCT, INST).unwrap();
        } else {
            plan_and_send(&mut p, &book(), &mut reg, &caps, &mut mint, LATER);
        }
        assert!(!p.holds(ACCT, INST, level) && !p.holds(ACCT, INST, crossing));
    }
}

/// Decision 0168 items 2 and 3 (FBC-aaeu, from PR #330's review): an Exit cancel counts the
/// cancels its order was sent, as a replace's does. A replace whose cancel the venue refused,
/// then, in Exit, `on_fill`'s cancel of the same order, not reported sent before the next pass:
/// the replace is not taken as over, so once a cancel is in flight the level is held as
/// replacing, not left unsaid.
#[test]
fn an_exit_cancel_after_a_refused_replace_keeps_the_level_held_replacing() {
    let mut reg = quoting(WIDE, 10);
    let mut l = ledger();
    let mut mint = mint();
    let mut p = planner();
    let caps = order_caps();
    let quoted = book().with(Side::Sell, 0, reducing(quote(10_010, 10)));
    open_book(&mut p, &quoted, &mut reg, &caps, &mut mint);
    let ours = p.order_at(ACCT, INST, Side::Sell, 0).unwrap();
    // The price moved, on a venue that amends nothing: the replace's cancel, which the venue
    // refuses.
    let moved = book().with(Side::Sell, 0, reducing(quote(10_050, 10)));
    let replace = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER);
    assert_eq!(
        shape(&replace),
        vec![(Stage::Cancel, "cancel", Side::Sell, 0)]
    );
    refuse_cancel(&mut reg, ours, RpcId(1_000), &cancel_rejected());
    assert_eq!(reg.get(ours).unwrap().cancels_sent(), 1);
    // In Exit, a liquidation leaves the order past the long 8: `on_fill` cancels it, and the
    // pass before that cancel is reported sent cancels it again.
    flatten(&mut reg);
    apply_after_seed(&mut reg, &mut l, &liquidation("LIQUIDATION:1", 2));
    let exit = vec![(Stage::Cancel, "cancel", Side::Sell, 0)];
    let plan = p.on_fill(&mut reg, &caps, ACCT, INST).unwrap();
    assert_eq!(shape(&plan), exit);
    let plan = p
        .plan(&moved, &mut reg, &venue::of(&caps), ACCT, &mut mint, LATER)
        .unwrap();
    assert_eq!(shape(&plan), exit);
    assert_eq!(held(&plan), vec![]);
    // One of them is reported sent: the level waits for the order's end.
    assert!(reg.cancel_sent(ours, RpcId(50), LATER).unwrap());
    let plan = plan_and_send(&mut p, &moved, &mut reg, &caps, &mut mint, LATER);
    assert!(plan.commands.is_empty(), "{:?}", shape(&plan));
    assert_eq!(held(&plan), vec![(Side::Sell, 0, HeldReason::Replacing)]);
}
