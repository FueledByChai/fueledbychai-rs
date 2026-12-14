//! Exit's admission (decision 0012; 0013 rule 1): in a market in Exit, only exit orders on the
//! side that reduces the position are built: a place, a batch item, an amend or a replace
//! carrying the venue's reduce-only flag or the OMS's reducing classification (on a venue
//! declaring the flag, the flag alone; decision 0170), sized so that
//! the position plus every order on that side that may still fill (PendingNew, Unknown, Open,
//! a partly filled order's remainder, and the fills the venue reported that the inventory does
//! not hold yet), the new one included, never crosses zero. Each is still refused when a
//! pre-trade cap refuses it; once the position is flat, or while it is unknown, nothing is
//! built; and no ordinary order (one on the side that adds to the position, or one not marked
//! as an exit) is built at all. It is an added restriction inside the one pre-trade path,
//! never a bypass.
//!
//! The values are the owner's first test values: a $50 inventory cap on a synthetic market
//! where one lot is worth $1, so 50 lots; the position each scenario exits is 20 lots, long
//! and short.

#[path = "common/arm.rs"]
mod arm;
mod common;

use std::time::Duration;

use arm::{TEST_ACCT, leases, named, named_without_flag, start};
use common::{cid, fill, fill_id, ident, lots, no_flag, order_caps, placement, update, vid};
use fbc_core::{
    AckLevel, AmendAck, AmendCaps, AmendQty, CancelBatch, ClientOrderId, FillIdent, InstrumentId,
    ItemRef, MonoNs, NewOrder, OrderCaps, OrderKind, RefKind, Reject, RejectKind, RpcId, Side,
    SignedLots, SnapshotSource, SubmitOutcome, Support, TagSet, Ticks, Tif, VenueCommand,
    VenueOrderState, WallNs,
};
use fbc_oms::{
    Admission, AmendRefusal, ArmRefusal, CancelAllRefusal, CancelChoice, CancelEverything,
    CapRefusal, EntryState, ExitKind, ExitRefusal, FillLedger, FillRouted, FillTime, LadderConfig,
    LeaseKeys, Leases, LedgerConfig, MarketCapsConfig, MarketEntry, OmsError, OrderKey, OrderOp,
    PreTradeCaps, Registry, ResyncSnapshot, StaleAuthorization, StateRefusal,
};

const INST: InstrumentId = InstrumentId::new(1);
const OTHER: InstrumentId = InstrumentId::new(2);
/// The owner's first inventory cap, in lots of $1.
const CAP: i64 = 50;
/// A resting cap past any order of the tests that judge the other refusals.
const WIDE: i64 = 1_000_000;
/// The size of the position each scenario exits.
const POS: i64 = 20;

/// A registry named for its leases, under the inventory cap `inventory` and the resting cap
/// `resting` on `INST` (and no caps on `OTHER`), its position not seeded.
fn registry(inventory: i64, resting: i64) -> Registry {
    registry_on(true, inventory, resting)
}

/// [`registry`] on the synthetic venue, which declares the reduce-only flag, when `flagged`,
/// and otherwise on a venue that declares none (decision 0170 item 1).
fn registry_on(flagged: bool, inventory: i64, resting: i64) -> Registry {
    let reg = Registry::with_caps(
        PreTradeCaps::new()
            .with_market(
                INST,
                MarketCapsConfig {
                    inventory: Some(lots(inventory)),
                    resting: Some(lots(resting)),
                },
            )
            .unwrap(),
    );
    if flagged {
        named(reg)
    } else {
        named_without_flag(reg)
    }
}

/// A registry under the owner's caps, `INST` seeded at `pos`.
fn seeded(pos: i64) -> Registry {
    seeded_under(CAP, WIDE, pos)
}

/// [`seeded`] on a venue declaring the reduce-only flag when `flagged`, none otherwise.
fn seeded_on(flagged: bool, pos: i64) -> Registry {
    seeded_on_under(flagged, CAP, WIDE, pos)
}

fn seeded_under(inventory: i64, resting: i64, pos: i64) -> Registry {
    seeded_on_under(true, inventory, resting, pos)
}

fn seeded_on_under(flagged: bool, inventory: i64, resting: i64, pos: i64) -> Registry {
    let mut reg = registry_on(flagged, inventory, resting);
    arm::seed(&mut reg, &[(INST, pos)]);
    reg
}

type Call = fn(&mut Registry, InstrumentId, Leases) -> Result<MarketEntry, ArmRefusal>;

/// The owner's two exits.
fn exits() -> [(&'static str, Call, ExitKind); 2] {
    [
        ("flatten", Registry::flatten, ExitKind::Flatten),
        ("wind-down", Registry::wind_down, ExitKind::WindDown),
    ]
}

/// Moves `market` into Exit by `call`, arming it with its leases when it is disarmed.
fn into_exit(reg: &mut Registry, market: InstrumentId, (_, call, kind): (&str, Call, ExitKind)) {
    let given = if reg.entry(market).armed() {
        Leases::none()
    } else {
        leases(reg, market)
    };
    let e = call(reg, market, given).unwrap();
    assert_eq!((e.armed(), e.state()), (true, EntryState::Exit(kind)));
}

/// An ordinary post-only limit order of `qty` on `side` at `px`: neither the venue's
/// reduce-only flag nor the OMS's reducing classification.
fn order(side: Side, qty: i64, px: i64) -> NewOrder {
    NewOrder {
        side,
        kind: OrderKind::Limit { px: Ticks(px) },
        ..placement(cid(), px, qty)
    }
}

/// The price an order on `side` rests at: a bid below an ask.
fn px(side: Side) -> i64 {
    match side {
        Side::Buy => 100,
        Side::Sell => 101,
    }
}

/// `order` as an exit sends it: reduce-only and classified reducing.
fn exit(order: NewOrder) -> NewOrder {
    NewOrder {
        reduce_only: true,
        reducing: true,
        ..order
    }
}

/// An exit order of `qty` on `side`.
fn exit_of(side: Side, qty: i64) -> NewOrder {
    exit(order(side, qty, px(side)))
}

/// `order` classified reducing without the venue's reduce-only flag.
fn classified(order: NewOrder) -> NewOrder {
    NewOrder {
        reducing: true,
        ..order
    }
}

/// `order` as an exit sends it on a venue declaring the reduce-only flag when `flagged`
/// ([`exit`]), and, on a venue declaring none, classified reducing alone, carrying no flag.
fn exit_on(flagged: bool, order: NewOrder) -> NewOrder {
    if flagged {
        exit(order)
    } else {
        classified(order)
    }
}

fn unflagged(side: Side) -> ExitRefusal {
    ExitRefusal::Unflagged { inst: INST, side }
}

fn refused(why: ExitRefusal) -> OmsError {
    OmsError::State(StateRefusal::Exit(why))
}

fn crosses(side: Side, total: i64, position: i64) -> ExitRefusal {
    ExitRefusal::CrossesZero {
        inst: INST,
        side,
        total: Some(lots(total)),
        position: lots(position),
    }
}

fn accepted() -> SubmitOutcome {
    SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    }
}

fn key(n: u64) -> OrderKey {
    OrderKey {
        venue: None,
        ingest: n,
    }
}

/// Places `order` (admitted) and acknowledges it under the venue id `v`: Open.
fn open(reg: &mut Registry, order: NewOrder, v: &str) -> ClientOrderId {
    let c = order.cid;
    arm::place_issued(reg, order);
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid(v)),
    };
    reg.on_outcome(c, OrderOp::Place, &item, &accepted(), MonoNs(1))
        .unwrap();
    c
}

/// Amends on a venue whose amend keeps the venue id, or, for a replace, gives a new one.
fn venue(replace: bool) -> OrderCaps {
    OrderCaps {
        amend: Some(AmendCaps {
            refs: TagSet::of(&[RefKind::Venue]),
            price: true,
            qty: true,
            flags: false,
            when_partially_filled: true,
            reject_keeps_original: true,
            keeps_venue_id: !replace,
            ack: AmendAck::ReplacedEvent,
            qty_semantics: AmendQty::TotalIncludingFilled,
            keeps_priority: None,
        }),
        ..order_caps()
    }
}

/// [`venue`] on a venue declaring the reduce-only flag when `flagged`, none otherwise.
fn venue_on(flagged: bool, replace: bool) -> OrderCaps {
    if flagged {
        venue(replace)
    } else {
        no_flag(venue(replace))
    }
}

fn amend(
    reg: &mut Registry,
    c: ClientOrderId,
    replace: bool,
    qty: i64,
    reducing: bool,
) -> Result<VenueCommand, AmendRefusal> {
    amend_on(reg, true, c, replace, qty, reducing)
}

/// [`amend`] under the caps of a venue declaring the reduce-only flag when `flagged`.
fn amend_on(
    reg: &mut Registry,
    flagged: bool,
    c: ClientOrderId,
    replace: bool,
    qty: i64,
    reducing: bool,
) -> Result<VenueCommand, AmendRefusal> {
    let px = reg.get(c).unwrap().px().unwrap();
    reg.live(c)
        .unwrap()
        .amend(&venue_on(flagged, replace), px, lots(qty), reducing)
        .map(|cmd| cmd.command().clone())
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

/// Applies a live fill of `qty` of our order `c` on `side`, named `fid`.
fn fill_of(
    reg: &mut Registry,
    l: &mut FillLedger,
    c: ClientOrderId,
    side: Side,
    qty: i64,
    fid: &str,
) -> FillRouted {
    let f = fill(Some(c), ident(fid), side, qty, false);
    match l.admit(&f, None, MonoNs(0)) {
        Admission::Apply(a) => reg.apply_fill(a).unwrap(),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

/// Every kind of place an Exit may be asked to build on a position that `reduces` reduces, on
/// a venue declaring the reduce-only flag when `flagged` and none otherwise, with what Exit
/// does with it: `None` when it is built. On a venue declaring none an order carries no flag,
/// so its exits are classified reducing alone and the flag's own shape is left out; on one
/// declaring it, the classification alone is refused (decision 0170 item 2).
fn shapes(reduces: Side, flagged: bool) -> Vec<(&'static str, NewOrder, Option<ExitRefusal>)> {
    let adds = reduces.opposite();
    let cross = match reduces {
        Side::Buy => 110,
        Side::Sell => 90,
    };
    let mut shapes = vec![
        (
            "ordinary, adding",
            order(adds, 2, px(adds)),
            Some(ExitRefusal::Increasing {
                inst: INST,
                side: adds,
            }),
        ),
        (
            "ordinary, on the reducing side",
            order(reduces, 2, px(reduces)),
            Some(ExitRefusal::Ordinary {
                inst: INST,
                side: reduces,
            }),
        ),
        (
            "an exit, adding",
            exit_on(flagged, order(adds, 2, px(adds))),
            Some(ExitRefusal::Increasing {
                inst: INST,
                side: adds,
            }),
        ),
        (
            "the OMS's reducing classification alone",
            classified(order(reduces, 2, px(reduces))),
            flagged.then(|| unflagged(reduces)),
        ),
        (
            "flatten",
            exit_on(flagged, order(reduces, 4, px(reduces))),
            None,
        ),
        (
            "force-close",
            NewOrder {
                tif: Tif::Ioc,
                post_only: false,
                ..exit_on(flagged, order(reduces, 4, cross))
            },
            None,
        ),
        (
            "wind-down",
            exit_on(flagged, order(reduces, 4, px(reduces))),
            None,
        ),
    ];
    if flagged {
        shapes.push((
            "the venue's reduce-only flag alone",
            NewOrder {
                reduce_only: true,
                ..order(reduces, 2, px(reduces))
            },
            None,
        ));
    }
    shapes
}

#[test]
fn exit_builds_only_exit_orders_on_the_side_that_reduces_the_position() {
    for flagged in [true, false] {
        for (pos, reduces) in [(POS, Side::Sell), (-POS, Side::Buy)] {
            for call in exits() {
                exit_builds_on(flagged, pos, reduces, call);
            }
        }
    }
}

/// [`exit_builds_only_exit_orders_on_the_side_that_reduces_the_position`] on one venue, one
/// position and one exit.
fn exit_builds_on(flagged: bool, pos: i64, reduces: Side, call: (&'static str, Call, ExitKind)) {
    let case = format!("{} from {pos}, flagged {flagged}", call.0);
    // One at a time, each on a market of its own.
    for (name, o, why) in shapes(reduces, flagged) {
        let mut reg = seeded_on(flagged, pos);
        into_exit(&mut reg, INST, call);
        let built = reg.place(o.clone()).map(|cmd| cmd.command().clone());
        match why {
            None => {
                assert_eq!(built, Ok(VenueCommand::Place(o)), "{case}: {name}");
                assert_eq!(reg.len(), 1, "{case}: {name}");
            }
            Some(why) => {
                assert_eq!(built, Err(refused(why)), "{case}: {name}");
                assert!(reg.is_empty(), "{case}: {name}");
            }
        }
    }
    // All in one batch: the exits are built, in the order given, and nothing else.
    let mut reg = seeded_on(flagged, pos);
    into_exit(&mut reg, INST, call);
    let all = shapes(reduces, flagged);
    let plan = reg
        .place_batch(all.iter().map(|(_, o, _)| o.clone()).collect())
        .unwrap();
    let admitted: Vec<NewOrder> = all
        .iter()
        .filter(|(_, _, why)| why.is_none())
        .map(|(_, o, _)| o.clone())
        .collect();
    let refusals: Vec<(ClientOrderId, OmsError)> = all
        .iter()
        .filter_map(|(_, o, why)| why.map(|why| (o.cid, refused(why))))
        .collect();
    assert_eq!(
        plan.command.as_ref().map(|cmd| cmd.command().clone()),
        Some(VenueCommand::PlaceBatch(admitted.clone())),
        "{case}"
    );
    assert_eq!(plan.refused, refusals, "{case}");
    assert_eq!(reg.len(), admitted.len(), "{case}");
}

/// FBC-zsfz's done line (decision 0170 items 1 to 3): on a market in Exit whose venue declares
/// the reduce-only flag, a place, a batch item and an amend without the flag are refused and
/// the same with it built; on a venue declaring none, the reducing classification still
/// admits them, and an ordinary order is still refused.
#[test]
fn on_a_venue_with_the_flag_exit_builds_a_place_a_batch_item_and_an_amend_only_with_it_and_without_it_the_classification_admits_them()
 {
    let sent = |cmd: Result<fbc_oms::PermittedCommand, OmsError>| cmd.map(|c| c.command().clone());
    for (pos, reduces) in [(POS, Side::Sell), (-POS, Side::Buy)] {
        for call in exits() {
            let case = format!("{} from {pos}", call.0);
            let at = px(reduces);

            // A venue declaring the flag.
            let mut reg = seeded_on(true, pos);
            start(&mut reg, INST);
            let c = open(&mut reg, classified(order(reduces, 3, at)), "v-c");
            let f = open(&mut reg, exit_of(reduces, 3), "v-f");
            into_exit(&mut reg, INST, call);
            // A place.
            assert_eq!(
                sent(reg.place(classified(order(reduces, 2, at)))),
                Err(refused(unflagged(reduces))),
                "{case}"
            );
            // Judged after the side and before the size (decision 0170 item 2): one on the side
            // that adds is refused `Increasing`, and one past the position `Unflagged`, never
            // `CrossesZero`.
            let adds = reduces.opposite();
            assert_eq!(
                sent(reg.place(classified(order(adds, 2, px(adds))))),
                Err(refused(ExitRefusal::Increasing {
                    inst: INST,
                    side: adds,
                })),
                "{case}"
            );
            assert_eq!(
                sent(reg.place(classified(order(reduces, POS + 1, at)))),
                Err(refused(unflagged(reduces))),
                "{case}"
            );
            let flagged = exit_of(reduces, 2);
            let cmd = reg.place(flagged.clone()).unwrap();
            assert_eq!(cmd.command(), &VenueCommand::Place(flagged), "{case}");
            arm::issue(&mut reg, cmd);
            // A batch item.
            let (without, with) = (classified(order(reduces, 2, at)), exit_of(reduces, 2));
            let plan = reg
                .place_batch(vec![without.clone(), with.clone()])
                .unwrap();
            assert_eq!(
                plan.refused,
                vec![(without.cid, refused(unflagged(reduces)))],
                "{case}"
            );
            let cmd = plan.command.unwrap();
            assert_eq!(
                cmd.command(),
                &VenueCommand::PlaceBatch(vec![with]),
                "{case}"
            );
            arm::issue(&mut reg, cmd);
            // An amend: the placement's flag, which no amend changes, decides it.
            assert_eq!(
                amend_on(&mut reg, true, c, false, 4, true),
                Err(AmendRefusal::State(StateRefusal::Exit(unflagged(reduces)))),
                "{case}"
            );
            assert_eq!(
                amend_on(&mut reg, true, c, false, POS + 1, true),
                Err(AmendRefusal::State(StateRefusal::Exit(unflagged(reduces)))),
                "{case}: past the position, still refused for the flag first"
            );
            assert!(
                amend_on(&mut reg, true, f, false, 4, true).is_ok(),
                "{case}"
            );
            assert!(
                reg.resting_on(INST, reduces).unwrap() <= lots(POS),
                "{case}"
            );

            // A venue declaring none.
            let mut reg = seeded_on(false, pos);
            start(&mut reg, INST);
            let c = open(&mut reg, classified(order(reduces, 3, at)), "v-c");
            into_exit(&mut reg, INST, call);
            // A place.
            let place = classified(order(reduces, 2, at));
            let cmd = reg.place(place.clone()).unwrap();
            assert_eq!(cmd.command(), &VenueCommand::Place(place), "{case}");
            arm::issue(&mut reg, cmd);
            // Batch items.
            let items = vec![
                classified(order(reduces, 2, at)),
                classified(order(reduces, 2, at)),
            ];
            let plan = reg.place_batch(items.clone()).unwrap();
            assert_eq!(plan.refused, vec![], "{case}");
            let cmd = plan.command.unwrap();
            assert_eq!(cmd.command(), &VenueCommand::PlaceBatch(items), "{case}");
            arm::issue(&mut reg, cmd);
            // An amend.
            assert!(
                amend_on(&mut reg, false, c, false, 4, true).is_ok(),
                "{case}"
            );
            // An ordinary order on the reducing side is still refused.
            assert_eq!(
                sent(reg.place(order(reduces, 2, at))),
                Err(refused(ExitRefusal::Ordinary {
                    inst: INST,
                    side: reduces,
                })),
                "{case}"
            );
            assert!(
                reg.resting_on(INST, reduces).unwrap() <= lots(POS),
                "{case}"
            );
        }
    }
}

/// Decision 0170 item 3, augmenting 0060: the lease names carry the venue's reduce-only fact,
/// taken from its order caps; a market keeps the fact it was armed under, and names given
/// again with the other fact leave every armed market, whatever its state, building no place
/// or amend and refusing Start, Flatten and Wind-down until it is disarmed and armed again,
/// its cancels still built; names given again with the same fact move nothing; and names
/// stating a market's armed fact again cover it once more, as names given back do (0060).
#[test]
fn lease_names_carry_the_venues_reduce_only_fact_and_a_market_keeps_the_one_it_was_armed_under() {
    let caps_with = |flag: bool| OrderCaps {
        reduce_only: flag,
        ..order_caps()
    };
    let names = |flag: bool| LeaseKeys::new(arm::VENUE, "a", &caps_with(flag));
    assert!(names(true).venue_reduce_only());
    assert!(!names(false).venue_reduce_only());
    assert_ne!(names(true), names(false));
    assert_eq!(names(true), names(true));

    let wide = MarketCapsConfig {
        inventory: Some(lots(CAP)),
        resting: Some(lots(WIDE)),
    };
    for from in [true, false] {
        let to = !from;
        let case = format!("from {from} to {to}");
        let caps = [INST, OTHER]
            .into_iter()
            .try_fold(PreTradeCaps::new(), |caps, m| caps.with_market(m, wide))
            .unwrap();
        let reg = Registry::with_caps(caps);
        let mut reg = if from {
            named(reg)
        } else {
            named_without_flag(reg)
        };
        arm::seed(&mut reg, &[(INST, POS), (OTHER, POS)]);
        start(&mut reg, OTHER);
        into_exit(&mut reg, INST, exits()[0]);
        // An exit valid under the fact INST was armed under, resting, and another built and
        // handed over; a quoting place on OTHER handed over.
        let x = open(&mut reg, exit_on(from, order(Side::Sell, 3, 101)), "v-x");
        let exit_cmd = reg.place(exit_on(from, order(Side::Sell, 2, 101))).unwrap();
        let exit_handed = reg.authorize(TEST_ACCT, exit_cmd).unwrap().hand_over();
        let quote = reg
            .place(NewOrder {
                inst: OTHER,
                ..order(Side::Buy, 2, 100)
            })
            .unwrap();
        let quote_handed = reg.authorize(TEST_ACCT, quote).unwrap().hand_over();
        assert_eq!(exit_handed.check_at_submit(), Ok(()), "{case}");
        assert_eq!(quote_handed.check_at_submit(), Ok(()), "{case}");
        let cancel_all = OrderCaps {
            cancel_all_instrument: Support::Native,
            ..caps_with(from)
        };
        match reg.cancel_everything(INST, &cancel_all) {
            CancelEverything::Explicit { why, .. } => {
                assert_ne!(why, CancelAllRefusal::NoExclusiveLease, "{case}")
            }
            CancelEverything::CancelAll { .. } => {}
        }

        // Names given again from caps with the other fact: same venue, account and markets.
        let before = [INST, OTHER].map(|m| reg.entry(m).generation().get());
        let names = arm::names_again(&reg, to);
        assert_eq!(names.venue_reduce_only(), to, "{case}");
        let mut reg = reg.with_lease_keys(names);
        let after = [INST, OTHER].map(|m| reg.entry(m).generation().get());
        assert!(after[0] > before[0] && after[1] > before[1], "{case}");
        // A command built before is refused at submit.
        for handed in [&exit_handed, &quote_handed] {
            assert!(
                matches!(
                    handed.check_at_submit(),
                    Err(StaleAuthorization::StateChanged { .. })
                ),
                "{case}: {:?}",
                handed.check_at_submit()
            );
        }
        // No place on either market, whatever its state.
        for (m, o) in [
            (INST, exit_on(to, order(Side::Sell, 1, 101))),
            (INST, exit_on(from, order(Side::Sell, 1, 101))),
            (
                OTHER,
                NewOrder {
                    inst: OTHER,
                    ..order(Side::Buy, 1, 100)
                },
            ),
        ] {
            assert_eq!(
                reg.place(o).map(|cmd| cmd.command().clone()),
                Err(OmsError::State(StateRefusal::Unleased(m))),
                "{case}"
            );
        }
        // Start, Flatten and Wind-down refused, changing nothing.
        let held = [INST, OTHER].map(|m| reg.entry(m));
        assert_eq!(
            reg.flatten(INST, Leases::none()),
            Err(ArmRefusal::ReduceOnlyChanged(INST)),
            "{case}"
        );
        assert_eq!(
            reg.wind_down(INST, Leases::none()),
            Err(ArmRefusal::ReduceOnlyChanged(INST)),
            "{case}"
        );
        assert_eq!(
            reg.start(OTHER, Leases::none()),
            Err(ArmRefusal::ReduceOnlyChanged(OTHER)),
            "{case}"
        );
        assert_eq!([INST, OTHER].map(|m| reg.entry(m)), held, "{case}");
        // Its cancels are built and pass at submit, but no instrument cancel-all.
        match reg.cancellable(x).unwrap().cancel(&caps_with(to)) {
            CancelChoice::Send(cmd) => {
                let handed = reg.authorize(TEST_ACCT, cmd).unwrap().hand_over();
                assert_eq!(handed.check_at_submit(), Ok(()), "{case}");
            }
            other => panic!("{case}: expected a cancel, got {other:?}"),
        }
        let cancel_all = OrderCaps {
            cancel_all_instrument: Support::Native,
            ..caps_with(to)
        };
        assert!(
            matches!(
                reg.cancel_everything(INST, &cancel_all),
                CancelEverything::Explicit {
                    why: CancelAllRefusal::NoExclusiveLease,
                    ..
                }
            ),
            "{case}"
        );

        // Disarmed and armed again, INST takes the new fact.
        reg.disarm(INST);
        let given = leases(&reg, INST);
        reg.flatten(INST, given).unwrap();
        let classified_place = reg
            .place(classified(order(Side::Sell, 1, 101)))
            .map(|cmd| cmd.command().clone());
        if to {
            assert_eq!(
                classified_place,
                Err(refused(unflagged(Side::Sell))),
                "{case}"
            );
            let flagged = exit_of(Side::Sell, 1);
            assert_eq!(
                reg.place(flagged.clone()).map(|cmd| cmd.command().clone()),
                Ok(VenueCommand::Place(flagged)),
                "{case}"
            );
        } else {
            assert!(classified_place.is_ok(), "{case}: {classified_place:?}");
        }

        // Names given again with the same fact move nothing.
        let before = [INST, OTHER].map(|m| reg.entry(m).generation().get());
        let names = arm::names_again(&reg, to);
        let reg = reg.with_lease_keys(names);
        let after = [INST, OTHER].map(|m| reg.entry(m).generation().get());
        assert_eq!(after, before, "{case}");

        // Names stating `from` again cover OTHER, still armed under it, once more, and no
        // longer cover INST, armed again under `to`: each one's generation advances (decision
        // 0060). OTHER builds again and Start on it is admitted; INST builds nothing and
        // refuses Flatten until it is disarmed and armed again.
        let names = arm::names_again(&reg, from);
        let mut reg = reg.with_lease_keys(names);
        let again = [INST, OTHER].map(|m| reg.entry(m).generation().get());
        assert!(again[0] > after[0] && again[1] > after[1], "{case}");
        let quote = NewOrder {
            inst: OTHER,
            ..order(Side::Buy, 1, 100)
        };
        assert_eq!(
            reg.place(quote.clone()).map(|cmd| cmd.command().clone()),
            Ok(VenueCommand::Place(quote)),
            "{case}"
        );
        assert!(reg.start(OTHER, Leases::none()).is_ok(), "{case}");
        assert_eq!(
            reg.place(exit_on(to, order(Side::Sell, 1, 101)))
                .map(|cmd| cmd.command().clone()),
            Err(OmsError::State(StateRefusal::Unleased(INST))),
            "{case}"
        );
        assert_eq!(
            reg.flatten(INST, Leases::none()),
            Err(ArmRefusal::ReduceOnlyChanged(INST)),
            "{case}"
        );
    }
}

#[test]
fn exit_sizes_each_order_so_the_position_plus_every_order_on_its_side_never_crosses_zero() {
    for (pos, reduces) in [(POS, Side::Sell), (-POS, Side::Buy)] {
        let adds = reduces.opposite();
        for call in exits() {
            let case = format!("{} from {pos}", call.0);
            let mut reg = seeded(pos);
            start(&mut reg, INST);
            // On the reducing side, while Quoting: an Open order of 5, a PendingNew one of 3,
            // an Unknown one of 2, and an Open one of 6 the venue reported 2 of filled before
            // the fill event arrived (4 resting, 2 the inventory does not hold yet): 16 that
            // may still move the position. The other side's order counts for nothing here.
            open(&mut reg, order(reduces, 5, px(reduces)), "v-open");
            arm::place_issued(&mut reg, order(reduces, 3, px(reduces)));
            let unknown = order(reduces, 2, px(reduces));
            let u = unknown.cid;
            arm::place_issued(&mut reg, unknown);
            let item = ItemRef {
                idx: 0,
                cid: None,
                vid: None,
            };
            reg.on_outcome(u, OrderOp::Place, &item, &SubmitOutcome::Unknown, MonoNs(1))
                .unwrap();
            let part = open(&mut reg, order(reduces, 6, px(reduces)), "v-part");
            let mut reported = update(Some(part), VenueOrderState::Open, 2);
            reported.vid = Some(vid("v-part"));
            reported.side = reduces;
            reg.apply_update(&reported, key(1));
            assert_eq!(reg.resting_on(INST, reduces), Some(lots(14)), "{case}");
            open(&mut reg, order(adds, 7, px(adds)), "v-adds");
            into_exit(&mut reg, INST, call);

            assert_eq!(
                reg.place(exit_of(reduces, 5)),
                Err(refused(crosses(reduces, 21, POS))),
                "{case}"
            );
            arm::place_issued(&mut reg, exit_of(reduces, 4));
            assert_eq!(
                reg.place(exit_of(reduces, 1)),
                Err(refused(crosses(reduces, 21, POS))),
                "{case}"
            );
        }
    }
}

#[test]
fn a_batch_in_exit_judges_each_item_with_the_earlier_ones_admitted() {
    for (pos, reduces) in [(POS, Side::Sell), (-POS, Side::Buy)] {
        let mut reg = seeded(pos);
        into_exit(&mut reg, INST, exits()[0]);
        let items = [8, 8, 5, 4].map(|q| exit_of(reduces, q));
        let plan = reg.place_batch(items.to_vec()).unwrap();
        assert_eq!(
            plan.command.as_ref().map(|cmd| cmd.command().clone()),
            Some(VenueCommand::PlaceBatch(vec![
                items[0].clone(),
                items[1].clone(),
                items[3].clone(),
            ])),
            "{pos}"
        );
        assert_eq!(
            plan.refused,
            vec![(items[2].cid, refused(crosses(reduces, 21, POS)))],
            "{pos}"
        );
        // Nothing more on that side: the three admitted are the whole position.
        assert_eq!(
            reg.place(exit_of(reduces, 1)),
            Err(refused(crosses(reduces, 21, POS))),
            "{pos}"
        );
    }
}

#[test]
fn exit_builds_nothing_once_the_position_is_flat() {
    for call in exits() {
        // Fills bring the position to zero: the order that exits it shrinks with each fill
        // and nothing more is built once it is flat.
        let mut reg = seeded(POS);
        let mut l = ledger();
        into_exit(&mut reg, INST, call);
        let c = reg.place(exit_of(Side::Sell, POS)).unwrap();
        let c = match c.command() {
            VenueCommand::Place(o) => o.cid,
            other => panic!("expected a place, got {other:?}"),
        };
        assert_eq!(
            reg.place(exit_of(Side::Sell, 1)),
            Err(refused(crosses(Side::Sell, 21, POS)))
        );
        assert!(matches!(
            fill_of(&mut reg, &mut l, c, Side::Sell, 8, "f1"),
            FillRouted::Ours(..)
        ));
        assert_eq!(reg.position(INST), Some(SignedLots(12)));
        assert_eq!(
            reg.place(exit_of(Side::Sell, 1)),
            Err(refused(crosses(Side::Sell, 13, 12)))
        );
        fill_of(&mut reg, &mut l, c, Side::Sell, 12, "f2");
        assert_eq!(reg.position(INST), Some(SignedLots(0)));
        for (name, o, _) in shapes(Side::Sell, true)
            .into_iter()
            .chain(shapes(Side::Buy, true))
        {
            assert_eq!(
                reg.place(o),
                Err(refused(ExitRefusal::Flat(INST))),
                "{}: {name}",
                call.0
            );
        }
        let plan = reg
            .place_batch(vec![exit_of(Side::Sell, 1), exit_of(Side::Buy, 1)])
            .unwrap();
        assert_eq!(plan.command, None);
        assert_eq!(plan.refused.len(), 2);
        assert!(
            plan.refused
                .iter()
                .all(|(_, why)| *why == refused(ExitRefusal::Flat(INST)))
        );
    }
    // Flat when the owner pressed it, with an order resting from Quoting: nothing is placed
    // or amended.
    let mut reg = seeded(0);
    start(&mut reg, INST);
    let ask = open(&mut reg, exit_of(Side::Sell, 5), "v-ask");
    into_exit(&mut reg, INST, exits()[1]);
    assert_eq!(
        reg.place(exit_of(Side::Sell, 1)),
        Err(refused(ExitRefusal::Flat(INST)))
    );
    assert_eq!(
        amend(&mut reg, ask, false, 4, true),
        Err(AmendRefusal::State(StateRefusal::Exit(ExitRefusal::Flat(
            INST
        ))))
    );
}

#[test]
fn exit_amends_only_exit_orders_on_the_reducing_side_never_crossing_zero() {
    for (flagged, replace) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("flagged {flagged}, replace {replace}");
        let mut reg = seeded_on(flagged, POS);
        start(&mut reg, INST);
        let bid = open(&mut reg, order(Side::Buy, 5, 100), "v-bid");
        // The exit ask: carrying the flag where the venue declares it, classified alone where
        // it declares none, so amended as a reducer there.
        let ask = open(
            &mut reg,
            exit_on(flagged, order(Side::Sell, 5, 101)),
            "v-ask",
        );
        let ask_reducing = !flagged;
        let plain = open(&mut reg, order(Side::Sell, 3, 102), "v-plain");
        into_exit(&mut reg, INST, exits()[0]);
        let state = |why| Err(AmendRefusal::State(StateRefusal::Exit(why)));
        // The side that adds to the position: never, whatever the amend's classification.
        for reducing in [false, true] {
            assert_eq!(
                amend_on(&mut reg, flagged, bid, replace, 6, reducing),
                state(ExitRefusal::Increasing {
                    inst: INST,
                    side: Side::Buy,
                }),
                "{case}"
            );
        }
        // An ordinary order on the reducing side, amended as an ordinary one: never.
        assert_eq!(
            amend_on(&mut reg, flagged, plain, replace, 3, false),
            state(ExitRefusal::Ordinary {
                inst: INST,
                side: Side::Sell,
            }),
            "{case}"
        );
        // The exit ask may grow until the side holds the whole position, no further.
        assert_eq!(
            amend_on(&mut reg, flagged, ask, replace, 18, ask_reducing),
            state(crosses(Side::Sell, 21, POS)),
            "{case}"
        );
        assert!(
            amend_on(&mut reg, flagged, ask, replace, 17, ask_reducing).is_ok(),
            "{case}"
        );
        // The ordinary one, amended as an exit, fits beside it exactly, 17 + 3, where the
        // venue declares no flag; where it declares one, the amend keeps the placement's lack
        // of it and is refused (decision 0170 item 2).
        let as_exit = amend_on(&mut reg, flagged, plain, replace, 3, true);
        if flagged {
            assert_eq!(as_exit, state(unflagged(Side::Sell)), "{case}");
        } else {
            assert!(as_exit.is_ok(), "{case}: {as_exit:?}");
        }
        assert_eq!(reg.resting_on(INST, Side::Sell), Some(lots(20)), "{case}");
    }
}

#[test]
fn exit_still_refuses_every_order_a_cap_refuses() {
    // The inventory cap (0005's I6): a position already past it, 60 of 50, is exited by an
    // exit classified reducing only when it brings the worst case back within it, on a venue
    // declaring no reduce-only flag (on one declaring it, Exit refuses it before the caps,
    // decision 0170 item 2); one carrying the venue's reduce-only flag passes while it shrinks
    // the worst case (decision 0112).
    let mut reg = seeded_on_under(false, CAP, WIDE, 60);
    into_exit(&mut reg, INST, exits()[0]);
    assert_eq!(
        reg.place(classified(order(Side::Sell, 5, 101))),
        Err(OmsError::Capped(CapRefusal::InventoryCap {
            inst: INST,
            side: Side::Sell,
            worst: Some(lots(55)),
            cap: lots(CAP),
        }))
    );
    arm::place_issued(&mut reg, classified(order(Side::Sell, 10, 101)));
    let mut reg = seeded_under(CAP, WIDE, 60);
    into_exit(&mut reg, INST, exits()[0]);
    assert_eq!(
        reg.place(classified(order(Side::Sell, 5, 101))),
        Err(refused(unflagged(Side::Sell)))
    );
    arm::place_issued(&mut reg, exit_of(Side::Sell, 5));
    arm::place_issued(&mut reg, exit_of(Side::Sell, 10));

    // The resting cap, on places, batch items and amends.
    let resting = |total| CapRefusal::RestingCap {
        inst: INST,
        side: Side::Sell,
        resting: Some(lots(total)),
        cap: lots(8),
    };
    let mut reg = seeded_under(CAP, 8, POS);
    into_exit(&mut reg, INST, exits()[1]);
    assert_eq!(
        reg.place(exit_of(Side::Sell, 9)),
        Err(OmsError::Capped(resting(9)))
    );
    let items = [5, 4, 3].map(|q| exit_of(Side::Sell, q));
    let plan = reg.place_batch(items.to_vec()).unwrap();
    assert_eq!(
        plan.command.as_ref().map(|cmd| cmd.command().clone()),
        Some(VenueCommand::PlaceBatch(vec![
            items[0].clone(),
            items[2].clone()
        ]))
    );
    assert_eq!(
        plan.refused,
        vec![(items[1].cid, OmsError::Capped(resting(9)))]
    );
    assert_eq!(
        reg.place(exit_of(Side::Sell, 1)),
        Err(OmsError::Capped(resting(9)))
    );
    let mut reg = seeded_under(CAP, 8, POS);
    start(&mut reg, INST);
    let ask = open(&mut reg, exit_of(Side::Sell, 5), "v-ask");
    into_exit(&mut reg, INST, exits()[0]);
    assert_eq!(
        amend(&mut reg, ask, false, 9, true),
        Err(AmendRefusal::Capped(resting(9)))
    );
    assert!(amend(&mut reg, ask, false, 8, true).is_ok());

    // A market the configuration gives no caps admits no exit either.
    let mut reg = seeded(POS);
    arm::seed(&mut reg, &[(OTHER, POS)]);
    into_exit(&mut reg, OTHER, exits()[0]);
    assert_eq!(
        reg.place(NewOrder {
            inst: OTHER,
            ..exit_of(Side::Sell, 1)
        }),
        Err(OmsError::Capped(CapRefusal::NoCap(OTHER)))
    );
}

#[test]
fn exit_builds_nothing_while_the_position_is_unknown() {
    // A fill that falls between a resync's request and its answer, of an order the snapshot
    // does not show, leaves the market's position unknown after it was seeded (decision
    // 0055): Exit cannot judge which side reduces it, nor by how much.
    let mut reg = registry(CAP, WIDE);
    let mut l = ledger();
    let early = cid();
    reg.insert(placement(early, 100, 5)).unwrap();
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: vec![],
        positions: vec![(INST, SignedLots(POS))],
    };
    let cfg = LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap();
    let caps = OrderCaps {
        snapshot_source: SnapshotSource::Trustworthy,
        ..order_caps()
    };
    reg.resync(&cfg, &caps, &snap, key(1)).unwrap();
    into_exit(&mut reg, INST, exits()[0]);
    let straddling = fill(
        Some(early),
        FillIdent::Venue {
            fill: fill_id("x"),
            vid: Some(vid("g")),
            cum_after: Some(lots(5)),
        },
        Side::Buy,
        5,
        false,
    );
    let time = Some(FillTime {
        exch: fbc_core::ExchNs(1_500),
        kind: fbc_core::ExchTsKind::MatchingEngine,
        aligned: WallNs(1_500),
    });
    match l.admit(&straddling, time, MonoNs(1_100)) {
        Admission::Apply(a) => assert_eq!(reg.apply_fill(a), Ok(FillRouted::Unsettled(early))),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
    assert_eq!(reg.position(INST), None);
    for side in [Side::Sell, Side::Buy] {
        assert_eq!(
            reg.place(exit_of(side, 1)),
            Err(refused(ExitRefusal::PositionUnknown(INST)))
        );
    }
}

#[test]
fn every_exit_refusal_says_what_refused_it() {
    let refusals = [
        ExitRefusal::PositionUnknown(INST),
        ExitRefusal::Flat(INST),
        ExitRefusal::Increasing {
            inst: INST,
            side: Side::Buy,
        },
        ExitRefusal::Ordinary {
            inst: INST,
            side: Side::Sell,
        },
        unflagged(Side::Sell),
        crosses(Side::Sell, 21, POS),
        ExitRefusal::CrossesZero {
            inst: INST,
            side: Side::Sell,
            total: None,
            position: lots(POS),
        },
    ];
    let texts: Vec<String> = refusals
        .iter()
        .map(|r| StateRefusal::Exit(*r).to_string())
        .collect();
    for (r, text) in refusals.iter().zip(&texts) {
        assert!(text.contains("InstrumentId(1)"), "{text}");
        let source: &dyn std::error::Error = r;
        assert_eq!(&source.to_string(), text);
    }
    let unique: std::collections::HashSet<&String> = texts.iter().collect();
    assert_eq!(unique.len(), texts.len(), "{texts:?}");
}

// ---- the orders of ours Exit refuses as they rest, and whether a cancel can name one (0172) ----

/// Decision 0172 item 2: in Exit, every order of ours resting on the market that Exit's
/// admission refuses as it rests, with why, by either of the owner's exits. On a venue without
/// the reduce-only flag the side that reduces is long 20's asks: an unmarked one is ordinary,
/// each marked one past the position with the side's every order crosses zero, and a bid adds;
/// once the side is back within the position its marked ask is not named. Flat, or while the
/// position is unknown, every order is. On a venue with the flag one classified reducing without
/// it is named, and one carrying it within the position is not.
#[test]
fn exit_refused_on_lists_each_resting_order_exit_refuses_and_why() {
    for call in exits() {
        let mut reg = seeded_on(false, POS);
        start(&mut reg, INST);
        let unmarked = open(&mut reg, order(Side::Sell, 2, 101), "u");
        let first = open(&mut reg, classified(order(Side::Sell, 15, 101)), "m1");
        let second = open(&mut reg, classified(order(Side::Sell, 6, 101)), "m2");
        let adding = open(&mut reg, classified(order(Side::Buy, 3, 100)), "a");
        into_exit(&mut reg, INST, call);
        let adds = ExitRefusal::Increasing {
            inst: INST,
            side: Side::Buy,
        };
        let ordinary = ExitRefusal::Ordinary {
            inst: INST,
            side: Side::Sell,
        };
        assert_eq!(
            reg.exit_refused_on(INST),
            vec![
                (unmarked, ordinary),
                (first, crosses(Side::Sell, 23, POS)),
                (second, crosses(Side::Sell, 23, POS)),
                (adding, adds),
            ]
        );
        // The second marked ask ended: 2 and 15 are within the long 20, so the first is admitted.
        reg.apply_update(&update(Some(second), common::canceled(), 0), key(9));
        assert_eq!(
            reg.exit_refused_on(INST),
            vec![(unmarked, ordinary), (adding, adds)]
        );
    }

    // Flat: an exit order placed before the position closed is refused.
    let mut reg = seeded(0);
    start(&mut reg, INST);
    let flat = open(&mut reg, exit_of(Side::Sell, 1), "f");
    into_exit(&mut reg, INST, exits()[0]);
    assert_eq!(
        reg.exit_refused_on(INST),
        vec![(flat, ExitRefusal::Flat(INST))]
    );

    // A position that became unknown after the seed: every order is refused.
    let mut reg = registry(CAP, WIDE);
    let straddled = seeded_then_unknown(&mut reg);
    assert_eq!(reg.position(INST), None);
    let unknown = ExitRefusal::PositionUnknown(INST);
    let resting = reg.insert(exit_of(Side::Sell, 1)).unwrap().cid();
    let mut all = vec![(straddled, unknown), (resting, unknown)];
    all.sort_by_key(|(c, _)| *c);
    assert_eq!(reg.exit_refused_on(INST), all);

    // A venue with the flag (0170): the classification alone marks no exit there.
    let mut reg = seeded_on(true, POS);
    start(&mut reg, INST);
    let alone = open(&mut reg, classified(order(Side::Sell, 3, 101)), "c");
    let flagged = open(&mut reg, exit_of(Side::Sell, 5), "x");
    into_exit(&mut reg, INST, exits()[0]);
    assert_eq!(
        reg.exit_refused_on(INST),
        vec![(alone, unflagged(Side::Sell))]
    );
    assert!(!reg.get(flagged).unwrap().state().is_terminal());
}

/// Seeds `INST` long 20 by a resync, moves it to Exit by the owner's Flatten, and applies a fill
/// that falls between the resync's request and its answer, of an order the snapshot does not
/// show: the market's position is unknown from then on (decision 0055). The order filled.
fn seeded_then_unknown(reg: &mut Registry) -> ClientOrderId {
    let early = reg.insert(placement(cid(), 100, 8)).unwrap().cid();
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: vec![],
        positions: vec![(INST, SignedLots(POS))],
    };
    let cfg = LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap();
    reg.resync(&cfg, &order_caps(), &snap, key(1)).unwrap();
    into_exit(reg, INST, exits()[0]);
    let straddling = fill(
        Some(early),
        FillIdent::Venue {
            fill: fill_id("s"),
            vid: Some(vid("e")),
            cum_after: Some(lots(5)),
        },
        Side::Buy,
        5,
        false,
    );
    let time = Some(FillTime {
        exch: fbc_core::ExchNs(1_500),
        kind: fbc_core::ExchTsKind::MatchingEngine,
        aligned: WallNs(1_500),
    });
    let mut l = ledger();
    let Admission::Apply(a) = l.admit(&straddling, time, MonoNs(1_100)) else {
        panic!("a live fill is admitted")
    };
    assert_eq!(reg.apply_fill(a), Ok(FillRouted::Unsettled(early)));
    early
}

/// Decision 0172 item 2: nothing is named while the market is not in Exit, whatever rests there
/// that Exit would refuse, nor an order that has ended.
#[test]
fn exit_refused_on_names_nothing_outside_exit_and_no_ended_order() {
    let mut reg = seeded_on(false, POS);
    start(&mut reg, INST);
    let ended = open(&mut reg, order(Side::Sell, 2, 101), "e");
    let live = open(&mut reg, order(Side::Sell, 2, 101), "l");
    assert_eq!(reg.entry(INST).state(), EntryState::Quoting);
    assert_eq!(reg.exit_refused_on(INST), vec![]);
    reg.disarm(INST);
    assert_eq!(reg.entry(INST).state(), EntryState::CancelOnly);
    assert_eq!(reg.exit_refused_on(INST), vec![]);
    reg.kill(INST);
    assert_eq!(reg.entry(INST).state(), EntryState::Killed);
    assert_eq!(reg.exit_refused_on(INST), vec![]);
    reg.lift_kill(INST);

    into_exit(&mut reg, INST, exits()[0]);
    let ordinary = ExitRefusal::Ordinary {
        inst: INST,
        side: Side::Sell,
    };
    assert_eq!(
        reg.exit_refused_on(INST),
        vec![(ended, ordinary), (live, ordinary)]
    );
    reg.apply_update(&update(Some(ended), common::canceled(), 0), key(9));
    assert_eq!(reg.exit_refused_on(INST), vec![(live, ordinary)]);
}

/// Decision 0172 item 2: with two markets in Exit each call names its own market's orders alone,
/// in client id order whatever order they were registered in.
#[test]
fn exit_refused_on_gives_client_id_order_and_each_markets_orders_alone() {
    let mut reg = registry_on(false, CAP, WIDE);
    arm::seed(&mut reg, &[(INST, POS), (OTHER, POS)]);
    let mut cids: Vec<ClientOrderId> = (0..12).map(|_| cid()).collect();
    cids.sort();
    for (n, &c) in cids.iter().enumerate().rev() {
        let placed = NewOrder {
            cid: c,
            inst: [INST, OTHER][n % 2],
            ..order(Side::Sell, 1, 101)
        };
        reg.insert(placed).unwrap();
    }
    for market in [INST, OTHER] {
        into_exit(&mut reg, market, exits()[0]);
    }
    for (m, market) in [INST, OTHER].into_iter().enumerate() {
        let why = ExitRefusal::Ordinary {
            inst: market,
            side: Side::Sell,
        };
        let expected: Vec<_> = cids.iter().skip(m).step_by(2).map(|&c| (c, why)).collect();
        assert_eq!(expected.len(), 6);
        assert_eq!(reg.exit_refused_on(market), expected);
    }
}

/// Decision 0172 item 2: the read first releases what commands dropped since the registry's last
/// mutating call held (0084), as every mutating call does. Long 5 in Exit: an exit of 3 resting, a
/// place of 2 its command holds, and another exit of 2 registered, 7 past the position, so all
/// three are named. The command dropped, with no call between, 5 is within it and none is.
#[test]
fn exit_refused_on_reaps_a_dropped_place_first() {
    let mut reg = seeded(5);
    into_exit(&mut reg, INST, exits()[0]);
    let resting = open(&mut reg, exit_of(Side::Sell, 3), "r");
    let place = exit_of(Side::Sell, 2);
    let built = place.cid;
    let held = reg.place(place).unwrap();
    let beside = reg.insert(exit_of(Side::Sell, 2)).unwrap().cid();
    let why = crosses(Side::Sell, 7, 5);
    let mut all = vec![(resting, why), (built, why), (beside, why)];
    all.sort_by_key(|(c, _)| *c);
    assert_eq!(reg.exit_refused_on(INST), all);
    drop(held);
    assert_eq!(reg.exit_refused_on(INST), vec![]);
    assert!(reg.get(built).unwrap().state().is_terminal());
}

/// The synthetic venue's caps with single cancels by `refs`, no cancel before the
/// acknowledgement.
fn named_by(refs: &[RefKind]) -> OrderCaps {
    OrderCaps {
        cancel_refs: TagSet::of(refs),
        ..order_caps()
    }
}

/// `caps` with a cancel-many of at most `max_items` by `refs`.
fn batched(caps: OrderCaps, max_items: u16, refs: &[RefKind]) -> OrderCaps {
    OrderCaps {
        batch_cancel: Some(CancelBatch {
            max_items,
            refs: TagSet::of(refs),
        }),
        ..caps
    }
}

/// `caps` on a venue whose amend keeps the venue id when `keeps`.
fn amending(caps: OrderCaps, keeps: bool) -> OrderCaps {
    OrderCaps {
        amend: venue(!keeps).amend,
        ..caps
    }
}

/// The placement's acknowledgement of `c`, under the venue id `v` when it names one.
fn acked(reg: &mut Registry, c: ClientOrderId, v: Option<&str>) {
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: v.map(vid),
    };
    reg.on_outcome(c, OrderOp::Place, &item, &accepted(), MonoNs(1))
        .unwrap();
}

/// An amend of `c` sent under request 5, then answered as `answer` says.
fn amended(reg: &mut Registry, c: ClientOrderId, answer: Answered) {
    reg.amend_sent(c, Ticks(102), lots(10), RpcId(5), MonoNs(2))
        .unwrap();
    let item = ItemRef {
        idx: 0,
        cid: None,
        vid: None,
    };
    match answer {
        Answered::Not => {}
        Answered::Refused => {
            let refused = SubmitOutcome::Rejected(Reject {
                kind: RejectKind::Other,
                venue_code: None,
                raw: "refused".into(),
            });
            reg.on_outcome(c, OrderOp::Amend(RpcId(5)), &item, &refused, MonoNs(3))
                .unwrap();
        }
        Answered::Confirmed(new) => {
            let new_vid = new.map(vid);
            let mut u = update(Some(c), VenueOrderState::Amended { new_vid }, 0);
            u.vid = Some(vid("v1"));
            u.px = Some(Ticks(102));
            u.qty = Some(lots(10));
            let at = OrderKey {
                venue: Some(5),
                ingest: 2,
            };
            reg.apply_update(&u, at);
        }
    }
}

/// How an amend was answered.
#[derive(Copy, Clone)]
enum Answered {
    Not,
    Refused,
    /// Confirmed, naming the order's new venue id or none.
    Confirmed(Option<&'static str>),
}

/// Whether a cancel of one order, registered and brought to a state by `to`, can name it under
/// `caps` ([`Registry::cancel_can_name`]): the same on a twin registry as whether
/// [`Registry::cancel_many`] builds its cancel, which otherwise leaves it waiting for the
/// acknowledgement; and the read marks nothing.
fn nameable(caps: &OrderCaps, to: impl Fn(&mut Registry, ClientOrderId)) -> bool {
    let placed = order(Side::Sell, 10, 101);
    let c = placed.cid;
    let [reg, mut twin] = [(); 2].map(|()| {
        let mut reg = seeded(POS);
        reg.insert(placed.clone()).unwrap();
        to(&mut reg, c);
        reg
    });
    let named = reg.cancel_can_name(c, caps);
    assert!(!reg.get(c).unwrap().cancel_awaits_ack());
    assert_eq!(reg.cancels_due(caps), vec![]);
    let plan = twin.cancel_many(&[c], caps);
    let waits = if named { vec![] } else { vec![c] };
    assert_eq!(plan.awaiting_ack, waits);
    assert_eq!(plan.commands.len(), usize::from(named));
    assert!(plan.refused.is_empty());
    assert_eq!(twin.get(c).unwrap().cancel_awaits_ack(), !named);
    named
}

/// Decision 0172 item 2: whether a cancel built now could name our order, chosen as a
/// cancel-many chooses, first as an item of the venue's batch, then as a single cancel.
#[test]
fn cancel_can_name_answers_as_cancel_many_builds() {
    use RefKind::{Client, PlacementNonce, Venue};
    // Not acknowledged: no venue id, and the venue takes no cancel by client id before it.
    for refs in [&[Venue][..], &[Client], &[Venue, Client]] {
        assert!(!nameable(&named_by(refs), |_, _| {}), "{refs:?}");
    }
    // Acknowledged: under its venue id, or, the venue naming none, by our client id.
    assert!(nameable(&named_by(&[Venue]), |r, c| acked(
        r,
        c,
        Some("v1")
    )));
    assert!(!nameable(&named_by(&[Venue]), |r, c| acked(r, c, None)));
    assert!(nameable(&named_by(&[Client]), |r, c| acked(r, c, None)));
    let early = OrderCaps {
        cancel_before_ack: true,
        ..named_by(&[Client])
    };
    assert!(nameable(&early, |_, _| {}));

    // By a reference only the batch declares; a batch with no room for an item is no batch.
    let by_batch = |max| batched(named_by(&[Venue]), max, &[Client]);
    assert!(nameable(&by_batch(2), |r, c| acked(r, c, None)));
    assert!(!nameable(&by_batch(0), |r, c| acked(r, c, None)));

    // FBC-03fi: our client id comes before the nonce in what the cancel names, so it waits for
    // the acknowledgement though a nonce is recorded and declared; by nonce alone it goes.
    let nonce = |r: &mut Registry, c| r.placement_nonce_used(c, 77).unwrap();
    let both = batched(named_by(&[Client, PlacementNonce]), 2, &[Venue]);
    assert!(!nameable(&both, nonce));
    let alone = batched(named_by(&[PlacementNonce]), 2, &[Venue]);
    assert!(nameable(&alone, nonce));

    // An amend that may have moved the venue id, on a venue that names by it alone.
    let moves = amending(named_by(&[Venue]), false);
    let after = |answer| {
        move |r: &mut Registry, c| {
            acked(r, c, Some("v1"));
            amended(r, c, answer);
        }
    };
    assert!(!nameable(&moves, after(Answered::Not)));
    assert!(nameable(&moves, after(Answered::Refused)));
    assert!(nameable(&moves, after(Answered::Confirmed(Some("v2")))));
    assert!(!nameable(&moves, after(Answered::Confirmed(None))));
    let keeps = amending(named_by(&[Venue]), true);
    assert!(nameable(&keeps, after(Answered::Not)));

    // An order the registry does not hold, and one that ended: no cancel.
    let mut reg = seeded(POS);
    assert!(!reg.cancel_can_name(cid(), &early));
    start(&mut reg, INST);
    let ended = open(&mut reg, order(Side::Sell, 1, 101), "z");
    assert!(reg.cancel_can_name(ended, &early));
    reg.apply_update(&update(Some(ended), common::canceled(), 0), key(9));
    assert!(!reg.cancel_can_name(ended, &early));
}

/// Decision 0172 item 2 and its falsifier: a cancel-many given only the orders a cancel can name
/// leaves none marked as waiting for its acknowledgement; given the others it marks them.
#[test]
fn cancel_many_given_only_orders_a_cancel_can_name_marks_nothing() {
    let caps = batched(
        named_by(&[RefKind::Venue, RefKind::Client]),
        2,
        &[RefKind::Venue],
    );
    let mut reg = seeded(POS);
    let all: Vec<ClientOrderId> = (0..4)
        .map(|_| reg.insert(order(Side::Sell, 1, 101)).unwrap().cid())
        .collect();
    acked(&mut reg, all[0], Some("a"));
    acked(&mut reg, all[2], None);
    let named: Vec<ClientOrderId> = all
        .iter()
        .copied()
        .filter(|c| reg.cancel_can_name(*c, &caps))
        .collect();
    assert_eq!(named, vec![all[0], all[2]]);
    let plan = reg.cancel_many(&named, &caps);
    assert_eq!(plan.commands.len(), 2);
    assert!(plan.awaiting_ack.is_empty() && plan.refused.is_empty());
    let marked = |reg: &Registry| -> Vec<ClientOrderId> {
        let waits = |c: &&ClientOrderId| reg.get(**c).unwrap().cancel_awaits_ack();
        all.iter().filter(waits).copied().collect()
    };
    assert_eq!(marked(&reg), vec![]);
    assert_eq!(
        reg.cancel_many(&all, &caps).awaiting_ack,
        vec![all[1], all[3]]
    );
    assert_eq!(marked(&reg), vec![all[1], all[3]]);
}
