//! Which resync views the account's open orders (decision 0165), on a venue whose snapshot lag
//! bound is 6 s, with a native instrument cancel-all and the market's exclusive lease held.
//!
//! The account's open orders are viewed, so the kill switch's cancel everything and the orphan
//! escalation may build an instrument cancel-all, only once the consumer has reported the
//! account's private stream live since the latest order-entry epoch end
//! ([`Registry::order_entry_stream_live`]) and a trustworthy resync requested at least the
//! venue's lag bound after that report has been applied: a snapshot requested at R lists every
//! order sent before R less the bound (0109), and a stream live since L shows every order placed
//! after it, so R at or after L plus the bound leaves none out. Nothing is viewed after a start
//! until both hold, every end clears the view and the report, a report at or before the latest
//! end changes nothing, and a later report clears the view and voids every instrument cancel-all
//! built before it, as an end does (decision 0161). [`Registry::account_view`] says which. The
//! oracle at the end drives random ends, drops no end reports, live reports, resyncs (some at
//! the live report plus the bound, 1 ns either side or on it, some asked by the consumer
//! mid-epoch, which never view the account, decision 0171 item 9) and orders not ours, each placed
//! while the stream was up or down, some at the very instant of a report, and finds no
//! cancel-all built while any order not ours is open, nor the account viewed while an open one
//! was shown by no source, once each drop was followed by an end or a later report.

#[path = "common/arm.rs"]
mod arm;
mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::{cid, lots, order_caps, vid};
use fbc_core::{
    CancelBatch, CancelReason, CancelScope, CidMatch, ClientOrderId, InstrumentId, MonoNs,
    Namespace, OrderCaps, OrderUpdate, RefKind, Side, SignedLots, SnapshotSource, Support, TagSet,
    Ticks, VenueCommand, VenueOrderSnapshot, VenueOrderState, WallNs,
};
use fbc_oms::{
    AccountView, CancelAllRefusal, CancelEverything, Handed, LadderConfig, MarketCapsConfig,
    OrderKey, OrphanCancels, OrphanConfig, PreTradeCaps, Registry, ResyncReport, ResyncSnapshot,
    StaleAuthorization,
};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

const INST: InstrumentId = InstrumentId::new(1);
/// Another engine's namespace on the account.
const THEIRS: Namespace = Namespace::new(8);
/// The venue's snapshot lag bound: Paradex's (decision 0109).
const BOUND: Duration = Duration::from_secs(6);
/// The bound, in nanoseconds.
const B: u64 = 6_000_000_000;
/// When the stream is first reported live in the cases below: 10 s.
const L: u64 = 10_000_000_000;

fn pre_trade() -> PreTradeCaps {
    PreTradeCaps::new()
        .with_market(
            INST,
            MarketCapsConfig {
                inventory: Some(lots(50)),
                resting: Some(lots(1_000_000)),
            },
        )
        .unwrap()
}

/// A venue with a native instrument cancel-all, cancels batched by venue id, a trustworthy
/// snapshot and the lag bound `bound`.
fn venue_with(bound: Duration) -> OrderCaps {
    OrderCaps {
        cancel_all_instrument: Support::Native,
        batch_cancel: Some(CancelBatch {
            max_items: 10,
            refs: TagSet::of(&[RefKind::Venue]),
        }),
        snapshot_source: SnapshotSource::Trustworthy,
        snapshot_lag_bound: bound,
        ..order_caps()
    }
}

/// [`venue_with`] the 6 s bound.
fn venue() -> OrderCaps {
    venue_with(BOUND)
}

/// [`venue`] whose snapshot can be stale or incomplete.
fn untrustworthy() -> OrderCaps {
    OrderCaps {
        snapshot_source: SnapshotSource::Untrustworthy,
        ..venue()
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

/// A resync requested at `at` on a venue whose order caps are `caps`, showing `orders` and the
/// market flat.
fn resync(
    reg: &mut Registry,
    caps: &OrderCaps,
    at: u64,
    orders: Vec<VenueOrderSnapshot>,
) -> ResyncReport {
    let snap = ResyncSnapshot {
        watermark: WallNs(i64::try_from(at).unwrap_or(i64::MAX)),
        requested_at: MonoNs(at),
        orders,
        positions: vec![(INST, SignedLots(0))],
    };
    let key = OrderKey {
        venue: None,
        ingest: at,
    };
    reg.resync(&ladder_cfg(), caps, &snap, key).unwrap()
}

/// `resync`'s snapshot, asked by the consumer mid-epoch (decision 0171 item 9).
fn resync_on_demand(
    reg: &mut Registry,
    caps: &OrderCaps,
    at: u64,
    orders: Vec<VenueOrderSnapshot>,
) -> ResyncReport {
    let snap = ResyncSnapshot {
        watermark: WallNs(i64::try_from(at).unwrap_or(i64::MAX)),
        requested_at: MonoNs(at),
        orders,
        positions: vec![(INST, SignedLots(0))],
    };
    let key = OrderKey {
        venue: None,
        ingest: at,
    };
    let report = reg
        .resync_on_demand(&ladder_cfg(), caps, &snap, key)
        .unwrap();
    assert!(report.on_demand);
    report
}

/// A named registry whose first trustworthy resync, requested at 0 on a venue whose order caps
/// are `caps`, seeded the market flat with no live report, so nothing is viewed; then the
/// owner's Start, its exclusive lease held.
fn armed(caps: &OrderCaps) -> Registry {
    let mut reg = arm::named(Registry::with_caps(pre_trade()));
    let trustworthy = OrderCaps {
        snapshot_source: SnapshotSource::Trustworthy,
        ..caps.clone()
    };
    resync(&mut reg, &trustworthy, 0, vec![]);
    assert_eq!(reg.position(INST), Some(SignedLots(0)));
    arm::start(&mut reg, INST);
    reg
}

/// Why the cancel everything of the market under `caps` is no instrument cancel-all; `None`
/// when it is one.
fn refusal(reg: &mut Registry, caps: &OrderCaps) -> Option<CancelAllRefusal> {
    match reg.cancel_everything(INST, caps) {
        CancelEverything::CancelAll { command, .. } => {
            assert_eq!(
                command.command(),
                &VenueCommand::CancelAll(CancelScope::Instrument(INST))
            );
            None
        }
        CancelEverything::Explicit { why, .. } => Some(why),
    }
}

/// The instrument cancel-all of the market under [`venue`], authorized and handed to a gateway.
fn cancel_all(reg: &mut Registry) -> Handed {
    let CancelEverything::CancelAll { command, .. } = reg.cancel_everything(INST, &venue()) else {
        panic!("expected an instrument cancel-all");
    };
    reg.authorize(arm::TEST_ACCT, command).unwrap().hand_over()
}

#[test]
fn with_no_live_report_no_trustworthy_resync_views_the_account() {
    // After a start nothing is viewed: the seed's resync, requested before any live report,
    // shows nothing an order placed before the stream was live leaves out (decision 0165 item 2).
    let mut reg = armed(&venue());
    assert_eq!(reg.account_view(&venue()), AccountView::NotLive);
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );
    for at in [0, L, L + B, u64::MAX] {
        resync(&mut reg, &venue(), at, vec![]);
        assert_eq!(reg.account_view(&venue()), AccountView::NotLive, "{at}");
        let why = refusal(&mut reg, &venue());
        assert_eq!(why, Some(CancelAllRefusal::NotViewed), "{at}");
    }
}

#[test]
fn a_trustworthy_resync_views_the_account_from_the_bound_after_the_live_report() {
    let mut reg = armed(&venue());
    reg.order_entry_stream_live(MonoNs(L));
    let from = AccountView::From(MonoNs(L + B));
    assert_eq!(reg.account_view(&venue()), from);

    // Requested at the report, or a nanosecond short of the bound after it: an order sent just
    // before the stream was live may be in neither.
    for at in [L, L + B - 1] {
        resync(&mut reg, &venue(), at, vec![]);
        assert_eq!(reg.account_view(&venue()), from, "{at}");
        let why = refusal(&mut reg, &venue());
        assert_eq!(why, Some(CancelAllRefusal::NotViewed), "{at}");
    }

    // Requested exactly the bound after it: viewed, and its cancel-all goes through.
    resync(&mut reg, &venue(), L + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(cancel_all(&mut reg).check_at_submit(), Ok(()));
}

#[test]
fn an_end_clears_the_view_and_the_live_report() {
    let mut reg = armed(&venue());
    reg.order_entry_stream_live(MonoNs(L));
    resync(&mut reg, &venue(), L + B, vec![]);
    let built = cancel_all(&mut reg);

    let end = L + B + 1_000;
    reg.order_entry_epoch_ended(MonoNs(end));
    assert_eq!(reg.account_view(&venue()), AccountView::NotLive);
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );
    assert_eq!(
        built.check_at_submit(),
        Err(StaleAuthorization::EpochEnded(INST))
    );

    // A trustworthy resync after the end, with no report since, views nothing.
    resync(&mut reg, &venue(), end + B + 1, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::NotLive);
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );

    // The next epoch's report, then a resync requested the bound after it, views it again.
    let live = end + 5_000;
    reg.order_entry_stream_live(MonoNs(live));
    assert_eq!(
        reg.account_view(&venue()),
        AccountView::From(MonoNs(live + B))
    );
    resync(&mut reg, &venue(), live + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(cancel_all(&mut reg).check_at_submit(), Ok(()));
}

#[test]
fn a_report_at_or_before_the_latest_end_changes_nothing_and_the_latest_report_counts() {
    let mut reg = armed(&venue());
    reg.order_entry_epoch_ended(MonoNs(L));
    for at in [L - 1, L] {
        reg.order_entry_stream_live(MonoNs(at));
        assert_eq!(reg.account_view(&venue()), AccountView::NotLive, "{at}");
    }

    // A report after the end is kept, and one earlier than it, still after the end, does not
    // replace it.
    reg.order_entry_stream_live(MonoNs(L + 2_000));
    reg.order_entry_stream_live(MonoNs(L + 1_000));
    let from = AccountView::From(MonoNs(L + 2_000 + B));
    assert_eq!(reg.account_view(&venue()), from);
    resync(&mut reg, &venue(), L + 1_000 + B, vec![]);
    assert_eq!(reg.account_view(&venue()), from);
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );
    resync(&mut reg, &venue(), L + 2_000 + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(refusal(&mut reg, &venue()), None);

    // An end reported late, earlier than the latest, leaves the latest end where it is but still
    // clears the view and the report; a report between the two ends changes nothing.
    reg.order_entry_epoch_ended(MonoNs(L - 500));
    assert_eq!(reg.order_entry_epoch_end(), Some(MonoNs(L)));
    assert_eq!(reg.account_view(&venue()), AccountView::NotLive);
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );
    reg.order_entry_stream_live(MonoNs(L - 100));
    assert_eq!(reg.account_view(&venue()), AccountView::NotLive);
}

#[test]
fn an_untrustworthy_snapshot_never_views_the_account() {
    let mut reg = armed(&venue());
    reg.order_entry_stream_live(MonoNs(L));
    assert_eq!(reg.account_view(&untrustworthy()), AccountView::Never);

    // Requested the bound after the report, from a source that can be stale: nothing.
    resync(&mut reg, &untrustworthy(), L + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::From(MonoNs(L + B)));
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );

    // The same request from a trustworthy source views it, which the read says whatever the caps.
    resync(&mut reg, &venue(), L + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(reg.account_view(&untrustworthy()), AccountView::Viewed);
}

#[test]
fn a_report_whose_bound_ends_past_the_clocks_end_never_views_the_account() {
    // A bound past the clock's end.
    let endless = venue_with(Duration::MAX);
    let mut reg = armed(&endless);
    reg.order_entry_stream_live(MonoNs(L));
    assert_eq!(reg.account_view(&endless), AccountView::Never);
    resync(&mut reg, &endless, u64::MAX, vec![]);
    assert_eq!(reg.account_view(&endless), AccountView::Never);
    assert_eq!(
        refusal(&mut reg, &endless),
        Some(CancelAllRefusal::NotViewed)
    );

    // A report 5 ns before the clock's end, with a bound of 6 ns: never reached.
    let six = venue_with(Duration::from_nanos(6));
    let mut reg = armed(&six);
    reg.order_entry_stream_live(MonoNs(u64::MAX - 5));
    assert_eq!(reg.account_view(&six), AccountView::Never);
    resync(&mut reg, &six, u64::MAX, vec![]);
    assert_eq!(reg.account_view(&six), AccountView::Never);
    assert_eq!(refusal(&mut reg, &six), Some(CancelAllRefusal::NotViewed));

    // With a bound of 5 ns it ends at the clock's last instant, which is reached.
    let five = venue_with(Duration::from_nanos(5));
    let mut reg = armed(&five);
    reg.order_entry_stream_live(MonoNs(u64::MAX - 5));
    assert_eq!(reg.account_view(&five), AccountView::From(MonoNs(u64::MAX)));
    resync(&mut reg, &five, u64::MAX, vec![]);
    assert_eq!(reg.account_view(&five), AccountView::Viewed);
    assert_eq!(refusal(&mut reg, &five), None);
}

#[test]
fn on_a_zero_bound_the_resync_requested_at_the_live_report_views_the_account() {
    let zero = venue_with(Duration::ZERO);
    let mut reg = armed(&zero);
    reg.order_entry_stream_live(MonoNs(L));
    assert_eq!(reg.account_view(&zero), AccountView::From(MonoNs(L)));
    resync(&mut reg, &zero, L - 1, vec![]);
    assert_eq!(refusal(&mut reg, &zero), Some(CancelAllRefusal::NotViewed));
    resync(&mut reg, &zero, L, vec![]);
    assert_eq!(reg.account_view(&zero), AccountView::Viewed);
    assert_eq!(refusal(&mut reg, &zero), None);
}

#[test]
fn a_later_live_report_clears_the_view_and_voids_the_cancel_alls_built_before_it() {
    let mut reg = armed(&venue());
    reg.order_entry_stream_live(MonoNs(L));
    resync(&mut reg, &venue(), L + B, vec![]);
    let first = cancel_all(&mut reg);

    // The report the view was restored from, again: nothing changes.
    reg.order_entry_stream_live(MonoNs(L));
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(first.check_at_submit(), Ok(()));

    // A later one: on one connection an end went unreported (decision 0165 item 3).
    reg.order_entry_stream_live(MonoNs(L + 1));
    assert_eq!(
        reg.account_view(&venue()),
        AccountView::From(MonoNs(L + 1 + B))
    );
    assert_eq!(
        refusal(&mut reg, &venue()),
        Some(CancelAllRefusal::NotViewed)
    );
    assert_eq!(
        first.check_at_submit(),
        Err(StaleAuthorization::EpochEnded(INST))
    );
    assert_eq!(reg.order_entry_epoch_end(), None);

    // A resync requested the bound after it views the account again; the first stays refused.
    resync(&mut reg, &venue(), L + 1 + B, vec![]);
    assert_eq!(reg.account_view(&venue()), AccountView::Viewed);
    assert_eq!(cancel_all(&mut reg).check_at_submit(), Ok(()));
    assert_eq!(
        first.check_at_submit(),
        Err(StaleAuthorization::EpochEnded(INST))
    );
}

/// Our order `c` as a snapshot shows it, open on the market under `v`.
fn ours(c: ClientOrderId, v: &str) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(c)),
        vid: vid(v),
        inst: INST,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(Ticks(100)),
        qty: lots(5),
        cum_filled: lots(0),
        post_only: None,
        reduce_only: None,
    }
}

/// Whether the orphan escalation built an instrument cancel-all; otherwise why not.
fn escalation(plan: OrphanCancels) -> Result<(), Option<CancelAllRefusal>> {
    match plan {
        OrphanCancels::CancelAll { command, .. } => {
            assert_eq!(
                command.command(),
                &VenueCommand::CancelAll(CancelScope::Instrument(INST))
            );
            Ok(())
        }
        OrphanCancels::Explicit { escalation, .. } => Err(escalation),
    }
}

#[test]
fn the_orphan_escalation_reads_the_same_view() {
    // Four orphans of ours above a level limit of one, registered by a trustworthy resync on
    // the seeded market.
    let mut reg = armed(&venue());
    reg.order_entry_stream_live(MonoNs(L));
    let orphans: Vec<ClientOrderId> = (0..4).map(|_| cid()).collect();
    let rows = || -> Vec<VenueOrderSnapshot> {
        orphans
            .iter()
            .enumerate()
            .map(|(i, &c)| ours(c, &format!("o{i}")))
            .collect()
    };
    let cfg = OrphanConfig::new(Duration::from_secs(5), 1).unwrap();
    let now = MonoNs(L + B + 1_000);

    resync(&mut reg, &venue(), L + B - 1, rows());
    let plan = reg.cancel_orphans(INST, &cfg, &venue(), now);
    assert_eq!(plan.orphans, orphans);
    assert_eq!(
        escalation(plan.cancels),
        Err(Some(CancelAllRefusal::NotViewed))
    );

    resync(&mut reg, &venue(), L + B, rows());
    let plan = reg.cancel_orphans(INST, &cfg, &venue(), now);
    assert_eq!(escalation(plan.cancels), Ok(()));

    reg.order_entry_epoch_ended(MonoNs(L + B + 2_000));
    let plan = reg.cancel_orphans(INST, &cfg, &venue(), now);
    assert_eq!(
        escalation(plan.cancels),
        Err(Some(CancelAllRefusal::NotViewed))
    );
}

/// One step of the oracle's timeline, each taken a gap after the one before.
#[derive(Clone, Debug)]
enum Op {
    /// An order-entry epoch ends: the stream is down until the next report.
    End,
    /// The stream goes down with no end reported: the registry learns of it only from the next
    /// live report later than the one the view was restored from (decision 0165 item 3), so
    /// what it views meanwhile is not judged.
    Drop,
    /// The stream is reported live.
    Live,
    /// A resync requested `back` before now, from a trustworthy source or not, is applied.
    Resync { back: u64, trustworthy: bool },
    /// A resync requested `delta` nanoseconds from the live report plus the bound, the
    /// inclusive boundary of decision 0165 item 1, from a trustworthy source or not, is applied,
    /// once the clock has reached its request (at now with no live report).
    AtBound { delta: i64, trustworthy: bool },
    /// As `AtBound`, a resync the consumer asked mid-epoch (decision 0171 item 9): it never
    /// views the account, whenever it was requested.
    OnDemand { delta: i64, trustworthy: bool },
    /// Another engine places an order not ours.
    Place,
    /// The `n`th order placed (modulo their count) ends at the venue.
    Gone(usize),
    /// The cancel everything is built and the view read.
    Check,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        1 => Just(Op::End),
        1 => Just(Op::Drop),
        2 => Just(Op::Live),
        3 => (0u64..=2 * B, any::<bool>())
            .prop_map(|(back, trustworthy)| Op::Resync { back, trustworthy }),
        2 => (-1i64..=1, any::<bool>())
            .prop_map(|(delta, trustworthy)| Op::AtBound { delta, trustworthy }),
        2 => (-1i64..=1, any::<bool>())
            .prop_map(|(delta, trustworthy)| Op::OnDemand { delta, trustworthy }),
        2 => Just(Op::Place),
        1 => any::<usize>().prop_map(Op::Gone),
        3 => Just(Op::Check),
    ]
}

/// The gap before a step: none, so two steps share an instant (an order placed at the instant
/// of the live report, before or after it), 1 ns, or up to 8 s.
fn gap() -> impl Strategy<Value = u64> {
    prop_oneof![
        1 => Just(0u64),
        1 => Just(1u64),
        4 => 1u64..=8_000_000_000,
    ]
}

/// A timeline: each step after its gap.
fn timeline() -> impl Strategy<Value = Vec<(u64, Op)>> {
    prop::collection::vec((gap(), op()), 1..40)
}

fn bound() -> impl Strategy<Value = Duration> {
    prop_oneof![
        Just(Duration::ZERO),
        Just(Duration::from_nanos(1)),
        Just(BOUND),
    ]
}

/// An order not ours placed at `placed`: whether it is still open at the venue, and whether a
/// stream event or a snapshot row has shown it.
#[derive(Debug)]
struct Theirs {
    placed: u64,
    open: bool,
    shown: bool,
}

/// An order event of the order not ours under `v`, in `state`.
fn theirs_event(v: &str, state: VenueOrderState) -> OrderUpdate {
    OrderUpdate {
        cid: Some(CidMatch::Foreign(THEIRS)),
        vid: Some(vid(v)),
        inst: INST,
        side: Side::Buy,
        state,
        cum_filled: lots(0),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    }
}

/// The order not ours under `v` as a snapshot row shows it.
fn theirs_row(v: &str) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: Some(CidMatch::Foreign(THEIRS)),
        ..ours(cid(), v)
    }
}

/// Fixed cases and seed, so the check and its coverage are the same on every run and machine
/// (decision 0037); a failure names its minimal case.
fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 512,
        rng_seed: RngSeed::Fixed(0x0165_0001),
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(config())]

    /// The stream is up from each live report to the next end or drop, and shows every order
    /// placed while it is up, and each such order's end; a snapshot requested at R lists every
    /// order still open that was placed at least the bound before R, from a trustworthy source,
    /// and nothing from one that can be stale. While every drop was followed by an end or a
    /// later report the registry kept, no instrument cancel-all is built while an order not ours
    /// is open, and the account is never viewed while an open one is shown by no source; the
    /// view is always exactly the record's rule, and a cancel-all built before an end, or
    /// before a later report that cleared the view, is refused at submit: for the order not
    /// ours seen on its market since, checked first, or else for the end.
    #[test]
    fn no_cancel_all_reaches_an_order_no_source_showed(
        bound in bound(),
        steps in timeline(),
    ) {
        let caps = venue_with(bound);
        let low = OrderCaps {
            snapshot_source: SnapshotSource::Untrustworthy,
            ..caps.clone()
        };
        let mut reg = armed(&caps);
        let mut now = 0u64;
        let mut up = false;
        // Whether the stream went down with no end reported, and no report the registry kept
        // has come since.
        let mut unreported = false;
        let mut theirs: BTreeMap<String, Theirs> = BTreeMap::new();
        let mut ingest = 1u64;
        // The model's latest end, its live report since, and whether the account is viewed.
        let mut ended: Option<u64> = None;
        let mut live: Option<u64> = None;
        let mut viewed = false;
        // Every cancel-all built, handed over.
        let mut built: Vec<Built> = Vec::new();
        for (gap, op) in steps {
            now += gap;
            match op {
                Op::End => {
                    reg.order_entry_epoch_ended(MonoNs(now));
                    up = false;
                    unreported = false;
                    ended = Some(ended.map_or(now, |e| e.max(now)));
                    live = None;
                    viewed = false;
                    for b in &mut built {
                        b.voided = true;
                    }
                }
                Op::Drop => {
                    up = false;
                    unreported = true;
                }
                Op::Live => {
                    reg.order_entry_stream_live(MonoNs(now));
                    up = true;
                    // A report at or before the latest end, or the report kept, changes nothing.
                    let kept = !ended.is_some_and(|e| now <= e) && !live.is_some_and(|l| now <= l);
                    if kept {
                        unreported = false;
                        if viewed {
                            for b in &mut built {
                                b.voided = true;
                            }
                        }
                        live = Some(now);
                        viewed = false;
                    }
                }
                Op::Resync { .. } | Op::AtBound { .. } | Op::OnDemand { .. } => {
                    let on_demand = matches!(op, Op::OnDemand { .. });
                    let (at, trustworthy) = match op {
                        Op::Resync { back, trustworthy } => (now.saturating_sub(back), trustworthy),
                        Op::AtBound { delta, trustworthy } | Op::OnDemand { delta, trustworthy } => {
                            let at = live.map_or(now, |l| {
                                (l + bound_ns(bound)).saturating_add_signed(delta)
                            });
                            now = now.max(at);
                            (at, trustworthy)
                        }
                        _ => unreachable!(),
                    };
                    let rows: Vec<VenueOrderSnapshot> = if trustworthy {
                        theirs
                            .iter_mut()
                            .filter(|(_, o)| o.open && o.placed + bound_ns(bound) <= at)
                            .map(|(v, o)| {
                                o.shown = true;
                                theirs_row(v)
                            })
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let source = if trustworthy { &caps } else { &low };
                    if !rows.is_empty() {
                        for b in &mut built {
                            b.seen = true;
                        }
                    }
                    if on_demand {
                        resync_on_demand(&mut reg, source, at, rows);
                    } else {
                        resync(&mut reg, source, at, rows);
                        if trustworthy && live.is_some_and(|l| at >= l + bound_ns(bound)) {
                            viewed = true;
                        }
                    }
                }
                Op::Place => {
                    let v = format!("theirs-{}", theirs.len());
                    if up {
                        let u = theirs_event(&v, VenueOrderState::Open);
                        reg.apply_update(&u, OrderKey { venue: None, ingest });
                        ingest += 1;
                        for b in &mut built {
                            b.seen = true;
                        }
                    }
                    theirs.insert(v, Theirs { placed: now, open: true, shown: up });
                }
                Op::Gone(n) => {
                    let count = theirs.len().max(1);
                    if let Some((v, o)) = theirs.iter_mut().nth(n % count) {
                        if o.open && up {
                            let state = VenueOrderState::Canceled(CancelReason::Requested);
                            let u = theirs_event(v, state);
                            reg.apply_update(&u, OrderKey { venue: None, ingest });
                            ingest += 1;
                        }
                        o.open = false;
                    }
                }
                Op::Check => {
                    let view = reg.account_view(&caps);
                    let model = if viewed {
                        AccountView::Viewed
                    } else {
                        live.map_or(AccountView::NotLive, |l| {
                            AccountView::From(MonoNs(l + bound_ns(bound)))
                        })
                    };
                    prop_assert_eq!(view, model);
                    let unseen = theirs.values().filter(|o| o.open && !o.shown).count();
                    if view == AccountView::Viewed && !unreported {
                        prop_assert_eq!(unseen, 0, "viewed with orders no source showed");
                    }
                    if let CancelEverything::CancelAll { command, .. } =
                        reg.cancel_everything(INST, &caps)
                    {
                        prop_assert_eq!(view, AccountView::Viewed);
                        let open = theirs.values().filter(|o| o.open).count();
                        if !unreported {
                            prop_assert_eq!(open, 0, "a cancel-all beside an order not ours");
                        }
                        let handed = reg.authorize(arm::TEST_ACCT, command).unwrap().hand_over();
                        built.push(Built { handed, voided: false, seen: false });
                    }
                }
            }
            for b in &built {
                let expected = if b.seen {
                    Err(StaleAuthorization::ForeignSeen(INST))
                } else if b.voided {
                    Err(StaleAuthorization::EpochEnded(INST))
                } else {
                    Ok(())
                };
                prop_assert_eq!(b.handed.check_at_submit(), expected);
            }
        }
    }
}

/// An instrument cancel-all the oracle built, handed to a gateway: whether an end, or a later
/// live report that cleared the view, voided it since, and whether an order not ours was shown
/// open on its market since.
struct Built {
    handed: Handed,
    voided: bool,
    seen: bool,
}

/// `bound` in nanoseconds; every bound the oracle draws fits.
fn bound_ns(bound: Duration) -> u64 {
    u64::try_from(bound.as_nanos()).unwrap()
}
