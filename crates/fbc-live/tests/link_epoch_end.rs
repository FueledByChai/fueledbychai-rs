//! The link (`fbc_live::link`) reports each order-entry connection epoch's end to the
//! account's fbc-oms registry (FBC-9svb), at the ended epoch's last envelope's `recv_mono`, so
//! the registry builds no instrument cancel-all until the stream is reported live again and a
//! trustworthy resync requested at least the venue's lag bound after that report (decision
//! 0165). The handler is driven here as an order-entry session drives it: every envelope of an
//! epoch, in ingest order, then the epoch's end, then the next epoch's envelopes. On a market
//! the link's registry holds armed, the kill switch's cancel everything is then explicit from
//! the end until the next epoch's resync. On a session of several connections, the end reported
//! is the last envelope of any of them. An instrument cancel-all built before the end the glue
//! reports is refused at submit after it, and one built after the next epoch's resync passes
//! (decision 0161). Moved from fbc-examples with the link (decision 0155 item 9), on the
//! conformance toy's caps in place of Paradex's.
//!
//! The link reports the account's private stream live at each `Conn { Authenticated }`, the
//! latest counting, and takes a resync's `requested_at` from the order connection's
//! authentication, the lowest connection number it holds open, whichever input carries the
//! resync (decision 0165 item 5). On the toy's zero lag bound the epoch's own resync views the
//! account's open orders; on a bound of 250 ms set here, as `toy_caps_audit.rs` sets one, none
//! does, so the cancel everything stays explicit after the start, after an end and after the
//! next epoch. On a session of two connections it fails closed: a resync taken before the other
//! connection's authentication views nothing, and that authentication clears a view and voids a
//! cancel-all built under it (decision 0165 item 3).

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fbc_core::{
    AccountKey, AccountLease, CancelScope, ConnKey, ConnState, Envelope, ExchTsKind, ExecEvent,
    InstrumentId, Lots, MarketLease, MonoNs, OrderCaps, Stamp, StreamId, VenueCommand, WallNs,
    dispatch_market_data,
};
use fbc_live::link::{Link, LinkHandler, Note};
use fbc_oms::{
    AccountView, CancelAllRefusal, CancelEverything, FillLedger, LadderConfig, LeaseKeys, Leases,
    LedgerConfig, MarketCapsConfig, PermittedCommand, PreTradeCaps, Registry, StaleAuthorization,
};
use fbc_runtime::ExecHandler;

/// The conformance toy's order caps, whose snapshot is trustworthy and whose nonces are per
/// account.
fn order_caps() -> OrderCaps {
    fbc_conformance::toy::caps().exec.unwrap().order
}

/// The toy's lag bound replaced by one of 250 ms, as `toy_caps_audit.rs` sets one: a snapshot
/// may miss an order sent up to 250 ms before it was requested.
const LAG: Duration = Duration::from_millis(250);

/// The toy's order caps with the lag bound [`LAG`].
fn lagging() -> OrderCaps {
    OrderCaps {
        snapshot_lag_bound: LAG,
        ..order_caps()
    }
}

/// `at` plus [`LAG`], in nanoseconds.
fn lag_after(at: u64) -> MonoNs {
    MonoNs(at + u64::try_from(LAG.as_nanos()).unwrap())
}

/// The glue over a fresh registry under the toy's order caps.
fn handler() -> LinkHandler {
    handler_over(Registry::new())
}

/// The glue over `reg` under the toy's order caps, waking nobody.
fn handler_over(reg: Registry) -> LinkHandler {
    handler_over_with(reg, order_caps())
}

/// The glue over `reg` under `caps`, waking nobody.
fn handler_over_with(reg: Registry, caps: OrderCaps) -> LinkHandler {
    let ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap();
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    LinkHandler {
        link: Rc::new(RefCell::new(Link::new(reg, ledger, caps, ladder))),
        wake: Box::new(|| {}),
    }
}

/// Connection 0's epoch `epoch`.
fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: 0, epoch }
}

/// `body`, the `seq`th input of the shard, received at `at` on connection 0's epoch `epoch`.
fn env(seq: u64, epoch: u32, at: u64, body: ExecEvent) -> Envelope<ExecEvent> {
    env_on(seq, key(epoch), at, body)
}

/// `body`, the `seq`th input of the shard, received at `at` on `conn`.
fn env_on(seq: u64, conn: ConnKey, at: u64, body: ExecEvent) -> Envelope<ExecEvent> {
    Envelope {
        stamp: Stamp {
            ingest_seq: seq,
            kernel_rx: None,
            recv_mono: MonoNs(at),
            recv_wall: WallNs(i64::try_from(at).unwrap()),
            conn,
        },
        exch_ts: None,
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: None,
        body,
    }
}

fn conn(state: ConnState) -> ExecEvent {
    ExecEvent::Conn {
        stream: StreamId(0),
        state,
    }
}

/// Hands `h` one epoch as a session does: connecting at `at`, open, authenticated and a resync
/// of nothing answered, one event every 10 ns from `at`, starting at ingest sequence `seq`.
/// Returns the last envelope's receive time.
fn epoch(h: &mut LinkHandler, seq: u64, epoch: u32, at: u64) -> MonoNs {
    let bodies = [
        conn(ConnState::Connecting),
        conn(ConnState::Open),
        conn(ConnState::Authenticated),
        ExecEvent::ResyncBegin {
            watermark: WallNs(i64::try_from(at).unwrap()),
        },
        ExecEvent::ResyncEnd,
    ];
    let mut last = MonoNs(0);
    for (n, body) in (0u64..).zip(bodies) {
        last = MonoNs(at + 10 * n);
        h.on_exec(env(seq + n, epoch, last.0, body));
    }
    last
}

/// The registry's latest order-entry epoch end.
fn end_of(h: &LinkHandler) -> Option<MonoNs> {
    h.link.borrow().registry().order_entry_epoch_end()
}

/// The `requested_at` of each resync the glue applied, in order.
fn requested(h: &LinkHandler) -> Vec<MonoNs> {
    h.link
        .borrow()
        .notes()
        .iter()
        .filter_map(|n| match n {
            Note::Resynced { snapshot, .. } => Some(snapshot.requested_at),
            _ => None,
        })
        .collect()
}

#[test]
fn the_glue_reports_each_order_entry_epoch_end_to_the_registry_at_the_ended_epochs_last_envelope() {
    let mut h = handler();
    assert_eq!(end_of(&h), None);

    // An epoch that ends before the session handed any envelope: the clock's origin.
    h.on_epoch_end(key(0));
    assert_eq!(end_of(&h), Some(MonoNs(0)));

    // The next epoch's events move nothing until it ends; its end is its last envelope's.
    let first = epoch(&mut h, 0, 1, 1_000);
    assert_eq!(first, MonoNs(1_040));
    assert_eq!(end_of(&h), Some(MonoNs(0)));
    h.on_epoch_end(key(1));
    assert_eq!(end_of(&h), Some(first));

    // And again for the epoch after it.
    let second = epoch(&mut h, 5, 2, 2_000);
    assert_eq!(end_of(&h), Some(first));
    h.on_epoch_end(key(2));
    assert_eq!(end_of(&h), Some(second));

    // Each epoch's resync was requested at its authentication, so the one after an end is
    // requested after it: the registry views the account's open orders again from it.
    assert_eq!(requested(&h), vec![MonoNs(1_020), MonoNs(2_020)]);
    assert!(MonoNs(2_020) > first);

    // Every end is still noted for the driver, once each.
    let ends: Vec<ConnKey> = h
        .link
        .borrow()
        .notes()
        .iter()
        .filter_map(|n| match n {
            Note::EpochEnd { key, .. } => Some(*key),
            _ => None,
        })
        .collect();
    assert_eq!(ends, vec![key(0), key(1), key(2)]);
}

/// The market the armed case holds.
const INST: InstrumentId = InstrumentId::new(1);

/// The account the armed case's authorizations are for: the link's registry is bound to none,
/// so it authorizes for any.
const ACCT: AccountKey = AccountKey::new(1);

/// A lease directory of this test's own, removed when it is dropped.
struct LeaseDir(PathBuf);

impl LeaseDir {
    fn new() -> LeaseDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "fbc-link-epoch-end-test-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        LeaseDir(dir)
    }
}

impl Drop for LeaseDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The kill switch's cancel everything for `INST` on the link's registry, under the link's
/// toy order caps: the refusal that kept it explicit, or `None` for an instrument cancel-all.
fn refusal(h: &LinkHandler) -> Option<CancelAllRefusal> {
    refusal_under(h, &order_caps())
}

/// [`refusal`] under `caps`.
fn refusal_under(h: &LinkHandler, caps: &OrderCaps) -> Option<CancelAllRefusal> {
    match h.link.borrow_mut().reg().cancel_everything(INST, caps) {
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

/// The kill switch's cancel everything for `INST`, under the toy's caps: its instrument
/// cancel-all, or why none was built.
fn built(h: &LinkHandler) -> Result<PermittedCommand, CancelAllRefusal> {
    match h
        .link
        .borrow_mut()
        .reg()
        .cancel_everything(INST, &order_caps())
    {
        CancelEverything::CancelAll { command, .. } => Ok(command),
        CancelEverything::Explicit { why, .. } => Err(why),
    }
}

/// The glue over a registry named for a test account on the toy, `INST` armed after the first
/// epoch with its leases taken in `dir`, and the kill switch's cancel everything a cancel-all.
fn armed(dir: &LeaseDir) -> LinkHandler {
    let h = armed_with(dir, order_caps());
    assert_eq!(refusal(&h), None);
    h
}

/// The glue over a registry named for a test account on the toy, under `caps`, `INST` armed
/// after the first epoch with its leases taken in `dir`.
fn armed_with(dir: &LeaseDir, caps: OrderCaps) -> LinkHandler {
    // A registry named for a test account on the toy, `INST` its one market under test caps,
    // whose nonces need the account lease too.
    let toy = fbc_conformance::toy::caps();
    let symbol =
        dispatch_market_data(&toy, |s| s.venue_symbol(fbc_conformance::toy::SYMBOL_A)).unwrap();
    let keys = LeaseKeys::new("toy", "test-acct", &caps).with_market(INST, symbol.clone());
    let config = MarketCapsConfig {
        inventory: Lots::new(10),
        resting: Lots::new(10),
    };
    let market = PreTradeCaps::new().with_market(INST, config).unwrap();
    let reg = Registry::with_caps(market).with_lease_keys(keys);
    let mut h = handler_over_with(reg, caps);

    // The first epoch's trustworthy resync seeds `INST` flat and, on a zero lag bound, views the
    // account's open orders; the owner's Start arms it under its market lease and the account
    // lease.
    epoch(&mut h, 0, 0, 1_000);
    let lease = MarketLease::acquire(&dir.0, "toy", "test-acct", &symbol).unwrap();
    let acct = AccountLease::acquire(&dir.0, "toy", "test-acct").unwrap();
    h.link
        .borrow_mut()
        .reg()
        .start(INST, Leases::market(lease).with_account(acct))
        .unwrap();
    h
}

#[test]
fn on_an_armed_market_the_glues_epoch_end_keeps_the_cancel_everything_explicit_until_a_resync() {
    let dir = LeaseDir::new();
    let mut h = armed(&dir);

    // The connection ends: an order of another engine may have been placed while it was down,
    // so the cancel everything is explicit, and stays so until the next epoch's resync.
    h.on_epoch_end(key(0));
    assert_eq!(refusal(&h), Some(CancelAllRefusal::NotViewed));
    for (n, body) in (5u64..).zip([
        conn(ConnState::Connecting),
        conn(ConnState::Open),
        conn(ConnState::Authenticated),
        ExecEvent::ResyncBegin {
            watermark: WallNs(2_000),
        },
    ]) {
        h.on_exec(env(n, 1, 2_000 + 10 * (n - 5), body));
        assert_eq!(refusal(&h), Some(CancelAllRefusal::NotViewed));
    }
    h.on_exec(env(9, 1, 2_040, ExecEvent::ResyncEnd));
    assert_eq!(refusal(&h), None);

    // The next end takes it away again.
    h.on_epoch_end(key(1));
    assert_eq!(refusal(&h), Some(CancelAllRefusal::NotViewed));
}

#[test]
fn the_glues_epoch_end_refuses_at_submit_a_cancel_all_authorized_before_it() {
    let dir = LeaseDir::new();
    let mut h = armed(&dir);
    let held = built(&h).unwrap();
    let held = h.link.borrow_mut().reg().authorize(ACCT, held).unwrap();

    // The end the glue reports voids it, and the cancel everything is explicit until the next
    // epoch's resync (decision 0161).
    h.on_epoch_end(key(0));
    assert_eq!(
        held.hand_over().check_at_submit(),
        Err(StaleAuthorization::EpochEnded(INST))
    );
    assert_eq!(built(&h).err(), Some(CancelAllRefusal::NotViewed));

    // The next epoch's resync is requested at 2 020, after the end at 1 040: one built after it
    // passes.
    epoch(&mut h, 5, 1, 2_000);
    let after = built(&h).unwrap();
    let after = h.link.borrow_mut().reg().authorize(ACCT, after).unwrap();
    assert_eq!(after.hand_over().check_at_submit(), Ok(()));
}

#[test]
fn on_a_session_of_two_connections_the_glue_reports_the_last_envelope_of_either() {
    let mut h = handler();
    let (zero, one) = (ConnKey { conn: 0, epoch: 0 }, ConnKey { conn: 1, epoch: 0 });

    // Connection 0's epoch, then an envelope of connection 1 received after its last.
    let last = epoch(&mut h, 0, 0, 1_000);
    assert_eq!(last, MonoNs(1_040));
    h.on_exec(env_on(5, one, 1_500, conn(ConnState::Open)));

    // Connection 0's end is reported at connection 1's later envelope: never earlier than its
    // own last.
    h.on_epoch_end(zero);
    assert_eq!(end_of(&h), Some(MonoNs(1_500)));

    // Connection 1's end, with nothing since, at the same instant.
    h.on_epoch_end(one);
    assert_eq!(end_of(&h), Some(MonoNs(1_500)));
}

/// The registry's view of the account's open orders under `caps`.
fn view(h: &LinkHandler, caps: &OrderCaps) -> AccountView {
    h.link.borrow().registry().account_view(caps)
}

#[test]
fn the_glue_reports_the_stream_live_at_each_authentication() {
    // On a lag bound of 250 ms: each epoch's authentication is its live report, from which a
    // resync requested the bound later would view the account; the epoch's own, requested at the
    // authentication, does not.
    let mut h = handler_over_with(Registry::new(), lagging());
    assert_eq!(view(&h, &lagging()), AccountView::NotLive);
    epoch(&mut h, 0, 0, 1_000);
    assert_eq!(requested(&h), vec![MonoNs(1_020)]);
    assert_eq!(view(&h, &lagging()), AccountView::From(lag_after(1_020)));
    h.on_epoch_end(key(0));
    assert_eq!(view(&h, &lagging()), AccountView::NotLive);
    epoch(&mut h, 5, 1, 2_000);
    assert_eq!(view(&h, &lagging()), AccountView::From(lag_after(2_020)));

    // On the toy's zero bound, the epoch's own resync views it, after each end too.
    let mut h = handler();
    epoch(&mut h, 0, 0, 1_000);
    assert_eq!(view(&h, &order_caps()), AccountView::Viewed);
    h.on_epoch_end(key(0));
    assert_eq!(view(&h, &order_caps()), AccountView::NotLive);
    epoch(&mut h, 5, 1, 2_000);
    assert_eq!(view(&h, &order_caps()), AccountView::Viewed);
}

#[test]
fn on_a_lagging_venue_no_resync_the_session_asks_views_the_account() {
    // Decision 0165 item 7: with the resync requested at the live report, the cancel everything
    // stays explicit after the start, after an end and after the next epoch.
    let dir = LeaseDir::new();
    let mut h = armed_with(&dir, lagging());
    let not_viewed = Some(CancelAllRefusal::NotViewed);
    assert_eq!(refusal_under(&h, &lagging()), not_viewed);
    h.on_epoch_end(key(0));
    assert_eq!(refusal_under(&h, &lagging()), not_viewed);
    epoch(&mut h, 5, 1, 2_000);
    assert_eq!(refusal_under(&h, &lagging()), not_viewed);
    assert_eq!(view(&h, &lagging()), AccountView::From(lag_after(2_020)));
}

/// Hands `h` an authentication on `on` received at `at`, the `seq`th input of the shard.
fn authenticated(h: &mut LinkHandler, seq: u64, on: ConnKey, at: u64) {
    h.on_exec(env_on(seq, on, at, conn(ConnState::Authenticated)));
}

/// Hands `h` a resync of nothing on `on`, begun at `at` and ended 10 ns later, from the `seq`th
/// input of the shard.
fn resynced_on(h: &mut LinkHandler, seq: u64, on: ConnKey, at: u64) {
    let begin = ExecEvent::ResyncBegin {
        watermark: WallNs(i64::try_from(at).unwrap()),
    };
    h.on_exec(env_on(seq, on, at, begin));
    h.on_exec(env_on(seq + 1, on, at + 10, ExecEvent::ResyncEnd));
}

#[test]
fn on_a_session_of_two_connections_the_view_fails_closed() {
    let (zero, one) = (ConnKey { conn: 0, epoch: 0 }, ConnKey { conn: 1, epoch: 0 });

    // A lagging venue: connection 0 authenticated at 1 000, connection 1 at 1 005, and the
    // resync of connection 0's epoch requested at the earlier, the latest report counting.
    let mut h = handler_over_with(Registry::new(), lagging());
    authenticated(&mut h, 0, zero, 1_000);
    authenticated(&mut h, 1, one, 1_005);
    resynced_on(&mut h, 2, zero, 1_010);
    assert_eq!(requested(&h), vec![MonoNs(1_000)]);
    assert_eq!(view(&h, &lagging()), AccountView::From(lag_after(1_005)));

    // On the zero bound, connection 1 authenticating before connection 0's resync: requested at
    // 1 000, before the report at 1 005, so nothing is viewed.
    let mut h = handler();
    authenticated(&mut h, 0, zero, 1_000);
    authenticated(&mut h, 1, one, 1_005);
    resynced_on(&mut h, 2, zero, 1_010);
    assert_eq!(view(&h, &order_caps()), AccountView::From(MonoNs(1_005)));

    // A resync begun on connection 1's input is the order connection's too: requested at
    // connection 0's authentication, not at the later one of the input that carried it.
    let mut h = handler();
    authenticated(&mut h, 0, zero, 1_000);
    authenticated(&mut h, 1, one, 1_005);
    resynced_on(&mut h, 2, one, 1_010);
    assert_eq!(requested(&h), vec![MonoNs(1_000)]);

    // Once connection 0's epoch ends, the next resync is requested at its next epoch's
    // authentication, the order connection's own and the latest report, never at connection
    // 1's older one: on the zero bound it views the account, both streams live since 2 000
    // (decision 0165 item 5; item 6 keeps its other uses on the asking socket's authentication).
    h.on_epoch_end(zero);
    let next = ConnKey { conn: 0, epoch: 1 };
    authenticated(&mut h, 4, next, 2_000);
    resynced_on(&mut h, 5, next, 2_010);
    assert_eq!(requested(&h), vec![MonoNs(1_000), MonoNs(2_000)]);
    assert_eq!(view(&h, &order_caps()), AccountView::Viewed);
}

#[test]
fn the_resync_is_requested_at_the_order_connections_own_authentication() {
    let (zero, one) = (ConnKey { conn: 0, epoch: 0 }, ConnKey { conn: 1, epoch: 0 });

    // Connection 1 authenticated first, at 995: the resync is requested at connection 0's own
    // authentication (decision 0165 item 5), the latest report, so on the zero bound it views
    // the account and on the lagging venue it is the bound short.
    let mut h = handler();
    authenticated(&mut h, 0, one, 995);
    authenticated(&mut h, 1, zero, 1_000);
    resynced_on(&mut h, 2, zero, 1_010);
    assert_eq!(requested(&h), vec![MonoNs(1_000)]);
    assert_eq!(view(&h, &order_caps()), AccountView::Viewed);
    let mut h = handler_over_with(Registry::new(), lagging());
    authenticated(&mut h, 0, one, 995);
    authenticated(&mut h, 1, zero, 1_000);
    resynced_on(&mut h, 2, zero, 1_010);
    assert_eq!(requested(&h), vec![MonoNs(1_000)]);
    assert_eq!(view(&h, &lagging()), AccountView::From(lag_after(1_000)));
}

#[test]
fn another_connections_later_authentication_voids_a_cancel_all_built_under_the_view() {
    // On the zero bound, viewed from connection 0's epoch, which [`armed`] hands it; connection
    // 1 first authenticates after the resync (decision 0165 item 3).
    let dir = LeaseDir::new();
    let mut h = armed(&dir);
    let held = built(&h).unwrap();
    let held = h.link.borrow_mut().reg().authorize(ACCT, held).unwrap();
    authenticated(&mut h, 5, ConnKey { conn: 1, epoch: 0 }, 1_500);
    assert_eq!(view(&h, &order_caps()), AccountView::From(MonoNs(1_500)));
    assert_eq!(built(&h).err(), Some(CancelAllRefusal::NotViewed));
    assert_eq!(
        held.hand_over().check_at_submit(),
        Err(StaleAuthorization::EpochEnded(INST))
    );
}
