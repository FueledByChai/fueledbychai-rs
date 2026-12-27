//! FBC-l0y7: `Link::markets_filled` and `Link::take_markets_filled` hand the consumer the markets
//! a fill moved, so it runs fbc-oms's `ExecutionPlanner::on_fill` on those markets alone
//! (decisions 0168 item 2, 0106 rule 6 and 0120). An order's fill, a venue-initiated fill, every
//! other fill the registry counts, an order update reporting a fill before its fill event and a
//! ladder query's answer reporting one each name the market they moved, each market once, in the
//! order first moved, until a take; a flagged, duplicate or refused fill, a resync's rows and an
//! update or answer raising no fill name none; and a consumer that runs `on_fill` in Exit on the
//! markets handed, and on no other, gets decision 0168's cancel of the order a venue's
//! liquidation left past the position, and none on the other market. Written in `paths.rs`'s
//! style: a session on the conformance toy, never run, its submissions queued, the test handing
//! the link what the session would report.

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fbc_conformance::toy::{
    EXEC_URL_KEY, INST_A, INST_B, OWN_NS, REST_URL_KEY, SYMBOL_A, SYMBOL_B, ToyFactory,
};
use fbc_core::{
    AccountKey, AccountLease, AckLevel, AssetSym, Bps, CancelReason, Channel, CidMatch, CidMint,
    ClientOrderId, ConnKey, ConnState, EncodeCtx, EncodeReceipt, Envelope, ExchNs, ExchTsKind,
    ExecEvent, FillEvent, FillIdent, FillOrigin, InstrumentId, ItemRef, Liquidity3, Lots,
    MarketLease, MonoNs, Namespace, NamespaceLease, NewOrder, NonceBlock, NonceSource, OrderCaps,
    OrderKind, OrderRef, OrderUpdate, PxExact, QueryAnswer, RpcId, Secrets, Side, SignedLots,
    Stamp, StreamId, SubmitHandle, SubmitOutcome, Ticks, Tif, TradingStatus, VenueCaps,
    VenueConfig, VenueFactory, VenueFillKind, VenueMode, VenueOrderId, VenueOrderSnapshot,
    VenueOrderState, WallNs, dispatch_market_data,
};
use fbc_live::link::{LadderNote, Link, LinkHandler, Note};
use fbc_oms::{
    Applied, Batching, DesiredBook, DesiredQuote, EntryState, ExecutionPlanner, ExitKind,
    FillLedger, Intent, LadderConfig, LadderResolution, LeaseKeys, Leases, LedgerConfig,
    MarketCapsConfig, OrdState, PlanVenue, PlannerConfig, PreTradeCaps, RateView, ReduceFallback,
    Registry, Routed, Stage,
};
use fbc_runtime::{
    Connector, ExecControl, ExecOrders, ExecSession, ExecSessionConfig, InFlight, IngestClock,
    ProxyConfig, RateLimiter, ReconnectPacing, ReservedBound, ResyncDeadline, RpcIds,
    SafetyReserve, WriteStall,
};

static TOY: ToyFactory = ToyFactory;

/// The account the session trades and the registry authorizes for.
const ACCT: AccountKey = AccountKey::new(1);

const KEY: ConnKey = ConnKey { conn: 0, epoch: 0 };

/// The toy's capabilities.
fn toy() -> VenueCaps {
    fbc_conformance::toy::caps()
}

/// The toy's order caps.
fn order_caps() -> OrderCaps {
    toy().exec.unwrap().order
}

/// A directory removed when it is dropped.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-live-fill-markets-test-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The session's nonce source: never asked, since the session is never run.
struct Unasked;

impl NonceSource for Unasked {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        NonceBlock::consecutive(1, len).unwrap()
    }
}

/// An order-entry session on the toy for `ACCT`, handing its events to `handler`, never run:
/// its URLs are loopback ports nothing listens on.
fn session(handler: LinkHandler) -> (ExecSession<LinkHandler>, ExecControl) {
    let mut cfg = VenueConfig::new();
    cfg.insert(EXEC_URL_KEY, "ws://127.0.0.1:9/");
    cfg.insert(REST_URL_KEY, "http://127.0.0.1:9");
    let limits = TOY.caps(&cfg).unwrap().limits;
    let ms = Duration::from_millis;
    let config = ExecSessionConfig {
        venue: &TOY,
        cfg,
        creds: Secrets::new(),
        acct: ACCT,
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: RpcIds::default(),
        ns: OWN_NS,
        specs: fbc_conformance::toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(ms(10), ms(100), 1, Duration::from_secs(60), ms(5_000))
            .unwrap(),
        clock: IngestClock::new(),
        nonces: Box::new(Unasked),
        nonce_source: fbc_journal::NonceSourceId(1),
        conn: 0,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
        resync_deadline: ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 4096,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: ReservedBound::new(64, 64).unwrap(),
        in_flight: InFlight::new(ReservedBound::new(64, 64).unwrap()),
    };
    ExecSession::new(config, handler).unwrap()
}

/// A link over `reg` under the toy's order caps.
fn link_over(reg: Registry) -> Link {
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
    Link::new(reg, ledger, order_caps(), ladder)
}

/// A registry for `ACCT` on the toy, `INST_A` and `INST_B` its markets, each under caps of 10
/// lots, its market and account lease names "toy".
fn registry() -> Registry {
    let toy = toy();
    let symbol = |sym| dispatch_market_data(&toy, |s| s.venue_symbol(sym)).unwrap();
    let keys = LeaseKeys::new("toy", "test-acct", &order_caps())
        .with_market(INST_A, symbol(SYMBOL_A))
        .with_market(INST_B, symbol(SYMBOL_B));
    let config = MarketCapsConfig {
        inventory: Lots::new(10),
        resting: Lots::new(10),
    };
    let market = PreTradeCaps::new()
        .with_market(INST_A, config)
        .unwrap()
        .with_market(INST_B, config)
        .unwrap();
    Registry::with_caps(market).with_lease_keys(keys)
}

/// The venue facts of a planner pass: the account and the market in Normal mode, trading, no
/// rate scope tracked and one order per command.
fn plan_venue(caps: &OrderCaps) -> PlanVenue<'_> {
    PlanVenue {
        caps,
        account_mode: VenueMode::Normal,
        market_mode: VenueMode::Normal,
        status: TradingStatus::Trading,
        rates: RateView::new(Vec::new()),
        batching: Batching::One,
    }
}

/// `body`, the `seq`th input, received at `at` on connection 0's first epoch.
fn env(seq: u64, at: u64, body: ExecEvent) -> Envelope<ExecEvent> {
    Envelope {
        stamp: Stamp {
            ingest_seq: seq,
            kernel_rx: None,
            recv_mono: MonoNs(at),
            recv_wall: WallNs(i64::try_from(at).unwrap()),
            conn: KEY,
        },
        exch_ts: Some(ExchNs(i64::try_from(at).unwrap())),
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: Some(seq),
        body,
    }
}

fn conn(state: ConnState) -> ExecEvent {
    ExecEvent::Conn {
        stream: StreamId(0),
        state,
    }
}

/// A venue order id, built as a codec builds one: through the decode scope.
fn vid(text: &str) -> VenueOrderId {
    dispatch_market_data(&toy(), |scope| scope.venue_order_id(text)).unwrap()
}

/// Sent, with no nonce named.
fn sent(rpc: RpcId) -> SubmitHandle {
    SubmitHandle {
        rpc,
        receipt: Ok(EncodeReceipt::new()),
    }
}

/// A fill of `qty` lots on `side` of `inst` from `origin`, keyed by the venue's fill id `id`,
/// replayed or not.
fn fill(
    origin: FillOrigin,
    id: &str,
    inst: InstrumentId,
    side: Side,
    qty: i64,
    replay: bool,
) -> ExecEvent {
    let caps = toy();
    ExecEvent::Fill(FillEvent {
        ident: FillIdent::Venue {
            fill: dispatch_market_data(&caps, |s| s.fill_id(id)).unwrap(),
            vid: None,
            cum_after: None,
        },
        origin,
        inst,
        side,
        qty: Lots::new(qty).unwrap(),
        liquidity: Liquidity3::Unknown,
        fee: dispatch_market_data(&caps, |s| s.fee(0, AssetSym::new("USDC").unwrap())).unwrap(),
        realized_pnl: None,
        realized_funding: None,
        replay,
    })
}

/// An execution of the order `cid` names, at 100 ticks.
fn of_order(cid: Option<CidMatch>) -> FillOrigin {
    FillOrigin::Order {
        cid,
        px: Ticks(100),
    }
}

/// A change the venue made itself of `kind`, at the exact price of `px`.
fn by_venue(kind: VenueFillKind, px: i64) -> FillOrigin {
    FillOrigin::Venue {
        kind,
        px: PxExact::new(px, 0),
    }
}

/// `fill`, a fill, naming the venue order `v` too.
fn naming(fill: ExecEvent, v: &str) -> ExecEvent {
    let ExecEvent::Fill(mut f) = fill else {
        return fill;
    };
    if let FillIdent::Venue { vid: named, .. } = &mut f.ident {
        *named = Some(vid(v));
    }
    ExecEvent::Fill(f)
}

/// A post-only buy or sell of `qty` lots on `side` of `inst` at 100 ticks, our order `cid`.
fn new_order(cid: ClientOrderId, inst: InstrumentId, side: Side, qty: i64) -> NewOrder {
    NewOrder {
        cid,
        inst,
        side,
        kind: OrderKind::Limit { px: Ticks(100) },
        qty: Lots::new(qty).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// An order event showing the order of venue id `v` (none when `None`), naming `cid`, `state`
/// on `side` of `inst`, of `qty` lots in all, `cum` of them filled.
fn update(
    cid: Option<CidMatch>,
    v: Option<&str>,
    (inst, side): (InstrumentId, Side),
    state: VenueOrderState,
    cum: i64,
    qty: i64,
) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid,
        vid: v.map(vid),
        inst,
        side,
        state,
        cum_filled: Lots::new(cum).unwrap(),
        px: None,
        qty: Some(Lots::new(qty).unwrap()),
        post_only: None,
        reduce_only: None,
    })
}

/// An order event showing the order of venue id `v`, naming `cid`, open on `side` of `inst`, of
/// `qty` lots in all, `cum` of them filled.
fn open(
    cid: Option<CidMatch>,
    v: &str,
    inst: InstrumentId,
    side: Side,
    cum: i64,
    qty: i64,
) -> ExecEvent {
    update(cid, Some(v), (inst, side), VenueOrderState::Open, cum, qty)
}

/// Request `rpc`'s one item accepted at Final: our order `cid`, as venue order `v`.
fn accepted(rpc: RpcId, cid: ClientOrderId, v: &str) -> ExecEvent {
    ExecEvent::Outcome {
        rpc,
        item: Some(ItemRef {
            idx: 0,
            cid: Some(cid),
            vid: Some(vid(v)),
        }),
        outcome: SubmitOutcome::Accepted {
            ack: AckLevel::Final,
        },
    }
}

/// Whether the link's last note is a fill, counted as ours when `ours` holds and not otherwise.
fn fill_noted(link: &Link, ours: bool) -> bool {
    matches!(link.notes().last(), Some(Note::Fill { ours: o, .. }) if *o == ours)
}

/// What the link's last note says of a fill: how the registry routed it, or why it was not
/// applied.
fn fill_seen(link: &Link) -> &str {
    match link.notes().last() {
        Some(Note::Fill { seen, .. }) => seen,
        other => panic!("not a fill's note: {other:?}"),
    }
}

/// Sent, the receipt naming `nonce` as the place's placement nonce.
fn sent_naming(rpc: RpcId, nonce: u64) -> SubmitHandle {
    let ctx = EncodeCtx {
        wall: WallNs(0),
        mono: MonoNs(0),
        nonces: NonceBlock::new(vec![nonce]),
    };
    let mut receipt = EncodeReceipt::new();
    receipt.use_nonce(&ctx, 0).unwrap();
    SubmitHandle {
        rpc,
        receipt: Ok(receipt),
    }
}

/// A link over `registry()` beside a session on the toy whose `ExecOrders` it submits through,
/// the leases' directory, and a mint under the toy's own namespace.
struct Rig {
    link: Link,
    orders: ExecOrders,
    mint: CidMint,
    /// The last input's ingest sequence: each input is the next, received 1,000 ns later.
    seq: u64,
    _session: (ExecSession<LinkHandler>, ExecControl),
    dir: Dir,
}

impl Rig {
    /// The link over `registry()`, authenticated, and resynced long `long` lots on `INST_A` and
    /// on `INST_B`; nothing armed.
    fn resynced(long: i64) -> Rig {
        let mut rig = Rig::authenticated();
        rig.resync(long);
        rig
    }

    /// The link over `registry()`, authenticated and not resynced: no market seeded, nothing
    /// armed.
    fn authenticated() -> Rig {
        let dir = Dir::new();
        // The session's own handler holds a link of its own: it is never run, so nothing
        // reaches it.
        let session = session(LinkHandler {
            link: Rc::new(RefCell::new(link_over(Registry::new()))),
            wake: Box::new(|| {}),
        });
        let orders = session.0.orders();
        let lease = NamespaceLease::acquire(&dir.0, ACCT, OWN_NS).unwrap();
        let mint = CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(1_000_000_000));
        let mut rig = Rig {
            link: link_over(registry()),
            orders,
            mint,
            seq: 0,
            _session: session,
            dir,
        };
        rig.feed(conn(ConnState::Open));
        rig.feed(conn(ConnState::Authenticated));
        rig
    }

    /// The epoch's own resync, seeding long `long` lots on `INST_A` and on `INST_B` and showing
    /// no order.
    fn resync(&mut self, long: i64) {
        let watermark = WallNs(i64::try_from(self.seq).unwrap());
        self.feed(ExecEvent::ResyncBegin { watermark });
        for inst in [INST_A, INST_B] {
            self.feed(ExecEvent::ResyncPosition {
                inst,
                qty: SignedLots(long),
                avg_entry: None,
            });
        }
        self.feed(ExecEvent::ResyncEnd);
        assert!(
            matches!(self.link.notes().last(), Some(Note::Resynced { .. })),
            "{:?}",
            self.link.notes().last()
        );
        // A resync's rows name no market.
        assert!(self.link.markets_filled().is_empty());
    }

    /// `body`, the next input, handed to the link as the session would: each later than the
    /// last, so no order event is stale and every fill comes after the resync's request.
    fn feed(&mut self, body: ExecEvent) {
        self.seq += 1;
        let seq = self.seq;
        self.link.on_exec(env(seq, 1_000 * seq, body));
    }

    /// The last input's receive time.
    fn now(&self) -> MonoNs {
        MonoNs(1_000 * self.seq)
    }

    /// The owner's Start on both markets: the market leases, and the account lease the toy's
    /// per-account nonces need once.
    fn start_both(&mut self) {
        let toy = toy();
        let lease = |sym| {
            let symbol = dispatch_market_data(&toy, |s| s.venue_symbol(sym)).unwrap();
            MarketLease::acquire(&self.dir.0, "toy", "test-acct", &symbol).unwrap()
        };
        let (a, b) = (lease(SYMBOL_A), lease(SYMBOL_B));
        let account = AccountLease::acquire(&self.dir.0, "toy", "test-acct").unwrap();
        let reg = self.link.reg();
        reg.start(INST_A, Leases::market(a).with_account(account))
            .unwrap();
        reg.start(INST_B, Leases::market(b)).unwrap();
    }

    /// The owner's Flatten on both markets, already armed: each in Exit.
    fn flatten_both(&mut self) {
        for inst in [INST_A, INST_B] {
            self.link.reg().flatten(inst, Leases::none()).unwrap();
            let state = self.link.registry().entry(inst).state();
            assert_eq!(state, EntryState::Exit(ExitKind::Flatten));
        }
    }

    /// One post-only order of `qty` lots on `side` of `inst` at 100 ticks, authorized and
    /// submitted: its client id and request id.
    fn place(&mut self, inst: InstrumentId, side: Side, qty: i64) -> (ClientOrderId, RpcId) {
        let cid = self.mint.mint().unwrap();
        let new = new_order(cid, inst, side, qty);
        let cmd = self.link.reg().place(new).unwrap();
        let auth = self.link.reg().authorize(ACCT, cmd).unwrap();
        (cid, self.link.submit(&self.orders, auth).unwrap())
    }

    /// Request `rpc` reported sent, our order `cid` in it accepted as venue order `v`, then shown
    /// open as placed, none of it filled.
    fn rest(&mut self, rpc: RpcId, cid: ClientOrderId, v: &str) {
        let placed = self.link.registry().get(cid).unwrap().placed().clone();
        self.link.on_submitted(sent(rpc));
        self.feed(accepted(rpc, cid, v));
        let (ours, qty) = (Some(CidMatch::Ours(cid)), placed.qty.get());
        self.feed(open(ours, v, placed.inst, placed.side, 0, qty));
    }
}

/// An order's fill names the market it moved: a second market's, so the name comes from the
/// fill.
#[test]
fn an_orders_fill_names_its_market() {
    let mut rig = Rig::resynced(0);
    rig.start_both();
    let (b, rpc) = rig.place(INST_B, Side::Buy, 2);
    rig.rest(rpc, b, "v-b");
    assert!(rig.link.markets_filled().is_empty());

    let ours = Some(CidMatch::Ours(b));
    rig.feed(fill(of_order(ours), "f-1", INST_B, Side::Buy, 1, false));
    assert!(fill_noted(&rig.link, true));
    assert_eq!(rig.link.markets_filled(), [INST_B]);
    assert_eq!(rig.link.registry().position(INST_B), Some(SignedLots(1)));
}

/// A venue-initiated fill (decision 0120) names the market it moved, in any state: nothing is
/// armed here.
#[test]
fn a_venue_initiated_fill_names_its_market() {
    let mut rig = Rig::resynced(0);
    let transfer = by_venue(VenueFillKind::Transfer, 100);
    rig.feed(fill(transfer, "t-1", INST_B, Side::Buy, 1, false));
    assert!(fill_noted(&rig.link, false));
    assert_eq!(rig.link.markets_filled(), [INST_B]);
    assert_eq!(rig.link.registry().position(INST_B), Some(SignedLots(1)));
    assert_eq!(rig.link.registry().position(INST_A), Some(SignedLots(0)));
}

/// Every other fill the registry counts names its market too (decision 0168's Context): one of
/// ours on an order it does not hold, counted on the inventory (`OursUntracked`); one of an order
/// it held before the resync that seeded the market and the snapshot did not show, which leaves
/// the position unknown (`Unsettled`), where `on_fill` in Exit cancels every order the planner
/// holds; and one the seed already holds (`InSnapshot`), which costs only the call.
#[test]
fn an_untracked_unsettled_or_in_snapshot_fill_names_its_market() {
    // Not resynced: nothing places the fill against a seed.
    let mut rig = Rig::authenticated();
    let untracked = of_order(Some(CidMatch::Ours(rig.mint.mint().unwrap())));
    rig.feed(fill(untracked, "u-1", INST_B, Side::Buy, 1, false));
    assert!(fill_seen(&rig.link).starts_with("OursUntracked("));
    assert_eq!(rig.link.markets_filled(), [INST_B]);

    // An order held before the resync, which does not show it: its fill after the resync's
    // request and watermark cannot be placed against the seed.
    let mut rig = Rig::authenticated();
    let held = rig.mint.mint().unwrap();
    rig.link
        .reg()
        .insert(new_order(held, INST_A, Side::Buy, 2))
        .unwrap();
    rig.resync(0);
    let ours = Some(CidMatch::Ours(held));
    rig.feed(fill(of_order(ours), "u-2", INST_A, Side::Buy, 1, false));
    assert!(fill_seen(&rig.link).starts_with("Unsettled("));
    assert_eq!(rig.link.registry().position(INST_A), None);
    assert_eq!(rig.link.markets_filled(), [INST_A]);

    // A fill of an order of ours the registry never held, on a seeded market: the seed holds it.
    let mut rig = Rig::resynced(0);
    let unheld = Some(CidMatch::Ours(rig.mint.mint().unwrap()));
    rig.feed(fill(of_order(unheld), "u-3", INST_B, Side::Buy, 1, false));
    assert!(fill_seen(&rig.link).starts_with("InSnapshot("));
    assert_eq!(rig.link.registry().position(INST_B), Some(SignedLots(0)));
    assert_eq!(rig.link.markets_filled(), [INST_B]);
}

/// An order update raising the venue-reported fill of the order of ours it routes to names the
/// order's market, before the fill event, which names it again; one raising nothing names none,
/// with or without a venue id; an amended update raising it names the market too; an update
/// under a client id of ours the registry does not hold names the market of the order its venue
/// id routes it to, once; the market named is the order's, whatever market the update was
/// decoded on; one routed to an order not ours names none, and so does a cancel with nothing
/// filled.
#[test]
fn an_update_reporting_a_fill_before_its_event_names_its_market() {
    let mut rig = Rig::resynced(0);
    rig.start_both();
    let (a, rpc) = rig.place(INST_A, Side::Buy, 2);
    rig.rest(rpc, a, "v-a");
    assert!(rig.link.markets_filled().is_empty());

    // The venue reports a lot filled on the order before the fill's event.
    let ours = Some(CidMatch::Ours(a));
    rig.feed(open(ours, "v-a", INST_A, Side::Buy, 1, 2));
    assert_eq!(rig.link.markets_filled(), [INST_A]);
    assert_eq!(rig.link.take_markets_filled(), vec![INST_A]);
    assert!(rig.link.markets_filled().is_empty());
    // That lot's fill names the market again.
    rig.feed(fill(of_order(ours), "f-a", INST_A, Side::Buy, 1, false));
    assert_eq!(rig.link.take_markets_filled(), vec![INST_A]);
    // The same filled part again raises nothing, and nor does it with no venue id: the order its
    // client id names was read before the update.
    rig.feed(open(ours, "v-a", INST_A, Side::Buy, 1, 2));
    assert!(rig.link.markets_filled().is_empty());
    let a_buy = (INST_A, Side::Buy);
    rig.feed(update(ours, None, a_buy, VenueOrderState::Open, 1, 2));
    assert!(matches!(
        rig.link.notes().last(),
        Some(Note::Order(Routed::Ours(cid, Applied::Advanced))) if *cid == a
    ));
    assert!(rig.link.markets_filled().is_empty());
    // An amended update raising the filled part names the order's market.
    let amended = VenueOrderState::Amended { new_vid: None };
    rig.feed(update(ours, Some("v-a"), a_buy, amended, 2, 2));
    assert!(matches!(
        rig.link.notes().last(),
        Some(Note::Order(Routed::Ours(cid, Applied::Amended))) if *cid == a
    ));
    assert_eq!(rig.link.take_markets_filled(), vec![INST_A]);

    // An update naming a client id of ours no order holds goes to the order its venue id names.
    let (b, rpc) = rig.place(INST_B, Side::Buy, 2);
    rig.rest(rpc, b, "v-b");
    let stranger = Some(CidMatch::Ours(rig.mint.mint().unwrap()));
    rig.feed(open(stranger, "v-b", INST_B, Side::Buy, 1, 2));
    assert_eq!(
        rig.link.registry().get(b).unwrap().cum_venue(),
        Lots::new(1).unwrap()
    );
    assert_eq!(rig.link.markets_filled(), [INST_B]);
    rig.link.take_markets_filled();
    rig.feed(open(stranger, "v-b", INST_B, Side::Buy, 1, 2));
    assert!(rig.link.markets_filled().is_empty());
    // Decoded on the other market, an update of the order names the order's own.
    let of_b = Some(CidMatch::Ours(b));
    rig.feed(open(of_b, "v-b", INST_A, Side::Buy, 2, 2));
    assert_eq!(
        rig.link.registry().get(b).unwrap().cum_venue(),
        Lots::new(2).unwrap()
    );
    assert_eq!(rig.link.take_markets_filled(), vec![INST_B]);

    // An update of another namespace's order names nothing.
    let foreign = Some(CidMatch::Foreign(Namespace::new(8)));
    rig.feed(open(foreign, "v-x", INST_B, Side::Buy, 1, 2));
    assert!(matches!(rig.link.notes().last(), Some(Note::Order(_))));
    assert!(rig.link.markets_filled().is_empty());

    // An order the venue cancels with nothing filled names nothing.
    let (c, rpc) = rig.place(INST_A, Side::Buy, 1);
    rig.rest(rpc, c, "v-c");
    let ended = VenueOrderState::Canceled(CancelReason::Disconnect);
    let of_c = Some(CidMatch::Ours(c));
    rig.feed(update(of_c, Some("v-c"), a_buy, ended, 0, 1));
    let state = rig.link.registry().get(c).unwrap().state();
    assert!(state.is_terminal(), "{state:?}");
    assert!(rig.link.markets_filled().is_empty());
}

/// A fill that moves no order of ours, no inventory and no seed names no market: a duplicate, one
/// the registry flags (naming our order on another market, another namespace's, nothing of ours,
/// a client id that is not canonical, or one order of ours by its client id and another by its
/// venue id), and a replay the ledger refuses for its time.
#[test]
fn fills_that_move_nothing_name_no_market() {
    let mut rig = Rig::resynced(0);
    rig.start_both();
    let (a, rpc) = rig.place(INST_A, Side::Buy, 2);
    rig.rest(rpc, a, "v-a");
    let (b, rpc) = rig.place(INST_B, Side::Buy, 2);
    rig.rest(rpc, b, "v-b");
    let ours = Some(CidMatch::Ours(a));
    rig.feed(fill(of_order(ours), "f-1", INST_A, Side::Buy, 1, false));
    assert_eq!(rig.link.take_markets_filled(), vec![INST_A]);

    let foreign = Some(CidMatch::Foreign(Namespace::new(8)));
    let unparseable = Some(CidMatch::Unparseable);
    let buy = |origin, id, inst| fill(origin, id, inst, Side::Buy, 1, false);
    for (seen, event) in [
        // A duplicate of the fill applied.
        ("not applied: Duplicate", buy(of_order(ours), "f-1", INST_A)),
        // Our order's client id on another market: it disagrees with the order.
        ("Disagrees(", buy(of_order(ours), "f-2", INST_B)),
        // Another namespace's.
        ("Foreign(", buy(of_order(foreign), "f-3", INST_B)),
        // No client id and no venue id.
        ("Unattributed", buy(of_order(None), "f-4", INST_B)),
        // A client id that is not canonical.
        ("NotCanonical", buy(of_order(unparseable), "f-6", INST_B)),
        // Our order `a` by its client id, `b` by its venue id.
        (
            "Conflicting {",
            naming(buy(of_order(ours), "f-7", INST_A), "v-b"),
        ),
    ] {
        rig.feed(event);
        assert!(fill_noted(&rig.link, false), "{seen}");
        assert!(fill_seen(&rig.link).starts_with(seen), "{seen}");
        assert!(rig.link.markets_filled().is_empty(), "{seen}");
    }
    assert_eq!(rig.link.registry().get(b).unwrap().cum_fills(), Lots::ZERO);
    // A replay with no matching-engine time: refused `Untimed`.
    rig.feed(fill(of_order(ours), "f-5", INST_A, Side::Buy, 1, true));
    assert!(fill_noted(&rig.link, false));
    assert_eq!(rig.link.fill_refusals().len(), 1);
    assert!(rig.link.markets_filled().is_empty());
    assert_eq!(rig.link.registry().position(INST_A), Some(SignedLots(1)));
    assert_eq!(rig.link.registry().position(INST_B), Some(SignedLots(0)));
}

/// The answer to a query of fbc-oms's Unknown ladder, which the registry applies as an order
/// update, names the queried order's market when it raises the fill the venue reports on it, and
/// none when it shows nothing filled: 0106 rule 6's room counts that fill from then on.
#[test]
fn a_ladder_querys_answer_reporting_a_fill_names_its_market() {
    let mut rig = Rig::resynced(0);
    rig.start_both();
    // Two places, each reported sent naming its placement nonce, then Unknown at its deadline.
    let mut unknown = Vec::new();
    for (nonce, inst) in [(100, INST_A), (101, INST_B)] {
        let (cid, rpc) = rig.place(inst, Side::Buy, 2);
        rig.link.on_submitted(sent_naming(rpc, nonce));
        let item = ItemRef {
            idx: 0,
            cid: Some(cid),
            vid: None,
        };
        rig.feed(ExecEvent::Outcome {
            rpc,
            item: Some(item),
            outcome: SubmitOutcome::Unknown,
        });
        assert_eq!(
            rig.link.registry().get(cid).unwrap().state(),
            OrdState::Unknown
        );
        unknown.push((cid, inst));
    }
    let pass = rig.link.ladder(&rig.orders, rig.now());
    let queried: Vec<_> = pass.queries.iter().map(|(cid, _)| *cid).collect();
    assert_eq!(
        queried,
        unknown.iter().map(|(cid, _)| *cid).collect::<Vec<_>>()
    );
    for (((cid, inst), (_, rpc)), (v, cum)) in unknown
        .into_iter()
        .zip(pass.queries)
        .zip([("v-q0", 0), ("v-q1", 1)])
    {
        let shown = VenueOrderSnapshot {
            cid: Some(CidMatch::Ours(cid)),
            vid: vid(v),
            inst,
            side: Side::Buy,
            state: VenueOrderState::Open,
            px: Some(Ticks(100)),
            qty: Lots::new(2).unwrap(),
            cum_filled: Lots::new(cum).unwrap(),
            post_only: None,
            reduce_only: None,
        };
        let answer = QueryAnswer::new(rpc, OrderRef::Client(cid), Some(shown)).unwrap();
        rig.feed(ExecEvent::QueryResult(answer));
        // Applied: the answer takes the order off the ladder.
        let resolution = match rig.link.ladder_notes().last() {
            Some(LadderNote::QueryAnswer { resolution, .. }) => *resolution,
            other => panic!("not a query's answer: {other:?}"),
        };
        let resolved = matches!(resolution, Some(LadderResolution::Resolved(_)));
        assert!(resolved, "{resolution:?}");
        let raised = rig.link.registry().get(cid).unwrap().cum_venue();
        assert_eq!(raised, Lots::new(cum).unwrap());
    }
    // The first answer showed nothing filled; the second a lot filled on `INST_B`'s order.
    assert_eq!(rig.link.markets_filled(), [INST_B]);
}

/// Each market is named once, in the order a fill first moved it, until a take; one a fill moves
/// after the take is held for the next.
#[test]
fn each_market_is_named_once_in_the_order_first_moved_until_taken() {
    let mut rig = Rig::resynced(0);
    for (n, inst) in [INST_B, INST_A, INST_B, INST_A].into_iter().enumerate() {
        let id = format!("t-{n}");
        let transfer = by_venue(VenueFillKind::Transfer, 100);
        rig.feed(fill(transfer, &id, inst, Side::Buy, 1, false));
    }
    assert_eq!(rig.link.markets_filled(), [INST_B, INST_A]);
    assert_eq!(rig.link.take_markets_filled(), vec![INST_B, INST_A]);
    assert!(rig.link.markets_filled().is_empty());
    assert!(rig.link.take_markets_filled().is_empty());
    let transfer = by_venue(VenueFillKind::Transfer, 100);
    rig.feed(fill(transfer, "t-4", INST_A, Side::Buy, 1, false));
    assert_eq!(rig.link.markets_filled(), [INST_A]);
}

/// The done line (decision 0168 items 1 and 2): long 3 on both markets, in Exit, the planner's
/// reduce-only sell of 2 resting on each. A venue's liquidation sells 2 on `INST_A`, leaving its
/// sell past the long 1. A consumer acting only on what the link hands it runs `on_fill` on the
/// markets handed, `INST_A` alone, and gets the one cancel of that order, which it submits; the
/// order on `INST_B`, within its position, gets none, and `on_fill` there builds nothing.
#[test]
fn a_consumer_running_on_fill_on_the_markets_handed_gets_0168s_cancel() {
    let mut rig = Rig::resynced(3);
    for inst in [INST_A, INST_B] {
        assert_eq!(rig.link.registry().position(inst), Some(SignedLots(3)));
    }
    rig.start_both();
    rig.flatten_both();
    let caps = order_caps();
    let venue = plan_venue(&caps);
    let config = PlannerConfig::new(Bps(0.0), Lots::ZERO, Duration::ZERO).unwrap();
    let mut planner = ExecutionPlanner::new(config);

    // One reduce-only sell of 2 a market, through the planner: the toy declares the flag, which
    // Exit then requires (decision 0170).
    let mut resting = Vec::new();
    for (inst, v) in [(INST_A, "v-a"), (INST_B, "v-b")] {
        let quote = DesiredQuote {
            px: Ticks(110),
            qty: Lots::new(2).unwrap(),
            tif: Tif::Gtc,
            channel: Channel::Public,
            post_only: true,
            reduce_only: true,
            reducing: true,
            tag: 0,
            reduce_fallback: ReduceFallback::KeepReduceOnly,
        };
        let book = DesiredBook::new(inst).with(Side::Sell, 0, quote);
        let now = rig.now();
        let reg = rig.link.reg();
        let plan = planner
            .plan(&book, reg, &venue, ACCT, &mut rig.mint, now)
            .unwrap();
        let [planned] = <[_; 1]>::try_from(plan.commands).unwrap();
        assert_eq!((planned.stage, planned.side), (Stage::Reducing, Side::Sell));
        let cid = planned.cid;
        assert_eq!(planner.order_at(ACCT, inst, Side::Sell, 0), Some(cid));
        let rpc = rig.link.submit(&rig.orders, planned.auth).unwrap();
        rig.rest(rpc, cid, v);
        resting.push(cid);
    }
    let [a, b] = <[_; 2]>::try_from(resting).unwrap();
    // Nothing yet: no market handed, and `on_fill` builds nothing on `INST_A`.
    assert!(rig.link.markets_filled().is_empty());
    let none = planner
        .on_fill(rig.link.reg(), &caps, ACCT, INST_A)
        .unwrap();
    assert!(none.commands.is_empty());

    let liquidation = by_venue(VenueFillKind::Liquidation, 110);
    rig.feed(fill(liquidation, "l-1", INST_A, Side::Sell, 2, false));
    assert_eq!(rig.link.registry().position(INST_A), Some(SignedLots(1)));
    assert_eq!(rig.link.registry().position(INST_B), Some(SignedLots(3)));

    // The consumer, acting only on what the link hands it.
    let handed = rig.link.take_markets_filled();
    assert_eq!(handed, vec![INST_A]);
    let mut built = Vec::new();
    for inst in handed {
        let plan = planner.on_fill(rig.link.reg(), &caps, ACCT, inst).unwrap();
        for planned in plan.commands {
            built.push((inst, planned.stage, planned.cid));
            let rpc = rig.link.submit(&rig.orders, planned.auth).unwrap();
            rig.link.on_submitted(sent(rpc));
            assert!(rig.link.is_cancel_on(rpc, inst));
        }
    }
    assert_eq!(built, vec![(INST_A, Stage::Cancel, a)]);
    let intent = |cid| rig.link.registry().get(cid).unwrap().intent();
    assert!(
        matches!(intent(a), Intent::PendingCancel { .. }),
        "{:?}",
        intent(a)
    );
    assert_eq!(intent(b), Intent::None);
    assert_eq!(rig.link.registry().get(b).unwrap().cancels_sent(), 0);
    assert!(rig.link.markets_filled().is_empty());

    // A control: `on_fill` on `INST_B`, which no fill moved, builds nothing there.
    let none = planner
        .on_fill(rig.link.reg(), &caps, ACCT, INST_B)
        .unwrap();
    assert!(none.commands.is_empty());
    assert_eq!(rig.link.registry().get(b).unwrap().intent(), Intent::None);
}
