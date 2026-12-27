//! An on-demand resync through the link (decision 0171 item 10): asked through `Link::resync`,
//! reported by the session's sixth handler call, and its snapshot applied through fbc-oms's
//! `Registry::resync_on_demand` with its asked time as `requested_at`, viewing nothing.
//!
//! The live part runs the conformance toy's order entry on an fbc-runtime `ExecSession` against
//! the conformance stub's serving script, a toy venue of the test's own, on a paused runtime
//! whose clock moves only when the test moves it: the request's states in order, a place sent
//! while it runs, a second request refused, the snapshot applied at its ask on a venue with a
//! lag bound that leaves the account unviewed, an answer showing a position the inventory does
//! not hold read as a reading that disagrees and read again at the watch's time, and a decoder
//! replay of the session's journal into a fresh link noting the same. The rest hands the link
//! built envelopes, as a session would: which snapshot is the epoch's own and which an on-demand
//! one, a snapshot no ask explains, a failed read, an unwritten one, and an epoch that ends first.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use fbc_conformance::toy::{EXEC_URL_KEY, INST_A, OWN_NS, SYMBOL_A, TOY_TOKEN, ToyFactory};
use fbc_conformance::{Frame, HttpRouter, Responded, Responder, StubServer, WsScript};
use fbc_core::{
    AccountKey, AccountLease, Channel, CidMint, ClientOrderId, ConnKey, ConnState, Envelope,
    ExchTsKind, ExecEvent, Lots, MarketLease, MonoNs, NamespaceLease, NewOrder, NonceBlock,
    NonceSource, OrderCaps, OrderKind, Secrets, Side, SignedLots, Stamp, StreamId, Ticks, Tif,
    VenueConfig, VenueFactory, WallNs, dispatch_market_data,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_live::link::{Link, LinkHandler, Note, OnDemand};
use fbc_live::positions::{
    Next, PositionWatch, Verdict, fills_in, resync_disagreements, resync_reading,
};
use fbc_oms::{
    AccountView, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig, MarketCapsConfig,
    PreTradeCaps, Registry, ResyncReport, ResyncSnapshot,
};
use fbc_runtime::{
    Connector, ExecControl, ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig, ExecSession,
    ExecSessionConfig, InFlight, IngestClock, Journal, OnDemandResync, ProxyConfig, RateLimiter,
    ReconnectPacing, ReservedBound, ResyncDeadline, ResyncRefusal, RpcIds, SafetyReserve,
    WriteStall,
};

static TOY: ToyFactory = ToyFactory;

/// The account the session trades and the registry authorizes for.
const ACCT: AccountKey = AccountKey::new(1);

/// How long, by the wall clock, a wait lasts before the test fails.
const WATCHDOG: Duration = Duration::from_secs(60);

/// The journal's shard.
const SHARD: u16 = 3;

/// The toy's order caps: a trustworthy snapshot, a zero lag bound, an on-demand resync served.
fn order_caps() -> OrderCaps {
    fbc_conformance::toy::caps().exec.unwrap().order
}

/// The toy's lag bound replaced by one of 250 ms, as `tests/link_epoch_end.rs` sets one.
fn lagging() -> OrderCaps {
    OrderCaps {
        snapshot_lag_bound: Duration::from_millis(250),
        ..order_caps()
    }
}

/// A directory of the test's own, removed when it is dropped.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "fbc-live-on-demand-test-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Nonces counted up from 1.
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

/// The value of `key` in the toy record `line` (`kind|key=value|...`).
fn field(line: &str, key: &str) -> String {
    let mut fields = line.split('|').skip(1).filter_map(|kv| kv.split_once('='));
    let value = fields.find_map(|(k, v)| (k == key).then(|| v.to_owned()));
    value.unwrap_or_else(|| panic!("no {key} in {line}"))
}

/// An order the test's venue holds: its client id, venue id, side, price and size.
struct Order {
    cid: String,
    vid: String,
    side: String,
    px: String,
    qty: String,
}

/// The test's toy venue, shared with the stub's responder: every order placed rests, and each
/// resync shows them open beside the market's position, flat unless a test sets it.
#[derive(Default)]
struct Venue {
    orders: Vec<Order>,
    /// The position each resync shows on the market, in lots.
    position: i64,
    /// Each request's first line as read, in order.
    read: Vec<String>,
}

type Shared = Arc<Mutex<Venue>>;

fn lock(venue: &Shared) -> MutexGuard<'_, Venue> {
    venue.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The test's venue's answer to `frame`.
fn respond(venue: &Shared, frame: &Frame) -> Responded {
    let Frame::Text(text) = frame else {
        return Err("the toy sends text frames only".to_owned());
    };
    let head = text.lines().next().unwrap_or_default();
    let mut v = lock(venue);
    v.read.push(head.to_owned());
    let frames = match head.split('|').next().unwrap_or_default() {
        "auth" => vec![format!("auth|ok=1|token={TOY_TOKEN}")],
        "cod" => vec![format!("item|rpc={}|i=0|res=ok", field(head, "rpc"))],
        "resync" => {
            let mut records = vec![format!("rsbegin|wm={}", field(head, "ts"))];
            for o in &v.orders {
                records.push(format!(
                    "rsorder|cid={}|vid={}|sym={SYMBOL_A}|side={}|st=open|px={}|qty={}|cum=0|\
                     po=1|ro=0",
                    o.cid, o.vid, o.side, o.px, o.qty
                ));
            }
            records.push(format!("rspos|sym={SYMBOL_A}|qty={}", v.position));
            records.push("rsend".to_owned());
            records
        }
        "place" => {
            let vid = format!("V-{}", v.orders.len() + 1);
            v.orders.push(Order {
                cid: field(head, "cid"),
                vid: vid.clone(),
                side: field(head, "side"),
                px: field(head, "px"),
                qty: field(head, "qty"),
            });
            vec![format!(
                "item|rpc={}|i=0|res=ok|vid={vid}",
                field(head, "rpc")
            )]
        }
        "ping" => Vec::new(),
        other => return Err(format!("the test's venue reads no {other}")),
    };
    Ok(frames.into_iter().map(Frame::Text).collect())
}

/// The toy's order entry at `url`.
fn toy_cfg(url: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(EXEC_URL_KEY, url);
    cfg
}

/// The toy's order entry for `ACCT` under `cfg`, stamping on `clock`, handing its events to
/// `handler`: one connection attempt a minute.
fn session<H: ExecHandler>(
    cfg: VenueConfig,
    clock: &IngestClock,
    handler: H,
) -> (ExecSession<H>, ExecControl) {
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
        clock: clock.clone(),
        nonces: Box::new(Counting(1)),
        nonce_source: fbc_journal::NonceSourceId(1),
        conn: 0,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
        resync_deadline: ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 1 << 20,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: ReservedBound::new(64, 64).unwrap(),
        in_flight: InFlight::new(ReservedBound::new(64, 64).unwrap()),
    };
    ExecSession::new(config, handler).unwrap()
}

/// A link over a registry for `ACCT` on the toy, `INST_A` its one market under caps of 10
/// lots, its lease names "toy", the link under `caps`.
fn link_under(caps: OrderCaps) -> Link {
    let toy = fbc_conformance::toy::caps();
    let symbol = dispatch_market_data(&toy, |s| s.venue_symbol(SYMBOL_A)).unwrap();
    let keys = LeaseKeys::new("toy", "test-acct", &caps).with_market(INST_A, symbol);
    let config = MarketCapsConfig {
        inventory: Lots::new(10),
        resting: Lots::new(10),
    };
    let market = PreTradeCaps::new().with_market(INST_A, config).unwrap();
    let reg = Registry::with_caps(market).with_lease_keys(keys);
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
    Link::new(reg, ledger, caps, ladder)
}

/// A post-only buy of a lot at 100 ticks on `INST_A`, as our client id `cid`.
fn new_order(cid: ClientOrderId) -> NewOrder {
    NewOrder {
        cid,
        inst: INST_A,
        side: Side::Buy,
        kind: OrderKind::Limit { px: Ticks(100) },
        qty: Lots::new(1).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// The applied resyncs' notes, in order: each one's report and snapshot.
fn resyncs(link: &Link) -> Vec<(ResyncReport, ResyncSnapshot)> {
    let applied = link.notes().iter().filter_map(|n| match n {
        Note::Resynced { report, snapshot } => Some((report.clone(), snapshot.clone())),
        _ => None,
    });
    applied.collect()
}

/// The problems the link noted, in order.
fn problems(link: &Link) -> Vec<String> {
    let noted = link.notes().iter().filter_map(|n| match n {
        Note::Problem(what) => Some(what.clone()),
        _ => None,
    });
    noted.collect()
}

/// What a scenario drives.
struct Run {
    link: Rc<RefCell<Link>>,
    orders: ExecOrders,
    venue: Shared,
    mint: CidMint,
    dir: Dir,
    /// The link's on-demand state as each wake saw it, a repeat left out.
    states: Rc<RefCell<Vec<Option<OnDemand>>>>,
}

impl Run {
    /// Lets the session and the stub run, the paused clock unmoved, until `done` holds.
    #[expect(
        clippy::disallowed_methods,
        reason = "the test's watchdog reads the wall clock; nothing the link times does"
    )]
    async fn until(&self, what: &str, done: impl Fn(&Run) -> bool) {
        let give_up = std::time::Instant::now() + WATCHDOG;
        while !done(self) {
            assert!(std::time::Instant::now() < give_up, "never {what}");
            tokio::task::yield_now().await;
        }
    }

    /// Waits for the epoch's own resync, then gives the owner's Start on `INST_A`.
    async fn started(&mut self) {
        let applied = |r: &Run| resyncs(&r.link.borrow()).len() == 1;
        self.until("ready", |r| r.orders.may_place() && applied(r))
            .await;
        let toy = fbc_conformance::toy::caps();
        let symbol = dispatch_market_data(&toy, |s| s.venue_symbol(SYMBOL_A)).unwrap();
        let market = MarketLease::acquire(self.dir.path(), "toy", "test-acct", &symbol).unwrap();
        let account = AccountLease::acquire(self.dir.path(), "toy", "test-acct").unwrap();
        let leases = Leases::market(market).with_account(account);
        self.link.borrow_mut().reg().start(INST_A, leases).unwrap();
    }

    /// The first lines the venue read of `kind`, in order.
    fn read(&self, kind: &str) -> Vec<String> {
        let read = lock(&self.venue).read.clone();
        let of = |l: &String| l.split('|').next() == Some(kind);
        read.into_iter().filter(of).collect()
    }
}

/// Runs `scenario` against the toy's order entry and the stub serving the test's venue, the
/// link under `caps`, on a paused runtime nothing moves but the scenario, journaled under
/// `journal` when given. Returns the link and the session's venue configuration.
fn play(
    caps: OrderCaps,
    journal: Option<&Path>,
    scenario: impl AsyncFnOnce(&mut Run),
) -> (Rc<RefCell<Link>>, VenueConfig) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        // A blocked thread keeps the paused clock from moving on its own.
        let (thaw, frozen) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || frozen.recv());
        let clock = IngestClock::new();
        let venue: Shared = Arc::new(Mutex::new(Venue::default()));
        let served = Arc::clone(&venue);
        let (script, _pusher) = WsScript::serving(move |_conn| {
            let venue = Arc::clone(&served);
            Responder::new(move |frame| respond(&venue, frame))
        });
        let server = StubServer::start(script, HttpRouter::new()).await.unwrap();
        let link = Rc::new(RefCell::new(link_under(caps)));
        let states = Rc::new(RefCell::new(Vec::new()));
        let handler = LinkHandler {
            link: Rc::clone(&link),
            wake: Box::new({
                let (link, states) = (Rc::clone(&link), Rc::clone(&states));
                move || {
                    let now = link.borrow().on_demand();
                    let mut seen = states.borrow_mut();
                    if seen.last() != Some(&now) {
                        seen.push(now);
                    }
                }
            }),
        };
        let cfg = toy_cfg(&server.ws_url("/exec"));
        let (mut session, control) = session(cfg.clone(), &clock, handler);
        let writer = journal.map(|root| {
            let key = Arc::new(RedactionKey::new(&[7; 32]).unwrap());
            let config = SinkConfig {
                budget_bytes: 1 << 20,
                soft_limit_pct: 85,
            };
            let (queue, drain) = journal_queue(config, Arc::clone(&key)).unwrap();
            session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
            let writer = JournalWriter::create(root, SHARD, key).unwrap();
            drain.spawn(writer).unwrap()
        });
        link.borrow_mut().attach(session.orders(), ACCT);
        let dir = Dir::new();
        let lease = NamespaceLease::acquire(dir.path(), ACCT, OWN_NS).unwrap();
        let mut run = Run {
            link: Rc::clone(&link),
            orders: session.orders(),
            venue,
            mint: CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(1_000_000_000)),
            dir,
            states,
        };
        let driven = async {
            scenario(&mut run).await;
            drop(control);
        };
        let (ran, ()) = tokio::join!(session.run(), driven);
        drop(thaw);
        ran.unwrap();
        drop(session);
        if let Some(writer) = writer {
            writer.close().unwrap();
        }
        assert!(server.failures().is_empty(), "{:?}", server.failures());
        (link, cfg)
    })
}

/// The watermark the venue read on resync request `line`.
fn ts(line: &str) -> WallNs {
    WallNs(field(line, "ts").parse().unwrap())
}

/// Asks an on-demand resync through the link, places an order while it runs, and waits for its
/// answer: the request's states in order, the place sent ahead of it and a second request
/// refused. Returns the asked time.
async fn asked_and_answered(run: &mut Run) -> MonoNs {
    run.started().await;
    let cid = run.mint.mint().unwrap();
    {
        let mut link = run.link.borrow_mut();
        assert_eq!(link.on_demand(), None);
        assert_eq!(link.resync(&run.orders), Ok(()));
        assert_eq!(link.on_demand(), Some(OnDemand::Requested));
        // One at a time (decision 0171 item 5), and the link's state unchanged by the refusal.
        assert_eq!(link.resync(&run.orders), Err(ResyncRefusal::InFlight));
        assert_eq!(link.on_demand(), Some(OnDemand::Requested));
        // The gate is not held (item 4): a place submitted now goes out.
        let cmd = link.reg().place(new_order(cid)).unwrap();
        let auth = link.reg().authorize(ACCT, cmd).unwrap();
        link.submit(&run.orders, auth).unwrap();
    }
    let answered = |r: &Run| {
        let state = r.link.borrow().on_demand();
        matches!(state, Some(OnDemand::Answered { .. }))
    };
    run.until("the on-demand resync answered", answered).await;
    // The place was read before the resync the session asked at the turn's end (item 3).
    let read: Vec<String> = lock(&run.venue).read.clone();
    let kinds: Vec<&str> = read.iter().map(|l| l.split('|').next().unwrap()).collect();
    assert_eq!(
        kinds,
        ["auth", "cod", "resync", "place", "resync"],
        "{read:?}"
    );
    let Some(OnDemand::Answered { at, landed }) = run.link.borrow().on_demand() else {
        unreachable!("waited for above")
    };
    assert!(landed >= at, "{landed:?} before {at:?}");
    // Requested, then Asked at its time, then Answered; every wake before the request saw none.
    let states = run.states.borrow().clone();
    let expected = [
        None,
        Some(OnDemand::Requested),
        Some(OnDemand::Asked { at }),
        Some(OnDemand::Answered { at, landed }),
    ];
    assert_eq!(states, expected);
    // The snapshot was applied as an on-demand one, at its ask and its own watermark, and it
    // showed the order placed while it ran.
    let link = run.link.borrow();
    let applied = resyncs(&link);
    assert_eq!(applied.len(), 2);
    let (report, snapshot) = &applied[1];
    assert!(report.on_demand && !applied[0].0.on_demand);
    assert_eq!(snapshot.requested_at, at);
    assert_eq!(snapshot.watermark, ts(&run.read("resync")[1]));
    assert_eq!(snapshot.orders.len(), 1);
    assert!(problems(&link).is_empty(), "{:?}", problems(&link));
    at
}

#[test]
fn an_on_demand_resync_through_the_link_is_asked_answered_and_applied_at_its_ask() {
    play(order_caps(), None, async |run| {
        asked_and_answered(run).await;
    });
}

/// Asks an on-demand resync through the link and waits for its answer: the asked and landed
/// times.
async fn answered(run: &Run) -> (MonoNs, MonoNs) {
    run.link.borrow_mut().resync(&run.orders).unwrap();
    let done = |r: &Run| {
        let state = r.link.borrow().on_demand();
        matches!(state, Some(OnDemand::Answered { .. }))
    };
    run.until("the on-demand resync answered", done).await;
    let Some(OnDemand::Answered { at, landed }) = run.link.borrow().on_demand() else {
        unreachable!("waited for above")
    };
    (at, landed)
}

/// The latest applied resync's check of the toy's market as a reading at `landed`.
fn reading_at(link: &Link, landed: MonoNs) -> fbc_live::positions::Reading {
    let (report, _) = resyncs(link).pop().unwrap();
    let registry = link.registry().position(INST_A).unwrap();
    resync_reading(&report, INST_A, landed, registry, fills_in(link.notes()))
}

#[test]
fn a_sessions_on_demand_answer_is_read_against_the_inventory_and_read_again_at_the_watch() {
    // Decision 0171 item 10 and 0094's condition: an on-demand snapshot from the session showing
    // a position the inventory does not hold is a reading that disagrees, landed at its
    // `ResyncEnd`, which `resync_disagreements` leaves to the watch; the watch reads again at the
    // first reading's time plus its wait, with the next on-demand resync asked then, and that
    // one, the venue's read caught up, clears it. The inventory is never overwritten.
    play(order_caps(), None, async |run| {
        run.started().await;
        let mut watch = PositionWatch::new(Duration::from_secs(2)).unwrap();
        lock(&run.venue).position = 3;
        let (at, landed) = answered(run).await;
        let first = reading_at(&run.link.borrow(), landed);
        assert_eq!(first.at, landed);
        assert!(landed >= at);
        assert_eq!(
            (first.venue.clone(), first.registry),
            (Ok(SignedLots(3)), SignedLots(0))
        );
        assert!(resync_disagreements(run.link.borrow().notes()).is_empty());
        let Next::ReadAgainAt(again) = watch.judge(first.clone()) else {
            panic!("a disagreeing reading is read again")
        };
        assert_eq!(again, landed + Duration::from_secs(2));
        // The re-read: asked once the watch's time has come, the venue caught up.
        lock(&run.venue).position = 0;
        let (now, _) = run.link.borrow().now().unwrap();
        tokio::time::advance(Duration::from_nanos(again.0 - now.0)).await;
        let (at, landed) = answered(run).await;
        assert!(at >= again, "re-read asked at {at:?}, before {again:?}");
        let second = reading_at(&run.link.borrow(), landed);
        assert!(second.agrees());
        let Next::Done(Verdict::Cleared(was, now)) = watch.judge(second) else {
            panic!("the re-read agreeing clears it")
        };
        assert_eq!((was, now.registry), (first, SignedLots(0)));
        let link = run.link.borrow();
        assert_eq!(link.registry().position(INST_A), Some(SignedLots(0)));
        assert!(problems(&link).is_empty(), "{:?}", problems(&link));
    });
}

#[test]
fn on_a_lagging_venue_an_on_demand_resync_asked_after_the_bound_views_nothing() {
    // Decision 0171 items 9 and 10: asked a second after the authentication, past the 250 ms
    // bound, the snapshot is applied at its ask, but only an epoch's own resync views the
    // account's open orders, so the view stays where the epoch's own left it.
    play(lagging(), None, async |run| {
        run.started().await;
        let view = run.link.borrow().registry().account_view(&lagging());
        let AccountView::From(from) = view else {
            panic!("the epoch's own resync, at the authentication, viewed: {view:?}")
        };
        tokio::time::advance(Duration::from_secs(1)).await;
        run.link.borrow_mut().resync(&run.orders).unwrap();
        let answered = |r: &Run| {
            let state = r.link.borrow().on_demand();
            matches!(state, Some(OnDemand::Answered { .. }))
        };
        run.until("the on-demand resync answered", answered).await;
        let link = run.link.borrow();
        let Some(OnDemand::Answered { at, .. }) = link.on_demand() else {
            unreachable!("waited for above")
        };
        assert!(at > from, "asked at {at:?}, the bound passed at {from:?}");
        assert_eq!(resyncs(&link)[1].1.requested_at, at);
        assert_eq!(link.registry().account_view(&lagging()), view);
    });
}

#[test]
fn a_decoder_replay_of_the_sessions_journal_applies_the_same_snapshot_at_the_same_ask() {
    // Decision 0171 items 8 and 10: the replay tells the replayed link the ask, which it records
    // with no `Link::resync` before it, and the link applies the on-demand snapshot at that ask.
    let root = Dir::new();
    let journal = root.path().join("journal");
    let (live, cfg) = play(order_caps(), Some(&journal), async |run| {
        run.started().await;
        run.link.borrow_mut().resync(&run.orders).unwrap();
        let answered = |r: &Run| {
            let state = r.link.borrow().on_demand();
            matches!(state, Some(OnDemand::Answered { .. }))
        };
        run.until("the on-demand resync answered", answered).await;
    });
    let replayed = Rc::new(RefCell::new(link_under(order_caps())));
    let handler = LinkHandler {
        link: Rc::clone(&replayed),
        wake: Box::new(|| {}),
    };
    let config = ExecReplayConfig {
        venue: &TOY,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: fbc_conformance::toy::specs(),
        conn: 0,
        compare_outbound: false,
        dead_man: None,
        dead_man_authority: None,
    };
    let (mut replay, _control) = ExecReplay::new(config, handler).unwrap();
    replay
        .run(JournalReader::open(&journal, SHARD).unwrap())
        .unwrap();
    let (live, replayed) = (live.borrow(), replayed.borrow());
    let (ours, theirs) = (resyncs(&live), resyncs(&replayed));
    assert_eq!(ours.len(), 2);
    assert_eq!(ours, theirs);
    assert!(theirs[1].0.on_demand);
    assert_eq!(replayed.on_demand(), live.on_demand());
    assert!(problems(&replayed).is_empty(), "{:?}", problems(&replayed));
}

// ---------------------------------------------------------------------------------------------
// Built envelopes.
// ---------------------------------------------------------------------------------------------

/// Connection `conn`'s epoch `epoch`.
fn key(conn: u16, epoch: u32) -> ConnKey {
    ConnKey { conn, epoch }
}

/// Hands the link built envelopes, each the next input of the shard.
struct Feed {
    link: Link,
    seq: u64,
}

impl Feed {
    fn new() -> Feed {
        Feed {
            link: link_under(order_caps()),
            seq: 0,
        }
    }

    /// `body` received at `at` on `on`.
    fn on(&mut self, on: ConnKey, at: u64, body: ExecEvent) {
        let env = Envelope {
            stamp: Stamp {
                ingest_seq: self.seq,
                kernel_rx: None,
                recv_mono: MonoNs(at),
                recv_wall: WallNs(i64::try_from(at).unwrap()),
                conn: on,
            },
            exch_ts: None,
            exch_ts_kind: ExchTsKind::Unknown,
            venue_seq: None,
            body,
        };
        self.seq += 1;
        self.link.on_exec(env);
    }

    /// `on` reported authenticated at `at`.
    fn authenticated(&mut self, on: ConnKey, at: u64) {
        let body = ExecEvent::Conn {
            stream: StreamId(0),
            state: ConnState::Authenticated,
        };
        self.on(on, at, body);
    }

    /// A snapshot on `on`, begun at `at` with watermark `wm` and ended 10 ns later, showing
    /// `INST_A` flat and, when `row`, an open order of another namespace.
    fn snapshot(&mut self, on: ConnKey, at: u64, wm: i64, row: bool) {
        self.on(
            on,
            at,
            ExecEvent::ResyncBegin {
                watermark: WallNs(wm),
            },
        );
        if row {
            let order = dispatch_market_data(&fbc_conformance::toy::caps(), |s| {
                s.venue_order_id("V-9")
                    .map(|vid| fbc_core::VenueOrderSnapshot {
                        cid: None,
                        vid,
                        inst: INST_A,
                        side: Side::Sell,
                        state: fbc_core::VenueOrderState::Open,
                        px: Some(Ticks(110)),
                        qty: Lots::new(1).unwrap(),
                        cum_filled: Lots::ZERO,
                        post_only: Some(true),
                        reduce_only: Some(false),
                    })
            })
            .unwrap();
            self.on(on, at + 5, ExecEvent::ResyncOrder(order));
        }
        let position = ExecEvent::ResyncPosition {
            inst: INST_A,
            qty: SignedLots(0),
            avg_entry: None,
        };
        self.on(on, at + 5, position);
        self.on(on, at + 10, ExecEvent::ResyncEnd);
    }

    /// A failed read of a resync with watermark `wm`, received at `at` on `on`.
    fn failed(&mut self, on: ConnKey, at: u64, wm: i64) {
        self.on(
            on,
            at,
            ExecEvent::ResyncFailed {
                watermark: WallNs(wm),
            },
        );
    }

    /// The session's report of an ask at `at` with watermark `wm`.
    fn asked(&mut self, at: u64, wm: i64) {
        self.link.on_resync(OnDemandResync::Asked {
            at: MonoNs(at),
            wall: WallNs(wm),
        });
    }
}

#[test]
fn a_later_snapshot_on_the_epoch_is_applied_only_as_the_ask_its_watermark_names() {
    let zero = key(0, 0);
    let mut feed = Feed::new();
    feed.authenticated(zero, 1_000);
    // The epoch's own, at its authentication.
    feed.snapshot(zero, 1_010, 1_010, false);
    let own = resyncs(&feed.link);
    assert_eq!(own.len(), 1);
    assert!(!own[0].0.on_demand);
    assert_eq!(own[0].1.requested_at, MonoNs(1_000));
    // A later one no ask explains: a problem, nothing of it applied, its rows dropped with it.
    feed.snapshot(zero, 2_000, 2_000, true);
    assert_eq!(resyncs(&feed.link).len(), 1);
    let noted = problems(&feed.link);
    assert_eq!(noted.len(), 1, "{noted:?}");
    assert!(noted[0].contains("0171"), "{noted:?}");
    assert_eq!(feed.link.on_demand(), None);
    // An ask the link did not make itself, as in a replay, is recorded.
    feed.asked(3_000, 3_000);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Asked { at: MonoNs(3_000) })
    );
    // A snapshot of another watermark: a problem, not applied, the ask still held.
    feed.snapshot(zero, 3_500, 2_500, true);
    assert_eq!(resyncs(&feed.link).len(), 1);
    assert_eq!(problems(&feed.link).len(), 2);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Asked { at: MonoNs(3_000) })
    );
    // Its own watermark: applied as an on-demand one at its ask, landed at its `ResyncEnd`.
    feed.snapshot(zero, 4_000, 3_000, true);
    let applied = resyncs(&feed.link);
    assert_eq!(applied.len(), 2);
    let (report, snapshot) = &applied[1];
    assert!(report.on_demand);
    assert_eq!(snapshot.requested_at, MonoNs(3_000));
    assert_eq!(snapshot.watermark, WallNs(3_000));
    assert_eq!(snapshot.orders.len(), 1);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Answered {
            at: MonoNs(3_000),
            landed: MonoNs(4_010)
        })
    );
    // Nothing is held now: the same snapshot again is a problem.
    feed.snapshot(zero, 5_000, 3_000, false);
    assert_eq!(resyncs(&feed.link).len(), 2);
    assert_eq!(problems(&feed.link).len(), 3);
}

#[test]
fn a_failed_read_ends_only_the_ask_its_watermark_names() {
    let zero = key(0, 0);
    let mut feed = Feed::new();
    feed.authenticated(zero, 1_000);
    feed.snapshot(zero, 1_010, 1_010, false);
    // With no ask held: a problem.
    feed.failed(zero, 1_500, 1_500);
    assert_eq!(problems(&feed.link).len(), 1);
    feed.asked(2_000, 2_000);
    // Another watermark's: a problem, the ask still held.
    feed.failed(zero, 2_100, 1_900);
    assert_eq!(problems(&feed.link).len(), 2);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Asked { at: MonoNs(2_000) })
    );
    // Its own: Failed, and nothing held after it.
    feed.failed(zero, 2_200, 2_000);
    assert_eq!(problems(&feed.link).len(), 2);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Failed { at: MonoNs(2_000) })
    );
    feed.snapshot(zero, 2_300, 2_000, false);
    assert_eq!(resyncs(&feed.link).len(), 1);
    assert_eq!(problems(&feed.link).len(), 3);
    // An ask whose reads went unwritten ends at once.
    feed.asked(3_000, 3_000);
    feed.link.on_resync(OnDemandResync::Unwritten);
    assert_eq!(feed.link.on_demand(), Some(OnDemand::Unwritten));
    feed.snapshot(zero, 3_100, 3_000, false);
    assert_eq!(resyncs(&feed.link).len(), 1);
    assert_eq!(problems(&feed.link).len(), 4);
}

#[test]
fn an_ask_lapses_with_the_order_connections_epoch_and_the_next_epochs_first_snapshot_is_its_own() {
    let (zero, one) = (key(0, 0), key(1, 0));
    let mut feed = Feed::new();
    feed.authenticated(zero, 1_000);
    feed.authenticated(one, 1_005);
    feed.snapshot(zero, 1_010, 1_010, false);
    feed.asked(2_000, 2_000);
    // Another connection's end leaves the ask held: the order connection is the lowest number.
    feed.link.on_epoch_end(one);
    assert_eq!(
        feed.link.on_demand(),
        Some(OnDemand::Asked { at: MonoNs(2_000) })
    );
    // The order connection's end lapses it.
    feed.link.on_epoch_end(zero);
    assert_eq!(feed.link.on_demand(), Some(OnDemand::Lapsed));
    // The next epoch's first snapshot is its own, at its authentication, whatever its
    // watermark; the next one again needs an ask.
    let next = key(0, 1);
    feed.authenticated(next, 3_000);
    feed.snapshot(next, 3_010, 2_000, false);
    let applied = resyncs(&feed.link);
    assert_eq!(applied.len(), 2);
    assert!(!applied[1].0.on_demand);
    assert_eq!(applied[1].1.requested_at, MonoNs(3_000));
    assert_eq!(feed.link.on_demand(), Some(OnDemand::Lapsed));
    assert!(problems(&feed.link).is_empty());
    feed.snapshot(next, 4_000, 4_000, false);
    assert_eq!(resyncs(&feed.link).len(), 2);
    assert_eq!(problems(&feed.link).len(), 1);
    // An answered or ended request stays as it is at an epoch's end.
    feed.asked(5_000, 5_000);
    feed.snapshot(next, 5_100, 5_000, false);
    feed.link.on_epoch_end(next);
    assert!(matches!(
        feed.link.on_demand(),
        Some(OnDemand::Answered { .. })
    ));
    // A second authentication of the order connection's epoch starts its own snapshot again.
    let again = key(0, 2);
    feed.authenticated(again, 6_000);
    feed.snapshot(again, 6_010, 6_010, false);
    feed.authenticated(again, 7_000);
    feed.snapshot(again, 7_010, 7_010, false);
    let applied = resyncs(&feed.link);
    assert_eq!(applied.len(), 5);
    assert!(applied[3..].iter().all(|(report, _)| !report.on_demand));
    assert_eq!(applied[4].1.requested_at, MonoNs(7_000));
}
