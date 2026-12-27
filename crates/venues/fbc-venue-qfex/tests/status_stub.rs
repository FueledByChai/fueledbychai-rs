//! FBC-64hq's done line, the poll in the runtime (decision 0178): fbc-runtime's `MdVenue` opens
//! QFEX's own plan, the MDS socket and the status poll beside it, against the conformance kit's
//! stub, on a paused clock the test moves, so every instant below is exact. The stub answers each
//! `GET /refdata?ticker=` with what the test set for that symbol, from the hand-built answers of
//! `fixtures/qfex/rest/status/`. A consumer's handler passes each status on as
//! `PlanVenue::status` and plans `AAPL-USD` under it, on QFEX's own order caps. Each test then
//! replays the poll's journal through decoder replay and gets the same events, stamps included.

mod status_harness;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use fbc_conformance::{HttpReply, HttpRouter, PathPattern, Responder, StubServer, WsScript};
use fbc_core::{
    AccountKey, AckLevel, Bps, Channel, CidMint, Envelope, Feed, InstrumentId, ItemRef, Lots,
    MarketLease, MdEvent, MonoNs, Namespace, NamespaceLease, Side, SignedLots, SubmitOutcome,
    Subscription, Ticks, Tif, TradingStatus, TrafficClass, VenueCommand, VenueConfig, VenueFactory,
    VenueMode, WallNs, dispatch_market_data,
};
use fbc_journal::{
    JournalReader, JournalSink, JournalWriter, QueueSink, Record, RecordRef, Recorded,
    RedactionKey, SinkConfig, journal_queue,
};
use fbc_oms::{
    Batching, DesiredBook, DesiredQuote, ExecutionPlanner, LadderConfig, LeaseKeys, Leases,
    MarketCapsConfig, OrderKey, OrderOp, PlanRefusal, PlanVenue, PlannerConfig, PreTradeCaps,
    RateView, ReduceFallback, Registry, ResyncSnapshot,
};
use fbc_runtime::http::Method;
use fbc_runtime::{
    Connector, IngestClock, Journal, Liveness, MdHandler, MdReplay, MdReplayConfig, MdVenue,
    MdVenueConfig, MdVenueControl, ProxyConfig, RateLimiter, ReconnectPacing, SafetyReserve,
    WriteStall,
};
use fbc_venue_qfex::exec::supervised_exec_caps;
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_URL, Qfex};

use status_harness::{AAPL, HALTED, NVDA, TRADING, answer, poll_plan, polled, specs, sub, subs};

const CONN: u16 = 6;
const SHARD: u16 = 2;
const NS: i64 = 1_000_000_000;
/// The wall time each run starts at, in seconds.
const ORIGIN: i64 = 1_800_000_000;
/// The runtime's limit on an answer's body.
const MAX_BODY: usize = 1 << 12;

/// A status at the second it was reported.
type Seen = (f64, InstrumentId, TradingStatus);

/// What the planner built under a status, and why it refused the rest.
#[derive(Clone, Debug, PartialEq)]
struct Quoted {
    status: TradingStatus,
    commands: Vec<&'static str>,
    refused: Vec<(Side, u16, PlanRefusal)>,
}

#[derive(Clone, Default)]
struct Consumer {
    events: Rc<RefCell<Vec<Envelope<MdEvent>>>>,
    /// What the planner built for `AAPL-USD` at each status passed to it.
    planned: Rc<RefCell<Vec<Quoted>>>,
}

impl MdHandler for Consumer {
    fn on_md(&mut self, env: Envelope<MdEvent>) {
        if let MdEvent::Status { inst: AAPL, status } = env.body {
            self.planned.borrow_mut().push(quoted(status));
        }
        self.events.borrow_mut().push(env);
    }
}

impl Consumer {
    fn reported(&self) -> Vec<Seen> {
        let events = self.events.borrow();
        let seen = events.iter().map(|env| {
            let MdEvent::Status { inst, status } = env.body else {
                panic!("the stub's socket sends nothing: {env:?}")
            };
            let at = env.stamp.recv_wall.0 - ORIGIN * NS;
            (at as f64 / NS as f64, inst, status)
        });
        seen.collect()
    }
}

/// The journal queue, counting the HTTP results the session took.
struct Counting {
    sink: QueueSink,
    results: Rc<Cell<usize>>,
}

impl JournalSink for Counting {
    fn record(&mut self, class: TrafficClass, now: WallNs, record: &Record) -> Recorded {
        let result = matches!(record, Record::HttpResult { .. });
        self.results.set(self.results.get() + usize::from(result));
        self.sink.record(class, now, record)
    }

    fn record_ref(&mut self, class: TrafficClass, now: WallNs, record: RecordRef<'_>) -> Recorded {
        self.record(class, now, &record.to_record())
    }

    fn omit(&mut self, class: TrafficClass, now: WallNs) -> Recorded {
        self.sink.omit(class, now)
    }
}

/// What the stub answers each symbol's read with.
type Answers = Arc<Mutex<BTreeMap<&'static str, (u16, Vec<u8>)>>>;

/// A run under way: the stub, the desired set and the test's hold on the clock.
struct Run {
    stub: StubServer,
    answers: Answers,
    results: Rc<Cell<usize>>,
    at: Cell<u64>,
    control: MdVenueControl,
}

impl Run {
    /// From now on each read of `AAPL-USD` and `NVDA-USD` is answered 200 with these fixtures.
    fn show(&self, aapl: &str, nvda: &str) {
        self.set("AAPL-USD", 200, answer(aapl));
        self.set("NVDA-USD", 200, answer(nvda));
    }

    fn set(&self, symbol: &'static str, status: u16, body: Vec<u8>) {
        let mut answers = self.answers.lock().unwrap();
        answers.insert(symbol, (status, body));
    }

    fn desire(&self, subs: impl IntoIterator<Item = Subscription>) {
        self.control.set_desired(subs).unwrap();
    }

    /// Moves the clock to `secs`, then waits until the session took exactly `reads` results more.
    async fn to(&self, secs: u64, reads: usize) {
        let before = self.results.get();
        tokio::time::advance(Duration::from_secs(secs - self.at.replace(secs))).await;
        until("the reads' results", || {
            self.results.get() >= before + reads
        })
        .await;
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert_eq!(self.results.get(), before + reads, "at {secs} s");
    }
}

/// Lets every task run, without moving the clock, until `done`; panics after a minute of
/// wall-clock time, so a regression fails instead of hanging.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let expired = Arc::new(AtomicBool::new(false));
    let flag = expired.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(60));
        flag.store(true, Ordering::SeqCst);
    });
    while !done() {
        assert!(!expired.load(Ordering::SeqCst), "{what}: not within 60 s");
        tokio::task::yield_now().await;
    }
}

fn key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[9; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Runs QFEX's plan through `drive`, journaled under `name`, then replays the journal of each
/// poll endpoint opened, `polls`, its connection number and the subscriptions it opened with.
async fn run(
    name: &str,
    polls: &[(u16, &BTreeSet<Subscription>)],
    drive: impl AsyncFn(&Run),
) -> Consumer {
    // Keeps tokio from jumping the paused clock while socket I/O is under way.
    let (thaw, frozen) = mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());

    let answers = Answers::default();
    let held = answers.clone();
    let router =
        HttpRouter::new().route_fn(Method::GET, PathPattern::exact("/refdata"), move |req| {
            let symbol = req.query.as_deref().and_then(|q| q.strip_prefix("ticker="));
            let (status, body) = held.lock().unwrap()[symbol.unwrap()].clone();
            HttpReply { status, body }
        });
    // The MDS socket takes its subscriptions and is sent nothing.
    let (socket, _pusher) = WsScript::serving(|_| Responder::new(|_| Ok(Vec::new())));
    let stub = StubServer::start(socket, router).await.unwrap();
    let mut cfg = polled();
    cfg.insert(KEY_MDS_URL, &stub.ws_url(""));
    cfg.insert(KEY_REST_URL, &stub.http_url(""));

    let root = fresh_dir(name);
    let sink = SinkConfig {
        budget_bytes: 1 << 22,
        soft_limit_pct: 85,
    };
    let (sink, drain) = journal_queue(sink, key()).unwrap();
    let writer = JournalWriter::create(&root, SHARD, key()).unwrap();
    let writer = drain.spawn(writer).unwrap();
    let results = Rc::new(Cell::new(0));
    let counting = Counting {
        sink,
        results: results.clone(),
    };
    let consumer = Consumer::default();
    let limits = Qfex.caps(&cfg).unwrap().limits;
    let second = Duration::from_secs(1);
    let hour = Duration::from_secs(3_600);
    let config = MdVenueConfig {
        venue: &Qfex,
        cfg: cfg.clone(),
        specs: specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(second, second, 1, hour, Duration::MAX).unwrap(),
        clock: IngestClock::replayed(WallNs(ORIGIN * NS)),
        http_max_body: MAX_BODY,
        http_keep: fbc_runtime::HttpKeep::none(),
        conns: CONN..CONN + 4,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        liveness: Liveness::new(hour, second).unwrap(),
        write_stall: WriteStall::new(hour).unwrap(),
    };
    let (mut md, control) = MdVenue::new(config, consumer.clone()).unwrap();
    md.set_journal(Journal::new(Rc::new(RefCell::new(counting))));
    let run = Run {
        stub,
        answers,
        results,
        at: Cell::new(0),
        control,
    };
    let script = async {
        drive(&run).await;
        // Dropping the control stops the venue.
        drop(run);
    };
    let (ran, ()) = tokio::join!(md.run(), script);
    ran.unwrap();
    drop(md);
    drop(thaw);
    writer.close().unwrap();
    for &(conn, first) in polls {
        replays_the_same(&root, &cfg, conn, first, &consumer);
    }
    fs::remove_dir_all(&root).unwrap();
    consumer
}

/// Decoder replay of the poll endpoint `conn`: the events `live` saw on it, stamps included.
fn replays_the_same(
    root: &Path,
    cfg: &VenueConfig,
    conn: u16,
    first: &BTreeSet<Subscription>,
    live: &Consumer,
) {
    let replayed = Consumer::default();
    let config = MdReplayConfig {
        venue: &Qfex,
        cfg: cfg.clone(),
        plan: poll_plan(cfg, &specs(), first),
        specs: specs(),
        conn,
    };
    let mut replay = MdReplay::new(config, replayed.clone()).unwrap();
    replay
        .run(JournalReader::open(root, SHARD).unwrap())
        .unwrap();
    let mut live = live.events.borrow().clone();
    live.retain(|env| env.stamp.conn.conn == conn);
    assert!(!live.is_empty(), "connection {conn} reported nothing");
    assert_eq!(*replayed.events.borrow(), live, "connection {conn}");
}

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

/// A post-only GTC bid of one lot at `px`.
fn bid(px: i64) -> DesiredQuote {
    DesiredQuote {
        px: Ticks(px),
        qty: lots(1),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
        tag: 0,
        reduce_fallback: ReduceFallback::KeepReduceOnly,
    }
}

/// A consumer's quoter on `AAPL-USD`, Quoting on a registry of its own under QFEX's order caps,
/// with bids resting at levels 0 and 1 since it traded; then one pass with `status` as last
/// reported, wanting level 0 unchanged, level 1 gone and a new level 2.
fn quoted(status: TradingStatus) -> Quoted {
    static NEXT: AtomicU16 = AtomicU16::new(1);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("qfex_status_leases");
    fs::create_dir_all(&dir).unwrap();
    let caps = supervised_exec_caps().order;
    let qfex = Qfex.caps(&polled()).unwrap();
    let symbol = dispatch_market_data(&qfex, |s| s.venue_symbol("AAPL-USD")).unwrap();
    let market = MarketCapsConfig {
        inventory: Some(lots(50)),
        resting: Some(lots(1_000_000)),
    };
    let account = format!("acct-{}-{n}", std::process::id());
    let keys = LeaseKeys::new("synthetic", &account, &caps).with_market(AAPL, symbol.clone());
    let mut reg = Registry::with_caps(PreTradeCaps::new().with_market(AAPL, market).unwrap())
        .with_lease_keys(keys);
    let second = Duration::from_secs(1);
    let ladder = LadderConfig::new(second, Duration::ZERO, 10 * second, 1).unwrap();
    let snapshot = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: vec![],
        positions: vec![(AAPL, SignedLots(0))],
    };
    let order_key = OrderKey {
        venue: None,
        ingest: 1,
    };
    reg.resync(&ladder, &caps, &snapshot, order_key).unwrap();
    let lease = MarketLease::acquire(&dir, "synthetic", &account, &symbol).unwrap();
    reg.start(AAPL, Leases::market(lease)).unwrap();
    let lease = NamespaceLease::acquire(&dir, AccountKey::new(n), Namespace::new(n)).unwrap();
    let mut mint = CidMint::new(lease, caps.client_id, 0, 0, WallNs(0));
    let config = PlannerConfig::new(Bps(2.0), lots(2), Duration::ZERO).unwrap();
    let mut planner = ExecutionPlanner::new(config);
    let mut pass = |book: &DesiredBook, reg: &mut Registry, status, now| {
        let venue = PlanVenue {
            caps: &caps,
            account_mode: VenueMode::Normal,
            market_mode: VenueMode::Normal,
            status,
            rates: RateView::new(Vec::new()),
            batching: Batching::One,
        };
        let acct = AccountKey::new(1);
        planner
            .plan(book, reg, &venue, acct, &mut mint, MonoNs(now))
            .unwrap()
    };
    let resting =
        DesiredBook::new(AAPL)
            .with(Side::Buy, 0, bid(9_900))
            .with(Side::Buy, 1, bid(9_890));
    let placed = pass(&resting, &mut reg, TRADING, 0);
    assert_eq!(placed.commands.len(), 2);
    for (k, p) in placed.commands.iter().enumerate() {
        let vid = dispatch_market_data(&qfex, |s| s.venue_order_id(&format!("v-{k}"))).unwrap();
        let item = ItemRef {
            idx: 0,
            cid: None,
            vid: Some(vid),
        };
        let accepted = SubmitOutcome::Accepted {
            ack: AckLevel::Final,
        };
        (reg.on_outcome(p.cid, OrderOp::Place, &item, &accepted, MonoNs(1))).unwrap();
    }
    let wanted =
        DesiredBook::new(AAPL)
            .with(Side::Buy, 0, bid(9_900))
            .with(Side::Buy, 2, bid(9_880));
    let plan = pass(&wanted, &mut reg, status, 2);
    let commands = plan.commands.iter().map(|p| match p.auth.command() {
        VenueCommand::Cancel(_) => "cancel",
        VenueCommand::Place(_) => "place",
        other => panic!("{other:?}"),
    });
    let refused = plan
        .refused
        .iter()
        .map(|r| (r.side, r.level, r.why.clone()));
    Quoted {
        status,
        commands: commands.collect(),
        refused: refused.collect(),
    }
}

/// What [`quoted`] gives under each of `statuses`: the new level placed while the market trades
/// and refused otherwise, the level no longer wanted cancelled either way.
fn followed(statuses: &[TradingStatus]) -> Vec<Quoted> {
    let each = statuses.iter().map(|&status| match status {
        TRADING => Quoted {
            status,
            commands: vec!["cancel", "place"],
            refused: vec![],
        },
        _ => Quoted {
            status,
            commands: vec!["cancel"],
            refused: vec![(Side::Buy, 2, PlanRefusal::Status(status))],
        },
    });
    each.collect()
}

#[tokio::test(start_paused = true)]
async fn a_suspension_and_a_resumption_reach_the_planner_and_a_lost_read_does_not() {
    let polls = [(CONN + 1, &subs())];
    let consumer = run("qfex_status_changes", &polls, async |run| {
        run.show("aapl_active", "nvda_active");
        run.desire(subs());
        run.to(0, 2).await;
        run.show("aapl_inactive", "nvda_active");
        run.to(10, 2).await;
        run.show("aapl_active", "nvda_active");
        run.to(20, 2).await;
        // One read of each kind that shows nothing, with one that shows it between.
        let too_long = [answer("aapl_inactive"), vec![b' '; MAX_BODY]].concat();
        let nothing = [
            (500, answer("aapl_inactive")),
            (200, too_long),
            (200, b"{}".to_vec()),
            (200, answer("empty")),
        ];
        for (k, (status, body)) in nothing.into_iter().enumerate() {
            let at = 30 + 20 * k as u64;
            run.set("AAPL-USD", status, body);
            run.to(at, 2).await;
            run.show("aapl_active", "nvda_active");
            run.to(at + 10, 2).await;
        }
        // The stub was asked for each market alone, once an interval.
        let asked = run.stub.http_requests();
        assert_eq!(asked.len(), 22, "{asked:?}");
        for symbol in ["AAPL-USD", "NVDA-USD"] {
            let of = format!("/refdata?ticker={symbol}");
            let count = asked.iter().filter(|a| a.ends_with(&of)).count();
            assert_eq!(count, 11, "{symbol}: {asked:?}");
        }
    })
    .await;
    let mut reported = consumer.reported();
    reported[..2].sort_by_key(|(_, inst, _)| *inst);
    let expected = [
        (0.0, AAPL, TRADING),
        (0.0, NVDA, TRADING),
        (10.0, AAPL, HALTED),
        (20.0, AAPL, TRADING),
    ];
    assert_eq!(reported, expected);
    let planned = followed(&[TRADING, HALTED, TRADING]);
    assert_eq!(*consumer.planned.borrow(), planned);
}

#[tokio::test(start_paused = true)]
async fn an_outage_past_the_maximum_age_halts_until_an_answer_comes() {
    let polls = [(CONN + 1, &subs())];
    let consumer = run("qfex_status_outage", &polls, async |run| {
        run.show("aapl_active", "nvda_active");
        run.desire(subs());
        run.to(0, 2).await;
        run.set("AAPL-USD", 503, Vec::new());
        run.set("NVDA-USD", 503, Vec::new());
        for at in [10, 20, 30, 40, 50] {
            run.to(at, 2).await;
        }
        run.set("AAPL-USD", 200, answer("aapl_active"));
        run.to(60, 2).await;
        run.show("aapl_active", "nvda_active");
        run.to(70, 2).await;
    })
    .await;
    let mut reported = consumer.reported();
    reported[..2].sort_by_key(|(_, inst, _)| *inst);
    let expected = [
        (0.0, AAPL, TRADING),
        (0.0, NVDA, TRADING),
        (40.0, AAPL, HALTED),
        (40.0, NVDA, HALTED),
        (60.0, AAPL, TRADING),
        (70.0, NVDA, TRADING),
    ];
    assert_eq!(reported, expected);
    let planned = followed(&[TRADING, HALTED, TRADING]);
    assert_eq!(*consumer.planned.borrow(), planned);
}

#[tokio::test(start_paused = true)]
async fn the_endpoint_follows_the_desired_set_and_closes_with_the_last_subscription() {
    let aapl = BTreeSet::from([sub(AAPL, Feed::Mark)]);
    // Each opening takes two connection numbers, the socket's first.
    let polls = [(CONN + 1, &aapl), (CONN + 3, &aapl)];
    let consumer = run("qfex_status_desired", &polls, async |run| {
        run.show("aapl_active", "nvda_inactive");
        run.desire(aapl.clone());
        run.to(0, 1).await;
        run.to(3, 0).await;
        // Subscribed midway: read at once, on the endpoint already open.
        run.desire([sub(AAPL, Feed::Mark), sub(NVDA, Feed::Mark)]);
        run.to(3, 1).await;
        run.to(10, 1).await;
        run.to(13, 1).await;
        run.desire([]);
        run.to(13, 0).await;
        run.to(40, 0).await;
        // A fresh endpoint reports the market again.
        run.desire(aapl.clone());
        run.to(40, 1).await;
    })
    .await;
    let reported: Vec<(u16, Seen)> = {
        let events = consumer.events.borrow();
        let conns = events.iter().map(|env| env.stamp.conn.conn);
        conns.zip(consumer.reported()).collect()
    };
    let (conns, seen): (Vec<u16>, Vec<Seen>) = reported.into_iter().unzip();
    assert_eq!(conns, [CONN + 1, CONN + 1, CONN + 3]);
    assert_eq!(
        seen,
        [
            (0.0, AAPL, TRADING),
            (3.0, NVDA, HALTED),
            (40.0, AAPL, TRADING)
        ]
    );
}
