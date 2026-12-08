//! FBC-rqz0's done line (decision 0171): on a venue that declares it, the consumer asks the
//! order-entry session for a resync mid-epoch through `ExecOrders::resync`. The session asks the
//! codec's resync at the end of the next turn at which the epoch still places, after the
//! commands waiting, on the epoch's own connection and login; it holds no place or amend while
//! the resync runs, and its rows add or release no order held unprotected (items 3 to 5). Each
//! refusal comes at once with nothing written (item 1). Reads the buckets refuse as Normal
//! traffic go unwritten, the safety reserve kept for cancels, and later asks are refused until
//! the buckets would admit them, or for the rest of the session where they never could (item 3).
//! An answer that never comes ends the epoch at the resync deadline, counted apart; a failed read
//! over REST is `ResyncFailed`, the epoch kept (item 6). A request lapses with its epoch, a
//! rotation, a stop or a drain asked before it is asked; an answer the drain hands on ends it; a
//! drain brought as its reads are built leaves them written and told, and a stop brought then
//! leaves them unwritten and untold (item 7). The journal replays to the same reports, events and
//! counts, and exact replay finds unwritten only the reads that were not written: those the
//! buckets refused, and those a stop overtook, which replay reads as `Unwritten` (item 8).
//! fbc-oms compares the answer at its watermark, taking the ask's time as the snapshot's request
//! time, and views nothing (items 9 and 10); a place it authorized before an on-demand resync
//! that registers an orphan is refused at submit.
//!
//! Every order command is one fbc-oms built and authorized, from a registry armed on the toy's
//! market (`armed_oms`). The venue is the conformance toy, which declares the on-demand resync;
//! the clock is paused and held still but where a test moves it.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use armed_oms::{
    HELD, Held, Oms, REST, Reserved, churn, cid, order_caps, reconnected, session_config,
    session_config_for, settle, watermark,
};
use common::{Peer, ScriptedHttp, ScriptedWs};
use exec_toy::{INST_A, OWN_NS, RESYNC_RETRY};
use fbc_core::{
    AccountSummary, AssetKey, ClientOrderId, ConfigError, ConnKey, CtxCall, DecodeError,
    DecodeScope, Effects, EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec,
    ExecEndpoint, ExecEvent, ExecSink, FieldSpec, HttpFailure, HttpPlan, HttpResponse, HttpTag,
    Inbound, InboundSpans, InstrumentSpecDraft, LimitScope, MdCodec, MonoNs, NotSentReason, OpKind,
    PathStamps, RateLimit, RawFrame, RpcId, Secrets, SignedLots, SpecTable, StreamId, SubmitHandle,
    Subscription, SymbolError, TagSet, TimerTag, VenueCaps, VenueCommand, VenueConfig, VenueError,
    VenueFactory, VenueOrderSnapshot, WallNs, encode_cid,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_oms::{
    AccountView, Admission, FillLedger, FillTime, LadderConfig, LedgerConfig, OrderKey,
    PositionCheck, ResyncReport, ResyncSnapshot,
};
use fbc_runtime::{
    BucketKey, DrainBound, ExecControl, ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig,
    ExecSession, ExecSessionConfig, InFlight, Journal, Liveness, OnDemandResync, ReservedBound,
    ResyncDeadline, ResyncRefusal, SafetyReserve,
};
use tokio::time::{Instant, advance};

const SHARD: u16 = 4;
/// The connection number `session_config` stamps.
const CONN: u16 = 6;

fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ---------------------------------------------------------------------------------------------
// What a handler heard.
// ---------------------------------------------------------------------------------------------

/// One thing a handler was told, in order (a test's log, kept unboxed so it matches plainly).
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Event(ExecEvent),
    Resync(OnDemandResync),
    Submitted(RpcId, Result<(), NotSentReason>),
    Unprotected(usize),
    Ended(ConnKey),
}

type Log = Rc<RefCell<Vec<Heard>>>;
/// What the handler runs on each event before it keeps it.
type Hook = Rc<RefCell<Option<Box<dyn FnMut(&ExecEvent)>>>>;
/// What the handler runs on each event's whole envelope, after its hook.
type Whole = Rc<RefCell<Option<Box<dyn FnMut(&Envelope<ExecEvent>)>>>>;

/// Keeps what it is told, running its hooks on each event first.
#[derive(Clone, Default)]
struct Keep {
    log: Log,
    hook: Hook,
    whole: Whole,
}

impl ExecHandler for Keep {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        if let Some(hook) = self.hook.borrow_mut().as_mut() {
            hook(&env.body);
        }
        if let Some(whole) = self.whole.borrow_mut().as_mut() {
            whole(&env);
        }
        self.log.borrow_mut().push(Heard::Event(env.body));
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let receipt = handle.receipt.map(drop);
        self.log
            .borrow_mut()
            .push(Heard::Submitted(handle.rpc, receipt));
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.log.borrow_mut().push(Heard::Unprotected(orders.len()));
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.log.borrow_mut().push(Heard::Ended(key));
    }

    fn on_resync(&mut self, report: OnDemandResync) {
        self.log.borrow_mut().push(Heard::Resync(report));
    }
}

/// The on-demand reports heard, in order.
fn reports(log: &Log) -> Vec<OnDemandResync> {
    let report = |h: &Heard| match h {
        Heard::Resync(r) => Some(*r),
        _ => None,
    };
    log.borrow().iter().filter_map(report).collect()
}

/// The `ResyncEnd`s heard.
fn ends(log: &Log) -> usize {
    let end = |h: &&Heard| **h == Heard::Event(ExecEvent::ResyncEnd);
    log.borrow().iter().filter(end).count()
}

/// The receipt reported for `rpc`, if any.
fn receipt(log: &Log, rpc: RpcId) -> Option<Result<(), NotSentReason>> {
    let of = |h: &Heard| match h {
        Heard::Submitted(r, receipt) if *r == rpc => Some(*receipt),
        _ => None,
    };
    log.borrow().iter().find_map(of)
}

/// Whether the handler heard `heard`.
fn heard(log: &Log, heard: &Heard) -> bool {
    log.borrow().contains(heard)
}

/// The asked report's `at` and `wall`, the `n`th report heard.
fn asked(log: &Log, n: usize) -> (MonoNs, WallNs) {
    match reports(log)[n] {
        OnDemandResync::Asked { at, wall } => (at, wall),
        other => panic!("{other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// The session.
// ---------------------------------------------------------------------------------------------

/// A session built from `config`, its orders, and its handler.
fn keep_session(config: ExecSessionConfig) -> (ExecSession<Keep>, ExecControl, ExecOrders, Keep) {
    let keep = Keep::default();
    let (session, control) = ExecSession::new(config, keep.clone()).unwrap();
    let orders = session.orders();
    (session, control, orders, keep)
}

/// Keeps the paused clock from auto-advancing while the sockets are idle, until dropped.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Answers the login, the arm (request `arm`) and the epoch's own resync on `peer`, in frames,
/// showing `rows`, then waits until the epoch places.
async fn ready_showing(peer: &mut Peer, log: &Log, orders: &ExecOrders, arm: u64, rows: &[String]) {
    let before = ends(log);
    assert!(peer.recv().await.starts_with("auth|ts="));
    peer.send("auth|ok=1|token=toy-session-token");
    assert_eq!(peer.recv().await, format!("cod|rpc={arm}|on=1"));
    let wm = watermark(&peer.recv().await);
    peer.send(&format!("item|rpc={arm}|i=0|res=ok"));
    answer(peer, &wm, rows);
    settle(|| ends(log) == before + 1).await;
    assert!(orders.may_place());
}

/// [`ready_showing`] showing nothing, on the first epoch.
async fn ready(peer: &mut Peer, log: &Log, orders: &ExecOrders) {
    ready_showing(peer, log, orders, 1, &[]).await;
}

/// Answers the resync asked at `wm` in frames, showing `rows`.
fn answer(peer: &Peer, wm: &str, rows: &[String]) {
    peer.send(&format!("rsbegin|wm={wm}"));
    for row in rows {
        peer.send(row);
    }
    peer.send("rsend");
}

/// A resync row of our order `cid` under `vid`: a buy of `qty` at `px`, open.
fn ours(cid: ClientOrderId, vid: &str, px: i64, qty: i64) -> String {
    shown(cid, vid, px, qty, "open")
}

/// A resync row of our order `cid` under `vid`: a buy of `qty` at `px`, in state `st`.
fn shown(cid: ClientOrderId, vid: &str, px: i64, qty: i64, st: &str) -> String {
    let wire = encode_cid(&order_caps().client_id, cid).unwrap();
    format!(
        "rsorder|cid={wire}|vid={vid}|sym=TOYA-PERP|side=B|st={st}|px={px}|qty={qty}|cum=0|po=1|ro=0"
    )
}

/// The registry's two resting orders, `V-1` and `V-2`, as a resync row each shows them.
fn resting_rows(oms: &Oms) -> Vec<String> {
    vec![
        ours(oms.resting, "V-1", 130_860, 10),
        ours(oms.amendable, "V-2", 130_850, 10),
    ]
}

/// The toy's market at `qty` lots, as a resync row.
fn position(qty: i64) -> String {
    format!("rspos|sym=TOYA-PERP|qty={qty}")
}

// ---------------------------------------------------------------------------------------------
// Asked mid-epoch.
// ---------------------------------------------------------------------------------------------

/// Items 3 to 5: asked with a cancel waiting, the resync goes after it, on the epoch's own
/// connection and login, and the handler is told it was asked; while it runs, a second ask is
/// refused, and the epoch places under an outbound bound and an in-flight table of one Normal
/// entry each, which it takes no place in; its answer, showing an order of ours resting, is
/// handed on with no order held unprotected; and one asked as the handler is handed its
/// `ResyncEnd` is taken, and asked at that turn's end.
#[tokio::test(start_paused = true)]
async fn an_on_demand_resync_goes_after_what_waits_on_the_epochs_own_login_and_holds_no_place() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let mut config = session_config(&server.url(), &reserved);
    config.outbound = ReservedBound::new(1, 64).unwrap();
    config.in_flight = InFlight::new(ReservedBound::new(1, 64).unwrap());
    let (mut session, control, orders, keep) = keep_session(config);
    let (log, hook) = (Rc::clone(&keep.log), Rc::clone(&keep.hook));
    let oms = Rc::new(RefCell::new(Oms::armed()));
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        let (cancel, place) = {
            let mut oms = oms.borrow_mut();
            (oms.cancel(), oms.place())
        };
        let cancelled = orders.submit(cancel).unwrap();
        assert_eq!(orders.resync(), Ok(()));
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        let first = peer.recv().await;
        assert!(
            first.starts_with(&format!("cancel|rpc={}|", cancelled.0)),
            "{first}"
        );
        let w2 = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 1).await;
        let (_, wall) = asked(&log, 0);
        assert_eq!(wall.0.to_string(), w2);
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        // The cancel answered, the in-flight table holds nothing: the resync takes no place.
        peer.send(&format!("item|rpc={}|i=0|res=ok", cancelled.0));
        let answered = |h: &Heard| matches!(h, Heard::Event(ExecEvent::Outcome { rpc, .. }) if *rpc == cancelled);
        settle(|| log.borrow().iter().any(answered)).await;
        // The epoch places while it runs.
        assert!(orders.may_place());
        let placed = orders.submit(place).unwrap();
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("place|rpc={}|", placed.0)),
            "{written}"
        );
        settle(|| receipt(&log, placed).is_some()).await;
        // Asked again as the handler is handed the answer's `ResyncEnd`.
        let again = Rc::new(Cell::new(None));
        let (taken, asking) = (Rc::clone(&again), orders.clone());
        *hook.borrow_mut() = Some(Box::new(move |e| {
            if *e == ExecEvent::ResyncEnd {
                taken.set(Some(asking.resync()));
            }
        }));
        let rows = [resting_rows(&oms.borrow()), vec![position(0)]].concat();
        answer(&peer, &w2, &rows);
        settle(|| ends(&log) == 2).await;
        *hook.borrow_mut() = None;
        assert_eq!(again.get(), Some(Ok(())));
        let w3 = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 2).await;
        assert_eq!(asked(&log, 1).1.0.to_string(), w3);
        answer(&peer, &w3, &[]);
        settle(|| ends(&log) == 3).await;
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
        (cancelled, placed, w2)
    };
    let (run, (cancelled, placed, w2)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);

    let log = keep.log.borrow();
    // The cancel was reported sent before the resync was asked, and the place after.
    let at = |h: &Heard| log.iter().position(|x| x == h).unwrap();
    let first_ask = log
        .iter()
        .position(|h| matches!(h, Heard::Resync(_)))
        .unwrap();
    assert!(at(&Heard::Submitted(cancelled, Ok(()))) < first_ask);
    assert!(first_ask < at(&Heard::Submitted(placed, Ok(()))));
    // Its answer was handed on whole under its watermark, and no order was held unprotected.
    let begin = at(&Heard::Event(ExecEvent::ResyncBegin {
        watermark: WallNs(w2.parse().unwrap()),
    }));
    assert!(matches!(
        &log[begin + 1],
        Heard::Event(ExecEvent::ResyncOrder(_))
    ));
    assert!(matches!(
        &log[begin + 2],
        Heard::Event(ExecEvent::ResyncOrder(_))
    ));
    assert!(!log.iter().any(|h| matches!(h, Heard::Unprotected(_))));
    // The arm's nonce, the cancel's and the place's: the toy's resync asks for none.
    assert_eq!(*reserved.lock().unwrap(), [vec![0], vec![1], vec![2]]);
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_unwritten), (2, 0));
    assert_eq!((c.on_demand_timeouts, c.resync_timeouts), (0, 0));
    assert_eq!((c.unready_refusals, c.in_flight_refusals), (0, 0));
}

/// Item 1: each refusal comes at once, nothing written: the epoch does not place (before the
/// login, and while its arm and its own resync are pending), one taken has not ended (requested,
/// then asked), the session's drain has begun, and the session has run.
#[tokio::test(start_paused = true)]
async fn each_refusal_comes_at_once_with_nothing_written() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
    let log = Rc::clone(&keep.log);
    let asking = orders.clone();
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let wm = watermark(&peer.recv().await);
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        peer.send("item|rpc=1|i=0|res=ok");
        let armed = |h: &Heard| matches!(h, Heard::Event(ExecEvent::Outcome { rpc, .. }) if *rpc == RpcId(1));
        settle(|| log.borrow().iter().any(armed)).await;
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        churn().await;
        assert!(peer.quiet());
        answer(&peer, &wm, &[]);
        settle(|| ends(&log) == 1).await;
        assert_eq!(orders.resync(), Ok(()));
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        let w2 = watermark(&peer.recv().await);
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        answer(&peer, &w2, &[]);
        settle(|| ends(&log) == 2).await;
        // The drain's beginning: refused, and nothing more is written.
        control.drain_then_stop(DrainBound::new(Duration::from_secs(1)).unwrap());
        settle(|| !orders.may_place()).await;
        assert_eq!(orders.resync(), Err(ResyncRefusal::Ended));
        assert_eq!(peer.next().await, None);
        control
    };
    let (run, _control) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(asking.resync(), Err(ResyncRefusal::Ended));
    assert_eq!(reports(&keep.log).len(), 1);
    assert_eq!(session.counters().on_demand_resyncs, 1);
}

/// Item 2: a venue whose caps declare no on-demand resync refuses it, on an epoch that places
/// too, and nothing is written.
#[tokio::test(start_paused = true)]
async fn a_venue_declaring_none_refuses_it_with_nothing_written() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let venue = Held::without_on_demand();
    let reserve = SafetyReserve::percent(0).unwrap();
    let config = session_config_for(venue, reserve, &server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    assert_eq!(orders.resync(), Err(ResyncRefusal::Unsupported));
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Err(ResyncRefusal::Unsupported));
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert!(reports(&keep.log).is_empty());
    assert_eq!(session.counters().on_demand_resyncs, 0);
}

// ---------------------------------------------------------------------------------------------
// The buckets, the journal and replay.
// ---------------------------------------------------------------------------------------------

fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[7; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The events and on-demand reports heard, in order: what a replay hands on too.
fn replayed(log: &Log) -> Vec<Heard> {
    let kept = |h: &&Heard| matches!(h, Heard::Event(_) | Heard::Resync(_));
    log.borrow().iter().filter(kept).cloned().collect()
}

/// Items 3 and 8: an account limit counting resync reads and cancels, half of it kept for
/// safety traffic, its Normal half full: an on-demand resync's read goes unwritten, nothing of it
/// run, the handler told so and the reserve kept; the next ask is refused for the buckets until
/// they would admit the read, while a cancel still goes out from the reserve; once the window
/// has slid, an ask is written and answered for its own watermark. The session's journal replays
/// to the same reports, events and on-demand count, and exact replay finds only the refused read
/// unwritten.
#[tokio::test(start_paused = true)]
async fn reads_the_buckets_refuse_go_unwritten_the_reserve_kept_and_replay_finds_them_so() {
    let thaw = freeze();
    let root = fresh_dir("on-demand-replay");
    let (queue, drain) = journal_queue(
        SinkConfig {
            budget_bytes: 1 << 20,
            soft_limit_pct: 85,
        },
        redaction_key(),
    )
    .unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let mut server = ScriptedWs::start().await;
    let limits = vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Query, OpKind::Cancel]),
        per: Duration::from_secs(1),
        units: 4,
    }];
    let venue = Held::with_limits(limits);
    let reserve = SafetyReserve::percent(50).unwrap();
    let config = session_config_for(venue, reserve, &server.url(), &Reserved::default());
    let (cfg, rates) = (config.cfg.clone(), config.limiter.clone());
    let (mut session, control, orders, keep) = keep_session(config);
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let log = Rc::clone(&keep.log);
    let oms = Rc::new(RefCell::new(Oms::armed()));
    let used = move || rates.used(Instant::now(), 0, BucketKey::Shared);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        ready(&mut peer, &log, &orders).await;
        // The epoch's own resync took one unit, as safety traffic; the first ask takes the
        // Normal half's last.
        assert_eq!(used(), 1);
        orders.resync().unwrap();
        let w2 = watermark(&peer.recv().await);
        answer(&peer, &w2, &[position(0)]);
        settle(|| ends(&log) == 2).await;
        assert_eq!(used(), 2);
        // The Normal half is full: the next ask's read goes unwritten.
        orders.resync().unwrap();
        settle(|| reports(&log).len() == 2).await;
        assert_eq!(reports(&log)[1], OnDemandResync::Unwritten);
        churn().await;
        assert!(peer.quiet());
        assert_eq!(used(), 2);
        assert_eq!(orders.resync(), Err(ResyncRefusal::RateBudget));
        // A cancel still goes out, from the reserve.
        let cancel = oms.borrow_mut().cancel();
        let command = cancel.command().clone();
        let cancelled = orders.submit(cancel).unwrap();
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("cancel|rpc={}|", cancelled.0)),
            "{written}"
        );
        assert_eq!(used(), 3);
        // Once the window has slid, an ask is written and answered for its own watermark.
        advance(opened + Duration::from_secs(1) - Instant::now()).await;
        assert_eq!(orders.resync(), Ok(()));
        let w3 = watermark(&peer.recv().await);
        assert_ne!(w3, w2);
        answer(&peer, &w3, &[position(0)]);
        settle(|| ends(&log) == 3).await;
        assert_eq!(asked(&log, 2).1.0.to_string(), w3);
        churn().await;
        drop(control);
        while peer.next().await.is_some() {}
        (cancelled, command)
    };
    let (run, (cancelled, command)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_unwritten), (3, 1));
    drop(session);
    writer.close().unwrap();

    let again = Keep::default();
    let config = ExecReplayConfig {
        venue,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
    };
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    replay.set_commands(move |rpc| (rpc == cancelled).then(|| command.clone()));
    replay
        .run(JournalReader::open(&root, SHARD).unwrap())
        .unwrap();
    assert_eq!(replayed(&again.log), replayed(&keep.log));
    let counted = replay.counters();
    assert_eq!(counted.on_demand_resyncs, 3);
    // The epoch's own resync and the three asked of the codec.
    assert_eq!(counted.resyncs, 4);
    let exact = replay.exact().unwrap();
    assert_eq!((exact.unwritten, exact.differences.len()), (1, 0));
    assert!(exact.matched > 0);
}

/// The toy at `ws`, resyncing over REST under `rest`.
fn rest_config(
    venue: &'static Held,
    reserve: SafetyReserve,
    ws: &str,
    rest: &str,
) -> ExecSessionConfig {
    let mut config = session_config_for(venue, reserve, ws, &Reserved::default());
    config.cfg.insert(REST, rest);
    config
}

/// The next request the HTTP server read, the session let run until it has.
async fn requested(http: &mut ScriptedHttp) -> common::Exchange {
    for _ in 0..100_000 {
        if let Some(exchange) = http.try_request() {
            return exchange;
        }
        tokio::task::yield_now().await;
    }
    panic!("nothing requested");
}

/// The resync's watermark in its request line, `GET /resync?ts=<wall>`.
fn rest_watermark(line: &str) -> String {
    line.strip_prefix("GET /resync?ts=").unwrap().to_owned()
}

const OK: &str = "HTTP/1.1 200 OK";

/// Item 3: reads that could never fit the Normal part of a bucket (a read over REST and the
/// connection it opens, against a limit of two units half kept for safety traffic) go unwritten,
/// and every later ask is refused for the buckets, for the rest of the session.
#[tokio::test(start_paused = true)]
async fn reads_that_never_fit_as_normal_traffic_are_refused_for_the_rest_of_the_session() {
    let thaw = freeze();
    let (mut server, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let limits = vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Rest, OpKind::Connect]),
        per: Duration::from_secs(1),
        units: 2,
    }];
    let venue = Held::with_limits(limits);
    let reserve = SafetyReserve::percent(50).unwrap();
    let config = rest_config(venue, reserve, &server.url(), &http.url(""));
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        // The connection's own charge slides out of the window before the login is answered,
        // so the epoch's own read and its connection fit the whole bucket.
        advance(Duration::from_secs(1)).await;
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let own = requested(&mut http).await;
        let wm = rest_watermark(&own.line);
        peer.send("item|rpc=1|i=0|res=ok");
        own.answer(OK, &format!("rsbegin|wm={wm}\nrsend")).await;
        settle(|| ends(&log) == 1).await;
        assert!(orders.may_place());
        assert_eq!(orders.resync(), Ok(()));
        settle(|| !reports(&log).is_empty()).await;
        assert_eq!(reports(&log), [OnDemandResync::Unwritten]);
        assert_eq!(orders.resync(), Err(ResyncRefusal::RateBudget));
        advance(Duration::from_secs(10)).await;
        churn().await;
        assert_eq!(orders.resync(), Err(ResyncRefusal::RateBudget));
        assert!(http.try_request().is_none());
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_unwritten), (1, 1));
}

// ---------------------------------------------------------------------------------------------
// The deadline, a failed read, and lapses.
// ---------------------------------------------------------------------------------------------

/// Item 6: an on-demand resync unanswered at the consumer's resync deadline ends the epoch as a
/// drop, counted apart from the epoch's own resync, with no close frame; the next epoch arms and
/// resyncs again.
#[tokio::test(start_paused = true)]
async fn an_on_demand_resync_unanswered_at_its_deadline_ends_the_epoch_as_a_drop() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let mut config = session_config(&server.url(), &Reserved::default());
    config.resync_deadline = ResyncDeadline::new(Duration::from_secs(2)).unwrap();
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        orders.resync().unwrap();
        assert!(peer.recv().await.starts_with("resync|ts="));
        settle(|| reports(&log).len() == 1).await;
        advance(Duration::from_secs(2) - ms(1)).await;
        churn().await;
        assert!(!heard(&log, &Heard::Ended(key(0))));
        advance(ms(1)).await;
        settle(|| heard(&log, &Heard::Ended(key(0)))).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        let mut next = reconnected(&mut server).await;
        ready_showing(&mut next, &log, &orders, 2, &[]).await;
        assert_eq!(orders.resync(), Ok(()));
        let w = watermark(&next.recv().await);
        answer(&next, &w, &[]);
        settle(|| ends(&log) == 3).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.on_demand_timeouts, c.resync_timeouts), (1, 0));
    assert_eq!(c.on_demand_resyncs, 2);
}

/// Item 6 over REST: an on-demand read that fails is `ResyncFailed` under its watermark, asked
/// again by nothing, the epoch kept and placing; the next ask is written and answered. Item 8:
/// the session's journal replays to the same `Asked` reports, each read over HTTP, and the same
/// events, and exact replay finds every request it asked.
#[tokio::test(start_paused = true)]
async fn an_on_demand_read_that_fails_is_resync_failed_and_the_epoch_goes_on() {
    let thaw = freeze();
    let root = fresh_dir("on-demand-rest-replay");
    let (queue, sink) = journal_queue(
        SinkConfig {
            budget_bytes: 1 << 20,
            soft_limit_pct: 85,
        },
        redaction_key(),
    )
    .unwrap();
    let writer = sink
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let (mut server, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let reserve = SafetyReserve::percent(0).unwrap();
    let config = rest_config(&HELD, reserve, &server.url(), &http.url(""));
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let log = Rc::clone(&keep.log);
    let oms = Rc::new(RefCell::new(Oms::armed()));
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let own = requested(&mut http).await;
        let wm = rest_watermark(&own.line);
        peer.send("item|rpc=1|i=0|res=ok");
        own.answer(OK, &format!("rsbegin|wm={wm}\nrsend")).await;
        settle(|| ends(&log) == 1).await;
        assert_eq!(orders.resync(), Ok(()));
        let failing = requested(&mut http).await;
        let w2 = rest_watermark(&failing.line);
        settle(|| reports(&log).len() == 1).await;
        assert_eq!(asked(&log, 0).1.0.to_string(), w2);
        failing
            .answer("HTTP/1.1 500 Internal Server Error", "")
            .await;
        let failed = Heard::Event(ExecEvent::ResyncFailed {
            watermark: WallNs(w2.parse().unwrap()),
        });
        settle(|| heard(&log, &failed)).await;
        // Nothing asks it again, and the epoch places.
        advance(RESYNC_RETRY + ms(1)).await;
        churn().await;
        assert!(http.try_request().is_none());
        assert!(orders.may_place());
        let place = oms.borrow_mut().place();
        let command = place.command().clone();
        let placed = orders.submit(place).unwrap();
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("place|rpc={}|", placed.0)),
            "{written}"
        );
        assert_eq!(orders.resync(), Ok(()));
        let next = requested(&mut http).await;
        let w3 = rest_watermark(&next.line);
        next.answer(OK, &format!("rsbegin|wm={w3}\n{}\nrsend", position(0)))
            .await;
        settle(|| ends(&log) == 2).await;
        assert!(!heard(&log, &Heard::Ended(key(0))));
        drop(control);
        while peer.next().await.is_some() {}
        (placed, command)
    };
    let (run, (placed, command)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_timeouts), (2, 0));
    assert_eq!(c.attempts, 1);
    drop(session);
    writer.close().unwrap();

    let again = Keep::default();
    let config = ExecReplayConfig {
        venue: &HELD,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
    };
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    replay.set_commands(move |rpc| (rpc == placed).then(|| command.clone()));
    replay
        .run(JournalReader::open(&root, SHARD).unwrap())
        .unwrap();
    let asks = |log: &Log| {
        let asked = |r: &OnDemandResync| matches!(r, OnDemandResync::Asked { .. });
        reports(log).iter().filter(|r| asked(r)).count()
    };
    assert_eq!(asks(&again.log), 2);
    assert_eq!(replayed(&again.log), replayed(&keep.log));
    assert_eq!(replay.counters().on_demand_resyncs, 2);
    let exact = replay.exact().unwrap();
    assert_eq!((exact.unwritten, exact.differences.len()), (0, 0));
}

/// Item 7: a request taken as the connection's rotation falls due is never asked, nor told, and
/// the next epoch holds none.
#[tokio::test(start_paused = true)]
async fn a_request_taken_as_the_rotation_falls_due_lapses_with_its_epoch() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let reserve = SafetyReserve::percent(0).unwrap();
    let venue = Held::living(Duration::from_secs(10));
    let mut config = session_config_for(venue, reserve, &server.url(), &Reserved::default());
    config.liveness = Liveness::new(Duration::from_secs(3_600), Duration::from_secs(2)).unwrap();
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        ready(&mut peer, &log, &orders).await;
        advance(opened + Duration::from_secs(8) - ms(1) - Instant::now()).await;
        churn().await;
        assert_eq!(orders.resync(), Ok(()));
        advance(ms(1)).await;
        settle(|| heard(&log, &Heard::Ended(key(0)))).await;
        assert_eq!(peer.next().await, None);
        let mut next = server.accept().await;
        ready_showing(&mut next, &log, &orders, 2, &[]).await;
        churn().await;
        assert!(next.quiet());
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert!(reports(&keep.log).is_empty());
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.rotations), (0, 1));
}

/// Item 7: a request asked and written whose connection drops before its answer lapses with its
/// epoch: its deadline never falls, its answer never reaches the handler, and the next epoch
/// takes a request of its own.
#[tokio::test(start_paused = true)]
async fn a_request_whose_connection_drops_before_its_answer_lapses_with_its_epoch() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let mut config = session_config(&server.url(), &Reserved::default());
    config.resync_deadline = ResyncDeadline::new(Duration::from_secs(2)).unwrap();
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        orders.resync().unwrap();
        let w2 = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 1).await;
        peer.drop_conn();
        settle(|| heard(&log, &Heard::Ended(key(0)))).await;
        let mut next = reconnected(&mut server).await;
        ready_showing(&mut next, &log, &orders, 2, &[]).await;
        // The old answer, sent on the new connection, is no answer to anything asked there.
        answer(&next, &w2, &[]);
        churn().await;
        advance(Duration::from_secs(3)).await;
        churn().await;
        assert_eq!(orders.resync(), Ok(()));
        let w3 = watermark(&next.recv().await);
        answer(&next, &w3, &[]);
        settle(|| ends(&log) == 3).await;
        drop(control);
        while next.next().await.is_some() {}
        w2
    };
    let (run, w2) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let old = Heard::Event(ExecEvent::ResyncBegin {
        watermark: WallNs(w2.parse().unwrap()),
    });
    assert!(!heard(&keep.log, &old));
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_timeouts), (2, 0));
}

/// Item 7: a request taken just before the consumer drops the control is never asked, nor told.
#[tokio::test(start_paused = true)]
async fn a_request_taken_as_the_control_drops_is_never_asked() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Ok(()));
        drop(control);
        while let Some(frame) = peer.next().await {
            assert!(!frame.starts_with("resync|"), "{frame}");
        }
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert!(reports(&keep.log).is_empty());
    assert_eq!(session.counters().on_demand_resyncs, 0);
}

/// The session control an [`ActsAsAsked`] codec drains or drops, kept for the session's life.
type Slot = Mutex<Option<ExecControl>>;

/// What an [`ActingCodec`] does with the control in its slot once it has built an on-demand
/// resync.
#[derive(Clone, Copy)]
enum Act {
    /// Asks the session's drain.
    Drain,
    /// Drops the control: the session's stop.
    Stop,
}

/// The toy as [`HELD`] declares it, whose codec asks the session's drain, or brings its stop,
/// from within each on-demand resync it is asked: as another thread would after the turn read
/// neither, before the resync's reads are written.
struct ActsAsAsked {
    slot: &'static Slot,
    act: Act,
}

impl VenueFactory for ActsAsAsked {
    fn id(&self) -> &'static str {
        HELD.id()
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        HELD.config_schema()
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        HELD.caps(cfg)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        HELD.parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        HELD.discover(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        HELD.plan_md(cfg, specs, subs)
    }

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        HELD.md_codec(cfg, ep)
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        HELD.plan_exec(cfg)
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let (slot, act) = (self.slot, self.act);
        let wrap = move |inner| -> Box<dyn ExecCodec> {
            Box::new(ActingCodec {
                inner,
                slot,
                act,
                resyncs: 0,
            })
        };
        HELD.exec_codec(cfg, creds).map(|built| built.map(wrap))
    }

    fn test_connection(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        HELD.test_connection(cfg, creds)
    }
}

/// The toy's codec, doing `act` with the control in `slot` once it has built each resync after
/// the first, which is the epoch's own.
struct ActingCodec {
    inner: Box<dyn ExecCodec>,
    slot: &'static Slot,
    act: Act,
    resyncs: usize,
}

impl ExecCodec for ActingCodec {
    fn nonces_for(&self, call: CtxCall) -> u16 {
        self.inner.nonces_for(call)
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.on_open(stream, ctx, fx);
    }

    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        self.inner.encode(cmd, rpc, specs, ctx, t, fx)
    }

    fn on_frame(
        &mut self,
        stream: StreamId,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        self.inner.on_frame(stream, f, scope, specs, sink, fx)
    }

    fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        self.inner.on_http(tag, resp, scope, specs, sink, fx)
    }

    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.on_timer(tag, ctx, fx);
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.inner.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.resync(ctx, fx);
        self.resyncs += 1;
        if self.resyncs == 1 {
            return;
        }
        let mut slot = self.slot.lock().unwrap();
        match self.act {
            Act::Drain => {
                if let Some(control) = slot.as_ref() {
                    control.drain_then_stop(DrainBound::new(Duration::from_secs(1)).unwrap());
                }
            }
            Act::Stop => drop(slot.take()),
        }
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.inner.redact_inbound(input)
    }
}

/// Items 3 and 7, with 0169 item 2: the consumer's drain, asked from another thread after the
/// turn read none and before the on-demand resync's read is written, leaves that read written and
/// the handler told `Asked`, as a command reported sent is written; the drain then ends the
/// session. The journal replays to the same report.
#[tokio::test(start_paused = true)]
async fn a_drain_asked_as_the_resync_is_built_leaves_it_written_and_told_asked() {
    let thaw = freeze();
    let root = fresh_dir("on-demand-drain");
    let (queue, sink) = journal_queue(
        SinkConfig {
            budget_bytes: 1 << 20,
            soft_limit_pct: 85,
        },
        redaction_key(),
    )
    .unwrap();
    let writer = sink
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let mut server = ScriptedWs::start().await;
    let slot: &'static Slot = Box::leak(Box::new(Mutex::new(None)));
    let act = Act::Drain;
    let venue: &'static ActsAsAsked = Box::leak(Box::new(ActsAsAsked { slot, act }));
    let mut config = session_config(&server.url(), &Reserved::default());
    config.venue = venue;
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    *slot.lock().unwrap() = Some(control);
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Ok(()));
        let mut frames = Vec::new();
        while let Some(frame) = peer.next().await {
            frames.push(frame);
        }
        frames
    };
    let (run, frames) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(reports(&keep.log).len(), 1);
    let (_, wall) = asked(&keep.log, 0);
    assert_eq!(frames, [format!("resync|ts={}", wall.0)]);
    assert_eq!(session.counters().on_demand_resyncs, 1);
    drop(session);
    writer.close().unwrap();

    let again = Keep::default();
    let config = ExecReplayConfig {
        venue: &HELD,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
    };
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    replay
        .run(JournalReader::open(&root, SHARD).unwrap())
        .unwrap();
    assert_eq!(replayed(&again.log), replayed(&keep.log));
    let exact = replay.exact().unwrap();
    assert_eq!((exact.unwritten, exact.differences.len()), (0, 0));
}

/// Item 7: a request the handler makes as it is handed an answer's `ResyncEnd`, asking the drain
/// in the same call, is taken but never asked, nor told; the drain ends the session with nothing
/// more written.
#[tokio::test(start_paused = true)]
async fn a_request_taken_as_the_handler_asks_the_drain_is_never_asked() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let (log, hook) = (Rc::clone(&keep.log), Rc::clone(&keep.hook));
    let taken = Rc::new(Cell::new(None));
    let seen = Rc::clone(&taken);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Ok(()));
        let w2 = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 1).await;
        let asking = orders.clone();
        *hook.borrow_mut() = Some(Box::new(move |e| {
            if *e == ExecEvent::ResyncEnd {
                seen.set(Some(asking.resync()));
                control.drain_then_stop(DrainBound::new(Duration::from_secs(1)).unwrap());
            }
        }));
        answer(&peer, &w2, &[]);
        let mut frames = Vec::new();
        while let Some(frame) = peer.next().await {
            frames.push(frame);
        }
        frames
    };
    let (run, frames) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(taken.get(), Some(Ok(())));
    assert!(frames.is_empty(), "{frames:?}");
    assert_eq!(ends(&keep.log), 2);
    assert_eq!(reports(&keep.log).len(), 1);
    assert_eq!(session.counters().on_demand_resyncs, 1);
}

/// Item 7: an asked request whose answer the drain hands on is ended by its `ResyncEnd` as at any
/// turn. The drain is asked as the handler is handed a venue mode, the whole answer waiting behind
/// it; its `ResyncEnd` is handed on, no deadline is counted, and nothing more is written.
#[tokio::test(start_paused = true)]
async fn an_asked_request_answered_during_the_drain_is_handed_on() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let (log, hook) = (Rc::clone(&keep.log), Rc::clone(&keep.hook));
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Ok(()));
        let w2 = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 1).await;
        *hook.borrow_mut() = Some(Box::new(move |e| {
            if matches!(e, ExecEvent::Mode { .. }) {
                control.drain_then_stop(DrainBound::new(Duration::from_secs(1)).unwrap());
            }
        }));
        let answer = [format!("rsbegin|wm={w2}"), "rsend".to_owned()];
        peer.send_all([["mode|m=normal".to_owned()].as_slice(), &answer].concat());
        let mut frames = Vec::new();
        while let Some(frame) = peer.next().await {
            frames.push(frame);
        }
        (frames, w2)
    };
    let (run, (frames, w2)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert!(frames.is_empty(), "{frames:?}");
    assert_eq!(reports(&keep.log).len(), 1);
    let log = keep.log.borrow();
    let begin = Heard::Event(ExecEvent::ResyncBegin {
        watermark: WallNs(w2.parse().unwrap()),
    });
    let at = log.iter().position(|h| *h == begin).unwrap();
    assert_eq!(
        log[at + 1..],
        [Heard::Event(ExecEvent::ResyncEnd), Heard::Ended(key(0))]
    );
    let c = session.counters();
    assert_eq!((c.on_demand_resyncs, c.on_demand_timeouts), (1, 0));
    assert_eq!((c.drained, c.drains_cut), (2, 0));
}

/// Items 3 and 7: the consumer's stop, brought from another thread after the turn read none and
/// before the on-demand resync's read is written, leaves that read unwritten and the handler told
/// nothing of it, though the codec was asked; the session ends. Item 8: the journal holds the
/// context with no write behind it, so its replay hands `Unwritten`, as item 8 reads any record
/// after the context that is not its write, and exact replay counts the read unwritten.
#[tokio::test(start_paused = true)]
async fn a_stop_brought_as_the_resync_is_built_writes_nothing_of_it_and_tells_nothing() {
    let thaw = freeze();
    let root = fresh_dir("on-demand-stop");
    let (queue, sink) = journal_queue(
        SinkConfig {
            budget_bytes: 1 << 20,
            soft_limit_pct: 85,
        },
        redaction_key(),
    )
    .unwrap();
    let writer = sink
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let mut server = ScriptedWs::start().await;
    let slot: &'static Slot = Box::leak(Box::new(Mutex::new(None)));
    let act = Act::Stop;
    let venue: &'static ActsAsAsked = Box::leak(Box::new(ActsAsAsked { slot, act }));
    let mut config = session_config(&server.url(), &Reserved::default());
    config.venue = venue;
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    *slot.lock().unwrap() = Some(control);
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        assert_eq!(orders.resync(), Ok(()));
        let mut frames = Vec::new();
        while let Some(frame) = peer.next().await {
            frames.push(frame);
        }
        frames
    };
    let (run, frames) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert!(slot.lock().unwrap().is_none());
    assert!(frames.is_empty(), "{frames:?}");
    assert!(reports(&keep.log).is_empty());
    assert_eq!(session.counters().on_demand_resyncs, 1);
    drop(session);
    writer.close().unwrap();
    let again = Keep::default();
    let config = ExecReplayConfig {
        venue: &HELD,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
    };
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    replay
        .run(JournalReader::open(&root, SHARD).unwrap())
        .unwrap();
    assert_eq!(reports(&again.log), [OnDemandResync::Unwritten]);
    assert_eq!(replay.counters().on_demand_resyncs, 1);
    let exact = replay.exact().unwrap();
    assert_eq!((exact.unwritten, exact.differences.len()), (1, 0));
}

// ---------------------------------------------------------------------------------------------
// fbc-oms.
// ---------------------------------------------------------------------------------------------

/// The Unknown ladder's configuration `Oms` resyncs under.
fn ladder() -> LadderConfig {
    LadderConfig::new(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    )
    .unwrap()
}

/// The snapshots the handler heard, each from its `ResyncBegin` to its `ResyncEnd`.
type Snapshots = Rc<
    RefCell<
        Vec<(
            WallNs,
            Vec<VenueOrderSnapshot>,
            Vec<(fbc_core::InstrumentId, SignedLots)>,
        )>,
    >,
>;

/// A hook gathering each snapshot handed on into `snaps`.
fn gather(snaps: &Snapshots) -> Box<dyn FnMut(&ExecEvent)> {
    let snaps = Rc::clone(snaps);
    Box::new(move |e| {
        let mut snaps = snaps.borrow_mut();
        match e {
            ExecEvent::ResyncBegin { watermark } => {
                snaps.push((*watermark, Vec::new(), Vec::new()))
            }
            ExecEvent::ResyncOrder(o) => snaps.last_mut().unwrap().1.push(o.clone()),
            ExecEvent::ResyncPosition { inst, qty, .. } => {
                snaps.last_mut().unwrap().2.push((*inst, *qty));
            }
            _ => {}
        }
    })
}

/// Applies the `n`th snapshot gathered through fbc-oms as an on-demand resync, its request time
/// the ask's `at`, under the `ingest`th ordering key.
fn apply(oms: &mut Oms, snaps: &Snapshots, n: usize, at: MonoNs, ingest: u64) -> ResyncReport {
    let (watermark, orders, positions) = snaps.borrow()[n].clone();
    let snap = ResyncSnapshot {
        watermark,
        requested_at: at,
        orders,
        positions,
    };
    let key = OrderKey {
        venue: None,
        ingest,
    };
    oms.reg
        .resync_on_demand(&ladder(), &order_caps(), &snap, key)
        .unwrap()
}

/// A fill of our resting order `V-1`, `cid`, of `qty` lots under fill id `fid`, leaving `cum`
/// lots filled, its matching-engine time `ts`, as the toy writes it.
fn fill_of(cid: ClientOrderId, fid: &str, qty: i64, cum: i64, ts: i64) -> String {
    let wire = encode_cid(&order_caps().client_id, cid).unwrap();
    format!(
        "fill|seq=1|sym=TOYA-PERP|fid={fid}|vid=V-1|cid={wire}|side=B|px=130860|qty={qty}\
         |cum={cum}|liq=M|fee=0|fa=USDC|pnl=0|fund=0|ts={ts}"
    )
}

/// The registry's two resting orders as a resync row each shows them, `V-1` with `cum` lots
/// filled.
fn rows_filled(oms: &Oms, cum: i64) -> Vec<String> {
    let wire = encode_cid(&order_caps().client_id, oms.resting).unwrap();
    let filled = format!(
        "rsorder|cid={wire}|vid=V-1|sym=TOYA-PERP|side=B|st=open|px=130860|qty=10|cum={cum}|po=1|ro=0"
    );
    vec![filled, ours(oms.amendable, "V-2", 130_850, 10)]
}

/// Applies the fill the handler was handed last through `ledger` and fbc-oms, at its receive
/// time, timed by its matching-engine time.
fn apply_last_fill(oms: &mut Oms, ledger: &mut FillLedger, fills: &Fills) {
    let env = fills.borrow().last().cloned().unwrap();
    let ExecEvent::Fill(fill) = &env.body else {
        unreachable!()
    };
    let time = env.exch_ts.map(|exch| FillTime {
        exch,
        kind: env.exch_ts_kind,
        aligned: WallNs(exch.0),
    });
    match ledger.admit(fill, time, env.stamp.recv_mono) {
        Admission::Apply(accepted) => drop(oms.reg.apply_fill(accepted).unwrap()),
        other => panic!("{other:?}"),
    }
}

/// The fills the handler was handed, whole.
type Fills = Rc<RefCell<Vec<Envelope<ExecEvent>>>>;

/// One round of [`fbc_oms_compares_each_answer_at_its_watermark_and_views_nothing`]: the lots
/// filled before the ask; the lots filled after it, with how far past its watermark they were
/// timed; and the venue's position shown.
type Round = (i64, Option<(i64, i64)>, i64);

/// Items 9 and 10, and the record's proof: fbc-oms compares each on-demand answer at its
/// watermark, its request time the ask's own. A fill that arrived before the ask is folded and
/// the answer showing it agrees; one that arrived after the ask, timed at its watermark, is
/// counted and the answer showing it agrees; one that arrived after the ask, timed after its
/// watermark, which the answer shows all the same, is a `Desync` with the inventory unchanged;
/// and the next answer agrees again, that fill folded. None views the account's open orders,
/// though asked well after the stream was reported live on the toy's zero lag bound.
#[tokio::test(start_paused = true)]
async fn fbc_oms_compares_each_answer_at_its_watermark_and_views_nothing() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let (log, hook) = (Rc::clone(&keep.log), Rc::clone(&keep.hook));
    let snaps = Snapshots::default();
    let fills = Fills::default();
    *hook.borrow_mut() = Some(gather(&snaps));
    let kept = Rc::clone(&fills);
    *keep.whole.borrow_mut() = Some(Box::new(move |env| {
        if matches!(env.body, ExecEvent::Fill(_)) {
            kept.borrow_mut().push(env.clone());
        }
    }));
    let oms = Rc::new(RefCell::new(Oms::armed()));
    let shared = Rc::clone(&oms);
    let mut ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3_600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap();
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        let resting = oms.borrow().resting;
        // An epoch end and a live report since the registry's view: it no longer views.
        {
            let mut oms = oms.borrow_mut();
            oms.reg.order_entry_epoch_ended(MonoNs(2_000));
            oms.reg.order_entry_stream_live(MonoNs(3_000));
            assert_eq!(
                oms.reg.account_view(&order_caps()),
                AccountView::From(MonoNs(3_000))
            );
        }
        let mut checks = Vec::new();
        let mut positions = Vec::new();
        let rounds: [Round; 4] = [
            (2, None, 2),
            (0, Some((3, 0)), 5),
            (0, Some((1, 1)), 6),
            (0, None, 6),
        ];
        let mut filled = 0;
        for (n, (before, after, venue)) in rounds.into_iter().enumerate() {
            advance(Duration::from_secs(1)).await;
            if before > 0 {
                filled += before;
                let count = fills.borrow().len();
                // Past the fill the seed showed, so it is no fill the seed held.
                peer.send(&fill_of(resting, &format!("F-{n}a"), before, filled, 2_000));
                settle(|| fills.borrow().len() == count + 1).await;
                apply_last_fill(&mut oms.borrow_mut(), &mut ledger, &fills);
                advance(ms(1)).await;
            }
            orders.resync().unwrap();
            let w = watermark(&peer.recv().await);
            settle(|| reports(&log).len() == n + 1).await;
            let (at, wall) = asked(&log, n);
            assert_eq!(wall.0.to_string(), w);
            if let Some((qty, past)) = after {
                filled += qty;
                let count = fills.borrow().len();
                advance(ms(1)).await;
                peer.send(&fill_of(
                    resting,
                    &format!("F-{n}b"),
                    qty,
                    filled,
                    wall.0 + past,
                ));
                settle(|| fills.borrow().len() == count + 1).await;
                apply_last_fill(&mut oms.borrow_mut(), &mut ledger, &fills);
                let env = fills.borrow().last().cloned().unwrap();
                assert!(env.stamp.recv_mono > at);
            }
            let rows = [rows_filled(&oms.borrow(), filled), vec![position(venue)]].concat();
            answer(&peer, &w, &rows);
            settle(|| ends(&log) == n + 2).await;
            let mut oms = oms.borrow_mut();
            let held = oms.reg.position(INST_A);
            let report = apply(&mut oms, &snaps, n + 1, at, 10 + n as u64);
            assert!(report.on_demand);
            assert_eq!(snaps.borrow()[n + 1].0, wall);
            checks.push(report.checks);
            // Never overwritten by the answer.
            assert_eq!(oms.reg.position(INST_A), held);
            positions.push(held);
            assert_eq!(
                oms.reg.account_view(&order_caps()),
                AccountView::From(MonoNs(3_000))
            );
        }
        drop(control);
        while peer.next().await.is_some() {}
        (checks, positions)
    };
    let (run, (checks, positions)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let agrees = |lots| PositionCheck::Agrees {
        inst: INST_A,
        position: SignedLots(lots),
    };
    let desync = PositionCheck::Desync {
        inst: INST_A,
        venue: SignedLots(6),
        ledger: Some(SignedLots(5)),
    };
    assert_eq!(
        checks,
        [
            vec![agrees(2)],
            vec![agrees(5)],
            vec![desync],
            vec![agrees(6)]
        ]
    );
    let held = [2, 5, 6, 6].map(|lots| Some(SignedLots(lots)));
    assert_eq!(positions, held);
    assert_eq!(shared.borrow().reg.position(INST_A), Some(SignedLots(6)));
    assert_eq!(session.counters().unready_refusals, 0);
}

/// Items 4 and 9: between an ask and its `ResyncEnd` an amend and a batch are written; a place
/// fbc-oms authorized before the ask, submitted once the answer showed an orphan of ours on its
/// market and fbc-oms registered it, is refused at submit (decision 0108 through 0060), nothing
/// written, and no place is held for the epoch.
#[tokio::test(start_paused = true)]
async fn commands_go_out_while_it_runs_and_an_orphan_it_shows_stales_an_earlier_place() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let (log, hook) = (Rc::clone(&keep.log), Rc::clone(&keep.hook));
    let snaps = Snapshots::default();
    *hook.borrow_mut() = Some(gather(&snaps));
    let oms = Rc::new(RefCell::new(Oms::armed()));
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log, &orders).await;
        advance(Duration::from_secs(1)).await;
        let earlier = oms.borrow_mut().place();
        orders.resync().unwrap();
        let w = watermark(&peer.recv().await);
        settle(|| reports(&log).len() == 1).await;
        let (amend, batch) = {
            let mut oms = oms.borrow_mut();
            (oms.amend(), oms.batch(2))
        };
        let amended = orders.submit(amend).unwrap();
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("amend|rpc={}|", amended.0)),
            "{written}"
        );
        let batched = orders.submit(batch).unwrap();
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("batch|rpc={}|", batched.0)),
            "{written}"
        );
        let orphan = ours(cid(), "V-9", 130_000, 5);
        let rows = [resting_rows(&oms.borrow()), vec![orphan, position(0)]].concat();
        answer(&peer, &w, &rows);
        settle(|| ends(&log) == 2).await;
        // Submitted, then fbc-oms applies the answer before the session's next turn encodes it.
        let placed = orders.submit(earlier).unwrap();
        let (at, _) = asked(&log, 0);
        let report = apply(&mut oms.borrow_mut(), &snaps, 1, at, 10);
        assert_eq!(report.orphans, [INST_A]);
        settle(|| receipt(&log, placed).is_some()).await;
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
        (amended, batched, placed)
    };
    let (run, (amended, batched, placed)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(receipt(&keep.log, amended), Some(Ok(())));
    assert_eq!(receipt(&keep.log, batched), Some(Ok(())));
    assert_eq!(
        receipt(&keep.log, placed),
        Some(Err(NotSentReason::StaleAuthorization))
    );
    assert_eq!(session.counters().unready_refusals, 0);
}

/// Item 4: an order of ours the epoch's own resync showed resting, which the arm does not cover,
/// holds its market's places; an on-demand answer showing it ended releases nothing, and the
/// venue's order event showing it ended does.
#[tokio::test(start_paused = true)]
async fn its_rows_release_no_order_held_unprotected() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let config = session_config(&server.url(), &Reserved::default());
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let oms = Oms::armed();
    let resting = oms.resting;
    let script = async move {
        let mut peer = server.accept().await;
        let rows = [ours(resting, "V-1", 130_860, 10)];
        ready_showing(&mut peer, &log, &orders, 1, &rows).await;
        settle(|| heard(&log, &Heard::Unprotected(1))).await;
        assert!(!orders.may_place_on(INST_A));
        // The Safety cancel of it the notice asks for is the consumer's; none is sent here.
        orders.resync().unwrap();
        let w = watermark(&peer.recv().await);
        let ended = shown(resting, "V-1", 130_860, 10, "canceled|why=requested");
        answer(&peer, &w, &[ended]);
        settle(|| ends(&log) == 2).await;
        churn().await;
        assert!(!orders.may_place_on(INST_A));
        assert_eq!(orders.unprotected().len(), 1);
        let wire = encode_cid(&order_caps().client_id, resting).unwrap();
        peer.send(&format!(
            "order|cid={wire}|vid=V-1|sym=TOYA-PERP|side=B|st=canceled|why=requested|cum=0\
             |qty=10|po=1|ro=0|seq=9"
        ));
        settle(|| orders.may_place_on(INST_A)).await;
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let told = keep.log.borrow();
    assert_eq!(
        told.iter()
            .filter(|h| matches!(h, Heard::Unprotected(_)))
            .count(),
        1
    );
}
