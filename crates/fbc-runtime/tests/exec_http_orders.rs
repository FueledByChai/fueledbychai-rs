//! FBC-4nfb's done line (decision 0181): an order-entry session that carries its orders, its
//! cancels and its own dead-man refreshes over HTTP.
//!
//! The venue is the conformance toy's HTTP form (`ToyExec::orders_over_http`): each
//! order-affecting command and each refresh is one `POST`, whose body is the frame the toy writes
//! otherwise, behind its dead-man timer, or behind a protection of another kind. The session
//! reaches both of the venue's ends, a WebSocket peer and an HTTP server of the test's own,
//! through a SOCKS5 stub that answers no CONNECT to the HTTP server until the test does, so a
//! request's connection is opening for as long as the test likes. The server says what became of
//! each connection: the whole request it brought, or how many bytes had come as it closed. The
//! clocks are the test's: tokio's paused one, and a wall clock that goes with it and as far off it
//! as the test sets it; and so is the thread the session runs on, which the test can hold
//! ([`Thread`]), as a thread that stalled does. Every order command is one fbc-oms built and
//! authorized (`armed_oms`).
//!
//! The done line's clauses, and decision 0181's items:
//! 1. each kind is one request, answered within its epoch, and never reaches `on_rpc_timeout`
//!    (items 1 and 4);
//! 2. a request, or its connection, the buckets refuse is `NotSent(RateBudget)` with nothing
//!    requested (item 7), and a cancel and a reducing order may use the safety reserve, which an
//!    adding place may not; it holds a place among the requests in flight until it is over (0105),
//!    and with no authenticated epoch nothing of any kind is requested (item 2);
//! 3. one whose epoch ends first is `Unknown` once at its deadline, and one never answered is
//!    once too, neither requested again (item 4), and nor is one redirected or lost (item 6); one
//!    settled on its epoch is told nothing more once that has ended;
//! 4. a place, a batch or an amend is `NotSent(Unencodable)` with nothing requested on a venue
//!    that protects each connection's own orders, and on one whose arm is account-wide, and a
//!    cancel goes out on both; a frame beside a request, two requests, and an arm over HTTP are
//!    `NotSent(Unencodable)` anywhere (item 1);
//! 5. a connection that failed while opening is `NotSent(Disconnected)`, and a request lost after
//!    it is `Unknown` (item 5);
//! 6. the last check (item 2): with the connection opened late, not a byte is written of a place,
//!    a batch or an amend whose market is killed (`NotSent(StaleAuthorization)`), whose epoch
//!    ended, whose deadline passed or whose market entered its margin, on either clock alone, or
//!    once a stop was asked or the connection's rotation fell due, nor of an instrument cancel-all
//!    that would reach an order not ours or whose view an epoch end took away, nor of a refresh
//!    once a stop or a drain has begun; a place goes out in a drain, and any other cancel always;
//! 7. over TLS too, the handshake finished and no application data sent;
//! 8. a first refresh over HTTP opens its market, its protection runs from the refresh's start,
//!    and a failed first refresh ends the epoch; a refresh that failed is told once, and one whose
//!    answer the codec reads no final answer in is unanswered as that answer comes (items 3 and
//!    4);
//! 9. an order's event before its place's answer, and the answer after the order ended, leave one
//!    outcome and one order state (item 8); a cancel of an order not acknowledged waits for its
//!    place's answer (item 7);
//! 10. a replay of such a session's journal gives the same events and the same requests, the last
//!     check's refusals included (item 9).
//!
//! FBC-yfc7's done line (decision 0191), on the same session keeping its connections:
//! 11. ten requests one after another go on one connection, charged once, plain and over TLS, a
//!     refresh among them; two at once go on two;
//! 12. a connection idle for its whole time, beyond how many are kept, or of an epoch that ended is
//!     not used, and one kept is used while the buckets admit no new one;
//! 13. a kept connection the server closed leaves the next request to a new one, which receives it
//!     once; one closed after it read a request received it once, and it is `Unknown`; and an
//!     answer over the body limit closes its connection.
//!
//! What the check does at each attempt to write, once it refused, and once a byte was written, is
//! `src/last_check.rs`'s unit tests.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use armed_oms::{
    ACCT, Oms, Reserved, churn, cid, held_caps, http_order_caps, reconnected, session_config,
    watermark,
};
use common::causes::HeardLog;
use common::posts::{Came, Open, Post, Posts};
use common::tls::{TestCa, TlsServer};
use common::{Answer, Held, Peer, ScriptedWs, Socks5Stub};
use exec_toy::{EXEC_STREAM, INST_A, ORDER_PATH, ORDER_TAGS, OWN_NS, ToyExec, ToySigner};
use fbc_core::{
    AccountSummary, AckLevel, AssetKey, CancelOnDisconnect, CancelReason, Channel, CidMatch,
    ClientOrderId, ConfigError, ConnKey, CtxCall, DecodeError, DecodeScope, Effect, Effects,
    EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec, ExecEndpoint, ExecEvent, ExecSink,
    FieldSpec, Handshake, HttpFailure, HttpMethod, HttpPlan, HttpRequest, HttpResponse, HttpTag,
    Inbound, InboundSpans, InstrumentSpecDraft, LimitScope, Lots, MdCodec, MonoNs, NewOrder,
    NotSentReason, OpKind, OrderKind, OrderUpdate, PathStamps, RateLimit, RawFrame, RejectKind,
    RpcId, Secrets, Side, SpecTable, StreamId, SubmitHandle, SubmitOutcome, Subscription,
    SymbolError, TagSet, Ticks, Tif, TimerTag, VenueCaps, VenueCommand, VenueConfig, VenueError,
    VenueFactory, VenueMeta, VenueOrderState, WallNs, WireSlice, WireUrl, encode_cid,
};
use fbc_journal::{
    JournalReader, JournalWriter, Record, RedactionKey, SinkConfig, WriterThread, journal_queue,
};
use fbc_oms::{Authorization, CancelChoice, OrdState, OrderKey, OrderOp, TerminalKind};
use fbc_runtime::{
    AccountWideCodAuthority, BucketKey, Connector, DeadManAuthority, DeadManSettings, DrainBound,
    EndCause, ExactReport, ExecControl, ExecCounters, ExecHandler, ExecOrders, ExecReplay,
    ExecReplayConfig, ExecSession, ExecSessionConfig, HttpKeep, InFlight, IngestClock, Input,
    Journal, ProxyConfig, RateLimiter, ReservedBound, SafetyReserve, WallClock,
};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Instant, advance};

const URL: &str = "http_orders.url";
/// The base the toy posts its orders under.
const BASE: &str = "http_orders.base";
const SHARD: u16 = 4;
/// The connection number `session_config` stamps.
const CONN: u16 = 6;
/// The longest body `session_config` takes.
const MAX_BODY: usize = 4096;
/// The name the test's certificates are for.
const HOST: &str = "localhost";

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

// ---------------------------------------------------------------------------------------------
// The venue.
// ---------------------------------------------------------------------------------------------

/// How the venue protects the orders resting on it when a connection is lost.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Protection {
    DeadMan,
    PerConnection,
    AccountWide,
}

/// What the venue's codec gets wrong.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Fault {
    /// It writes a frame beside each request it asks for, but a refresh's.
    FrameToo,
    /// It asks for each request twice, but a refresh's.
    Twice,
    /// It asks for each refresh twice.
    RefreshTwice,
    /// It arms its cancel-on-disconnect over HTTP.
    ArmOverHttp,
    /// It reads nothing in the answer to a refresh, once so many were answered.
    DeafAfter(u32),
    /// It takes the answer to a refresh, once so many were answered, for a provisional
    /// acceptance.
    ProvisionalAfter(u32),
}

/// The conformance toy's HTTP form (`http_order_caps`, with the protection it is given), declaring the
/// toy's rate limits or others; what each of its codecs is asked at a request's deadline, and
/// what they encode, kept.
struct HttpToy {
    protection: Protection,
    fault: Option<Fault>,
    limits: Option<Vec<RateLimit>>,
    /// How long the venue keeps an order-entry connection, if it says.
    lifetime: Option<Duration>,
    timeouts: Arc<Mutex<Vec<RpcId>>>,
    encoded: Arc<Mutex<Vec<(RpcId, VenueCommand)>>>,
}

impl HttpToy {
    fn new(
        protection: Protection,
        fault: Option<Fault>,
        limits: Option<Vec<RateLimit>>,
    ) -> HttpToy {
        HttpToy {
            protection,
            fault,
            limits,
            lifetime: None,
            timeouts: Arc::default(),
            encoded: Arc::default(),
        }
    }

    fn with(
        protection: Protection,
        fault: Option<Fault>,
        limits: Option<Vec<RateLimit>>,
    ) -> &'static HttpToy {
        Box::leak(Box::new(HttpToy::new(protection, fault, limits)))
    }

    /// [`HttpToy::leak`], the venue keeping a connection for `lifetime`.
    fn living(lifetime: Duration) -> &'static HttpToy {
        Box::leak(Box::new(HttpToy {
            lifetime: Some(lifetime),
            ..HttpToy::new(Protection::DeadMan, None, None)
        }))
    }

    /// Behind its dead-man timer, with no fault.
    fn leak() -> &'static HttpToy {
        HttpToy::with(Protection::DeadMan, None, None)
    }

    /// The requests handed to `on_rpc_timeout`, in order.
    fn timeouts(&self) -> Vec<RpcId> {
        self.timeouts.lock().unwrap().clone()
    }

    /// The request of the last refresh encoded.
    fn last_refresh(&self) -> RpcId {
        let encoded = self.encoded.lock().unwrap();
        let refresh =
            |(_, cmd): &&(RpcId, VenueCommand)| matches!(cmd, VenueCommand::RefreshDeadMan { .. });
        encoded.iter().rfind(refresh).expect("a refresh").0
    }
}

impl VenueFactory for HttpToy {
    fn id(&self) -> &'static str {
        "TOY-HTTP-ORDERS"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        &[]
    }

    fn caps(&self, _: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = held_caps();
        let exec = caps.exec.as_mut().unwrap();
        exec.max_conn_lifetime = self.lifetime;
        let order = &mut exec.order;
        *order = http_order_caps();
        match self.protection {
            Protection::DeadMan => {
                let dead_man = exec_toy::dead_man_caps().exec.unwrap().order;
                order.cancel_on_disconnect = dead_man.cancel_on_disconnect;
            }
            Protection::PerConnection => {}
            Protection::AccountWide => {
                order.cancel_on_disconnect = CancelOnDisconnect::AccountWide {
                    offers_disarm: true,
                };
            }
        }
        if let Some(limits) = &self.limits {
            caps.limits.clone_from(limits);
        }
        Ok(caps)
    }

    fn parse_fbc_common_symbol(&self, _: &str) -> Result<AssetKey, SymbolError> {
        Err(SymbolError::NoRule)
    }

    fn discover(&self, _: &VenueConfig) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        Err(VenueError::NoDiscovery)
    }

    fn plan_md(
        &self,
        _: &VenueConfig,
        _: &SpecTable,
        _: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        Ok(Vec::new())
    }

    /// Never built: nothing is planned for market data.
    fn md_codec(&self, _: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(exec_toy::ToyMd::new(ep.stream))
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        Ok(vec![ExecEndpoint {
            stream: EXEC_STREAM,
            url: WireUrl::plain(cfg.get(URL).unwrap()),
            handshake: Handshake::NONE,
        }])
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let signer = Box::new(ToySigner);
        let toy = match self.protection {
            Protection::DeadMan => ToyExec::dead_man(signer),
            Protection::PerConnection | Protection::AccountWide => ToyExec::new(signer),
        };
        let base = cfg.get(BASE).unwrap().to_owned();
        Some(Ok(Box::new(Watched {
            inner: toy.orders_over_http(WireUrl::plain(base.clone())),
            fault: self.fault,
            base,
            answered: 0,
            refreshes: BTreeSet::new(),
            timeouts: Arc::clone(&self.timeouts),
            encoded: Arc::clone(&self.encoded),
        })))
    }

    fn test_connection(
        &self,
        _: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}

/// The toy's codec in its HTTP form, with its venue's fault, what it is asked kept.
struct Watched {
    inner: ToyExec,
    fault: Option<Fault>,
    base: String,
    /// The refreshes answered.
    answered: u32,
    refreshes: BTreeSet<RpcId>,
    timeouts: Arc<Mutex<Vec<RpcId>>>,
    encoded: Arc<Mutex<Vec<(RpcId, VenueCommand)>>>,
}

impl ExecCodec for Watched {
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
        self.encoded.lock().unwrap().push((rpc, cmd.clone()));
        let refresh = matches!(cmd, VenueCommand::RefreshDeadMan { .. });
        if refresh {
            self.refreshes.insert(rpc);
        }
        let fault = self.fault.filter(|fault| match fault {
            Fault::RefreshTwice => refresh,
            _ => !refresh,
        });
        let receipt = self.inner.encode(cmd, rpc, specs, ctx, t, fx)?;
        for effect in fx.take() {
            match (fault, &effect) {
                (
                    Some(Fault::FrameToo),
                    Effect::Http {
                        req,
                        timeout,
                        class,
                        charge,
                        ..
                    },
                ) => fx.push(Effect::Send {
                    stream: EXEC_STREAM,
                    frame: req.body.clone(),
                    rpc: Some(fbc_core::RpcCall {
                        id: rpc,
                        timeout: *timeout,
                    }),
                    class: *class,
                    charge: *charge,
                }),
                (Some(Fault::Twice | Fault::RefreshTwice), Effect::Http { .. }) => {
                    fx.push(effect.clone());
                }
                (
                    Some(Fault::ArmOverHttp),
                    Effect::Send {
                        frame,
                        rpc: Some(call),
                        class,
                        charge,
                        ..
                    },
                ) => {
                    let arm = posted(&self.base, frame.clone());
                    fx.push(Effect::Http {
                        tag: HttpTag(1),
                        req: arm,
                        rpc: Some(call.id),
                        timeout: call.timeout,
                        class: *class,
                        charge: *charge,
                    });
                    continue;
                }
                _ => {}
            }
            fx.push(effect);
        }
        Ok(receipt)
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
        let rpc = RpcId(tag.0 - ORDER_TAGS);
        if self.refreshes.contains(&rpc) {
            let before = self.answered;
            self.answered += 1;
            match self.fault {
                Some(Fault::DeafAfter(n)) if before >= n => return Ok(()),
                Some(Fault::ProvisionalAfter(n)) if before >= n => {
                    let (item, outcome) = (None, PROVISIONAL);
                    sink.push(VenueMeta::NONE, ExecEvent::Outcome { rpc, item, outcome });
                    return Ok(());
                }
                _ => {}
            }
        }
        self.inner.on_http(tag, resp, scope, specs, sink, fx)
    }

    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.on_timer(tag, ctx, fx);
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.timeouts.lock().unwrap().push(rpc);
        self.inner.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.resync(ctx, fx);
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.inner.redact_inbound(input)
    }
}

/// One `POST` of `frame` where the toy posts its orders under `base`.
fn posted(base: &str, frame: WireSlice) -> HttpRequest {
    HttpRequest {
        method: HttpMethod::Post,
        url: WireUrl::plain(format!("{base}{ORDER_PATH}")),
        headers: Vec::new(),
        body: frame,
    }
}

/// An account limit of `account` units a second counting every order-entry request, and an IP
/// limit of `connects` connections a minute.
fn limits(account: u32, connects: u32) -> Vec<RateLimit> {
    use OpKind::{Amend, Cancel, CancelAll, Connect, Control, Place};
    vec![
        RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[Place, Amend, Cancel, CancelAll, Control]),
            per: secs(1),
            units: account,
        },
        RateLimit {
            scope: LimitScope::Ip,
            ops: TagSet::of(&[Connect]),
            per: secs(60),
            units: connects,
        },
    ]
}

/// The units in the bucket of each of [`limits`] now.
fn used(rates: &RateLimiter) -> [u64; 2] {
    [0, 1].map(|limit| rates.used(Instant::now(), limit, BucketKey::Shared))
}

// ---------------------------------------------------------------------------------------------
// The session, and what its handler heard.
// ---------------------------------------------------------------------------------------------

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Event(ExecEvent),
    Submitted(RpcId, Result<(), NotSentReason>),
    Ended(ConnKey),
    /// An input the codec could not decode.
    Undecoded,
}

type Log = Rc<HeardLog<Heard>>;

#[derive(Clone, Default)]
struct Keep(Log);

impl ExecHandler for Keep {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.0.causes.other();
        self.0.borrow_mut().push(Heard::Event(env.body));
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.0.causes.other();
        let told = Heard::Submitted(handle.rpc, handle.receipt.map(drop));
        self.0.borrow_mut().push(told);
    }

    fn on_decode_error(&mut self, _: ConnKey) {
        self.0.causes.other();
        self.0.borrow_mut().push(Heard::Undecoded);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.0.causes.cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.0.causes.end(key);
        self.0.borrow_mut().push(Heard::Ended(key));
    }
}

/// The events heard, in order: what a replay hands on too.
fn events(log: &Log) -> Vec<Heard> {
    let kept = |h: &&Heard| matches!(h, Heard::Event(_));
    log.borrow().iter().filter(kept).cloned().collect()
}

/// The outcomes heard of request `rpc`, each with the index of the item it names.
fn outcomes(log: &Log, rpc: RpcId) -> Vec<(Option<u16>, SubmitOutcome)> {
    let of = |h: &Heard| match h {
        Heard::Event(ExecEvent::Outcome {
            rpc: r,
            item,
            outcome,
        }) if *r == rpc => Some((item.as_ref().map(|i| i.idx), outcome.clone())),
        _ => None,
    };
    log.borrow().iter().filter_map(of).collect()
}

/// The session's wall clock: from a fixed time on with tokio's clock, so it stands still while
/// the test holds that one, and as far off it as the test sets it.
#[derive(Clone)]
struct Wall {
    origin: Instant,
    off: Arc<AtomicI64>,
}

impl Wall {
    fn new() -> Wall {
        Wall {
            origin: Instant::now(),
            off: Arc::default(),
        }
    }

    /// Sets the wall clock back to go with tokio's clock.
    fn set_right(&self) {
        self.off.store(0, Ordering::Relaxed);
    }
}

/// Which of the session's clocks time passes on.
#[derive(Copy, Clone, Debug, PartialEq)]
enum By {
    /// Both, as while a thread stalls.
    Both,
    /// The wall clock alone, as a host's sleep leaves a monotonic clock that does not count it.
    Wall,
    /// The monotonic clock alone, the wall clock set back meanwhile.
    Monotonic,
}

impl By {
    const EACH: [By; 3] = [By::Both, By::Wall, By::Monotonic];
}

impl WallClock for Wall {
    fn now(&self) -> WallNs {
        let passed = i64::try_from(self.origin.elapsed().as_nanos()).unwrap();
        WallNs(1_800_000_000_000_000_000 + passed + self.off.load(Ordering::Relaxed))
    }
}

/// The thread the session runs on, as the test holds it: while it is held the session is never
/// polled, so whatever comes meanwhile waits for it, as on a thread that stalled.
#[derive(Clone, Default)]
struct Thread {
    held: Rc<Cell<bool>>,
    woken: Arc<Woken>,
}

/// Whether something woke the session since it was last polled, and what to wake in turn.
#[derive(Default)]
struct Woken {
    woke: AtomicBool,
    task: Mutex<Option<Waker>>,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.woke.store(true, Ordering::SeqCst);
        if let Some(task) = &*self.task.lock().unwrap() {
            task.wake_by_ref();
        }
    }
}

impl Thread {
    /// `run`, polled only while the thread is not held.
    async fn runs<T>(&self, run: impl Future<Output = T>) -> T {
        let mut run = pin!(run);
        let waker = Waker::from(Arc::clone(&self.woken));
        poll_fn(|cx| {
            *self.woken.task.lock().unwrap() = Some(cx.waker().clone());
            if self.held.get() {
                return Poll::Pending;
            }
            self.woken.woke.store(false, Ordering::SeqCst);
            run.as_mut().poll(&mut Context::from_waker(&waker))
        })
        .await
    }

    fn woke(&self) -> bool {
        self.woken.woke.load(Ordering::SeqCst)
    }

    /// Holds the thread, the session having taken all that had come.
    async fn hold(&self) {
        churn().await;
        settle(|| !self.woke()).await;
        self.held.set(true);
    }

    /// Until what was sent to the session before this call, the thread held by then, waits for it.
    async fn has_input(&self) {
        delivered().await;
        settle(|| self.woke()).await;
    }

    /// Lets the thread go: the session is polled again, with all that came meanwhile.
    fn free(&self) {
        self.held.set(false);
        self.woken.wake_by_ref();
    }
}

/// How long, in real time, a test waits on the session before it fails: the paused clock stands
/// still while nothing runs, so it would end no wait on a session that writes nothing.
const PATIENCE: Duration = Duration::from_secs(60);

/// Lets the session run, without moving the clock, until `done`: an event, however many turns of
/// the runtime it takes to come on a busy machine, or a panic once [`PATIENCE`] has passed in real
/// time.
async fn settle(done: impl Fn() -> bool) {
    let begun = std::time::Instant::now();
    while !done() {
        assert!(begun.elapsed() < PATIENCE, "not settled in {PATIENCE:?}");
        tokio::task::yield_now().await;
    }
}

/// Until the runtime has told its sockets of every byte sent over the loopback before this call: a
/// datagram the test sends itself behind them has come. One, since a connection would leave its
/// port waiting once closed, and a run of these tests opens many.
async fn delivered() {
    let own = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    own.connect(own.local_addr().unwrap()).await.unwrap();
    own.send(&[1]).await.unwrap();
    assert_eq!(own.recv(&mut [0u8; 1]).await.unwrap(), 1);
}

/// What `wait` gives, or a panic naming `what` once [`PATIENCE`] has passed in real time, which a
/// thread of its own keeps, so the runtime sees nothing of it unless it ends.
async fn within<T>(what: &str, wait: impl Future<Output = T>) -> T {
    let (late, ended) = tokio::sync::oneshot::channel::<()>();
    let (done, waiting) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        if waiting.recv_timeout(PATIENCE) == Err(RecvTimeoutError::Timeout) {
            let _ = late.send(());
        }
    });
    let given = tokio::select! {
        biased;
        given = wait => given,
        Ok(()) = ended => panic!("{what} did not come within {PATIENCE:?} of real time"),
    };
    drop(done);
    given
}

/// A 30 s timer refreshed every 10 s, places held from 5 s before its end, which the toy's 5 s
/// request deadline fits.
fn settings() -> DeadManSettings {
    DeadManSettings {
        length: secs(30),
        interval: secs(10),
        margin: secs(5),
    }
}

/// The consumer's authority over the toy's first market of [`ACCT`].
fn authority() -> DeadManAuthority {
    DeadManAuthority::new(ACCT, [INST_A])
}

/// What a session runs with.
struct Setup {
    toy: &'static HttpToy,
    /// The percent of each bucket kept for safety traffic.
    reserve: u8,
    /// Whether the venue's HTTP server is behind TLS.
    tls: bool,
    /// Where the session is journaled, if it is.
    journal: Option<PathBuf>,
    /// How many requests may be in flight, and how many more only cancels and reducing orders.
    in_flight: ReservedBound,
    /// What the session keeps of its HTTP connections.
    keep: HttpKeep,
}

impl Setup {
    fn of(toy: &'static HttpToy) -> Setup {
        Setup {
            toy,
            reserve: 0,
            tls: false,
            journal: None,
            in_flight: ReservedBound::new(64, 64).unwrap(),
            keep: HttpKeep::none(),
        }
    }
}

/// What a session gave: the script's value, what its handler heard, its counters, how many results
/// it dropped as an ended epoch's, and the configuration its venue was given.
struct Ran<T> {
    gave: T,
    log: Log,
    counters: ExecCounters,
    stale: u64,
    cfg: VenueConfig,
}

/// What a script holds of its session and of the venue's ends.
struct Desk {
    toy: &'static HttpToy,
    ws: ScriptedWs,
    /// The session's current connection, once accepted.
    peer: Option<Peer>,
    posts: Posts,
    proxy: Socks5Stub,
    /// The CONNECTs of the HTTP requests, each waiting for the test.
    connects: mpsc::UnboundedReceiver<Held>,
    tls: Option<TlsServer>,
    control: Option<ExecControl>,
    orders: ExecOrders,
    rates: RateLimiter,
    in_flight: InFlight,
    thread: Thread,
    wall: Wall,
    log: Log,
    /// Each order command submitted, by its request.
    commands: BTreeMap<u64, VenueCommand>,
}

/// Runs a session as `setup` says beside `script`, until the script ends, which stops it. The
/// paused clock moves only as the script moves it: a blocked thread keeps it from auto-advancing
/// while the sockets are idle.
async fn run<T>(setup: Setup, script: impl AsyncFnOnce(&mut Desk) -> T) -> Ran<T> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    let Setup {
        toy,
        reserve,
        tls,
        journal,
        in_flight,
        keep: http_keep,
    } = setup;
    let ca = tls.then(TestCa::new);
    let tls = ca.as_ref().map(|ca| ca.server(&[HOST]));
    let ws = ScriptedWs::start().await;
    let (posts, scheme) = match &tls {
        None => (Posts::start().await, "http"),
        Some(tls) => (Posts::start_tls(tls.clone()).await, "https"),
    };
    let port = posts.addr.port();
    let local = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let (proxy, connects) = Socks5Stub::holding(&[(HOST, local)], port).await;
    let mut connector = Connector::new(ProxyConfig::Socks5 {
        host: proxy.addr.ip().to_string(),
        port: proxy.addr.port(),
    });
    if let Some(ca) = &ca {
        connector.add_trust_anchor(&ca.der()).unwrap();
    }
    let wall = Wall::new();
    let mut cfg = VenueConfig::new();
    cfg.insert(URL, &ws.url());
    cfg.insert(BASE, &format!("{scheme}://{HOST}:{port}"));
    let limits = toy.caps(&cfg).unwrap().limits;
    let rates = RateLimiter::new(&limits, SafetyReserve::percent(reserve).unwrap()).unwrap();
    let dead_man = toy.protection == Protection::DeadMan;
    let account_wide = toy.protection == Protection::AccountWide;
    let config = ExecSessionConfig {
        venue: toy,
        cfg: cfg.clone(),
        connector,
        limiter: rates.clone(),
        dead_man: dead_man.then(settings),
        dead_man_authority: dead_man.then(authority),
        dead_man_lease: None,
        account_wide_cod_authority: account_wide.then(|| AccountWideCodAuthority::new(ACCT)),
        clock: IngestClock::with_wall(wall.clone()),
        in_flight: InFlight::new(in_flight),
        http_keep,
        ..session_config(&ws.url(), &Reserved::default())
    };
    let in_flight = config.in_flight.clone();
    let keep = Keep::default();
    let (mut session, control) = ExecSession::new(config, keep.clone()).unwrap();
    let writer = journal.map(|root| journaled(&mut session, &root));
    let thread = Thread::default();
    let mut desk = Desk {
        toy,
        ws,
        peer: None,
        posts,
        proxy,
        connects,
        tls,
        control: Some(control),
        orders: session.orders(),
        rates,
        in_flight,
        thread: thread.clone(),
        wall,
        log: Rc::clone(&keep.0),
        commands: BTreeMap::new(),
    };
    let script = async {
        let gave = script(&mut desk).await;
        desk.control = None;
        gave
    };
    let (ended, gave) = tokio::join!(thread.runs(session.run()), script);
    ended.unwrap();
    drop(thaw);
    let (counters, stale) = (session.counters(), session.stale(Input::Http));
    drop(session);
    if let Some(writer) = writer {
        writer.close().unwrap();
    }
    Ran {
        gave,
        log: keep.0,
        counters,
        stale,
        cfg,
    }
}

impl Desk {
    fn peer(&mut self) -> &mut Peer {
        self.peer.as_mut().expect("a connection was accepted")
    }

    fn pushes(&mut self, frame: &str) {
        self.peer().send(frame);
    }

    async fn frame(&mut self) -> String {
        within("a frame", self.peer().recv()).await
    }

    /// The connection of the next HTTP request, waiting to open.
    async fn opening(&mut self) -> Held {
        let held = within("an HTTP request's CONNECT", self.connects.recv()).await;
        held.expect("the proxy runs")
    }

    /// Whether no HTTP request waits for its connection, once the session has taken all there is.
    async fn nothing_requested(&mut self) -> bool {
        churn().await;
        self.connects.try_recv().is_err() && self.posts.quiet()
    }

    /// What became of the next connection to the venue's HTTP server.
    async fn came(&mut self) -> Came {
        within("what became of an HTTP connection", self.posts.next()).await
    }

    /// The next HTTP connection closed with no byte of a request on it.
    async fn nothing_written(&mut self, what: &str) {
        match self.came().await {
            Came::Closed(0) => {}
            Came::Closed(bytes) => panic!("{what}: {bytes} bytes written"),
            Came::Post(post) => panic!("{what}: written: {}", post.body),
        }
    }

    /// Opens the connection `opening` at once, and reads its request.
    async fn read(&mut self, opening: Held) -> Post {
        opening.answer(Answer::Relay).await;
        match self.came().await {
            Came::Post(post) => {
                assert_eq!(post.line, format!("POST {ORDER_PATH}"));
                post
            }
            Came::Closed(bytes) => panic!("closed after {bytes} bytes"),
        }
    }

    /// Opens the next request's connection at once, and reads the request.
    async fn post(&mut self) -> Post {
        let opening = self.opening().await;
        self.read(opening).await
    }

    /// Ends the refresh whose connection is `opening`, asked at `start`, as `how` of
    /// [`FAILURES`] says. Its answer, held open, when it gets none.
    async fn fails(&mut self, opening: Held, how: &str, start: Instant) -> Option<Post> {
        if how == "not opened" {
            opening.answer(Answer::Refuse(5)).await;
            return None;
        }
        let post = self.read(opening).await;
        let rpc = refreshed(&post);
        match how {
            "lost" => drop(post),
            "an error" => post.answer_as("503 Service Unavailable", "", ""),
            "unreadable" => post.answer("not a record of the toy's"),
            "refused" => post.answer(&format!("item|rpc={}|i=0|res=rej|code=1005", rpc.0)),
            _ => {
                self.to(start + secs(5) - ms(1)).await;
                assert_eq!(outcomes(&self.log, rpc), []);
                self.to(start + secs(5)).await;
                return Some(post);
            }
        }
        None
    }

    /// Opens the connection `opening` behind the session's back: its thread is held until the
    /// connection has opened and `meanwhile` is done, and it then finds both.
    async fn opens_late(&mut self, opening: Held, meanwhile: impl AsyncFnOnce(&mut Desk)) {
        let thread = self.thread.clone();
        thread.hold().await;
        opening.answer(Answer::Relay).await;
        thread.has_input().await;
        meanwhile(self).await;
        thread.free();
    }

    /// One turn of the session that leaves everything as it was: it has read a frame its codec
    /// cannot decode.
    async fn turn(&mut self) {
        let undecoded = |log: &Log| {
            let count = |h: &&Heard| matches!(h, Heard::Undecoded);
            log.borrow().iter().filter(count).count()
        };
        let before = undecoded(&self.log);
        self.pushes("not a frame of the toy's");
        settle(|| undecoded(&self.log) > before).await;
    }

    /// Whether a place of `oms` finds no room among the requests in flight, which nothing is then
    /// requested of.
    async fn full(&mut self, oms: &mut Oms) -> bool {
        let rpc = self.submit(oms.place());
        let receipt = self.receipt(rpc).await;
        receipt == Err(NotSentReason::RateBudget)
            && self.in_flight.held() == 1
            && self.nothing_requested().await
            && outcomes(&self.log, rpc).is_empty()
    }

    /// Submits `auth`, keeping its command.
    fn submit(&mut self, auth: Authorization) -> RpcId {
        let command = auth.command().clone();
        let rpc = self.orders.submit(auth).unwrap();
        self.commands.insert(rpc.0, command);
        rpc
    }

    /// What the handler was told of the submission `rpc`.
    async fn receipt(&self, rpc: RpcId) -> Result<(), NotSentReason> {
        let of = |h: &Heard| match h {
            Heard::Submitted(r, receipt) if *r == rpc => Some(*receipt),
            _ => None,
        };
        settle(|| self.log.borrow().iter().any(|h| of(h).is_some())).await;
        self.log.borrow().iter().find_map(of).unwrap()
    }

    /// The outcomes of request `rpc`, once there is one.
    async fn outcome(&self, rpc: RpcId) -> Vec<(Option<u16>, SubmitOutcome)> {
        settle(|| !outcomes(&self.log, rpc).is_empty()).await;
        outcomes(&self.log, rpc)
    }

    /// Lets `time` pass on the session's clocks, `by` both or one of them alone, nothing else
    /// running meanwhile.
    async fn passes(&self, time: Duration, by: By) {
        let off = i64::try_from(time.as_nanos()).unwrap();
        match by {
            By::Both => {}
            By::Wall => drop(self.wall.off.fetch_add(off, Ordering::Relaxed)),
            By::Monotonic => drop(self.wall.off.fetch_sub(off, Ordering::Relaxed)),
        }
        if by != By::Wall {
            advance(time).await;
        }
    }

    /// Moves the paused clock on to `at`, and lets the session take what falls due.
    async fn to(&self, at: Instant) {
        let now = Instant::now();
        assert!(at >= now, "{at:?} has passed");
        advance(at - now).await;
        churn().await;
    }

    /// Accepts the session's first connection, or its next one once one has ended, and answers
    /// its login, its arm, where the venue takes one, and its resync, which shows nothing open.
    async fn resynced(&mut self) {
        self.peer = Some(match self.peer.take() {
            None => within("a connection", self.ws.accept()).await,
            Some(_) => reconnected(&mut self.ws).await,
        });
        assert!(self.frame().await.starts_with("auth|ts="));
        self.pushes("auth|ok=1|token=toy-session-token");
        if self.toy.protection != Protection::DeadMan {
            let arm = self.frame().await;
            let rpc = arm
                .strip_prefix("cod|rpc=")
                .and_then(|f| f.strip_suffix("|on=1"));
            let rpc = rpc
                .unwrap_or_else(|| panic!("not an arm: {arm}"))
                .to_owned();
            self.pushes(&format!("item|rpc={rpc}|i=0|res=ok"));
        }
        let wm = watermark(&self.frame().await);
        self.pushes(&format!("rsbegin|wm={wm}"));
        self.pushes("rsend");
    }

    /// Ends the session's epoch: its connection closes.
    async fn epoch_ends(&mut self) {
        let ended = |log: &Log| {
            let end = |h: &&Heard| matches!(h, Heard::Ended(_));
            log.borrow().iter().filter(end).count()
        };
        let before = ended(&self.log);
        self.peer().close_with(1001, "");
        settle(|| ended(&self.log) > before).await;
    }

    /// Readies the session's next epoch: [`Desk::resynced`], then, behind a dead-man timer, its
    /// first refresh accepted. The instant that refresh was asked at.
    async fn ready(&mut self) -> Instant {
        self.resynced().await;
        let start = Instant::now();
        if self.toy.protection == Protection::DeadMan {
            let refresh = self.post().await;
            let rpc = refreshed(&refresh);
            refresh.answer(&accepted(rpc, 0));
        }
        let orders = self.orders.clone();
        settle(|| orders.may_place()).await;
        start
    }

    /// [`Desk::ready`], then the clock moved on to `at` after the first refresh, which is the last
    /// one to open a connection: those of the ones after it, which are given back to hold, never
    /// open.
    async fn ready_until(&mut self, at: Duration) -> Vec<Held> {
        let start = self.ready().await;
        let mut unopened = Vec::new();
        for refresh in [10, 20].map(secs) {
            if refresh < at {
                self.to(start + refresh).await;
                unopened.push(self.opening().await);
            }
        }
        self.to(start + at).await;
        unopened
    }
}

/// The request id of `post`, a refresh of the toy's first market for 30 s.
fn refreshed(post: &Post) -> RpcId {
    let body = post.body.as_str();
    let rpc = body
        .strip_prefix("deadman|rpc=")
        .and_then(|b| b.strip_suffix("|sym=TOYA-PERP|ttl=30000"));
    let rpc = rpc.unwrap_or_else(|| panic!("not a refresh: {body}"));
    RpcId(rpc.parse().unwrap())
}

/// The toy's acceptance of item `i` of request `rpc`.
fn accepted(rpc: RpcId, i: usize) -> String {
    format!("item|rpc={}|i={i}|res=ok", rpc.0)
}

fn not_sent(reason: NotSentReason) -> SubmitOutcome {
    SubmitOutcome::NotSent(reason)
}

const PROVISIONAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Provisional,
};

/// Every way a refresh asked over HTTP ends with no acceptance, its connection opening. On the
/// epoch that asked, the call to the codec's `on_http` settles each, "unanswered" among them: the
/// runtime's own request timeout, as long as the deadline and from the same instant, ends it
/// first. So none is ever handed to `on_rpc_timeout`.
const FAILURES: [&str; 6] = [
    "not opened",
    "lost",
    "an error",
    "unreadable",
    "refused",
    "unanswered",
];

/// Whether what `log` holds of the refresh `rpc`, which ended as `how` of [`FAILURES`] says, is
/// one outcome, the right one.
fn told_once(log: &Log, rpc: RpcId, how: &str) -> bool {
    match (how, outcomes(log, rpc).as_slice()) {
        ("not opened", [(None, SubmitOutcome::NotSent(why))]) => {
            *why == NotSentReason::Disconnected
        }
        ("refused", [(Some(0), SubmitOutcome::Rejected(why))]) => why.kind == RejectKind::Margin,
        ("lost" | "an error" | "unreadable" | "unanswered", [(None, unknown)]) => {
            *unknown == SubmitOutcome::Unknown
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------------------------
// The commands.
// ---------------------------------------------------------------------------------------------

/// A kind of order-affecting command.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Kind {
    Place,
    Batch,
    Amend,
    Cancel,
    CancelMany,
    CancelAll,
}

/// What a dead-man timer's margin holds, and what needs a protection that covers any connection.
const PLACES: [Kind; 3] = [Kind::Place, Kind::Batch, Kind::Amend];
const CANCELS: [Kind; 3] = [Kind::Cancel, Kind::CancelMany, Kind::CancelAll];

impl Kind {
    /// One of the kind, built and authorized by `oms`.
    fn of(self, oms: &mut Oms) -> Authorization {
        match self {
            Kind::Place => oms.place(),
            Kind::Batch => oms.batch(2),
            Kind::Amend => oms.amend(),
            Kind::Cancel => oms.cancel(),
            Kind::CancelMany => oms.cancel_many(),
            Kind::CancelAll => oms.cancel_all(),
        }
    }

    /// Whether `body` is a request of the kind, under `rpc`.
    fn is(self, body: &str, rpc: RpcId) -> bool {
        let record = match self {
            Kind::Place => "place",
            Kind::Batch => "batch",
            Kind::Amend => "amend",
            Kind::Cancel => "cancel",
            Kind::CancelMany => "cancels",
            Kind::CancelAll => "cancelall",
        };
        body.starts_with(&format!("{record}|rpc={}|", rpc.0))
    }

    /// How many items one has.
    fn items(self) -> usize {
        match self {
            Kind::Batch | Kind::CancelMany => 2,
            _ => 1,
        }
    }

    /// The toy's acceptance of every item of one, request `rpc`.
    fn accepted(self, rpc: RpcId) -> String {
        let items: Vec<_> = (0..self.items()).map(|i| accepted(rpc, i)).collect();
        items.join("\n")
    }
}

/// A sell of 5 lots that reduces the long position `oms` holds, built and authorized.
fn reducing(oms: &mut Oms) -> Authorization {
    let order = NewOrder {
        cid: cid(),
        inst: INST_A,
        side: Side::Sell,
        kind: OrderKind::Limit { px: Ticks(130_900) },
        qty: Lots::new(5).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: true,
    };
    let cmd = oms.reg.place(order).unwrap();
    oms.reg.authorize(ACCT, cmd).unwrap()
}

/// Shows `oms` an order not ours resting on the toy's first market.
fn shows_not_ours(oms: &mut Oms) {
    let vid = exec_toy::with_scope(|scope| scope.venue_order_id("X-1")).unwrap();
    let theirs = OrderUpdate {
        cid: Some(CidMatch::Unparseable),
        vid: Some(vid),
        inst: INST_A,
        side: Side::Buy,
        state: VenueOrderState::Open,
        cum_filled: Lots::new(0).unwrap(),
        px: Some(Ticks(130_800)),
        qty: Some(Lots::new(3).unwrap()),
        post_only: None,
        reduce_only: None,
    };
    let key = OrderKey {
        venue: None,
        ingest: 9,
    };
    oms.reg.apply_update(&theirs, key);
}

/// The client id the place `auth` places.
fn placed(auth: &Authorization) -> ClientOrderId {
    match auth.command() {
        VenueCommand::Place(order) => order.cid,
        other => panic!("not a place: {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// Each kind as one request: clauses 1 to 5.
// ---------------------------------------------------------------------------------------------

/// Clauses 1 and 7: an order-affecting command of each kind is one request, plain or over TLS;
/// answered on its epoch, it is told once and never reaches `on_rpc_timeout`, nor is it requested
/// again.
#[tokio::test(start_paused = true)]
async fn each_kind_is_one_request_whose_answer_ends_it() {
    for tls in [false, true] {
        for kind in PLACES.into_iter().chain(CANCELS) {
            let toy = HttpToy::leak();
            let setup = Setup {
                tls,
                ..Setup::of(toy)
            };
            let ran = run(setup, async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let post = desk.post().await;
                assert!(kind.is(&post.body, rpc), "{kind:?}: {}", post.body);
                assert_eq!(desk.receipt(rpc).await, Ok(()));
                post.answer(&kind.accepted(rpc));
                let told = desk.outcome(rpc).await;
                desk.to(Instant::now() + secs(6)).await;
                assert!(desk.nothing_requested().await, "{kind:?}");
                assert_eq!(outcomes(&desk.log, rpc), told, "{kind:?}");
                let indices: Vec<_> = told.iter().map(|(i, _)| i.map(usize::from)).collect();
                let each: Vec<_> = (0..kind.items()).map(Some).collect();
                assert_eq!(indices, each, "{kind:?}");
                for (_, outcome) in told {
                    assert!(
                        matches!(outcome, SubmitOutcome::Accepted { .. }),
                        "{kind:?}: {outcome:?}"
                    );
                }
                desk.tls.as_ref().map(TlsServer::server_names)
            })
            .await;
            assert_eq!(toy.timeouts(), [], "{kind:?}");
            assert_eq!(ran.counters.last_check_refusals, 0, "{kind:?}");
            // The refresh's connection and the command's.
            let named = tls.then(|| vec![Some(HOST.to_owned()); 2]);
            assert_eq!(ran.gave, named, "{kind:?}");
        }
    }
}

/// A session behind `toy`'s timer that keeps two connections, each idle for less than 4 s.
fn keeping(toy: &'static HttpToy) -> Setup {
    Setup {
        keep: HttpKeep::new(2, secs(4)).unwrap(),
        ..Setup::of(toy)
    }
}

impl Desk {
    /// Submits a place, and reads its request on whatever kept connection it takes.
    async fn places_kept(&mut self, oms: &mut Oms) -> (RpcId, Post) {
        let rpc = self.submit(oms.place());
        assert_eq!(self.receipt(rpc).await, Ok(()));
        let post = match self.came().await {
            Came::Post(post) => post,
            Came::Closed(bytes) => panic!("closed after {bytes} bytes"),
        };
        assert!(Kind::Place.is(&post.body, rpc), "{}", post.body);
        assert!(self.connects.try_recv().is_err(), "a connection opened");
        (rpc, post)
    }

    /// Submits a place, and reads its request on the new connection it opens.
    async fn places_anew(&mut self, oms: &mut Oms) -> (RpcId, Post) {
        let rpc = self.submit(oms.place());
        assert_eq!(self.receipt(rpc).await, Ok(()));
        let post = self.post().await;
        assert!(Kind::Place.is(&post.body, rpc), "{}", post.body);
        (rpc, post)
    }

    /// Accepts the place `rpc` brought by `post`, the server keeping the connection.
    async fn keeps(&mut self, (rpc, post): (RpcId, Post)) -> Open {
        let open = post.answer_open(&accepted(rpc, 0));
        let accepted = SubmitOutcome::Accepted {
            ack: AckLevel::Final,
        };
        assert_eq!(self.outcome(rpc).await, [(Some(0), accepted)]);
        open
    }
}

/// Clause 11: each of ten requests, one after another, goes on the connection the first opened,
/// which alone is charged; so does the market's next refresh. Plain and over TLS.
#[tokio::test(start_paused = true)]
async fn ten_requests_one_after_another_go_on_one_connection_charged_once() {
    for tls in [false, true] {
        let toy = HttpToy::with(Protection::DeadMan, None, Some(limits(100, 3)));
        let setup = Setup {
            tls,
            ..keeping(toy)
        };
        let ran = run(setup, async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            let start = desk.ready().await;
            assert_eq!(used(&desk.rates), [2, 2]);
            let first = desk.places_anew(&mut oms).await;
            let conn = first.1.conn;
            let mut open = desk.keeps(first).await;
            for n in 1..10 {
                // Idle a while between two, never for the whole time.
                desk.to(start + secs(n)).await;
                let next = desk.places_kept(&mut oms).await;
                assert_eq!(next.1.conn, conn, "{n}");
                open = desk.keeps(next).await;
            }
            assert_eq!(used(&desk.rates)[1], 3);
            desk.to(start + secs(10)).await;
            let Came::Post(refresh) = desk.came().await else {
                panic!("closed")
            };
            assert_eq!(refresh.conn, conn);
            refreshed(&refresh);
            assert_eq!(used(&desk.rates)[1], 3);
            assert!(desk.nothing_requested().await);
            drop(open);
            desk.tls.as_ref().map(TlsServer::server_names)
        })
        .await;
        // One handshake for the first refresh, one for all the rest.
        assert_eq!(ran.gave, tls.then(|| vec![Some(HOST.to_owned()); 2]));
        assert_eq!(toy.timeouts(), []);
    }
}

/// Clauses 11 and 12: a request never waits for a busy connection, it opens another; the one done
/// last is used first; and of three done, the two kept are those done last, the third closed.
#[tokio::test(start_paused = true)]
async fn requests_at_once_go_on_connections_of_their_own_and_no_more_are_kept_than_asked() {
    run(keeping(HttpToy::leak()), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.ready().await;
        let mut at_once = Vec::new();
        for _ in 0..3 {
            at_once.push(desk.places_anew(&mut oms).await);
        }
        let conns: Vec<_> = at_once.iter().map(|(_, post)| post.conn).collect();
        assert_eq!(conns, [1, 2, 3]);
        let mut open = Vec::new();
        for one in at_once {
            open.push(desk.keeps(one).await);
            desk.passes(ms(1), By::Both).await;
        }
        // The first done made room for the third.
        desk.nothing_written("closed idle").await;
        let newest = desk.places_kept(&mut oms).await;
        let other = desk.places_kept(&mut oms).await;
        assert_eq!((newest.1.conn, other.1.conn), (3, 2));
        assert_eq!(desk.places_anew(&mut oms).await.1.conn, 4);
    })
    .await;
}

/// Clause 12: a connection is used until it has been idle for its whole time, and not from then
/// on, the next request opening another; nor is one on the epoch after the one that kept it, whose
/// first refresh opens its own; nor one answered only once its epoch had ended.
#[tokio::test(start_paused = true)]
async fn a_connection_idle_for_its_time_or_of_an_ended_epoch_is_not_used() {
    run(keeping(HttpToy::leak()), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.ready().await;
        let first = desk.places_anew(&mut oms).await;
        let mut open = vec![desk.keeps(first).await];
        desk.passes(secs(4) - ms(1), By::Both).await;
        let kept = desk.places_kept(&mut oms).await;
        assert_eq!(kept.1.conn, 1);
        open.push(desk.keeps(kept).await);
        desk.passes(secs(4), By::Both).await;
        let rpc = desk.submit(oms.place());
        let opening = desk.opening().await;
        desk.nothing_written("idle too long").await;
        let anew = desk.read(opening).await;
        assert_eq!(anew.conn, 2);
        open.push(desk.keeps((rpc, anew)).await);

        let (_, late) = desk.places_kept(&mut oms).await;
        assert_eq!(late.conn, 2);
        let idle = desk.places_anew(&mut oms).await;
        open.push(desk.keeps(idle).await);
        desk.epoch_ends().await;
        desk.resynced().await;
        let opening = desk.opening().await;
        desk.nothing_written("idle on the epoch before").await;
        let refresh = desk.read(opening).await;
        assert_eq!(refresh.conn, 4);
        let rpc = refreshed(&refresh);
        refresh.answer(&accepted(rpc, 0));
        let orders = desk.orders.clone();
        settle(|| orders.may_place()).await;
        // In use as the epoch began, and done only now: closed, not kept.
        open.push(late.answer_open("no codec is handed this"));
        desk.nothing_written("in use on the epoch before").await;
        let next = desk.places_anew(&mut oms).await;
        assert_eq!(next.1.conn, 5);
    })
    .await;
}

/// Clause 12: with no room for another connection, a place goes on the kept one, charged for
/// itself alone, and one that would open another is `NotSent(RateBudget)`; one refused for its own
/// charge leaves the kept connection for the next.
#[tokio::test(start_paused = true)]
async fn a_kept_connection_is_used_while_the_buckets_admit_no_new_one() {
    let toy = HttpToy::with(Protection::DeadMan, None, Some(limits(5, 3)));
    run(keeping(toy), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.ready().await;
        let first = desk.places_anew(&mut oms).await;
        assert_eq!(used(&desk.rates), [3, 3]);
        let _open = desk.keeps(first).await;
        let busy = desk.places_kept(&mut oms).await;
        assert_eq!(used(&desk.rates), [4, 3]);
        let refused = desk.submit(oms.place());
        assert_eq!(desk.receipt(refused).await, Err(NotSentReason::RateBudget));
        assert_eq!(used(&desk.rates), [4, 3]);
        let _open = desk.keeps(busy).await;
        let last = desk.places_kept(&mut oms).await;
        assert_eq!(used(&desk.rates), [5, 3]);
        let _open = desk.keeps(last).await;
        // No room for the place itself: the connection stays kept.
        let refused = desk.submit(oms.place());
        assert_eq!(desk.receipt(refused).await, Err(NotSentReason::RateBudget));
        assert!(desk.nothing_requested().await);
        desk.passes(secs(1), By::Both).await;
        assert_eq!(desk.places_kept(&mut oms).await.1.conn, 1);
        assert_eq!(used(&desk.rates), [1, 3]);
    })
    .await;
}

/// Clause 13: the server closes an idle connection, and the next request goes out on a new one,
/// charged for it, and is received once. It closes one after reading a request, and that request
/// is `Unknown`, received once, never made again. Plain and over TLS.
#[tokio::test(start_paused = true)]
async fn a_request_whose_kept_connection_closed_is_received_once() {
    for tls in [false, true] {
        let toy = HttpToy::with(Protection::DeadMan, None, Some(limits(100, 100)));
        let setup = Setup {
            tls,
            ..keeping(toy)
        };
        run(setup, async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            let first = desk.places_anew(&mut oms).await;
            let open = desk.keeps(first).await;
            let ends = desk.proxy.ends();
            drop(open);
            settle(|| desk.proxy.ends() > ends).await;
            delivered().await;
            let [_, connects] = used(&desk.rates);
            let anew = desk.places_anew(&mut oms).await;
            assert_eq!(anew.1.conn, 2);
            assert_eq!(used(&desk.rates)[1], connects + 1);
            let _open = desk.keeps(anew).await;

            let (lost, post) = desk.places_kept(&mut oms).await;
            assert_eq!(post.conn, 2);
            drop(post);
            assert_eq!(desk.outcome(lost).await, [(None, SubmitOutcome::Unknown)]);
            assert!(desk.nothing_requested().await);
            assert_eq!(desk.places_anew(&mut oms).await.1.conn, 3);
        })
        .await;
    }
}

/// Clause 13: an answer over the body limit is lost, its connection closed, and the next request
/// opens another; so does the one after an answer that says it closes.
#[tokio::test(start_paused = true)]
async fn an_answer_over_the_body_limit_or_that_closes_leaves_no_connection_kept() {
    run(keeping(HttpToy::leak()), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.ready().await;
        let (over, post) = desk.places_anew(&mut oms).await;
        let _open = post.answer_open(&"x".repeat(MAX_BODY + 1));
        assert_eq!(desk.outcome(over).await, [(None, SubmitOutcome::Unknown)]);
        desk.nothing_written("over the limit").await;
        let (closing, post) = desk.places_anew(&mut oms).await;
        assert_eq!(post.conn, 2);
        within("the close", post.answer_taken(&accepted(closing, 0))).await;
        assert_eq!(desk.places_anew(&mut oms).await.1.conn, 3);
    })
    .await;
}

/// Clause 2: a place takes a unit of the account's bucket for its request and one of the connect
/// bucket for its connection, together. With no room in either it is `NotSent(RateBudget)`,
/// neither bucket charged and nothing requested.
#[tokio::test(start_paused = true)]
async fn a_request_or_its_connection_the_buckets_refuse_is_not_sent_and_nothing_is_requested() {
    // The login and the first refresh, the session's connection and the refresh's, then one place
    // and its connection.
    for (account, connects) in [(3, 100), (100, 3)] {
        let toy = HttpToy::with(Protection::DeadMan, None, Some(limits(account, connects)));
        run(Setup::of(toy), async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            assert_eq!(used(&desk.rates), [2, 2]);
            let taken = desk.submit(oms.place());
            assert_eq!(desk.receipt(taken).await, Ok(()));
            assert_eq!(used(&desk.rates), [3, 3]);
            desk.post().await.answer(&accepted(taken, 0));

            let refused = desk.submit(oms.place());
            assert_eq!(desk.receipt(refused).await, Err(NotSentReason::RateBudget));
            assert_eq!(used(&desk.rates), [3, 3]);
            assert!(desk.nothing_requested().await);
            assert_eq!(outcomes(&desk.log, refused), []);
        })
        .await;
    }
}

/// Clause 2: a cancel and a reducing order take the units a bucket keeps in reserve, in either
/// bucket, the connection's charge going with the command's class, where an adding place stops
/// short of them.
#[tokio::test(start_paused = true)]
async fn a_cancel_and_a_reducing_order_may_use_the_reserve_an_adding_place_may_not() {
    // Half of each bucket is kept: normal traffic may bring the tight one to 3 of its 6, where
    // the login, the first refresh and their connections have brought it to 2.
    for (account, connects) in [(6, 200), (200, 6)] {
        let toy = HttpToy::with(Protection::DeadMan, None, Some(limits(account, connects)));
        let setup = Setup {
            reserve: 50,
            ..Setup::of(toy)
        };
        run(setup, async |desk: &mut Desk| {
            let mut oms = Oms::over_http_holding(20);
            desk.ready().await;
            let sent = [
                (oms.place(), Ok(())),
                (oms.place(), Err(NotSentReason::RateBudget)),
                (oms.cancel(), Ok(())),
                (reducing(&mut oms), Ok(())),
            ];
            for (n, (auth, expected)) in sent.into_iter().enumerate() {
                let rpc = desk.submit(auth);
                assert_eq!(desk.receipt(rpc).await, expected, "{n}");
                if expected.is_ok() {
                    desk.post().await.answer(&accepted(rpc, 0));
                    desk.outcome(rpc).await;
                }
                assert!(desk.nothing_requested().await, "{n}");
            }
            assert_eq!(used(&desk.rates), [5, 5]);
        })
        .await;
    }
}

/// Clause 3: the epoch that asked ends with the request written and unanswered. Its answer, come
/// before the next epoch is ready or on it, is dropped, so the codec is asked at its deadline,
/// once, and says `Unknown`; the next epoch asks nothing of it again.
#[tokio::test(start_paused = true)]
async fn a_request_whose_epoch_ended_is_unknown_once_at_its_deadline_and_never_requested_again() {
    for kind in PLACES.into_iter().chain(CANCELS) {
        for again in [false, true] {
            let what = format!("{kind:?}, answered on the next epoch: {again}");
            let toy = HttpToy::leak();
            let ran = run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let asked = Instant::now();
                let post = desk.post().await;
                desk.epoch_ends().await;
                if again {
                    desk.ready().await;
                    within("the answer's end", post.answer_taken(&kind.accepted(rpc))).await;
                } else {
                    within("the answer's end", post.answer_taken(&kind.accepted(rpc))).await;
                    desk.ready().await;
                }
                desk.to(asked + secs(5) - ms(1)).await;
                assert_eq!(outcomes(&desk.log, rpc), [], "{what}");
                assert_eq!(toy.timeouts(), [], "{what}");
                desk.to(asked + secs(5)).await;
                let unknown = [(None, SubmitOutcome::Unknown)];
                assert_eq!(desk.outcome(rpc).await, unknown, "{what}");
                desk.to(asked + secs(9)).await;
                assert!(desk.nothing_requested().await, "{what}");
                assert_eq!(outcomes(&desk.log, rpc).len(), 1, "{what}");
                rpc
            })
            .await;
            assert_eq!(ran.stale, 1, "{what}: the late answer came");
            assert_eq!(toy.timeouts(), [ran.gave], "{what}");
            assert_eq!(ran.counters.last_check_refusals, 0, "{what}");
        }
    }
}

/// Clauses 1 and 3: a request its result settled on the epoch that asked, accepted or `Unknown`
/// once lost, is told nothing more when that epoch has ended and its deadline passes on the next,
/// where the deadline of one not settled would stand. The session's own refresh is settled alike.
#[tokio::test(start_paused = true)]
async fn a_request_settled_on_its_epoch_is_told_nothing_more_at_its_deadline_on_the_next() {
    let kinds = PLACES.into_iter().chain(CANCELS).map(Some);
    for kind in kinds.chain([None]) {
        for lost in [false, true] {
            let what = format!("{kind:?}, lost: {lost}");
            let toy = HttpToy::leak();
            run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                let mut asked = desk.ready().await;
                let (rpc, post) = match kind {
                    Some(kind) => (desk.submit(kind.of(&mut oms)), desk.post().await),
                    None => {
                        asked += secs(10);
                        desk.to(asked).await;
                        let post = desk.post().await;
                        (refreshed(&post), post)
                    }
                };
                let items = if lost {
                    drop(post);
                    1
                } else {
                    let kind = kind.unwrap_or(Kind::Cancel);
                    post.answer(&kind.accepted(rpc));
                    kind.items()
                };
                let told = desk.outcome(rpc).await;
                assert_eq!(told.len(), items, "{what}");
                for (_, outcome) in &told {
                    let unknown = *outcome == SubmitOutcome::Unknown;
                    assert_eq!(unknown, lost, "{what}: {outcome:?}");
                }
                desk.epoch_ends().await;
                desk.ready().await;
                desk.to(asked + secs(5)).await;
                desk.to(asked + secs(9)).await;
                assert_eq!(outcomes(&desk.log, rpc), told, "{what}");
            })
            .await;
            assert_eq!(toy.timeouts(), [], "{what}");
        }
    }
}

/// Clause 2: with room for one request in flight beside those kept for cancels and reducing
/// orders, a second place is `NotSent(RateBudget)` with nothing requested for as long as the first
/// is in flight: until its answer, its last check's refusal, its connection lost or never opened,
/// or, its epoch ended, until its deadline alone. A refresh of the session's own holds the place
/// alike, until it is answered.
#[tokio::test(start_paused = true)]
async fn a_request_holds_its_place_in_flight_until_it_is_over() {
    let setup = || Setup {
        in_flight: ReservedBound::new(1, 64).unwrap(),
        ..Setup::of(HttpToy::leak())
    };
    for how in [
        "answered",
        "refused",
        "lost",
        "not opened",
        "its epoch ended",
    ] {
        let ran = run(setup(), async |desk: &mut Desk| {
            let (mut first, mut oms) = (Oms::over_http(), Oms::over_http());
            desk.ready().await;
            let asked = Instant::now();
            let rpc = desk.submit(first.place());
            assert_eq!(desk.receipt(rpc).await, Ok(()), "{how}");
            let opening = desk.opening().await;
            assert!(desk.full(&mut oms).await, "{how}");
            match how {
                "answered" => desk.read(opening).await.answer(&accepted(rpc, 0)),
                "refused" => {
                    first.reg.kill(INST_A);
                    opening.answer(Answer::Relay).await;
                    desk.nothing_written(how).await;
                }
                "lost" => drop(desk.read(opening).await),
                "not opened" => opening.answer(Answer::Refuse(5)).await,
                _ => {
                    let post = desk.read(opening).await;
                    desk.epoch_ends().await;
                    desk.ready().await;
                    within("the answer's end", post.answer_taken(&accepted(rpc, 0))).await;
                    assert!(desk.full(&mut oms).await, "{how}");
                    desk.to(asked + secs(5) - ms(1)).await;
                    assert!(desk.full(&mut oms).await, "{how}");
                    desk.to(asked + secs(5)).await;
                }
            }
            desk.outcome(rpc).await;
            assert_eq!(desk.in_flight.held(), 0, "{how}");
            let next = desk.submit(oms.place());
            assert_eq!(desk.receipt(next).await, Ok(()), "{how}");
            desk.post().await;
        })
        .await;
        let refused = ran.counters.last_check_refusals;
        assert_eq!(refused, u64::from(how == "refused"), "{how}");
    }
    run(setup(), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        let start = desk.ready().await;
        desk.to(start + secs(10)).await;
        let refresh = desk.post().await;
        assert!(desk.full(&mut oms).await);
        let rpc = refreshed(&refresh);
        refresh.answer(&accepted(rpc, 0));
        desk.outcome(rpc).await;
        assert_eq!(desk.in_flight.held(), 0);
        let next = desk.submit(oms.place());
        assert_eq!(desk.receipt(next).await, Ok(()));
        desk.post().await;
    })
    .await;
}

/// Clause 2: the epoch is the order connection's, so with none authenticated, its login not yet
/// answered or the session waiting to reconnect, a command of every kind, a cancel included, is
/// `NotSent(Disconnected)` with nothing requested, though a request could have been made.
#[tokio::test(start_paused = true)]
async fn a_command_with_no_authenticated_epoch_is_not_sent_and_nothing_is_requested() {
    let toy = HttpToy::leak();
    run(Setup::of(toy), async |desk: &mut Desk| {
        desk.peer = Some(within("a connection", desk.ws.accept()).await);
        assert!(desk.frame().await.starts_with("auth|ts="));
        for when in ["the login unanswered", "waiting to reconnect"] {
            if when == "waiting to reconnect" {
                desk.epoch_ends().await;
            }
            for kind in PLACES.into_iter().chain(CANCELS) {
                let rpc = desk.submit(kind.of(&mut Oms::over_http()));
                let disconnected = Err(NotSentReason::Disconnected);
                assert_eq!(desk.receipt(rpc).await, disconnected, "{kind:?}, {when}");
                assert!(desk.nothing_requested().await, "{kind:?}, {when}");
                assert_eq!(outcomes(&desk.log, rpc), [], "{kind:?}, {when}");
            }
        }
    })
    .await;
    assert_eq!(toy.timeouts(), []);
}

/// Clause 3: a request nothing answers is `Unknown` at its deadline, and one answered by a
/// redirect, or whose connection is lost, as that comes; each was made once, and is not made
/// again, where a redirect points or anywhere.
#[tokio::test(start_paused = true)]
async fn a_request_unanswered_redirected_or_lost_is_unknown_once_and_never_requested_again() {
    for kind in [Kind::Place, Kind::Batch, Kind::Cancel] {
        for how in ["unanswered", "redirected", "lost"] {
            let toy = HttpToy::leak();
            run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let asked = Instant::now();
                let post = desk.post().await;
                let mut held = None;
                match how {
                    "unanswered" => {
                        held = Some(post);
                        desk.to(asked + secs(5) - ms(1)).await;
                        assert_eq!(outcomes(&desk.log, rpc), [], "{kind:?}");
                        desk.to(asked + secs(5)).await;
                    }
                    "redirected" => {
                        let to = format!("Location: {ORDER_PATH}\r\n");
                        post.answer_as("307 Temporary Redirect", &to, "");
                    }
                    _ => drop(post),
                }
                let unknown = [(None, SubmitOutcome::Unknown)];
                assert_eq!(desk.outcome(rpc).await, unknown, "{kind:?} {how}");
                desk.to(asked + secs(9)).await;
                assert!(desk.nothing_requested().await, "{kind:?} {how}");
                assert_eq!(outcomes(&desk.log, rpc), unknown, "{kind:?} {how}");
                drop(held);
            })
            .await;
            assert_eq!(toy.timeouts(), [], "{kind:?} {how}");
        }
    }
}

/// Clause 5: a request whose connection the proxy refuses, or that never opens by its deadline,
/// was not sent.
#[tokio::test(start_paused = true)]
async fn a_request_whose_connection_failed_while_opening_is_not_sent() {
    for kind in [Kind::Place, Kind::Amend, Kind::CancelMany] {
        for how in ["refused", "lost", "never opened"] {
            let toy = HttpToy::leak();
            let ran = run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let asked = Instant::now();
                assert_eq!(desk.receipt(rpc).await, Ok(()));
                let opening = desk.opening().await;
                let mut held = None;
                match how {
                    "refused" => opening.answer(Answer::Refuse(5)).await,
                    "lost" => drop(opening),
                    _ => {
                        held = Some(opening);
                        desk.to(asked + secs(5)).await;
                    }
                }
                assert_eq!(
                    desk.outcome(rpc).await,
                    [(None, not_sent(NotSentReason::Disconnected))],
                    "{kind:?} {how}"
                );
                assert!(desk.nothing_requested().await, "{kind:?} {how}");
                drop(held);
            })
            .await;
            assert_eq!(toy.timeouts(), [], "{kind:?} {how}");
            // Nothing asked the last check: it never had a connection to write on.
            assert_eq!(ran.counters.last_check_refusals, 0, "{kind:?} {how}");
        }
    }
}

/// Clause 4: where the venue protects each connection's own orders, or its arm is account-wide,
/// no place, batch or amend goes over HTTP, whose connection nothing protects; a cancel does.
#[tokio::test(start_paused = true)]
async fn a_venue_that_protects_by_connection_takes_cancels_over_http_and_no_place() {
    for protection in [Protection::PerConnection, Protection::AccountWide] {
        let toy = HttpToy::with(protection, None, None);
        run(Setup::of(toy), async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            for kind in PLACES {
                let rpc = desk.submit(kind.of(&mut oms));
                let receipt = desk.receipt(rpc).await;
                assert_eq!(receipt, Err(NotSentReason::Unencodable), "{kind:?}");
                assert!(desk.nothing_requested().await, "{kind:?}");
            }
        })
        .await;
        for kind in CANCELS {
            run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let post = desk.post().await;
                assert!(kind.is(&post.body, rpc), "{kind:?}: {}", post.body);
                assert_eq!(desk.receipt(rpc).await, Ok(()), "{kind:?}");
                post.answer(&kind.accepted(rpc));
                assert_eq!(desk.outcome(rpc).await.len(), kind.items(), "{kind:?}");
            })
            .await;
        }
        assert_eq!(toy.timeouts(), []);
    }
}

/// Clause 4: a frame beside a request, and two requests, are no one request: the command is
/// `NotSent(Unencodable)` with neither requested nor written, a cancel's included.
#[tokio::test(start_paused = true)]
async fn a_command_encoded_as_more_than_one_request_is_not_sent() {
    for fault in [Fault::FrameToo, Fault::Twice] {
        for kind in [Kind::Place, Kind::Cancel, Kind::CancelAll] {
            let toy = HttpToy::with(Protection::DeadMan, Some(fault), None);
            run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let receipt = desk.receipt(rpc).await;
                let what = format!("{fault:?} {kind:?}");
                assert_eq!(receipt, Err(NotSentReason::Unencodable), "{what}");
                assert!(desk.nothing_requested().await, "{what}");
                assert!(desk.peer().quiet(), "{what}");
                assert_eq!(outcomes(&desk.log, rpc), [], "{what}");
            })
            .await;
        }
    }
}

/// Clause 4: a cancel-on-disconnect arm protects the connection it is sent on, so the session's
/// own over HTTP is not sent, nor is a refresh asked for twice: nothing is requested, and the
/// epoch ends for want of its protection.
#[tokio::test(start_paused = true)]
async fn an_arm_over_http_and_a_refresh_requested_twice_are_not_sent_and_end_the_epoch() {
    for (protection, fault) in [
        (Protection::PerConnection, Fault::ArmOverHttp),
        (Protection::DeadMan, Fault::RefreshTwice),
    ] {
        let toy = HttpToy::with(protection, Some(fault), None);
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let mut peer = within("a connection", desk.ws.accept()).await;
            assert!(peer.recv().await.starts_with("auth|ts="));
            peer.send("auth|ok=1|token=toy-session-token");
            if protection == Protection::DeadMan {
                let wm = watermark(&peer.recv().await);
                peer.send(&format!("rsbegin|wm={wm}"));
                peer.send("rsend");
            }
            while within("the epoch's end", peer.next()).await.is_some() {}
            assert!(desk.nothing_requested().await, "{fault:?}");
        })
        .await;
        assert_eq!(ran.log.causes.of(CONN)[0], EndCause::ArmFailed, "{fault:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// The last check: clauses 6 and 7.
// ---------------------------------------------------------------------------------------------

/// Clause 6: with the connection still opening, the market of a place, a batch or an amend is
/// killed: the request is `NotSent(StaleAuthorization)` with not a byte of it written. A cancel of
/// any kind, the kill switch's own instrument cancel-all among them, goes out all the same.
#[tokio::test(start_paused = true)]
async fn an_order_whose_market_was_killed_while_its_connection_opened_is_not_written() {
    for kind in PLACES.into_iter().chain(CANCELS) {
        let cancel = CANCELS.contains(&kind);
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            let rpc = desk.submit(kind.of(&mut oms));
            let opening = desk.opening().await;
            assert_eq!(desk.receipt(rpc).await, Ok(()));
            oms.reg.kill(INST_A);
            if cancel {
                let post = desk.read(opening).await;
                assert!(kind.is(&post.body, rpc), "{kind:?}: {}", post.body);
                return;
            }
            opening.answer(Answer::Relay).await;
            desk.nothing_written(&format!("{kind:?}")).await;
            let stale = not_sent(NotSentReason::StaleAuthorization);
            assert_eq!(desk.outcome(rpc).await, [(None, stale)], "{kind:?}");
            assert!(desk.nothing_requested().await, "{kind:?}");
        })
        .await;
        assert_eq!(toy.timeouts(), [], "{kind:?}");
        let refused = ran.counters.last_check_refusals;
        assert_eq!(refused, u64::from(!cancel), "{kind:?}");
    }
}

/// Clause 6: an instrument cancel-all reaches every order on its market, so one that would reach
/// an order not ours, shown as its connection opened, is not written, nor is one built on a view
/// of the account an epoch end took away meanwhile (decision 0161).
#[tokio::test(start_paused = true)]
async fn an_instrument_cancel_all_whose_view_changed_while_its_connection_opened_is_not_written() {
    for what in ["an order not ours shown", "an epoch end reported"] {
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            let rpc = desk.submit(oms.cancel_all());
            let opening = desk.opening().await;
            if what == "an order not ours shown" {
                shows_not_ours(&mut oms);
            } else {
                oms.reg.order_entry_epoch_ended(MonoNs(2_000));
            }
            opening.answer(Answer::Relay).await;
            desk.nothing_written(what).await;
            let stale = not_sent(NotSentReason::StaleAuthorization);
            assert_eq!(desk.outcome(rpc).await, [(None, stale)], "{what}");
        })
        .await;
        assert_eq!(ran.counters.last_check_refusals, 1, "{what}");
    }
}

/// Clause 6: the epoch that asked ends while the connection opens. The connection opens after
/// it, before the next epoch is authenticated or behind it, and nothing of a place, a batch or an
/// amend is written; its result is dropped, so it is `Unknown` at its deadline. A cancel of any
/// kind is written.
#[tokio::test(start_paused = true)]
async fn an_order_whose_epoch_ended_while_its_connection_opened_is_not_written() {
    for kind in PLACES.into_iter().chain(CANCELS) {
        for again in [false, true] {
            let cancel = CANCELS.contains(&kind);
            let what = format!("{kind:?}, the next epoch ready: {again}");
            let toy = HttpToy::leak();
            let ran = run(Setup::of(toy), async |desk: &mut Desk| {
                let mut oms = Oms::over_http();
                desk.ready().await;
                let rpc = desk.submit(kind.of(&mut oms));
                let asked = Instant::now();
                let opening = desk.opening().await;
                desk.epoch_ends().await;
                if again {
                    desk.ready().await;
                }
                if cancel {
                    let post = desk.read(opening).await;
                    assert!(kind.is(&post.body, rpc), "{what}: {}", post.body);
                    post.answer(&accepted(rpc, 0));
                } else {
                    opening.answer(Answer::Relay).await;
                    desk.nothing_written(&what).await;
                }
                churn().await;
                assert_eq!(outcomes(&desk.log, rpc), [], "{what}");
                desk.to(asked + secs(5)).await;
                let unknown = [(None, SubmitOutcome::Unknown)];
                assert_eq!(desk.outcome(rpc).await, unknown, "{what}");
                assert!(desk.nothing_requested().await, "{what}");
                rpc
            })
            .await;
            assert_eq!(toy.timeouts(), [ran.gave], "{what}");
            let refused = ran.counters.last_check_refusals;
            assert_eq!(refused, u64::from(!cancel), "{what}");
        }
    }
}

/// What became of `kind`, submitted `at` after the session's first refresh, its connection opened
/// while the session's thread stood still and `time` passed, `by` either clock: the request it was,
/// if it was written, what it was told, and how many requests the last check refused.
async fn opened_late(
    kind: Kind,
    at: Duration,
    time: Duration,
    by: By,
) -> (Option<String>, Vec<(Option<u16>, SubmitOutcome)>, u64) {
    let toy = HttpToy::leak();
    let ran = run(Setup::of(toy), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        let unopened = desk.ready_until(at).await;
        let rpc = desk.submit(kind.of(&mut oms));
        let opening = desk.opening().await;
        assert_eq!(desk.receipt(rpc).await, Ok(()));
        desk.opens_late(opening, async |desk: &mut Desk| desk.passes(time, by).await)
            .await;
        let written = match desk.came().await {
            Came::Post(post) => {
                assert!(kind.is(&post.body, rpc), "{kind:?}: {}", post.body);
                Some(post.body)
            }
            Came::Closed(bytes) => {
                assert_eq!(bytes, 0, "{kind:?}");
                None
            }
        };
        let told = desk.outcome(rpc).await;
        drop(unopened);
        (written, told)
    })
    .await;
    assert_eq!(toy.timeouts(), [], "{kind:?}");
    let (written, told) = ran.gave;
    (written, told, ran.counters.last_check_refusals)
}

/// Clause 6: the shard stalls as the connection opens, and a place's, a batch's or an amend's
/// deadline passes meanwhile, or its market enters the margin of its dead-man protection; or
/// either clock alone moves that far, as the wall clock does over a host's sleep. Nothing is
/// written.
#[tokio::test(start_paused = true)]
async fn an_order_past_its_deadline_or_in_its_markets_margin_by_either_clock_is_not_written() {
    for kind in PLACES {
        for (what, at, time) in [
            // The place's deadline is 6 s, the margin begins at 25 s.
            ("the deadline passed", secs(1), secs(5)),
            // Its deadline is 29 s.
            ("the margin began", secs(24), secs(1)),
        ] {
            for by in By::EACH {
                let what = format!("{kind:?}: {what}, by {by:?}");
                let late = opened_late(kind, at, time, by).await;
                let disconnected = vec![(None, not_sent(NotSentReason::Disconnected))];
                assert_eq!(late, (None, disconnected, 1), "{what}");
                // A millisecond earlier it is written.
                let (written, _, refused) = opened_late(kind, at, time - ms(1), by).await;
                assert!(written.is_some() && refused == 0, "{what}");
            }
        }
    }
}

/// Clause 6: no cancel, an instrument cancel-all included, is held for its deadline or its market's
/// margin: with both passed, on either clock, it is written. Its connection then gives no answer,
/// so it is `Unknown`.
#[tokio::test(start_paused = true)]
async fn a_cancel_past_its_deadline_is_still_written() {
    for kind in CANCELS {
        for by in By::EACH {
            let (written, told, refused) = opened_late(kind, secs(24), secs(5), by).await;
            assert!(written.is_some(), "{kind:?}, by {by:?}");
            assert_eq!(
                told,
                [(None, SubmitOutcome::Unknown)],
                "{kind:?}, by {by:?}"
            );
            assert_eq!(refused, 0, "{kind:?}, by {by:?}");
        }
    }
}

/// Clause 7: over TLS the check is the socket's, beneath the handshake. Its market killed as its
/// connection opens, a place's handshake finishes and nothing of the request follows it.
#[tokio::test(start_paused = true)]
async fn an_order_refused_over_tls_finishes_its_handshake_and_sends_no_application_data() {
    for kind in PLACES {
        let toy = HttpToy::leak();
        let setup = Setup {
            tls: true,
            ..Setup::of(toy)
        };
        let ran = run(setup, async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            let handshakes = |desk: &Desk| desk.tls.as_ref().unwrap().server_names().len();
            assert_eq!(handshakes(desk), 1, "the first refresh's");
            let rpc = desk.submit(kind.of(&mut oms));
            let opening = desk.opening().await;
            oms.reg.kill(INST_A);
            opening.answer(Answer::Relay).await;
            desk.nothing_written(&format!("{kind:?}")).await;
            assert_eq!(handshakes(desk), 2, "{kind:?}");
            let stale = not_sent(NotSentReason::StaleAuthorization);
            assert_eq!(desk.outcome(rpc).await, [(None, stale)], "{kind:?}");
        })
        .await;
        assert_eq!(ran.counters.last_check_refusals, 1, "{kind:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// The session's own refreshes: clauses 6 and 8.
// ---------------------------------------------------------------------------------------------

/// What comes while a request's connection opens, the session finding the two at once.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Meanwhile {
    Nothing,
    Stop,
    Drain,
    /// The order connection's rotation falls due.
    Rotation,
    /// A drain is asked, then the rotation falls due, which a drain takes none of.
    DrainPastRotation,
}

/// Each turn of the session asks the ways it can wake from the next one on, so as many turns as
/// there are ways put each of them first once, whichever of two that came at once it is.
const TURNS: std::ops::Range<u64> = 0..6;

/// Whether a request of `kind`, or a refresh of the session's own where there is none, is written
/// when its connection opens behind the session's back and `meanwhile` comes, `turns` turns of the
/// session after it was asked; and how many requests the last check refused.
async fn opens_with(kind: Option<Kind>, meanwhile: Meanwhile, turns: u64) -> (bool, u64) {
    // Rotated 5 s after it opened, where it rotates: a millisecond before the venue's lifetime.
    let toy = match meanwhile {
        Meanwhile::Rotation | Meanwhile::DrainPastRotation => HttpToy::living(secs(5) + ms(1)),
        _ => HttpToy::leak(),
    };
    let ran = run(Setup::of(toy), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        let start = desk.ready().await;
        let asked = start + secs(if kind.is_some() { 1 } else { 10 });
        desk.to(asked).await;
        let rpc = kind.map(|kind| desk.submit(kind.of(&mut oms)));
        let opening = desk.opening().await;
        for _ in 0..turns {
            desk.turn().await;
        }
        desk.opens_late(opening, async |desk: &mut Desk| {
            if meanwhile == Meanwhile::Stop {
                desk.control = None;
            }
            if matches!(meanwhile, Meanwhile::Drain | Meanwhile::DrainPastRotation) {
                let bound = DrainBound::new(secs(10)).unwrap();
                desk.control.as_ref().unwrap().drain_then_stop(bound);
            }
            if matches!(
                meanwhile,
                Meanwhile::Rotation | Meanwhile::DrainPastRotation
            ) {
                desk.passes(secs(4), By::Both).await;
            }
        })
        .await;
        match desk.came().await {
            Came::Closed(0) => false,
            Came::Closed(bytes) => panic!("{kind:?}: {bytes} bytes written"),
            Came::Post(post) => {
                let kind = kind.zip(rpc);
                assert!(kind.is_none_or(|(kind, rpc)| kind.is(&post.body, rpc)));
                assert!(kind.is_some() || toy.last_refresh() == refreshed(&post));
                true
            }
        }
    })
    .await;
    let (what, counters) = (format!("{kind:?}, {meanwhile:?}, {turns}"), &ran.counters);
    assert_eq!(counters.decode_errors, turns, "{what}");
    let rotates = meanwhile == Meanwhile::Rotation;
    assert_eq!(counters.rotations, u64::from(rotates), "{what}");
    (ran.gave, counters.last_check_refusals)
}

/// Whether what [`opens_with`] gave of each of [`TURNS`] as a stop came is that nothing was
/// written: a stopped session lets its requests go as they are, polled no more, unless one was
/// ready first, which its last check then refused.
fn unwritten_at_a_stop(found: &[(bool, u64)]) -> bool {
    let refused = |n| found.contains(&(false, n));
    refused(0) && refused(1) && found.iter().all(|(written, n)| !written && *n <= 1)
}

/// Clause 6: a refresh on its timer whose connection opens as the session is stopped, or asked to
/// drain, is not written, whichever of the two the session finds first; with neither, it is.
#[tokio::test(start_paused = true)]
async fn a_refresh_whose_connection_opens_once_a_stop_or_a_drain_has_begun_is_not_written() {
    for meanwhile in [Meanwhile::Nothing, Meanwhile::Stop, Meanwhile::Drain] {
        let mut found = Vec::new();
        for turns in TURNS {
            found.push(opens_with(None, meanwhile, turns).await);
        }
        let right = match meanwhile {
            Meanwhile::Stop => unwritten_at_a_stop(&found),
            Meanwhile::Drain => found == [(false, 1); 6],
            _ => found == [(true, 0); 6],
        };
        assert!(right, "{meanwhile:?}: {found:?}");
    }
}

/// Clause 6: nothing is written of a place, a batch or an amend whose connection opens as the
/// session is stopped, which ends its epoch (decision 0053), or as its epoch's rotation falls due,
/// from which the epoch places nothing (0160), whichever the session finds first. A drain alone
/// keeps none from being written: it executes what was reported sent, and takes no rotation (0169).
#[tokio::test(start_paused = true)]
async fn an_order_whose_connection_opens_once_a_stop_or_a_rotation_came_is_not_written() {
    for kind in PLACES {
        // A drain the rotation falls due in is the drain alone as well, so one kind shows that.
        let alone = (kind == Kind::Place).then_some(Meanwhile::Drain);
        let each = [
            Meanwhile::Stop,
            Meanwhile::Rotation,
            Meanwhile::DrainPastRotation,
        ];
        for meanwhile in each.into_iter().chain(alone) {
            let mut found = Vec::new();
            for turns in TURNS {
                found.push(opens_with(Some(kind), meanwhile, turns).await);
            }
            let right = match meanwhile {
                Meanwhile::Stop => unwritten_at_a_stop(&found),
                Meanwhile::Rotation => found == [(false, 1); 6],
                _ => found == [(true, 0); 6],
            };
            assert!(right, "{kind:?}, {meanwhile:?}: {found:?}");
        }
    }
}

/// Clause 6: a refresh whose deadline passed as its connection opened, on either clock alone, is
/// not written and counts as refused: what the market had stands, and the next goes out in its
/// turn. One whose epoch ended is not written either.
#[tokio::test(start_paused = true)]
async fn a_refresh_past_its_deadline_or_whose_epoch_ended_is_not_written() {
    for by in By::EACH {
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let start = desk.ready().await;
            desk.to(start + secs(10)).await;
            let opening = desk.opening().await;
            desk.opens_late(opening, async |desk: &mut Desk| {
                desk.passes(secs(5), by).await
            })
            .await;
            desk.nothing_written("a refresh past its deadline").await;
            desk.wall.set_right();
            assert!(desk.orders.may_place());
            desk.to(start + secs(20)).await;
            let post = desk.post().await;
            let rpc = refreshed(&post);
            post.answer(&accepted(rpc, 0));
            desk.outcome(rpc).await;
            // The margin of the first refresh would have begun at 25 s.
            desk.to(start + secs(29)).await;
            assert!(desk.orders.may_place_on(INST_A));
        })
        .await;
        assert_eq!(ran.counters.last_check_refusals, 1, "{by:?}");
        assert_eq!(toy.timeouts(), [], "{by:?}");
    }
    let toy = HttpToy::leak();
    let ran = run(Setup::of(toy), async |desk: &mut Desk| {
        let start = desk.ready().await;
        desk.to(start + secs(10)).await;
        let opening = desk.opening().await;
        desk.epoch_ends().await;
        desk.ready().await;
        opening.answer(Answer::Relay).await;
        desk.nothing_written("a refresh of an ended epoch").await;
    })
    .await;
    assert_eq!(ran.counters.last_check_refusals, 1);
}

/// Clause 8: the epoch places only once its first refresh, asked over HTTP, is accepted, and its
/// market's protection runs from that refresh's start, however late its answer came: the margin
/// begins 25 s after the start, and the epoch ends 30 s after it.
#[tokio::test(start_paused = true)]
async fn a_first_refresh_over_http_opens_its_market_for_its_length_from_its_start() {
    let toy = HttpToy::leak();
    let ran = run(Setup::of(toy), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.resynced().await;
        let start = Instant::now();
        let first = desk.post().await;
        assert!(!desk.orders.may_place_on(INST_A));
        let early = desk.submit(oms.place());
        let held = Err(NotSentReason::Disconnected);
        assert_eq!(desk.receipt(early).await, held);

        desk.to(start + secs(4)).await;
        let rpc = refreshed(&first);
        first.answer(&accepted(rpc, 0));
        let orders = desk.orders.clone();
        settle(|| orders.may_place_on(INST_A)).await;
        let placed = desk.submit(oms.place());
        desk.post().await.answer(&accepted(placed, 0));

        // The later refreshes never open their connections.
        desk.to(start + secs(10)).await;
        let _second = desk.opening().await;
        desk.to(start + secs(20)).await;
        let _third = desk.opening().await;
        desk.to(start + secs(25) - ms(1)).await;
        assert!(desk.orders.may_place_on(INST_A));
        desk.to(start + secs(25)).await;
        assert!(!desk.orders.may_place_on(INST_A));
        let late = desk.submit(oms.place());
        assert_eq!(desk.receipt(late).await, held);
        let cancel = desk.submit(oms.cancel());
        assert!(Kind::Cancel.is(&desk.post().await.body, cancel));
        assert!(desk.nothing_requested().await);

        desk.to(start + secs(30) - ms(1)).await;
        assert!(desk.peer().quiet());
        desk.to(start + secs(30)).await;
        assert_eq!(within("the epoch's end", desk.peer().next()).await, None);
    })
    .await;
    assert_eq!(ran.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
    assert_eq!(ran.counters.margin_refusals, 1);
    assert_eq!(ran.counters.unready_refusals, 1);
}

/// Clause 8: a first refresh that ends with no acceptance ends the epoch as a failed arm does, with
/// nothing placed, and is told once ([`FAILURES`]); the next epoch refreshes afresh.
#[tokio::test(start_paused = true)]
async fn a_first_refresh_over_http_that_fails_ends_the_epoch() {
    for how in FAILURES {
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            desk.resynced().await;
            let start = Instant::now();
            let opening = desk.opening().await;
            let rpc = toy.last_refresh();
            let held = desk.fails(opening, how, start).await;
            assert_eq!(within("the epoch's end", desk.peer().next()).await, None);
            assert!(!desk.orders.may_place(), "{how}");
            desk.ready().await;
            desk.to(start + secs(6)).await;
            drop(held);
            rpc
        })
        .await;
        assert!(
            told_once(&ran.log, ran.gave, how),
            "{how}: {:?}",
            outcomes(&ran.log, ran.gave)
        );
        assert_eq!(toy.timeouts(), [], "{how}");
        assert_eq!(ran.log.causes.of(CONN)[0], EndCause::ArmFailed, "{how}");
        assert_eq!(ran.counters.arm_failures, 1, "{how}");
        assert_eq!(ran.counters.last_check_refusals, 0, "{how}");
    }
}

/// Clauses 1 and 8: a later refresh that ends with no acceptance is told once ([`FAILURES`]), its
/// place in flight given back then, and never handed to `on_rpc_timeout`, its deadline passing
/// included: what the market had stands, and the next refresh goes out in its turn.
#[tokio::test(start_paused = true)]
async fn a_refresh_over_http_that_fails_is_told_once_and_never_at_its_deadline() {
    for how in FAILURES {
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let start = desk.ready().await;
            desk.to(start + secs(10)).await;
            let opening = desk.opening().await;
            let rpc = toy.last_refresh();
            assert_eq!(desk.in_flight.held(), 1, "{how}");
            let held = desk.fails(opening, how, start + secs(10)).await;
            desk.outcome(rpc).await;
            assert_eq!(desk.in_flight.held(), 0, "{how}");
            desk.to(start + secs(16)).await;
            drop(held);
            assert!(
                told_once(&desk.log, rpc, how),
                "{how}: {:?}",
                outcomes(&desk.log, rpc)
            );
            assert_eq!(toy.timeouts(), [], "{how}");
            assert!(desk.orders.may_place_on(INST_A), "{how}");
            desk.to(start + secs(20)).await;
            let post = desk.post().await;
            let next = refreshed(&post);
            post.answer(&accepted(next, 0));
            desk.outcome(next).await;
            // The margin of the first refresh would have begun at 25 s.
            desk.to(start + secs(29)).await;
            assert!(desk.orders.may_place_on(INST_A), "{how}");
        })
        .await;
        assert_eq!(ran.counters.last_check_refusals, 0, "{how}");
    }
}

/// A codec that reads no final answer in a refresh's, once so many were answered: it tells nothing
/// of it, or a provisional acceptance.
const UNSETTLED: [fn(u32) -> Fault; 2] = [Fault::DeafAfter, Fault::ProvisionalAfter];

/// Clause 8: a refresh whose answer the codec reads no final answer in is settled as unanswered
/// as that answer comes, its place in flight given back, and never handed to `on_rpc_timeout`: the
/// protection that stood runs out, whatever is heard of the refresh later, and the next goes out
/// in its turn. A first one ends its epoch at once.
#[tokio::test(start_paused = true)]
async fn a_refresh_whose_answer_settles_nothing_is_unanswered_as_it_comes() {
    for fault in UNSETTLED {
        let toy = HttpToy::with(Protection::DeadMan, Some(fault(1)), None);
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let start = desk.ready().await;
            let mut asked = Vec::new();
            for at in [10, 20].map(secs) {
                desk.to(start + at).await;
                let post = desk.post().await;
                let rpc = refreshed(&post);
                assert_eq!(desk.in_flight.held(), 1);
                post.answer(&accepted(rpc, 0));
                settle(|| desk.in_flight.held() == 0).await;
                asked.push(rpc);
                // What the venue says of it later changes nothing.
                let before = outcomes(&desk.log, rpc).len();
                desk.pushes(&accepted(rpc, 0));
                settle(|| outcomes(&desk.log, rpc).len() > before).await;
            }
            desk.to(start + secs(25) - ms(1)).await;
            assert!(desk.orders.may_place_on(INST_A));
            // 25 s after the only refresh the codec heard accepted.
            desk.to(start + secs(25)).await;
            assert!(!desk.orders.may_place_on(INST_A));
            asked
        })
        .await;
        assert_eq!(toy.timeouts(), []);
        let provisional = (None, PROVISIONAL);
        let ack = AckLevel::Final;
        let later = (Some(0), SubmitOutcome::Accepted { ack });
        for rpc in ran.gave {
            let told = match fault(1) {
                Fault::ProvisionalAfter(_) => vec![provisional.clone(), later.clone()],
                _ => vec![later.clone()],
            };
            assert_eq!(outcomes(&ran.log, rpc), told);
        }

        let toy = HttpToy::with(Protection::DeadMan, Some(fault(0)), None);
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            desk.resynced().await;
            let post = desk.post().await;
            let rpc = refreshed(&post);
            post.answer(&accepted(rpc, 0));
            assert_eq!(within("the epoch's end", desk.peer().next()).await, None);
        })
        .await;
        assert_eq!(ran.log.causes.of(CONN), [EndCause::ArmFailed]);
        assert_eq!(toy.timeouts(), []);
    }
}

// ---------------------------------------------------------------------------------------------
// An order's events and its answer, in either order: clause 9.
// ---------------------------------------------------------------------------------------------

/// Our order `cid`, `V-9`, as an event shows it in the state `st`.
fn shown(cid: ClientOrderId, st: &str, seq: u32) -> String {
    let wire = encode_cid(&http_order_caps().client_id, cid).unwrap();
    format!(
        "order|cid={wire}|vid=V-9|sym=TOYA-PERP|side=B|st={st}|cum=0|qty=25|po=1|ro=0|seq={seq}"
    )
}

/// Clause 9: an order's events come on the WebSocket whenever they come, its place's answer over
/// HTTP whenever that does. Its `Open` before the answer, and the answer after its end, leave one
/// outcome of the place and one order, as fbc-oms takes them in the order heard.
#[tokio::test(start_paused = true)]
async fn an_order_event_before_its_places_answer_and_an_answer_after_its_end_leave_one_state() {
    let ended = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));
    for (frames, state) in [
        (vec!["open"], OrdState::Open),
        (vec!["open", "canceled|why=venue"], ended),
        (vec!["canceled|why=venue"], ended),
    ] {
        let toy = HttpToy::leak();
        let ran = run(Setup::of(toy), async |desk: &mut Desk| {
            let mut oms = Oms::over_http();
            desk.ready().await;
            let auth = oms.place();
            let cid = placed(&auth);
            let rpc = desk.submit(auth);
            let post = desk.post().await;
            for (seq, st) in (9..).zip(&frames) {
                desk.pushes(&shown(cid, st, seq));
            }
            let order = |h: &&Heard| matches!(h, Heard::Event(ExecEvent::Order(_)));
            let heard = || desk.log.borrow().iter().filter(order).count();
            settle(|| heard() == frames.len()).await;
            assert_eq!(outcomes(&desk.log, rpc), []);
            post.answer(&format!("{}|vid=V-9", accepted(rpc, 0)));
            desk.outcome(rpc).await;
            (oms, cid, rpc)
        })
        .await;
        let (mut oms, cid, rpc) = ran.gave;
        oms.reg
            .placement_sent(cid, MonoNs(2_000), WallNs(2_000))
            .unwrap();
        for (ingest, heard) in (10..).zip(events(&ran.log)) {
            match heard {
                Heard::Event(ExecEvent::Order(update)) => {
                    let key = OrderKey {
                        venue: None,
                        ingest,
                    };
                    oms.reg.apply_update(&update, key);
                }
                Heard::Event(ExecEvent::Outcome {
                    rpc: of,
                    item: Some(item),
                    outcome,
                }) if of == rpc => {
                    let now = MonoNs(3_000);
                    oms.reg
                        .on_outcome(cid, OrderOp::Place, &item, &outcome, now)
                        .unwrap();
                }
                _ => {}
            }
        }
        assert_eq!(outcomes(&ran.log, rpc).len(), 1, "{frames:?}");
        assert_eq!(oms.reg.get(cid).unwrap().state(), state, "{frames:?}");
    }
}

/// Decision 0181 item 7: no request reaches the venue in a known order with another, so on the
/// caps of the HTTP form a cancel of an order the venue has not acknowledged waits for the
/// answer to its place, though its client id and its placement nonce are known, and goes out
/// once that answer gave its venue id. On the frame form's caps the same cancel would not wait.
#[tokio::test(start_paused = true)]
async fn a_cancel_of_an_order_not_acknowledged_waits_for_its_places_answer() {
    let toy = HttpToy::leak();
    run(Setup::of(toy), async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        desk.ready().await;
        let auth = oms.place();
        let cid = placed(&auth);
        let place = desk.submit(auth);
        let post = desk.post().await;
        oms.reg
            .placement_sent(cid, MonoNs(2_000), WallNs(2_000))
            .unwrap();
        let nonce = post.body.split('|').find_map(|f| f.strip_prefix("nonce="));
        let nonce = nonce.unwrap().parse().unwrap();
        oms.reg.placement_nonce_used(cid, nonce).unwrap();

        let caps = toy.caps(&VenueConfig::new()).unwrap().exec.unwrap().order;
        let frames = armed_oms::order_caps();
        assert!(oms.reg.cancel_can_name(cid, &frames) && !oms.reg.cancel_can_name(cid, &caps));
        let cancel = oms.reg.cancellable(cid).unwrap().cancel(&caps);
        assert_eq!(cancel, CancelChoice::AwaitAck);
        let plan = oms.reg.cancel_many(&[cid, oms.resting], &caps);
        assert_eq!(plan.awaiting_ack, [cid]);
        assert_eq!(oms.reg.cancels_due(&caps), []);
        assert!(desk.nothing_requested().await);

        post.answer(&format!("{}|vid=V-9", accepted(place, 0)));
        let answer = desk.outcome(place).await;
        let acked = |h: &Heard| match h {
            Heard::Event(ExecEvent::Outcome {
                rpc,
                item: Some(item),
                ..
            }) if *rpc == place => Some(item.clone()),
            _ => None,
        };
        let item = desk.log.borrow().iter().find_map(acked).unwrap();
        let (op, now) = (OrderOp::Place, MonoNs(3_000));
        oms.reg
            .on_outcome(cid, op, &item, &answer[0].1, now)
            .unwrap();
        assert_eq!(oms.reg.cancels_due(&caps), [cid]);
        let CancelChoice::Send(cmd) = oms.reg.cancellable(cid).unwrap().cancel(&caps) else {
            panic!("the cancel is due");
        };
        let cancel = desk.submit(oms.reg.authorize(ACCT, cmd).unwrap());
        let post = desk.post().await;
        let named = format!("cancel|rpc={}|vid=V-9|", cancel.0);
        assert!(post.body.starts_with(&named), "{}", post.body);
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Replay: clause 10.
// ---------------------------------------------------------------------------------------------

fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[7; 32]).unwrap())
}

/// Journals `session` into `root`: the thread writing it, closed once the session is dropped.
fn journaled(session: &mut ExecSession<Keep>, root: &Path) -> WriterThread {
    let _ = std::fs::remove_dir_all(root);
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    drain
        .spawn(JournalWriter::create(root, SHARD, redaction_key()).unwrap())
        .unwrap()
}

/// Clause 10: a journal of a session whose orders, cancels and refreshes went over HTTP, with a
/// request the last check refused for each of its reasons (a killed market, a deadline, a margin,
/// an ended epoch, a drain), holds each request as it was asked for and what became of it, so a
/// replay gives the same events and asks for the same requests.
#[tokio::test(start_paused = true)]
async fn a_replay_of_a_session_over_http_gives_the_same_events_and_the_same_requests() {
    let toy = HttpToy::leak();
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join("http-orders-replay");
    let setup = Setup {
        journal: Some(root.clone()),
        ..Setup::of(toy)
    };
    let disconnected = || [(None, not_sent(NotSentReason::Disconnected))];
    let ran = run(setup, async |desk: &mut Desk| {
        let mut oms = Oms::over_http();
        let start = desk.ready().await;
        let place = desk.submit(oms.place());
        desk.post().await.answer(&accepted(place, 0));
        desk.outcome(place).await;
        let batch = desk.submit(oms.batch(2));
        desk.post().await.answer(&accepted(batch, 1));
        assert_eq!(desk.outcome(batch).await.len(), 2);
        let cancel = desk.submit(oms.cancel());
        drop(desk.post().await);
        desk.outcome(cancel).await;

        let mut killed = Oms::over_http();
        let stale = desk.submit(killed.place());
        let opening = desk.opening().await;
        killed.reg.kill(INST_A);
        opening.answer(Answer::Relay).await;
        desk.nothing_written("killed").await;
        let refused = [(None, not_sent(NotSentReason::StaleAuthorization))];
        assert_eq!(desk.outcome(stale).await, refused);

        let late = desk.submit(oms.place());
        let opening = desk.opening().await;
        desk.opens_late(opening, async |_: &mut Desk| advance(secs(5)).await)
            .await;
        desk.nothing_written("past its deadline").await;
        assert_eq!(desk.outcome(late).await, disconnected());

        desk.to(start + secs(10)).await;
        let refresh = desk.post().await;
        let rpc = refreshed(&refresh);
        refresh.answer(&accepted(rpc, 0));
        desk.outcome(rpc).await;
        desk.to(start + secs(20)).await;
        let unopened = desk.opening().await;
        desk.to(start + secs(30)).await;
        let unopened = [unopened, desk.opening().await];
        desk.to(start + secs(34)).await;
        let margin = desk.submit(oms.place());
        let opening = desk.opening().await;
        desk.opens_late(opening, async |_: &mut Desk| advance(secs(1)).await)
            .await;
        desk.nothing_written("in the margin").await;
        assert_eq!(desk.outcome(margin).await, disconnected());

        desk.epoch_ends().await;
        drop(unopened);
        desk.ready().await;
        let dropped = desk.submit(oms.amend());
        let opening = desk.opening().await;
        desk.epoch_ends().await;
        opening.answer(Answer::Relay).await;
        desk.nothing_written("its epoch ended").await;
        let start = desk.ready().await;
        desk.to(start + secs(10)).await;
        let unknown = [(None, SubmitOutcome::Unknown)];
        assert_eq!(desk.outcome(dropped).await, unknown);
        let opening = desk.opening().await;
        desk.opens_late(opening, async |desk: &mut Desk| {
            let bound = DrainBound::new(secs(1)).unwrap();
            desk.control.as_ref().unwrap().drain_then_stop(bound);
        })
        .await;
        desk.nothing_written("draining").await;
        desk.commands.clone()
    })
    .await;
    assert_eq!(ran.counters.last_check_refusals, 5);
    replays(toy, &root, ran);
}

/// Clauses 8 and 10: a refresh whose answer settled nothing is settled in a replay where live
/// settled it, though no deadline of it is journaled, so the refresh after it is encoded there
/// too.
#[tokio::test(start_paused = true)]
async fn a_replay_settles_a_refresh_whose_answer_settled_nothing_as_live_did() {
    for (n, fault) in UNSETTLED.into_iter().enumerate() {
        let toy = HttpToy::with(Protection::DeadMan, Some(fault(1)), None);
        let name = format!("http-orders-unsettled-replay-{n}");
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let setup = Setup {
            journal: Some(root.clone()),
            ..Setup::of(toy)
        };
        let ran = run(setup, async |desk: &mut Desk| {
            let start = desk.ready().await;
            for at in [10, 20].map(secs) {
                desk.to(start + at).await;
                let post = desk.post().await;
                let answer = accepted(refreshed(&post), 0);
                post.answer(&answer);
                settle(|| desk.in_flight.held() == 0).await;
            }
            desk.commands.clone()
        })
        .await;
        replays(toy, &root, ran);
    }
}

/// What replaying the session `ran` ran on `toy` gives, from `records` of its journal: what its
/// handler hears, how often it encodes, how many contexts' commands were not supplied, and what it
/// asks for against what the journal holds.
fn replayed(
    toy: &'static HttpToy,
    ran: &Ran<BTreeMap<u64, VenueCommand>>,
    records: &[Record],
) -> (Log, u64, u64, ExactReport) {
    let again = Keep(Rc::new(HeardLog::of_a_replay()));
    let config = ExecReplayConfig {
        venue: toy,
        cfg: ran.cfg.clone(),
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
        dead_man: Some(settings()),
        dead_man_authority: Some(authority()),
    };
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    let commands = ran.gave.clone();
    replay.set_commands(move |rpc| commands.get(&rpc.0).cloned());
    replay.run(records.iter().cloned().map(Ok)).unwrap();
    let counted = replay.counters();
    let exact = replay.exact().unwrap();
    (again.0, counted.encodes, counted.unsupplied, exact)
}

/// Replays the session `ran` ran on `toy`, journaled at `root`: it gives the same events, encodes
/// as often and asks for the same requests and frames. With one byte of one request's body
/// changed in the journal, that request alone is a difference.
fn replays(toy: &'static HttpToy, root: &Path, ran: Ran<BTreeMap<u64, VenueCommand>>) {
    let encoded = toy.encoded.lock().unwrap().len();
    let records = JournalReader::open(root, SHARD)
        .unwrap()
        .map(Result::unwrap);
    let mut records: Vec<Record> = records.collect();
    let (again, encodes, unsupplied, exact) = replayed(toy, &ran, &records);
    assert_eq!(events(&again), events(&ran.log));
    assert_eq!(encodes, u64::try_from(encoded).unwrap());
    assert_eq!(unsupplied, 0);
    assert!(exact.is_exact() && exact.excluded == 0, "{exact:?}");
    // Each request the journal holds, a refused one's included, and each frame.
    let count = |of: fn(&Record) -> bool| u64::try_from(records.iter().filter(|r| of(r)).count());
    let asked = count(|r| matches!(r, Record::HttpRequest { .. })).unwrap();
    let written = count(|r| matches!(r, Record::Outbound { .. })).unwrap();
    assert_eq!(exact.matched, asked + written);
    assert_eq!(asked, encodes);

    // The last byte of the body: of an order's, its signature's.
    let changed = records.iter_mut().rev().find_map(|record| match record {
        Record::HttpRequest { req, .. } => {
            let mut body = req.body.bytes().to_vec();
            *body.last_mut().unwrap() ^= 1;
            req.body = WireSlice::plain(body);
            Some(record.clone())
        }
        _ => None,
    });
    let changed = changed.unwrap();
    let (_, _, _, exact) = replayed(toy, &ran, &records);
    assert_eq!((exact.matched, exact.unwritten), (asked + written - 1, 0));
    let differences: Vec<_> = exact.differences.iter().map(|d| &d.journaled).collect();
    assert_eq!(differences, [&changed]);
    assert!(exact.differences[0].replayed.is_some());
}
