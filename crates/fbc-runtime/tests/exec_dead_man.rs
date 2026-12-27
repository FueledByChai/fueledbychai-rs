//! FBC-jy2x's done line (decision 0182): an order-entry session behind a venue's dead-man timer.
//!
//! The venue is the conformance toy's dead-man form (`ToyExec::dead_man`, a timer for each
//! instrument of 5 s to 900 s, taking no arm), every codec call logged; the stub is the test's
//! own WebSocket peer, which keeps the venue's timer of each market as the refreshes it accepts
//! set it and pushes the venue's cancels of the orders resting on a market when its timer fires
//! ([`Timers`]). Every order command is one fbc-oms built and authorized (`armed_oms`). The clock
//! is paused, and moved only by the test.
//!
//! One test per clause of the done line, in its order:
//! 1. no refresh is written before the epoch's resync has ended;
//! 2. no place, batch or amend on any market before every market's first refresh is accepted;
//! 3. each is held from a market's end less the margin, counted from the refresh's start, not
//!    from its answer: one taken up from then on reserves no nonce and reaches no codec; and each
//!    is judged again once encoded: one taken up before the margin, whose nonce source or codec
//!    takes until it, or until the end, is not written, and is charged nothing;
//! 4. the same holds when the wall clock alone has passed, and when the monotonic clock alone has
//!    (and the lapse on either ends the epoch);
//! 5. a cancel is written in each of those states while authenticated (here, and in 1 to 4), and
//!    however long its encode takes;
//! 6. one refresh is in flight per market;
//! 7. a refused refresh and an unanswered one each leave the earlier end standing;
//! 8. a connection that keeps dropping before its resync ends renews nothing, and the stub's
//!    timer fires;
//! 9. nothing is refreshed once the stop begins, and nothing once the drain begins;
//! 10. a place, a batch or an amend whose own deadline may outlast the margin is
//!     `NotSent(Unencodable)`, and so is one on a market the authority does not name;
//! 11. no authority is refused at construction, and so is an authority for another account;
//! 12. a lapse ends the epoch, and the next resyncs and refreshes before any place;
//! 13. a lapse ends no epoch once the drain has begun;
//! 14. a length outside the venue's range is refused, and so is an interval that leaves no room
//!     for one failed refresh;
//! 15. a replay of the session's journal gives the same events, every frame matched, and counts
//!     an order held once encoded as it counts one whose own deadline may outlast the margin.
//!
//! Then the items' own: a first refresh refused, unanswered or held by the buckets ends the
//! epoch as a failed arm does, in a replay too, and one no bucket ever admits ends the session
//! with an error; a refresh may use the safety reserve; a later refresh the buckets hold waits
//! for the next interval and holds back no reconnect; a stop or a drain between two markets'
//! refreshes holds the second, and nothing is refreshed on an epoch that rotates; the session
//! wakes itself for a refresh, which falls due on the monotonic clock alone too, and for a
//! protection's end; one market's protection ending holds a place on every market, and its
//! cancels still go; a stream no longer authenticated is refreshed no more, and its protection
//! still ends; a refresh whose own deadline may outlast the interval ends the session with an
//! error; a consumer's `RefreshDeadMan`, on any venue, and its `ArmCancelOnDisconnect` are each
//! `NotSent(Unsupported)`; every other construction refusal, an authority for a market the spec
//! table does not hold among them, in a replay too; and an order resting from an earlier epoch
//! holds no market the authority names, and one on a market it does not name is told as
//! unprotected.
//!
//! And FBC-a9ll's done line (decision 0196), on the toy's account-wide form
//! (`ToyExec::account_dead_man`), whose one timer covers the account, over the same gate and the
//! same session: no market takes a place before the epoch's one first refresh is accepted, nor
//! from the margin before the protection ends, a cancel written in each of those states; one
//! refresh is in flight for the account; the protection's end ends the epoch, and the stub's
//! timer cancels what rests on every market; a drop renews nothing, and neither a stop nor a
//! drain refreshes or stops the timer; the session holds the account's lease until it is dropped,
//! off and on a shard host, polled or not, so a second is refused; each construction refusal by
//! its name; an order of ours on a market not listed is told as unprotected; and its journal
//! replays to the same events, every frame matched.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
use std::time::Duration;

use armed_oms::{
    ACCT, Oms, Reserved, churn, cid, held_caps, order_caps, session_config, settle, watermark,
};
use common::ScriptedWs;
use common::causes::HeardLog;
use exec_toy::{INST_A, INST_B, OWN_NS, ToyExec, ToySigner};
use fbc_core::{
    AccountKey, AccountLease, AccountSummary, AssetKey, CancelReason, ClientOrderId, ConfigError,
    ConnKey, ConnState, CtxCall, DeadManTimer, DecodeError, DecodeScope, Effect, Effects,
    EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec, ExecEndpoint, ExecEvent, ExecSink,
    FieldSpec, Handshake, HttpFailure, HttpPlan, HttpResponse, HttpTag, Inbound, InboundSpans,
    InstrumentId, InstrumentSpecDraft, LimitScope, MdCodec, NamedLeaseError, NonceBlock,
    NonceScope, NonceSource, NotSentReason, OpKind, PathStamps, RateLimit, RawFrame, RpcId,
    Secrets, SpecTable, SpeedBump, SpeedBumpScope, StreamId, SubmitHandle, Subscription,
    SymbolError, TagSet, TimerTag, VenueCaps, VenueCommand, VenueConfig, VenueError, VenueFactory,
    VenueMeta, VenueOrderSnapshot, VenueOrderState, WallNs, WireUrl, encode_cid,
};
use fbc_journal::{
    JournalReader, JournalWriter, Record, RedactionKey, SinkConfig, WriterThread, journal_queue,
};
use fbc_oms::{Authorization, ControlCommand};
use fbc_runtime::{
    DeadManAuthority, DeadManRefusal, DeadManSettings, DrainBound, EndCause, ExecControl,
    ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig, ExecSession, ExecSessionConfig,
    ExecSessionError, IngestClock, Journal, Ladder, Liveness, Member, RateLimiter, ResyncRefusal,
    SafetyReserve, ShardHost, WallClock,
};
use tokio::time::{Instant, advance};

const URL: &str = "dead_man.url";
const SHARD: u16 = 4;
/// The connection number `session_config` stamps.
const CONN: u16 = 6;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

// ---------------------------------------------------------------------------------------------
// The venue: the toy's dead-man form, every codec call logged.
// ---------------------------------------------------------------------------------------------

/// What a codec of the venue was asked, in order.
#[derive(Clone, Debug, PartialEq)]
enum Call {
    Encode(VenueCommand, RpcId),
    Timeout(RpcId),
    Resync,
}

/// What a venue's codec gets wrong with each refresh.
#[derive(Copy, Clone)]
enum Fault {
    /// Refuses to encode it.
    Refuses,
    /// Charges it more than any bucket of the toy's admits.
    TooHeavy,
    /// Once the test has left the session's control in [`DeadManToy::control`], refuses to
    /// encode it, stopping or draining the session as it does.
    Ends(Ending),
}

/// How [`Fault::Ends`] ends the session.
#[derive(Copy, Clone, PartialEq, Debug)]
enum Ending {
    Stop,
    Drain,
}

/// The conformance toy's order entry in its dead-man form (`exec_toy::dead_man_caps`, with
/// `armed_oms`'s amend semantics), declaring the toy's rate limits or, built
/// [`DeadManToy::limited`], others; its codec's calls logged, with the fault it was built
/// [`DeadManToy::faulty`] with, if any, its next encode as slow as the test asks
/// ([`DeadManToy::encode`]), and its plans counted. It declares no order-entry lifetime unless
/// built [`DeadManToy::living`] one.
#[derive(Default)]
struct DeadManToy {
    limits: Option<Vec<RateLimit>>,
    lifetime: Option<Duration>,
    bump: Option<SpeedBump>,
    fault: Option<Fault>,
    calls: Arc<Mutex<Vec<Call>>>,
    plans: AtomicUsize,
    control: Arc<Mutex<Option<ExecControl>>>,
    encode: Stall,
    /// Whether it is the account-wide form (`exec_toy::account_dead_man_caps`), its one timer the
    /// account's.
    whole: bool,
    /// The nonce scope it declares, where not its form's.
    nonces: Option<NonceScope>,
}

impl DeadManToy {
    fn leak() -> &'static DeadManToy {
        Box::leak(Box::default())
    }

    /// The venue declaring `limits` in place of the toy's.
    fn limited(limits: Vec<RateLimit>) -> &'static DeadManToy {
        Box::leak(Box::new(DeadManToy {
            limits: Some(limits),
            ..DeadManToy::default()
        }))
    }

    /// The venue closing an order-entry connection `lifetime` after it opened (decision 0160).
    fn living(lifetime: Duration) -> &'static DeadManToy {
        Box::leak(Box::new(DeadManToy {
            lifetime: Some(lifetime),
            ..DeadManToy::default()
        }))
    }

    /// The venue holding the orders `applies_to` says for `delay` before they can rest.
    fn holding(delay: Duration, applies_to: SpeedBumpScope) -> &'static DeadManToy {
        Box::leak(Box::new(DeadManToy {
            bump: Some(SpeedBump { delay, applies_to }),
            ..DeadManToy::default()
        }))
    }

    /// The venue keeping one timer for the whole account (decision 0196).
    fn whole() -> &'static DeadManToy {
        Box::leak(Box::new(DeadManToy {
            whole: true,
            ..DeadManToy::default()
        }))
    }

    /// The venue whose codec has `fault`.
    fn faulty(fault: Fault) -> &'static DeadManToy {
        Box::leak(Box::new(DeadManToy {
            fault: Some(fault),
            ..DeadManToy::default()
        }))
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// Each refresh its codecs were asked to encode: its timer and request.
    fn refreshes(&self) -> Vec<(DeadManTimer, RpcId)> {
        let refresh = |call: &Call| match call {
            Call::Encode(VenueCommand::RefreshDeadMan { timer, .. }, rpc) => Some((*timer, *rpc)),
            _ => None,
        };
        self.calls().iter().filter_map(refresh).collect()
    }

    /// How many times a session planned its endpoints.
    fn plans(&self) -> usize {
        self.plans.load(Ordering::Relaxed)
    }
}

impl VenueFactory for DeadManToy {
    fn id(&self) -> &'static str {
        "TOY-DEAD-MAN"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        &[]
    }

    fn caps(&self, _: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = held_caps();
        let form = match self.whole {
            true => exec_toy::account_dead_man_caps(),
            false => exec_toy::dead_man_caps(),
        };
        let dead_man = form.exec.unwrap().order;
        let exec = caps.exec.as_mut().unwrap();
        exec.order.cancel_on_disconnect = dead_man.cancel_on_disconnect;
        exec.order.nonce_scope = self.nonces.unwrap_or(dead_man.nonce_scope);
        exec.max_conn_lifetime = self.lifetime;
        caps.matching.speed_bump = self.bump;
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
        self.plans.fetch_add(1, Ordering::Relaxed);
        Ok(vec![ExecEndpoint {
            stream: exec_toy::EXEC_STREAM,
            url: WireUrl::plain(cfg.get(URL).unwrap()),
            handshake: Handshake::NONE,
        }])
    }

    fn exec_codec(
        &self,
        _: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let inner = match self.whole {
            true => ToyExec::account_dead_man(Box::new(ToySigner)),
            false => ToyExec::dead_man(Box::new(ToySigner)),
        };
        let calls = Arc::clone(&self.calls);
        let fault = self.fault;
        let control = Arc::clone(&self.control);
        Some(Ok(Box::new(Logged {
            inner,
            calls,
            fault,
            control,
            slow: self.encode.clone(),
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

/// A frame on which the venue's codec reports its stream open and no longer authenticated,
/// asking for nothing: the toy has none.
const LOGGED_OUT: &str = "logged-out";

/// The toy's dead-man codec, each encode, deadline and resync it is asked logged, and
/// [`LOGGED_OUT`] read.
struct Logged {
    inner: ToyExec,
    calls: Arc<Mutex<Vec<Call>>>,
    fault: Option<Fault>,
    control: Arc<Mutex<Option<ExecControl>>>,
    slow: Stall,
}

impl Logged {
    fn log(&self, call: Call) {
        self.calls.lock().unwrap().push(call);
    }
}

impl ExecCodec for Logged {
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
        self.log(Call::Encode(cmd.clone(), rpc));
        self.slow.pass();
        let refresh = matches!(cmd, VenueCommand::RefreshDeadMan { .. });
        let fault = self.fault.filter(|_| refresh);
        if let Some(Fault::Refuses) = fault {
            return Err(NotSentReason::Unencodable);
        }
        if let Some(Fault::Ends(how)) = fault {
            let mut held = self.control.lock().unwrap();
            match (how, held.as_ref()) {
                (_, None) => {}
                (Ending::Stop, Some(_)) => {
                    drop(held.take());
                    return Err(NotSentReason::Unencodable);
                }
                (Ending::Drain, Some(control)) => {
                    control.drain_then_stop(DrainBound::new(secs(1)).unwrap());
                    return Err(NotSentReason::Unencodable);
                }
            }
        }
        let receipt = self.inner.encode(cmd, rpc, specs, ctx, t, fx)?;
        if let Some(Fault::TooHeavy) = fault {
            for mut effect in fx.take() {
                if let Effect::Send { charge, .. } = &mut effect {
                    charge.weight = NonZeroU32::MAX;
                }
                fx.push(effect);
            }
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
        if let RawFrame::Text(LOGGED_OUT) = f {
            let state = ConnState::Open;
            sink.push(VenueMeta::NONE, ExecEvent::Conn { stream, state });
            return Ok(());
        }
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
        self.log(Call::Timeout(rpc));
        self.inner.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        self.log(Call::Resync);
        self.inner.resync(ctx, fx);
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.inner.redact_inbound(input)
    }
}

// ---------------------------------------------------------------------------------------------
// What a handler heard.
// ---------------------------------------------------------------------------------------------

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Event(ExecEvent),
    Submitted(RpcId, Result<(), NotSentReason>),
    Unprotected(Vec<VenueOrderSnapshot>),
    Ended(ConnKey),
}

type Log = Rc<HeardLog<Heard>>;

/// Keeps what it is told, and, as it hears a resync end, submits the command left for it.
#[derive(Clone, Default)]
struct Keep {
    log: Log,
    at_end: Rc<RefCell<Option<(ExecOrders, Authorization)>>>,
}

impl Keep {
    /// A replay's, whose epochs' ends come with no cause (FBC-dmlw).
    fn of_a_replay() -> Keep {
        Keep {
            log: Rc::new(HeardLog::of_a_replay()),
            ..Keep::default()
        }
    }
}

impl ExecHandler for Keep {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.log.causes.other();
        if env.body == ExecEvent::ResyncEnd
            && let Some((orders, auth)) = self.at_end.take()
        {
            orders.submit(auth).unwrap();
        }
        self.log.borrow_mut().push(Heard::Event(env.body));
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.log.causes.other();
        let receipt = handle.receipt.map(drop);
        self.log
            .borrow_mut()
            .push(Heard::Submitted(handle.rpc, receipt));
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.log.causes.other();
        let told = Heard::Unprotected(orders.to_vec());
        self.log.borrow_mut().push(told);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.log.causes.cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.log.causes.end(key);
        self.log.borrow_mut().push(Heard::Ended(key));
    }
}

/// The receipt reported for `rpc`, if any.
fn receipt(log: &Log, rpc: RpcId) -> Option<Result<(), NotSentReason>> {
    let of = |h: &Heard| match h {
        Heard::Submitted(r, receipt) if *r == rpc => Some(*receipt),
        _ => None,
    };
    log.borrow().iter().find_map(of)
}

/// Lets the session run until a receipt for each of `rpcs` has been reported, then returns them.
async fn receipts(log: &Log, rpcs: &[RpcId]) -> Vec<Result<(), NotSentReason>> {
    settle(|| rpcs.iter().all(|rpc| receipt(log, *rpc).is_some())).await;
    rpcs.iter().map(|rpc| receipt(log, *rpc).unwrap()).collect()
}

/// The `ResyncEnd`s heard.
fn ends(log: &Log) -> usize {
    let end = |h: &&Heard| **h == Heard::Event(ExecEvent::ResyncEnd);
    log.borrow().iter().filter(end).count()
}

/// Whether the handler heard an outcome of `rpc`.
fn answered(log: &Log, rpc: u64) -> bool {
    let of = |h: &Heard| matches!(h, Heard::Event(ExecEvent::Outcome { rpc: r, .. }) if r.0 == rpc);
    log.borrow().iter().any(of)
}

/// The epochs whose end the handler heard.
fn epochs_ended(log: &Log) -> usize {
    let ended = |h: &&Heard| matches!(h, Heard::Ended(_));
    log.borrow().iter().filter(ended).count()
}

/// Whether the handler heard the venue cancel an order: what the stub pushes as a timer fires.
fn venue_cancelled(log: &Log) -> bool {
    let by_venue = VenueOrderState::Canceled(CancelReason::Venue);
    let of = |h: &Heard| matches!(h, Heard::Event(ExecEvent::Order(u)) if u.state == by_venue);
    log.borrow().iter().any(of)
}

// ---------------------------------------------------------------------------------------------
// The session.
// ---------------------------------------------------------------------------------------------

/// The wall time as a [`Wall`] is made.
const WALL0: i64 = 1_800_000_000_000_000_000;

/// The session's wall clock: from [`WALL0`] on with tokio's clock, so it stands still while the
/// test holds that one, and as far ahead of it as the test puts it.
#[derive(Clone)]
struct Wall {
    origin: Instant,
    ahead: Arc<AtomicI64>,
    reads: Arc<AtomicUsize>,
}

impl Wall {
    fn new() -> Wall {
        Wall {
            origin: Instant::now(),
            ahead: Arc::default(),
            reads: Arc::default(),
        }
    }

    /// How many times it was read.
    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }

    /// Puts the wall clock alone `by` ahead of where tokio's clock has brought it.
    fn ahead(&self, by: Duration) {
        let by = i64::try_from(by.as_nanos()).unwrap();
        self.ahead.store(by, Ordering::Relaxed);
    }

    /// Puts the wall clock alone `by` behind where tokio's clock has brought it.
    fn behind(&self, by: Duration) {
        let by = i64::try_from(by.as_nanos()).unwrap();
        self.ahead.store(-by, Ordering::Relaxed);
    }
}

impl WallClock for Wall {
    fn now(&self) -> WallNs {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let passed = i64::try_from(self.origin.elapsed().as_nanos()).unwrap();
        WallNs(WALL0 + passed + self.ahead.load(Ordering::Relaxed))
    }
}

/// How long the next call of what holds it takes, once: none until the test says.
#[derive(Clone, Default)]
struct Stall(Arc<Mutex<Duration>>);

impl Stall {
    /// The next call takes `time`.
    fn next(&self, time: Duration) {
        *self.0.lock().unwrap() = time;
    }

    /// Takes the time asked for, if any, as a call that blocks its thread does: both of the
    /// session's clocks, which go with tokio's, move on by it within the poll that made the call.
    fn pass(&self) {
        let time = std::mem::take(&mut *self.0.lock().unwrap());
        if !time.is_zero() {
            // The first poll moves the clock; what is left only yields, to nobody here.
            let mut moved = pin!(advance(time));
            let _ = moved.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        }
    }
}

/// Nonces counted up from 0, each reservation logged, the next one as slow as the test asks.
#[derive(Clone, Default)]
struct SlowSource {
    reserved: Reserved,
    reserve: Stall,
}

impl SlowSource {
    /// How many nonces the latest reservation took.
    fn latest(&self) -> usize {
        self.reserved.lock().unwrap().last().unwrap().len()
    }
}

impl NonceSource for SlowSource {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        self.reserve.pass();
        let mut reserved = self.reserved.lock().unwrap();
        let next = reserved.iter().flatten().count();
        let block = NonceBlock::consecutive(u64::try_from(next).unwrap(), len).unwrap();
        reserved.push(block.as_slice().to_vec());
        block
    }
}

/// The consumer's dead-man settings: the timer's length, the refresh interval and the margin.
fn settings(length: Duration, interval: Duration, margin: Duration) -> DeadManSettings {
    DeadManSettings {
        length,
        interval,
        margin,
    }
}

/// The settings most tests use: a 30 s timer refreshed every 10 s, places held from 5 s before
/// its end, which the toy's 5 s request deadline fits.
fn usual() -> DeadManSettings {
    settings(secs(30), secs(10), secs(5))
}

/// The consumer's authority over `markets` of [`ACCT`].
fn authority(markets: &[InstrumentId]) -> DeadManAuthority {
    DeadManAuthority::new(ACCT, markets.iter().copied())
}

/// A session of `venue` at `url` for [`ACCT`], as `armed_oms` configures it, given `dead_man`
/// and `authority`, on a [`Wall`] of its own: neither of its clocks is the machine's.
fn config(
    venue: &'static DeadManToy,
    url: &str,
    dead_man: Option<DeadManSettings>,
    authority: Option<DeadManAuthority>,
) -> ExecSessionConfig {
    let mut config = session_config(url, &Reserved::default());
    let mut cfg = VenueConfig::new();
    cfg.insert(URL, url);
    let limits = venue.caps(&cfg).unwrap().limits;
    config.venue = venue;
    config.cfg = cfg;
    config.limiter = RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap();
    config.dead_man = dead_man;
    config.dead_man_authority = authority;
    config.clock = IngestClock::with_wall(Wall::new());
    config
}

/// [`config`] with the [`usual`] settings, over both of the toy's markets.
fn usual_config(venue: &'static DeadManToy, url: &str) -> ExecSessionConfig {
    config(
        venue,
        url,
        Some(usual()),
        Some(authority(&[INST_A, INST_B])),
    )
}

/// [`config`] with `dead_man`, over the toy's first market alone, its nonces from the source
/// given beside it.
fn slow_config(
    venue: &'static DeadManToy,
    url: &str,
    dead_man: DeadManSettings,
) -> (ExecSessionConfig, SlowSource) {
    let source = SlowSource::default();
    let mut config = config(venue, url, Some(dead_man), Some(authority(&[INST_A])));
    config.nonces = Box::new(source.clone());
    (config, source)
}

/// A session built from `config`, its orders, and its handler.
fn keep_session(config: ExecSessionConfig) -> (ExecSession<Keep>, ExecControl, ExecOrders, Keep) {
    let keep = Keep::default();
    let (session, control) = ExecSession::new(config, keep.clone()).unwrap();
    let orders = session.orders();
    (session, control, orders, keep)
}

/// Why `config` is refused, with nothing planned.
fn refused(venue: &'static DeadManToy, config: ExecSessionConfig) -> ExecSessionError {
    let before = venue.plans();
    let refused = ExecSession::new(config, Keep::default()).err().unwrap();
    assert_eq!(venue.plans(), before, "planned before refusing: {refused}");
    refused
}

/// Keeps the paused clock from auto-advancing while the sockets are idle, until dropped.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Moves the paused clock on to `at`.
async fn advance_to(at: Instant) {
    let now = Instant::now();
    assert!(at >= now, "{at:?} has passed");
    advance(at - now).await;
}

// ---------------------------------------------------------------------------------------------
// The stub: the venue's end of the connection.
// ---------------------------------------------------------------------------------------------

/// How long, in real time, a test waits on the session before it fails: the paused clock stands
/// still while nothing runs, so it would end no wait on a session that writes nothing.
const PATIENCE: Duration = Duration::from_secs(60);

/// What `wait` gives, or a panic naming `what` once [`PATIENCE`] has passed in real time. No
/// other wait here is on real time, and a thread of its own keeps this one, so the runtime sees
/// nothing of it unless it ends.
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

/// The venue's server, each wait on it bounded ([`within`]).
struct Stub(ScriptedWs);

impl Stub {
    async fn start() -> Stub {
        Stub(ScriptedWs::start().await)
    }

    fn url(&self) -> String {
        self.0.url()
    }

    async fn accept(&mut self) -> Peer {
        Peer(within("a connection", self.0.accept()).await)
    }
}

/// The next connection the session opens, the clock moved on until it has
/// (`armed_oms::reconnected`).
async fn reconnected(server: &mut Stub) -> Peer {
    Peer(armed_oms::reconnected(&mut server.0).await)
}

/// The venue's end of one connection, each read on it bounded ([`within`]).
struct Peer(common::Peer);

impl Peer {
    async fn recv(&mut self) -> String {
        within("a frame", self.0.recv()).await
    }

    async fn next(&mut self) -> Option<String> {
        within("a frame or the connection's end", self.0.next()).await
    }

    fn quiet(&mut self) -> bool {
        self.0.quiet()
    }

    fn send(&self, text: &str) {
        self.0.send(text);
    }

    fn drop_conn(&self) {
        self.0.drop_conn();
    }
}

/// A refresh frame as the toy writes it: `deadman|rpc=<n>|sym=<symbol>|ttl=<ms>`, or, on its
/// account-wide form, `scope=account` in place of the symbol, which `sym` then holds.
#[derive(Clone, Debug, PartialEq)]
struct Refreshed {
    rpc: u64,
    sym: String,
    ttl: u64,
}

impl Refreshed {
    fn parse(frame: &str) -> Refreshed {
        let fields = frame
            .strip_prefix("deadman|")
            .unwrap_or_else(|| panic!("not a refresh: {frame}"));
        let named = |name: &str| {
            let prefix = format!("{name}=");
            fields.split('|').find_map(|f| f.strip_prefix(&prefix))
        };
        let field = |name: &str| {
            named(name)
                .unwrap_or_else(|| panic!("no {name}: {frame}"))
                .to_owned()
        };
        Refreshed {
            rpc: field("rpc").parse().unwrap(),
            sym: named("sym").map_or_else(|| field("scope"), str::to_owned),
            ttl: field("ttl").parse().unwrap(),
        }
    }
}

/// The next frame on `peer`, a refresh.
async fn refresh(peer: &mut Peer) -> Refreshed {
    Refreshed::parse(&peer.recv().await)
}

/// Logs in on `peer`, and reads the epoch's resync request: its watermark. A venue whose
/// protection is a dead-man timer takes no arm, so none comes between.
async fn login(peer: &mut Peer) -> String {
    assert!(peer.recv().await.starts_with("auth|ts="));
    peer.send("auth|ok=1|token=toy-session-token");
    watermark(&peer.recv().await)
}

/// Ends the resync of watermark `wm` on `peer`, showing `rows`.
fn resynced(peer: &Peer, wm: &str, rows: &[String]) {
    peer.send(&format!("rsbegin|wm={wm}"));
    for row in rows {
        peer.send(row);
    }
    peer.send("rsend");
}

fn accept(peer: &Peer, rpc: u64) {
    peer.send(&format!("item|rpc={rpc}|i=0|res=ok"));
}

fn refuse(peer: &Peer, rpc: u64) {
    peer.send(&format!("item|rpc={rpc}|i=0|res=rej|code=1005"));
}

/// Logs in on `peer`, ends its resync showing `rows`, and accepts the first refresh of each of
/// the `markets` the authority names: the epoch then places. The refreshes read.
async fn ready(
    peer: &mut Peer,
    orders: &ExecOrders,
    markets: usize,
    rows: &[String],
) -> Vec<Refreshed> {
    let wm = login(peer).await;
    resynced(peer, &wm, rows);
    let mut first = Vec::new();
    for _ in 0..markets {
        first.push(refresh(peer).await);
    }
    for refreshed in &first {
        accept(peer, refreshed.rpc);
    }
    settle(|| orders.may_place()).await;
    first
}

/// Readies `peer`'s epoch on the one market the authority names, then leaves its later
/// refreshes unanswered until 24 s after the first one's start, so 6 s before its protection
/// ends and, with the [`usual`] settings, 1 s before the margin begins.
async fn before_the_margin(peer: &mut Peer, orders: &ExecOrders) {
    let start = Instant::now();
    ready(peer, orders, 1, &[]).await;
    for at in [10, 20] {
        advance_to(start + secs(at)).await;
        refresh(peer).await;
    }
    advance_to(start + secs(24)).await;
    assert!(orders.may_place_on(INST_A));
}

/// The venue's side of the dead-man timers, as the stub keeps them: each market's end, which
/// each refresh it accepts sets to that refresh's length from then, and the orders resting on
/// each market, which the venue cancels when the market's timer fires.
#[derive(Default)]
struct Timers {
    ends: BTreeMap<String, Instant>,
    resting: BTreeMap<String, Vec<String>>,
}

impl Timers {
    /// Accepts `refreshed` on `peer`, setting its market's timer.
    fn accept(&mut self, peer: &Peer, refreshed: &Refreshed) {
        let end = Instant::now() + ms(refreshed.ttl);
        self.ends.insert(refreshed.sym.clone(), end);
        accept(peer, refreshed.rpc);
    }

    /// Fires each timer whose end has come, pushing on `peer` the venue's cancel of each order
    /// resting on its market: the markets fired.
    fn fire(&mut self, peer: &Peer) -> Vec<String> {
        let now = Instant::now();
        let due = |(sym, end): (&String, &Instant)| (*end <= now).then(|| sym.clone());
        let fired: Vec<String> = self.ends.iter().filter_map(due).collect();
        for sym in &fired {
            self.ends.remove(sym);
            for order in self.resting.remove(sym).unwrap_or_default() {
                peer.send(&order);
            }
        }
        fired
    }
}

/// The venue's cancel of our order `cid`, `vid` on the toy's first market, as its timer fires.
fn venue_cancel(cid: ClientOrderId, vid: &str) -> String {
    let wire = encode_cid(&order_caps().client_id, cid).unwrap();
    format!(
        "order|cid={wire}|vid={vid}|sym=TOYA-PERP|side=B|st=canceled|why=venue|cum=0|qty=10\
         |po=1|ro=0|seq=9"
    )
}

/// Whether `written` is the frame of request `rpc` of `kind`.
fn is(written: &str, kind: &str, rpc: RpcId) -> bool {
    written.starts_with(&format!("{kind}|rpc={}|", rpc.0))
}

// ---------------------------------------------------------------------------------------------
// The done line's clauses.
// ---------------------------------------------------------------------------------------------

/// Clause 1, and clause 5's first state: however long the epoch's resync runs, no refresh is
/// written; a place is held and a cancel goes out meanwhile; once it ends, one refresh of each
/// market the authority names, in its order, for the timer's length.
#[tokio::test(start_paused = true)]
async fn no_refresh_is_written_before_the_epochs_resync_has_ended() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        advance(secs(20)).await;
        churn().await;
        assert!(peer.quiet());
        assert!(!orders.may_place());
        let place = orders.submit(oms.place()).unwrap();
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &[place, cancel]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected), Ok(())]);
        churn().await;
        assert!(peer.quiet());
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        assert_eq!((a.sym.as_str(), a.ttl), ("TOYA-PERP", 30_000));
        assert_eq!((b.sym.as_str(), b.ttl), ("TOYB-PERP", 30_000));
        assert_eq!(b.rpc, a.rpc + 1);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let calls = venue.calls();
    let [
        Call::Resync,
        Call::Encode(VenueCommand::Cancel(_), _),
        Call::Encode(
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(a),
                ttl,
            },
            _,
        ),
        Call::Encode(
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(b),
                ..
            },
            _,
        ),
    ] = &calls[..]
    else {
        panic!("{calls:?}");
    };
    assert_eq!((*a, *b, *ttl), (INST_A, INST_B, secs(30)));
    assert_eq!(session.counters().unready_refusals, 1);
}

/// Clause 2, and clause 5's second state: with one market's first refresh accepted and the
/// other's not, a place, a batch and an amend are each held, counted, nothing written, and a
/// cancel goes out; once both are accepted a place is written.
#[tokio::test(start_paused = true)]
async fn no_place_batch_or_amend_goes_before_every_markets_first_refresh_is_accepted() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        settle(|| ends(&log) == 1).await;
        assert!(!orders.may_place());
        accept(&peer, a.rpc);
        settle(|| answered(&log, a.rpc)).await;
        assert!(!orders.may_place());
        assert!(!orders.may_place_on(INST_A));
        let held = [
            orders.submit(oms.place()).unwrap(),
            orders.submit(oms.batch(2)).unwrap(),
            orders.submit(oms.amend()).unwrap(),
        ];
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &held).await;
        assert!(got.iter().all(|r| *r == Err(NotSentReason::Disconnected)));
        churn().await;
        assert!(peer.quiet());
        accept(&peer, b.rpc);
        settle(|| orders.may_place()).await;
        assert!(orders.may_place_on(INST_A));
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.unready_refusals, c.margin_refusals), (3, 0));
}

/// Clause 3, and clause 5's third state: refreshes answered 3 s after they were written protect
/// from when they were written; the later ones go unanswered, so a place goes 5.5 s before that
/// end and is held, counted, 4.5 s before it, which counted from the answer would still be 7.5
/// s away, as a batch and an amend are, while a cancel goes out.
#[tokio::test(start_paused = true)]
async fn a_place_is_held_from_a_markets_end_less_the_margin_counted_from_the_refreshs_start() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        advance(secs(3)).await;
        accept(&peer, a.rpc);
        accept(&peer, b.rpc);
        settle(|| orders.may_place()).await;
        for at in [10, 20] {
            advance_to(start + secs(at)).await;
            refresh(&mut peer).await;
            refresh(&mut peer).await;
        }
        advance_to(start + ms(24_500)).await;
        assert!(orders.may_place_on(INST_A));
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        advance_to(start + ms(25_500)).await;
        assert!(!orders.may_place_on(INST_A));
        assert!(!orders.may_place_on(INST_B));
        let held = [
            orders.submit(oms.place()).unwrap(),
            orders.submit(oms.batch(2)).unwrap(),
            orders.submit(oms.amend()).unwrap(),
        ];
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &held).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected); 3]);
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.margin_refusals, c.unready_refusals), (3, 0));
    assert_eq!(c.dead_man_lapses, 0);
}

/// How a test has fbc-oms authorize an order.
type Order = fn(&mut Oms) -> Authorization;

/// What a dead-man timer's margin holds, with the nonces each reserves.
const ORDERS: [(&str, Order, usize); 3] = [
    ("a place", Oms::place, 1),
    ("a batch", |oms| oms.batch(2), 2),
    ("an amend", Oms::amend, 1),
];

/// What takes its time as an order is encoded: the consumer's nonce source, or the codec.
#[derive(Copy, Clone, Debug)]
enum Slow {
    Source,
    Codec,
}

impl Slow {
    /// The next reservation of `source`, or the next encode of `venue`'s codec, takes `time`.
    fn takes(self, venue: &DeadManToy, source: &SlowSource, time: Duration) {
        match self {
            Slow::Source => source.reserve.next(time),
            Slow::Codec => venue.encode.next(time),
        }
    }
}

/// Clause 3, at its turn: an order taken up once the margin has begun is held there, before the
/// nonce source or the codec is asked anything of it, though its own deadline would outlast the
/// margin too, which only an encode could tell. A cancel behind them goes out, with the first
/// nonces reserved since.
#[tokio::test(start_paused = true)]
async fn an_order_taken_up_within_the_margin_reserves_no_nonce_and_reaches_no_codec() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (config, source) = slow_config(venue, &server.url(), usual());
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async {
        let mut peer = server.accept().await;
        let start = Instant::now();
        before_the_margin(&mut peer, &orders).await;
        advance_to(start + secs(25)).await;
        let calls = venue.calls();
        let reserved = source.reserved.lock().unwrap().len();
        let auths = ORDERS.map(|(_, order, _)| order(&mut oms));
        let held = auths.map(|auth| orders.submit(auth).unwrap());
        let got = receipts(&log, &held).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected); ORDERS.len()]);
        assert_eq!(source.reserved.lock().unwrap().len(), reserved);
        assert_eq!(venue.calls(), calls);
        assert!(peer.quiet());
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        assert_eq!(source.reserved.lock().unwrap().len(), reserved + 1);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.margin_refusals, c.unready_refusals), (3, 0));
}

/// Clause 3, an encode that takes its time: a place, a batch and an amend each taken up 1 s
/// before the margin begins, whose nonces are reserved, or which the codec has encoded, 1 s
/// after. Each is `NotSent(Disconnected)`, counted, with nothing written; its nonces stay
/// reserved, and a cancel goes out after it.
#[tokio::test(start_paused = true)]
async fn an_order_whose_encode_ends_within_the_margin_is_not_written() {
    for (name, order, nonces) in ORDERS {
        for slow in [Slow::Source, Slow::Codec] {
            let case = format!("{name}, {slow:?}");
            let thaw = freeze();
            let mut server = Stub::start().await;
            let venue = DeadManToy::leak();
            let (config, source) = slow_config(venue, &server.url(), usual());
            let (mut session, control, orders, keep) = keep_session(config);
            let log = Rc::clone(&keep.log);
            let mut oms = Oms::armed();
            let script = async {
                let mut peer = server.accept().await;
                before_the_margin(&mut peer, &orders).await;
                slow.takes(venue, &source, secs(2));
                let auth = order(&mut oms);
                let asked = auth.command().clone();
                let held = orders.submit(auth).unwrap();
                let got = receipts(&log, &[held]).await;
                assert_eq!(got, [Err(NotSentReason::Disconnected)], "{case}");
                let encoded = Call::Encode(asked, held);
                assert!(venue.calls().contains(&encoded), "{case}");
                assert_eq!(source.latest(), nonces, "{case}");
                let cancel = orders.submit(oms.cancel()).unwrap();
                let written = peer.recv().await;
                assert!(is(&written, "cancel", cancel), "{case}: {written}");
                drop(control);
                while peer.next().await.is_some() {}
            };
            let (run, ()) = tokio::join!(session.run(), script);
            run.unwrap();
            drop(thaw);
            let c = session.counters();
            assert_eq!((c.margin_refusals, c.unready_refusals), (1, 0), "{case}");
            assert_eq!(c.dead_man_lapses, 0, "{case}");
        }
    }
}

/// Clauses 3 and 12, the same past the protection's end: none of them is written once the
/// venue's timer may have fired; the cancel waiting behind it goes out, and the epoch lapses.
#[tokio::test(start_paused = true)]
async fn an_order_whose_encode_ends_past_the_protection_is_not_written_and_the_epoch_lapses() {
    for (name, order, _) in ORDERS {
        for slow in [Slow::Source, Slow::Codec] {
            let case = format!("{name}, {slow:?}");
            let thaw = freeze();
            let mut server = Stub::start().await;
            let venue = DeadManToy::leak();
            let (config, source) = slow_config(venue, &server.url(), usual());
            let (mut session, control, orders, keep) = keep_session(config);
            let log = Rc::clone(&keep.log);
            let mut oms = Oms::armed();
            let script = async {
                let mut peer = server.accept().await;
                before_the_margin(&mut peer, &orders).await;
                slow.takes(venue, &source, secs(7));
                let held = orders.submit(order(&mut oms)).unwrap();
                let cancel = orders.submit(oms.cancel()).unwrap();
                let written = peer.recv().await;
                assert!(is(&written, "cancel", cancel), "{case}: {written}");
                assert_eq!(peer.next().await, None, "{case}");
                let got = receipts(&log, &[held]).await;
                assert_eq!(got, [Err(NotSentReason::Disconnected)], "{case}");
                let mut next = reconnected(&mut server).await;
                login(&mut next).await;
                drop(control);
                while next.next().await.is_some() {}
            };
            let (run, ()) = tokio::join!(session.run(), script);
            run.unwrap();
            drop(thaw);
            let c = session.counters();
            assert_eq!((c.margin_refusals, c.dead_man_lapses), (1, 1), "{case}");
            let told = keep.log.causes.of(CONN);
            assert_eq!(told[0], EndCause::DeadManLapsed, "{case}");
        }
    }
}

/// Clause 5, an encode that takes its time: a cancel taken up before the margin begins goes out
/// whether its encode ends within the margin or past the protection's end.
#[tokio::test(start_paused = true)]
async fn a_cancel_whose_encode_takes_its_time_still_goes_out() {
    for slow in [Slow::Source, Slow::Codec] {
        for (time, lapses) in [(2, 0), (7, 1)] {
            let case = format!("{slow:?}, {time} s");
            let thaw = freeze();
            let mut server = Stub::start().await;
            let venue = DeadManToy::leak();
            let (config, source) = slow_config(venue, &server.url(), usual());
            let (mut session, control, orders, keep) = keep_session(config);
            let log = Rc::clone(&keep.log);
            let mut oms = Oms::armed();
            let script = async {
                let mut peer = server.accept().await;
                before_the_margin(&mut peer, &orders).await;
                slow.takes(venue, &source, secs(time));
                let cancel = orders.submit(oms.cancel()).unwrap();
                let written = peer.recv().await;
                assert!(is(&written, "cancel", cancel), "{case}: {written}");
                assert_eq!(receipts(&log, &[cancel]).await, [Ok(())], "{case}");
                assert!(!orders.may_place_on(INST_A), "{case}");
                if lapses == 1 {
                    assert_eq!(peer.next().await, None, "{case}");
                }
                drop(control);
                while peer.next().await.is_some() {}
            };
            let (run, ()) = tokio::join!(session.run(), script);
            run.unwrap();
            drop(thaw);
            let c = session.counters();
            assert_eq!(
                (c.margin_refusals, c.dead_man_lapses),
                (0, lapses),
                "{case}"
            );
        }
    }
}

/// Clause 3: an order held once it was encoded is charged nothing. The buckets take one place a
/// minute: held 1 s into an 8 s margin, then the refresh in flight accepted, the next place
/// takes that unit and goes out, and the one after finds none.
#[tokio::test(start_paused = true)]
async fn an_order_held_once_encoded_is_charged_nothing() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::limited(vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Place]),
        per: secs(60),
        units: 1,
    }]);
    let dead_man = settings(secs(30), secs(10), secs(8));
    let (config, source) = slow_config(venue, &server.url(), dead_man);
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        advance_to(start + secs(10)).await;
        refresh(&mut peer).await;
        advance_to(start + secs(20)).await;
        let in_flight = refresh(&mut peer).await;
        advance_to(start + secs(21)).await;
        source.reserve.next(secs(2));
        let held = orders.submit(oms.place()).unwrap();
        let got = receipts(&log, &[held]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected)]);
        accept(&peer, in_flight.rpc);
        settle(|| orders.may_place_on(INST_A)).await;
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        let over = orders.submit(oms.place()).unwrap();
        let got = receipts(&log, &[over]).await;
        assert_eq!(got, [Err(NotSentReason::RateBudget)]);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().margin_refusals, 1);
}

/// Clause 4, and clause 5's fourth state: the monotonic clock still, the wall clock alone moved
/// within the margin holds a place, counted, while a cancel goes out (and, the interval past on
/// it too, each market's next refresh goes); moved to the end, the next turn ends the epoch as a
/// drop, once its cancel has gone out.
#[tokio::test(start_paused = true)]
async fn the_same_holds_when_the_wall_clock_alone_has_passed() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let wall = Wall::new();
    let mut config = usual_config(venue, &server.url());
    config.clock = IngestClock::with_wall(wall.clone());
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let mono = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        wall.ahead(ms(25_500));
        assert!(!orders.may_place_on(INST_A));
        let held = orders.submit(oms.place()).unwrap();
        let cancel = orders.submit(oms.cancel()).unwrap();
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        assert_eq!((a.sym.as_str(), b.sym.as_str()), ("TOYA-PERP", "TOYB-PERP"));
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &[held]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected)]);
        wall.ahead(secs(30));
        let last = orders.submit(oms.cancel_amendable()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", last), "{written}");
        assert_eq!(peer.next().await, None);
        assert_eq!(Instant::now(), mono);
        let mut next = reconnected(&mut server).await;
        login(&mut next).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.margin_refusals, c.dead_man_lapses), (1, 1));
    let told = keep.log.causes.of(CONN);
    assert_eq!(told[0], EndCause::DeadManLapsed);
}

/// Clause 4, the other clock: the wall clock put back an hour once the last refresh was written,
/// so that it names neither the margin nor the end, the monotonic clock alone holds a place 4.5 s
/// before the end, counted, while a cancel goes out, and alone ends the epoch at the end.
#[tokio::test(start_paused = true)]
async fn the_same_holds_when_the_monotonic_clock_alone_has_passed() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let wall = Wall::new();
    let mut config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    config.clock = IngestClock::with_wall(wall.clone());
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        before_the_margin(&mut peer, &orders).await;
        wall.behind(secs(3_600));
        assert!(orders.may_place_on(INST_A));
        advance_to(start + ms(25_500)).await;
        let held = orders.submit(oms.place()).unwrap();
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &[held]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected)]);
        assert!(!orders.may_place_on(INST_A));
        advance_to(start + secs(30) - ms(1)).await;
        churn().await;
        assert!(peer.quiet());
        assert_eq!(epochs_ended(&log), 0);
        advance_to(start + secs(30)).await;
        assert_eq!(peer.next().await, None);
        let mut next = reconnected(&mut server).await;
        login(&mut next).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.margin_refusals, c.dead_man_lapses), (1, 1));
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
}

/// Clause 5 across the states in turn, a cancel, a cancel-many and an instrument cancel-all in
/// each, every one of a registry of its own: authenticated with the resync open, the first
/// refreshes written and unanswered, and within the margin.
#[tokio::test(start_paused = true)]
async fn a_cancel_goes_out_in_each_state_that_holds_a_place() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut registries: Vec<Oms> = (0..9).map(|_| Oms::armed()).collect();
    let script = async move {
        let mut cancels = Vec::new();
        let mut held = Vec::new();
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        let mut all = |state: usize| {
            let [one, many, every] = &mut registries[3 * state..][..3] else {
                unreachable!("three a state");
            };
            held.push(orders.submit(one.place()).unwrap());
            let sent = [
                ("cancel", orders.submit(one.cancel()).unwrap()),
                ("cancels", orders.submit(many.cancel_many()).unwrap()),
                ("cancelall", orders.submit(every.cancel_all()).unwrap()),
            ];
            cancels.extend(sent.map(|(_, rpc)| rpc));
            sent
        };
        for (kind, rpc) in all(0) {
            let written = peer.recv().await;
            assert!(is(&written, kind, rpc), "{written}");
        }
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        settle(|| ends(&log) == 1).await;
        for (kind, rpc) in all(1) {
            let written = peer.recv().await;
            assert!(is(&written, kind, rpc), "{written}");
        }
        accept(&peer, a.rpc);
        accept(&peer, b.rpc);
        settle(|| orders.may_place()).await;
        for at in [10, 20] {
            advance_to(start + secs(at)).await;
            refresh(&mut peer).await;
            refresh(&mut peer).await;
        }
        advance_to(start + secs(26)).await;
        for (kind, rpc) in all(2) {
            let written = peer.recv().await;
            assert!(is(&written, kind, rpc), "{written}");
        }
        let got = receipts(&log, &held).await;
        assert!(got.iter().all(|r| *r == Err(NotSentReason::Disconnected)));
        let got = receipts(&log, &cancels).await;
        assert!(got.iter().all(Result::is_ok));
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.unready_refusals, c.margin_refusals), (2, 1));
}

/// Clause 6: the interval equal to the toy's request deadline, a refresh left unanswered is
/// still in flight as the next comes due: the next of its market is asked only once the codec
/// has been handed its deadline, and a turn between asks none.
#[tokio::test(start_paused = true)]
async fn one_refresh_is_in_flight_a_market() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let dead_man = settings(secs(15), secs(5), secs(5));
    let config = config(
        venue,
        &server.url(),
        Some(dead_man),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, _keep) = keep_session(config);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        let first = refresh(&mut peer).await;
        accept(&peer, first.rpc);
        settle(|| orders.may_place()).await;
        advance_to(start + secs(5)).await;
        let second = refresh(&mut peer).await;
        advance_to(start + secs(7)).await;
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        advance_to(start + secs(10)).await;
        let third = refresh(&mut peer).await;
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
        (second.rpc, third.rpc)
    };
    let (run, (second, third)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let refreshing = |call: &&Call| {
        matches!(
            call,
            Call::Encode(VenueCommand::RefreshDeadMan { .. }, _) | Call::Timeout(_)
        )
    };
    let calls: Vec<Call> = venue.calls().iter().filter(refreshing).cloned().collect();
    let refresh = |rpc| {
        Call::Encode(
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(INST_A),
                ttl: secs(15),
            },
            rpc,
        )
    };
    assert_eq!(
        calls,
        [
            refresh(RpcId(1)),
            refresh(RpcId(second)),
            Call::Timeout(RpcId(second)),
            refresh(RpcId(third)),
        ]
    );
}

/// Clause 7: the first refresh accepted, the next refused and the one after unanswered: each
/// leaves the first's end standing, so a place goes 5.5 s before it and is held 4.5 s before it,
/// and the epoch, its first refresh accepted, is not failed by them.
#[tokio::test(start_paused = true)]
async fn a_refused_refresh_and_an_unanswered_one_each_leave_the_earlier_end_standing() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        let first = refresh(&mut peer).await;
        accept(&peer, first.rpc);
        settle(|| orders.may_place()).await;
        advance_to(start + secs(10)).await;
        let refused = refresh(&mut peer).await;
        refuse(&peer, refused.rpc);
        settle(|| answered(&log, refused.rpc)).await;
        advance_to(start + secs(20)).await;
        let unanswered = refresh(&mut peer).await;
        advance_to(start + ms(24_500)).await;
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        advance_to(start + ms(25_500)).await;
        assert!(answered(&log, unanswered.rpc));
        let held = orders.submit(oms.place()).unwrap();
        let got = receipts(&log, &[held]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected)]);
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!(
        (c.margin_refusals, c.arm_failures, c.dead_man_lapses),
        (1, 0, 0)
    );
    assert_eq!(epochs_ended(&keep.log), 1);
}

/// Clause 8: the first connection's refreshes accepted, it drops, and every connection after it
/// drops before its resync ends: none refreshes anything, so the venue's timers fire at the
/// first refreshes' end and the venue cancels the order resting on the first market.
#[tokio::test(start_paused = true)]
async fn a_connection_that_keeps_dropping_before_its_resync_ends_renews_nothing() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let resting = cid();
    let script = async move {
        let mut timers = Timers::default();
        let cancel = venue_cancel(resting, "V-1");
        timers.resting.insert("TOYA-PERP".to_owned(), vec![cancel]);
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        for _ in 0..2 {
            let refreshed = refresh(&mut peer).await;
            timers.accept(&peer, &refreshed);
        }
        settle(|| orders.may_place()).await;
        peer.drop_conn();
        let mut connections = 0;
        loop {
            let mut next = reconnected(&mut server).await;
            connections += 1;
            login(&mut next).await;
            advance(secs(8)).await;
            churn().await;
            assert!(next.quiet());
            let fired = timers.fire(&next);
            if fired.is_empty() {
                next.drop_conn();
                continue;
            }
            assert_eq!(fired, ["TOYA-PERP", "TOYB-PERP"]);
            assert!(Instant::now() >= start + secs(30));
            settle(|| venue_cancelled(&log)).await;
            assert!(next.quiet());
            drop(control);
            while next.next().await.is_some() {}
            break;
        }
        assert!(connections >= 4, "{connections}");
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 2);
    assert_eq!(session.counters().dead_man_lapses, 0);
}

/// Clause 9, the stop: dropped as the next refresh comes due, the session writes none.
#[tokio::test(start_paused = true)]
async fn nothing_is_refreshed_once_the_stop_begins() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, _keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        advance_to(start + ms(9_900)).await;
        drop(control);
        advance(ms(200)).await;
        assert_eq!(peer.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 2);
}

/// Clause 9, the drain: asked as the next refresh comes due, the session drains and writes none.
#[tokio::test(start_paused = true)]
async fn nothing_is_refreshed_once_the_drain_begins() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        advance_to(start + ms(9_900)).await;
        control.drain_then_stop(DrainBound::new(secs(1)).unwrap());
        advance(ms(200)).await;
        assert_eq!(peer.next().await, None);
        control
    };
    let (run, _control) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 2);
    assert_eq!(keep.log.causes.of(CONN), [EndCause::Drained]);
}

/// Clause 10, the margin: a margin of 4 s, shorter than the toy's 5 s request deadline, so a
/// place, a batch and an amend, which could each still be in flight at the end, are each
/// `NotSent(Unencodable)` with nothing written, and a cancel goes out.
#[tokio::test(start_paused = true)]
async fn a_place_whose_own_deadline_may_outlast_the_margin_is_unencodable() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let dead_man = settings(secs(30), secs(10), secs(4));
    let config = config(
        venue,
        &server.url(),
        Some(dead_man),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &orders, 1, &[]).await;
        let outlasting = [
            orders.submit(oms.place()).unwrap(),
            orders.submit(oms.batch(2)).unwrap(),
            orders.submit(oms.amend()).unwrap(),
        ];
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &outlasting).await;
        assert_eq!(got, [Err(NotSentReason::Unencodable); 3]);
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().margin_refusals, 0);
}

/// Decision 0190: a venue that holds an order before it can rest may rest it that long after the
/// request was over, so its declared hold counts toward the margin. With 50 ms of margin past the
/// toy's 5 s request deadline, a hold of 50 ms is no longer than it and one of 51 ms is; one of
/// takers alone does not hold the post-only place and batch, but does a batch with one order that is
/// not post-only, and an amend says nothing of its order's flag. A cancel goes out in each.
#[tokio::test(start_paused = true)]
async fn a_place_the_venue_may_hold_past_the_margin_is_unencodable() {
    use SpeedBumpScope::{AllButCancels, Everything, TakersOnly};
    let no = Err(NotSentReason::Unencodable);
    for (held, scope, refused) in [
        (ms(50), AllButCancels, [false; 4]),
        (ms(51), AllButCancels, [true; 4]),
        (ms(51), Everything, [true; 4]),
        (ms(51), TakersOnly, [false, false, true, true]),
        (secs(60), AllButCancels, [true; 4]),
    ] {
        let thaw = freeze();
        let mut server = Stub::start().await;
        let venue = DeadManToy::holding(held, scope);
        let dead_man = settings(secs(30), secs(10), ms(5_050));
        let config = config(
            venue,
            &server.url(),
            Some(dead_man),
            Some(authority(&[INST_A])),
        );
        let (mut session, control, orders, keep) = keep_session(config);
        let log = Rc::clone(&keep.log);
        let mut oms = Oms::armed();
        let script = async move {
            let mut peer = server.accept().await;
            ready(&mut peer, &orders, 1, &[]).await;
            let rpcs = [
                orders.submit(oms.place()).unwrap(),
                orders.submit(oms.batch(2)).unwrap(),
                orders.submit(oms.batch_of(&[true, false])).unwrap(),
                orders.submit(oms.amend()).unwrap(),
            ];
            let cancel = orders.submit(oms.cancel()).unwrap();
            let got = receipts(&log, &rpcs).await;
            for (got, refused) in got.iter().zip(refused) {
                assert_eq!(*got == no, refused, "{held:?} {scope:?} {got:?}");
                assert!(refused || got.is_ok(), "{held:?} {scope:?} {got:?}");
            }
            for _ in refused.iter().filter(|refused| !**refused) {
                peer.recv().await;
            }
            let written = peer.recv().await;
            assert!(is(&written, "cancel", cancel), "{written}");
            churn().await;
            assert!(peer.quiet());
            drop(control);
            while peer.next().await.is_some() {}
        };
        let (run, ()) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
    }
}

/// Clause 10, the authority: one naming only the second market, a place, a batch and an amend on
/// the first are each `NotSent(Unencodable)` with nothing written, and a cancel there goes out.
#[tokio::test(start_paused = true)]
async fn a_place_batch_or_amend_on_a_market_the_authority_does_not_name_is_unencodable() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_B])),
    );
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let first = ready(&mut peer, &orders, 1, &[]).await;
        assert_eq!(first[0].sym, "TOYB-PERP");
        assert!(orders.may_place_on(INST_B));
        assert!(!orders.may_place_on(INST_A));
        let unnamed = [
            orders.submit(oms.place()).unwrap(),
            orders.submit(oms.batch(2)).unwrap(),
            orders.submit(oms.amend()).unwrap(),
        ];
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &unnamed).await;
        assert!(got.iter().all(|r| *r == Err(NotSentReason::Unencodable)));
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.unready_refusals, c.margin_refusals), (0, 0));
}

/// Clause 11: no authority, and an authority for another account, are each refused when the
/// session is built, naming it, with nothing planned.
#[test]
fn no_authority_or_one_for_another_account_is_refused_at_construction() {
    let venue = DeadManToy::leak();
    let url = "ws://127.0.0.1:1/exec";
    let none = config(venue, url, Some(usual()), None);
    let refusal = refused(venue, none);
    assert_eq!(
        refusal,
        ExecSessionError::DeadMan(DeadManRefusal::NoAuthority)
    );
    assert!(refusal.to_string().contains("authority"), "{refusal}");
    let other = DeadManAuthority::new(AccountKey::new(9), [INST_A]);
    let other = config(venue, url, Some(usual()), Some(other));
    let refusal = refused(venue, other);
    assert_eq!(
        refusal,
        ExecSessionError::DeadMan(DeadManRefusal::OtherAccount)
    );
}

/// Clause 12: the first market's later refreshes unanswered, the second's accepted, the epoch
/// ends as the first's protection does, a cancel waiting then written first, counted with its own
/// cause; the stub's timer of the first market fires; the next epoch holds a place until it has
/// resynced and every market's first refresh on it is accepted.
#[tokio::test(start_paused = true)]
async fn a_lapse_ends_the_epoch_and_the_next_resyncs_and_refreshes_before_any_place() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let resting = oms.resting;
    let script = async move {
        let mut timers = Timers::default();
        let cancel = venue_cancel(resting, "V-1");
        timers.resting.insert("TOYA-PERP".to_owned(), vec![cancel]);
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        for _ in 0..2 {
            let refreshed = refresh(&mut peer).await;
            timers.accept(&peer, &refreshed);
        }
        settle(|| orders.may_place()).await;
        for at in [10, 20] {
            advance_to(start + secs(at)).await;
            // The first market's earlier refresh may still await its deadline, so either may
            // come first.
            for refreshed in [refresh(&mut peer).await, refresh(&mut peer).await] {
                if refreshed.sym == "TOYB-PERP" {
                    timers.accept(&peer, &refreshed);
                }
            }
        }
        advance_to(start + ms(29_900)).await;
        let cancel = orders.submit(oms.cancel()).unwrap();
        advance(ms(100)).await;
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        assert_eq!(peer.next().await, None);
        assert_eq!(epochs_ended(&log), 1);
        let mut next = reconnected(&mut server).await;
        let wm = login(&mut next).await;
        assert_eq!(timers.fire(&next), ["TOYA-PERP"]);
        settle(|| venue_cancelled(&log)).await;
        let early = orders.submit(oms.place()).unwrap();
        let got = receipts(&log, &[early]).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected)]);
        resynced(&next, &wm, &[]);
        let a = refresh(&mut next).await;
        let b = refresh(&mut next).await;
        assert_eq!((a.sym.as_str(), b.sym.as_str()), ("TOYA-PERP", "TOYB-PERP"));
        accept(&next, a.rpc);
        accept(&next, b.rpc);
        settle(|| orders.may_place()).await;
        let place = orders.submit(oms.place()).unwrap();
        let written = next.recv().await;
        assert!(is(&written, "place", place), "{written}");
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.dead_man_lapses, c.unready_refusals), (1, 1));
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
}

/// Clause 13: the drain asked just before the first market's protection ends, and the clock
/// moved past that end before the session runs: the epoch ends drained, no lapse counted.
#[tokio::test(start_paused = true)]
async fn a_lapse_ends_no_epoch_once_the_drain_has_begun() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        for at in [10, 20] {
            advance_to(start + secs(at)).await;
            refresh(&mut peer).await;
            refresh(&mut peer).await;
        }
        advance_to(start + ms(29_900)).await;
        control.drain_then_stop(DrainBound::new(secs(1)).unwrap());
        advance(ms(200)).await;
        assert_eq!(peer.next().await, None);
        control
    };
    let (run, _control) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().dead_man_lapses, 0);
    assert_eq!(keep.log.causes.of(CONN), [EndCause::Drained]);
}

/// Clause 14: a length below the venue's shortest timer or above its longest is refused, and so
/// is an interval that leaves no room for one failed refresh before the margin; one that leaves
/// exactly that room is taken.
#[test]
fn a_length_outside_the_range_or_an_interval_leaving_no_room_is_refused() {
    let venue = DeadManToy::leak();
    let url = "ws://127.0.0.1:1/exec";
    let both = || Some(authority(&[INST_A, INST_B]));
    let range = DeadManRefusal::LengthOutOfRange {
        min_ttl: exec_toy::DEAD_MAN_MIN_TTL,
        max_ttl: exec_toy::DEAD_MAN_MAX_TTL,
    };
    for length in [ms(4_999), secs(901)] {
        let dead_man = settings(length, ms(1), ms(1));
        let refusal = refused(venue, config(venue, url, Some(dead_man), both()));
        assert_eq!(refusal, ExecSessionError::DeadMan(range));
    }
    let no_room = settings(secs(30), secs(13), secs(5));
    let refusal = refused(venue, config(venue, url, Some(no_room), both()));
    assert_eq!(refusal, ExecSessionError::DeadMan(DeadManRefusal::NoRoom));
    for fits in [
        settings(secs(30), ms(12_500), secs(5)),
        settings(exec_toy::DEAD_MAN_MIN_TTL, ms(1), ms(1)),
        settings(exec_toy::DEAD_MAN_MAX_TTL, secs(10), secs(5)),
    ] {
        let built = ExecSession::new(config(venue, url, Some(fits), both()), Keep::default());
        assert!(built.is_ok(), "{fits:?}");
    }
}

fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[7; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The events heard, in order: what a replay hands on too.
fn events(log: &Log) -> Vec<Heard> {
    let kept = |h: &&Heard| matches!(h, Heard::Event(_));
    log.borrow().iter().filter(kept).cloned().collect()
}

/// Journals `session` into `root`: the thread writing it, closed once the session is dropped.
fn journaled(session: &mut ExecSession<Keep>, root: &Path) -> WriterThread {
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

/// The configuration of a replay of a session of `venue` configured by `cfg`, given `dead_man`
/// and `authority`, comparing every frame.
fn replay_config(
    venue: &'static DeadManToy,
    cfg: VenueConfig,
    dead_man: Option<DeadManSettings>,
    authority: Option<DeadManAuthority>,
) -> ExecReplayConfig {
    ExecReplayConfig {
        venue,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
        dead_man,
        dead_man_authority: authority,
    }
}

/// A replay of the journal in `root`, run, of a session of `venue` configured by `cfg` with the
/// [`usual`] settings over both markets, the caller's `commands` supplied: the replay, and what
/// its handler heard.
fn replayed(
    venue: &'static DeadManToy,
    cfg: VenueConfig,
    root: &Path,
    commands: impl FnMut(RpcId) -> Option<VenueCommand> + 'static,
) -> (ExecReplay<Keep>, Log) {
    let both = authority(&[INST_A, INST_B]);
    let config = replay_config(venue, cfg, Some(usual()), Some(both));
    replayed_as(config, root, commands)
}

/// [`replayed`], configured by `config`.
fn replayed_as(
    config: ExecReplayConfig,
    root: &Path,
    commands: impl FnMut(RpcId) -> Option<VenueCommand> + 'static,
) -> (ExecReplay<Keep>, Log) {
    let again = Keep::of_a_replay();
    let (mut replay, _control) = ExecReplay::new(config, again.clone()).unwrap();
    replay.set_commands(commands);
    replay
        .run(JournalReader::open(root, SHARD).unwrap())
        .unwrap();
    (replay, again.log)
}

/// Clause 15: a journaled session (refreshes accepted, a place answered, a refresh refused and
/// one unanswered, a lapse, and the next epoch's refreshes) replays to the same events, the
/// replay refreshing where the journal holds each refresh's frame, and every frame matched.
#[tokio::test(start_paused = true)]
async fn a_replay_of_the_journal_gives_the_same_events() {
    let thaw = freeze();
    let root = fresh_dir("dead-man-replay");
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let config = usual_config(venue, &server.url());
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    let writer = journaled(&mut session, &root);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        accept(&peer, a.rpc);
        accept(&peer, b.rpc);
        settle(|| orders.may_place()).await;
        let auth = oms.place();
        let command = auth.command().clone();
        let place = orders.submit(auth).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        peer.send(&format!("item|rpc={}|i=0|res=ok|vid=V-9", place.0));
        settle(|| answered(&log, place.0)).await;
        advance_to(start + secs(10)).await;
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        refuse(&peer, a.rpc);
        accept(&peer, b.rpc);
        advance_to(start + secs(20)).await;
        let _unanswered = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        accept(&peer, b.rpc);
        advance_to(start + secs(30)).await;
        assert_eq!(peer.next().await, None);
        let mut next = reconnected(&mut server).await;
        ready(&mut next, &orders, 2, &[]).await;
        drop(control);
        while next.next().await.is_some() {}
        (place, command)
    };
    let (run, (place, command)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let live_encodes = venue
        .calls()
        .iter()
        .filter(|c| matches!(c, Call::Encode(..)))
        .count();
    assert_eq!(session.counters().dead_man_lapses, 1);
    drop(session);
    writer.close().unwrap();

    let (replay, again) = replayed(venue, cfg, &root, move |rpc| {
        (rpc == place).then(|| command.clone())
    });
    assert_eq!(events(&again), events(&keep.log));
    let counted = replay.counters();
    assert_eq!(usize::try_from(counted.encodes).unwrap(), live_encodes);
    assert_eq!(counted.unsupplied, 0);
    let exact = replay.exact().unwrap();
    assert!(exact.is_exact(), "{exact:?}");
    assert!(exact.matched > 0);
}

/// Clause 15, an order encoded and not written: one held once its nonces were reserved within
/// the margin replays as one whose own deadline may outlast it does. Each gives the same events,
/// the replay encoding what the session encoded, and exact replay counts each order's frame
/// asked for and unwritten, with no difference.
#[tokio::test(start_paused = true)]
async fn a_replay_counts_an_order_held_once_encoded_as_one_outlasting_the_margin() {
    let outlasting = settings(secs(30), secs(10), secs(4));
    for (name, dead_man, time, why) in [
        (
            "dead-man-outlasting",
            outlasting,
            Duration::ZERO,
            NotSentReason::Unencodable,
        ),
        (
            "dead-man-late",
            usual(),
            secs(2),
            NotSentReason::Disconnected,
        ),
    ] {
        let thaw = freeze();
        let root = fresh_dir(name);
        let mut server = Stub::start().await;
        let venue = DeadManToy::leak();
        let (config, source) = slow_config(venue, &server.url(), dead_man);
        let cfg = config.cfg.clone();
        let (mut session, control, orders, keep) = keep_session(config);
        let writer = journaled(&mut session, &root);
        let log = Rc::clone(&keep.log);
        let mut oms = Oms::armed();
        let script = async {
            let mut peer = server.accept().await;
            before_the_margin(&mut peer, &orders).await;
            source.reserve.next(time);
            let mut commands = BTreeMap::new();
            let mut submit = |auth: Authorization| {
                let command = auth.command().clone();
                let rpc = orders.submit(auth).unwrap();
                commands.insert(rpc.0, command);
                rpc
            };
            let held = submit(oms.place());
            let cancel = submit(oms.cancel());
            let written = peer.recv().await;
            assert!(is(&written, "cancel", cancel), "{name}: {written}");
            assert_eq!(receipts(&log, &[held]).await, [Err(why)], "{name}");
            accept(&peer, cancel.0);
            settle(|| answered(&log, cancel.0)).await;
            drop(control);
            while peer.next().await.is_some() {}
            commands
        };
        let (run, commands) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
        drop(session);
        writer.close().unwrap();

        let live = venue.calls();
        let config = replay_config(venue, cfg, Some(dead_man), Some(authority(&[INST_A])));
        let supplied = move |rpc: RpcId| commands.get(&rpc.0).cloned();
        let (replay, again) = replayed_as(config, &root, supplied);
        assert_eq!(events(&again), events(&keep.log), "{name}");
        assert_eq!(venue.calls()[live.len()..], live[..], "{name}");
        assert_eq!(replay.counters().unsupplied, 0, "{name}");
        let exact = replay.exact().unwrap();
        assert!(exact.differences.is_empty(), "{name}: {exact:?}");
        assert_eq!(
            (exact.unwritten, exact.excluded),
            (1, 0),
            "{name}: {exact:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The items' own.
// ---------------------------------------------------------------------------------------------

/// Item 4: a first refresh refused ends its epoch as a failed arm does, and so does a first
/// refresh left unanswered at its deadline, each counted with that cause, the other market's
/// accepted; no place is taken meanwhile.
#[tokio::test(start_paused = true)]
async fn a_first_refresh_refused_or_unanswered_ends_the_epoch() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        refuse(&peer, a.rpc);
        accept(&peer, b.rpc);
        assert_eq!(peer.next().await, None);
        assert!(!orders.may_place());
        let mut next = reconnected(&mut server).await;
        let wm = login(&mut next).await;
        resynced(&next, &wm, &[]);
        let _unanswered = refresh(&mut next).await;
        let b = refresh(&mut next).await;
        accept(&next, b.rpc);
        advance(secs(5)).await;
        assert_eq!(next.next().await, None);
        assert!(!orders.may_place());
        let mut third = reconnected(&mut server).await;
        login(&mut third).await;
        drop(control);
        while third.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.arm_failures, c.dead_man_lapses), (2, 0));
    let told = keep.log.causes.of(CONN);
    assert_eq!(told[..2], [EndCause::ArmFailed, EndCause::ArmFailed]);
}

/// Item 4: buckets that admit the authentication and one market's first refresh, and refuse the
/// other's for now, end the epoch as a failed arm, and the next connection waits until they
/// would admit it.
#[tokio::test(start_paused = true)]
async fn a_first_refresh_the_buckets_refuse_ends_the_epoch() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::limited(vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Control]),
        per: secs(1),
        units: 2,
    }]);
    let (mut session, control, _orders, keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let opened = Instant::now();
        resynced(&peer, &wm, &[]);
        let a = refresh(&mut peer).await;
        assert_eq!(a.sym, "TOYA-PERP");
        assert_eq!(peer.next().await, None);
        let mut next = reconnected(&mut server).await;
        assert!(Instant::now() >= opened + secs(1));
        login(&mut next).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().arm_failures, 1);
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::ArmFailed);
    let refreshed: Vec<DeadManTimer> = venue.refreshes().iter().map(|r| r.0).collect();
    assert_eq!(refreshed, [INST_A, INST_B].map(DeadManTimer::Instrument));
}

/// Items 4 and 8: a first refresh the codec refuses, and one the buckets hold, each end their
/// epoch as a failed arm does with nothing of it written, the second market's not tried. A
/// replay of either's journal, where no frame follows that refresh's context, fails the epoch
/// too: the consumer's cancel, submitted as the resync ended and so written in the same turn
/// after the refresh failed, is there the context of no refresh. Not supplied, it is counted so,
/// and not taken for the second market's refresh, which a standing epoch would owe then. The
/// events and the refreshes encoded are the live session's, the held one's frame asked for where
/// the journal holds the cancel's.
#[tokio::test(start_paused = true)]
async fn a_replay_fails_the_epoch_where_the_live_session_wrote_no_first_refresh() {
    // The authentication takes the only unit.
    let limits = vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Control]),
        per: secs(1),
        units: 1,
    }];
    for (name, venue, held) in [
        (
            "dead-man-refused",
            DeadManToy::faulty(Fault::Refuses),
            false,
        ),
        ("dead-man-held", DeadManToy::limited(limits), true),
    ] {
        let thaw = freeze();
        let root = fresh_dir(name);
        let mut server = Stub::start().await;
        let config = usual_config(venue, &server.url());
        let cfg = config.cfg.clone();
        let (mut session, control, orders, keep) = keep_session(config);
        let writer = journaled(&mut session, &root);
        let mut oms = Oms::armed();
        *keep.at_end.borrow_mut() = Some((orders.clone(), oms.cancel()));
        let script = async move {
            let mut peer = server.accept().await;
            let wm = login(&mut peer).await;
            resynced(&peer, &wm, &[]);
            let written = peer.recv().await;
            assert!(written.starts_with("cancel|"), "{name}: {written}");
            assert_eq!(peer.next().await, None, "{name}");
            assert!(!orders.may_place());
            let mut next = reconnected(&mut server).await;
            login(&mut next).await;
            drop(control);
            while next.next().await.is_some() {}
        };
        let (run, ()) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
        assert_eq!(session.counters().arm_failures, 1, "{name}");
        assert_eq!(keep.log.causes.of(CONN)[0], EndCause::ArmFailed, "{name}");
        let live = venue.refreshes();
        let markets: Vec<DeadManTimer> = live.iter().map(|r| r.0).collect();
        assert_eq!(markets, [DeadManTimer::Instrument(INST_A)], "{name}");
        drop(session);
        writer.close().unwrap();
        let (replay, again) = replayed(venue, cfg, &root, |_| None);
        assert_eq!(events(&again), events(&keep.log), "{name}");
        assert_eq!(venue.refreshes()[live.len()..], live[..], "{name}");
        assert_eq!(replay.counters().unsupplied, 1, "{name}");
        // The cancel's frame, which the replay was given nothing for.
        let exact = replay.exact().unwrap();
        let [cancel] = &exact.differences[..] else {
            panic!("{name}: {exact:?}");
        };
        assert_eq!(cancel.replayed.is_some(), held, "{name}: {exact:?}");
        assert_eq!(exact.unwritten, 0, "{name}: {exact:?}");
    }
}

/// Items 7 and 8, the buckets: three control units every 15 s, of which the authentication and
/// the two first refreshes take all, hold both markets' second refreshes at 10 s. Neither goes
/// as the buckets would admit it, at 15 s, nor before the interval has passed again: both go at
/// 20 s. A replay of the journal counts the held ones as not sent, so that it too finds each
/// market's refresh due at 20 s, encodes every refresh the session did, and hands on the same
/// events, the held ones' two frames asked for and unwritten.
#[tokio::test(start_paused = true)]
async fn a_held_later_refresh_waits_for_the_next_interval_and_a_replay_agrees() {
    let thaw = freeze();
    let root = fresh_dir("dead-man-later-held");
    let mut server = Stub::start().await;
    let venue = DeadManToy::limited(vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Control]),
        per: secs(15),
        units: 3,
    }]);
    let config = usual_config(venue, &server.url());
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    let writer = journaled(&mut session, &root);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        for at in 1..20 {
            advance_to(start + secs(at)).await;
            churn().await;
            assert!(peer.quiet(), "written at {at} s");
            let tried = if at < 10 { 2 } else { 4 };
            assert_eq!(venue.refreshes().len(), tried, "at {at} s");
        }
        assert!(orders.may_place());
        advance_to(start + secs(20)).await;
        let a = refresh(&mut peer).await;
        let b = refresh(&mut peer).await;
        assert_eq!((a.sym.as_str(), b.sym.as_str()), ("TOYA-PERP", "TOYB-PERP"));
        accept(&peer, a.rpc);
        accept(&peer, b.rpc);
        settle(|| answered(&log, a.rpc) && answered(&log, b.rpc)).await;
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.arm_failures, c.dead_man_lapses), (0, 0));
    let live = venue.refreshes();
    let markets: Vec<DeadManTimer> = live.iter().map(|r| r.0).collect();
    let thrice = [INST_A, INST_B, INST_A, INST_B, INST_A, INST_B];
    assert_eq!(markets, thrice.map(DeadManTimer::Instrument));
    drop(session);
    writer.close().unwrap();
    let (replay, again) = replayed(venue, cfg, &root, |_| None);
    assert_eq!(events(&again), events(&keep.log));
    assert_eq!(venue.refreshes()[live.len()..], live[..]);
    assert_eq!(replay.counters().unsupplied, 0);
    let exact = replay.exact().unwrap();
    assert!(exact.differences.is_empty(), "{exact:?}");
    assert_eq!(exact.unwritten, 2, "{exact:?}");
}

/// Item 4: a refresh weighing more than the buckets ever admit, with which no epoch could take
/// a place, ends the session with an error, nothing of it written.
#[tokio::test(start_paused = true)]
async fn a_refresh_the_buckets_never_admit_ends_the_session() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::faulty(Fault::TooHeavy);
    let (mut session, _control, _orders, _keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        resynced(&peer, &wm, &[]);
        assert_eq!(peer.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    drop(thaw);
    assert_eq!(run.err(), Some(ExecSessionError::RefreshNeverFits));
    assert_eq!(venue.refreshes().len(), 1);
}

/// Item 6: a bucket of two control units a minute with half kept for safety traffic, which the
/// authentication's one unit fills for normal traffic: the first refresh still goes at once, on
/// the reserve, and the epoch places.
#[tokio::test(start_paused = true)]
async fn a_refresh_may_use_the_safety_reserve() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let limits = vec![RateLimit {
        scope: LimitScope::Account,
        ops: TagSet::of(&[OpKind::Control]),
        per: secs(60),
        units: 2,
    }];
    let venue = DeadManToy::limited(limits.clone());
    let mut config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    config.limiter = RateLimiter::new(&limits, SafetyReserve::percent(50).unwrap()).unwrap();
    let (mut session, control, orders, _keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        let first = ready(&mut peer, &orders, 1, &[]).await;
        assert_eq!(first[0].sym, "TOYA-PERP");
        assert_eq!(Instant::now(), opened);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().arm_failures, 0);
}

/// Item 6: an interval of 4 s, shorter than the toy's 5 s request deadline: the first refresh,
/// which could still be in flight when the next is due, ends the session with an error, nothing
/// written.
#[tokio::test(start_paused = true)]
async fn a_refresh_whose_deadline_may_outlast_the_interval_ends_the_session() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let dead_man = settings(secs(30), secs(4), secs(5));
    let config = config(
        venue,
        &server.url(),
        Some(dead_man),
        Some(authority(&[INST_A])),
    );
    let (mut session, _control, _orders, _keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        resynced(&peer, &wm, &[]);
        assert_eq!(peer.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    drop(thaw);
    assert_eq!(run.err(), Some(ExecSessionError::RefreshOutlastsInterval));
    assert_eq!(venue.refreshes().len(), 1);
}

/// Items 2 and 7: the consumer's `RefreshDeadMan` and its `ArmCancelOnDisconnect` are each
/// `NotSent(Unsupported)` with nothing written, and its codec is asked for neither.
#[tokio::test(start_paused = true)]
async fn a_consumers_refresh_and_arm_are_each_unsupported() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &orders, 2, &[]).await;
        let refresh = ControlCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST_A),
            ttl: secs(30),
        };
        let submitted = [
            orders.submit_control(refresh).unwrap(),
            orders
                .submit_control(ControlCommand::ArmCancelOnDisconnect)
                .unwrap(),
        ];
        let got = receipts(&log, &submitted).await;
        assert!(got.iter().all(|r| *r == Err(NotSentReason::Unsupported)));
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let asked = |call: &Call| {
        matches!(
            call,
            Call::Encode(VenueCommand::ArmCancelOnDisconnect(_), _)
        )
    };
    assert!(!venue.calls().iter().any(asked));
    assert_eq!(venue.refreshes().len(), 2);
}

/// Items 3 and 12: every other refusal of the consumer's numbers and authority, each naming
/// itself, with nothing planned: no settings, a zero length, interval or margin, an authority
/// naming no market, and settings or an authority given for a venue whose protection is no
/// dead-man timer.
#[test]
fn every_other_refusal_comes_before_anything_is_planned() {
    let venue = DeadManToy::leak();
    let url = "ws://127.0.0.1:1/exec";
    let both = || Some(authority(&[INST_A, INST_B]));
    let cases = [
        (None, both(), DeadManRefusal::NoSettings),
        (
            Some(settings(Duration::ZERO, secs(1), secs(1))),
            both(),
            DeadManRefusal::ZeroLength,
        ),
        (
            Some(settings(secs(30), Duration::ZERO, secs(1))),
            both(),
            DeadManRefusal::ZeroInterval,
        ),
        (
            Some(settings(secs(30), secs(1), Duration::ZERO)),
            both(),
            DeadManRefusal::ZeroMargin,
        ),
        (
            Some(usual()),
            Some(DeadManAuthority::new(ACCT, [])),
            DeadManRefusal::NoMarket,
        ),
    ];
    for (dead_man, authority, why) in cases {
        let refusal = refused(venue, config(venue, url, dead_man, authority));
        assert_eq!(refusal, ExecSessionError::DeadMan(why));
        assert!(!refusal.to_string().is_empty());
    }
    // The toy as it declares itself: per-connection protection, which takes neither.
    let reserved = Reserved::default();
    let mut settled = session_config(url, &reserved);
    settled.dead_man = Some(usual());
    let not_dead_man = ExecSessionError::DeadMan(DeadManRefusal::NotDeadMan);
    assert_eq!(
        ExecSession::new(settled, Keep::default()).err(),
        Some(not_dead_man.clone())
    );
    let mut authorized = session_config(url, &reserved);
    authorized.dead_man_authority = both();
    assert_eq!(
        ExecSession::new(authorized, Keep::default()).err(),
        Some(not_dead_man)
    );
}

/// Item 10: an order of ours placed on one epoch and shown resting by the next one's resync, on
/// a market the authority names, holds no market there: once every market's first refresh is
/// accepted, a place on its market goes, and nothing is cancelled for it.
#[tokio::test(start_paused = true)]
async fn an_order_resting_from_an_earlier_epoch_holds_no_market_the_authority_names() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &orders, 2, &[]).await;
        let auth = oms.place();
        let VenueCommand::Place(order) = auth.command() else {
            panic!("a place");
        };
        let placed = order.cid;
        let place = orders.submit(auth).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        peer.send(&format!("item|rpc={}|i=0|res=ok|vid=V-3", place.0));
        settle(|| answered(&log, place.0)).await;
        peer.drop_conn();
        let mut next = reconnected(&mut server).await;
        let wire = encode_cid(&order_caps().client_id, placed).unwrap();
        let row = format!(
            "rsorder|cid={wire}|vid=V-3|sym=TOYA-PERP|side=B|st=open|px=130865|qty=25|cum=0|po=1\
             |ro=0"
        );
        ready(&mut next, &orders, 2, &[row]).await;
        assert!(orders.unprotected().is_empty());
        assert!(orders.may_place_on(INST_A));
        let place = orders.submit(oms.place()).unwrap();
        let written = next.recv().await;
        assert!(is(&written, "place", place), "{written}");
        churn().await;
        assert!(next.quiet());
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.unprotected_refusals, c.unready_refusals), (0, 0));
    let cancels = |call: &Call| matches!(call, Call::Encode(VenueCommand::Cancel(_), _));
    assert!(!venue.calls().iter().any(cancels));
}

/// Item 5, across markets: the first market refreshed every 10 s, the second never again after
/// its first refresh at 0 s. As the second's protection ends at 30 s, on either clock alone, a
/// place on the first, whose own protection runs to 50 s, is held as one in a margin is, with
/// nothing written, and the epoch ends; until then, at 29.9 s, the first takes places. What the
/// session says of both agrees with what it does: once the second's has ended, neither the epoch
/// nor the first market takes places, and no on-demand resync is taken.
#[tokio::test(start_paused = true)]
async fn one_markets_protection_ending_holds_a_place_on_every_market() {
    for wall_alone in [true, false] {
        let thaw = freeze();
        let mut server = Stub::start().await;
        let venue = DeadManToy::leak();
        let wall = Wall::new();
        let mut config = usual_config(venue, &server.url());
        config.clock = IngestClock::with_wall(wall.clone());
        let (mut session, control, orders, keep) = keep_session(config);
        let log = Rc::clone(&keep.log);
        let mut oms = Oms::armed();
        let script = async move {
            let mut peer = server.accept().await;
            let start = Instant::now();
            ready(&mut peer, &orders, 2, &[]).await;
            for at in [10, 20] {
                advance_to(start + secs(at)).await;
                // The second market's earlier refresh may still await its deadline, so either
                // may come first.
                for refreshed in [refresh(&mut peer).await, refresh(&mut peer).await] {
                    if refreshed.sym == "TOYA-PERP" {
                        accept(&peer, refreshed.rpc);
                        settle(|| answered(&log, refreshed.rpc)).await;
                    }
                }
            }
            advance_to(start + ms(29_900)).await;
            churn().await;
            assert!(orders.may_place() && orders.may_place_on(INST_A));
            assert!(!orders.may_place_on(INST_B));
            let place = if wall_alone {
                wall.ahead(ms(100));
                assert!(!orders.may_place());
                assert!(!orders.may_place_on(INST_A));
                assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
                orders.submit(oms.place()).unwrap()
            } else {
                let place = orders.submit(oms.place()).unwrap();
                advance(ms(100)).await;
                place
            };
            assert_eq!(peer.next().await, None);
            let got = receipts(&log, &[place]).await;
            assert_eq!(got, [Err(NotSentReason::Disconnected)]);
            drop(control);
        };
        let (run, ()) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
        let c = session.counters();
        assert_eq!((c.margin_refusals, c.dead_man_lapses), (1, 1));
        assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
    }
}

/// A limit of `units` control units on each market every `per`: each refresh takes one of its
/// market's, the authentication none.
fn each_market(units: u32, per: Duration) -> Vec<RateLimit> {
    vec![RateLimit {
        scope: LimitScope::Pair,
        ops: TagSet::of(&[OpKind::Control]),
        per,
        units,
    }]
}

/// Item 7: a market's later refresh the buckets hold until 60 s leaves the protection given to it
/// standing, so the connection dropped a second after is followed by the next at the pacing's
/// own delay, not at 60 s.
#[tokio::test(start_paused = true)]
async fn a_later_refresh_the_buckets_refuse_holds_back_no_reconnect() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::limited(each_market(2, secs(60)));
    let config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, _keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        advance_to(start + secs(10)).await;
        let second = refresh(&mut peer).await;
        accept(&peer, second.rpc);
        advance_to(start + secs(20)).await;
        churn().await;
        assert!(peer.quiet());
        assert!(orders.may_place_on(INST_A));
        advance_to(start + secs(21)).await;
        peer.drop_conn();
        let mut next = reconnected(&mut server).await;
        // The pacing's floor is 10 ms and its longest delay 100 ms (`armed_oms`).
        let waited = Instant::now() - start - secs(21);
        assert!(waited <= ms(110), "{waited:?}");
        login(&mut next).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 3);
    assert_eq!(session.counters().arm_failures, 0);
}

/// An open buy of ours on `sym`, as a resync row shows it.
fn row(cid: ClientOrderId, vid: &str, sym: &str) -> String {
    let wire = encode_cid(&order_caps().client_id, cid).unwrap();
    format!(
        "rsorder|cid={wire}|vid={vid}|sym={sym}|side=B|st=open|px=130865|qty=25|cum=0|po=1|ro=0"
    )
}

/// Item 10, the markets no accepted refresh covers: an order of ours the epoch's resync shows
/// resting on a market the authority does not name is unprotected, as decision 0080 says. The
/// consumer, which cancels what it is told, is told it right after the acceptance that lets the
/// epoch place; the named market places; a later epoch whose resync does not show it still holds
/// it and tells it again; and its end, seen on an order event, releases it.
#[tokio::test(start_paused = true)]
async fn an_order_on_a_market_the_authority_does_not_name_is_told_as_unprotected() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let (named, unnamed) = (cid(), cid());
    let script = async move {
        let shown = |log: &Log| -> Vec<(Heard, Vec<String>)> {
            let log = log.borrow();
            let told = log.iter().enumerate().filter_map(|(i, h)| match h {
                Heard::Unprotected(orders) => {
                    let vids = orders.iter().map(|o| o.vid.as_str().to_owned());
                    Some((log[i - 1].clone(), vids.collect()))
                }
                _ => None,
            });
            told.collect()
        };
        let mut peer = server.accept().await;
        let rows = [
            row(named, "V-7", "TOYA-PERP"),
            row(unnamed, "V-8", "TOYB-PERP"),
        ];
        let first = ready(&mut peer, &orders, 1, &rows).await;
        assert_eq!(first[0].sym, "TOYA-PERP");
        let [(before, vids)] = &shown(&log)[..] else {
            panic!("{:?}", log.borrow());
        };
        assert!(
            matches!(before, Heard::Event(ExecEvent::Outcome { rpc, .. }) if rpc.0 == first[0].rpc),
            "{before:?}"
        );
        assert_eq!(vids, &["V-8"]);
        let held: Vec<InstrumentId> = orders.unprotected().iter().map(|o| o.inst).collect();
        assert_eq!(held, [INST_B]);
        assert!(orders.may_place_on(INST_A));
        assert!(!orders.may_place_on(INST_B));
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        peer.drop_conn();
        // The next epoch's resync shows none of it: it may still rest.
        let mut next = reconnected(&mut server).await;
        ready(&mut next, &orders, 1, &[]).await;
        let told = shown(&log);
        assert_eq!(told.len(), 2, "{told:?}");
        assert_eq!(told[1].1, ["V-8"]);
        assert_eq!(orders.unprotected().len(), 1);
        let ended = venue_cancel(unnamed, "V-8").replace("TOYA", "TOYB");
        next.send(&ended);
        settle(|| orders.unprotected().is_empty()).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().unprotected_refusals, 0);
}

/// The turns a session may take to let the paused clock stand still, in readings of its wall
/// clock: far fewer than one for each turn the test lets it have.
const FEW: usize = 20;

/// Item 7, off the stream's authentication: the codec reports its stream no longer authenticated
/// and asks for nothing, so nothing is refreshed on it. The refreshes falling due then wake no
/// turn, the clock standing still, and the markets' protection still ends the epoch at its end.
#[tokio::test(start_paused = true)]
async fn a_stream_no_longer_authenticated_is_refreshed_no_more_and_its_protection_still_ends() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let wall = Wall::new();
    let mut config = usual_config(venue, &server.url());
    config.clock = IngestClock::with_wall(wall.clone());
    let (mut session, control, orders, keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        peer.send(LOGGED_OUT);
        settle(|| !orders.may_place()).await;
        advance_to(start + secs(10)).await;
        churn().await;
        let read = wall.reads();
        for _ in 0..10 {
            churn().await;
        }
        let turns = wall.reads() - read;
        assert!(turns <= FEW, "{turns} readings with the clock still");
        assert!(peer.quiet());
        advance_to(start + ms(29_900)).await;
        churn().await;
        assert!(peer.quiet());
        advance(ms(100)).await;
        assert_eq!(peer.next().await, None);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 2);
    assert_eq!(session.counters().dead_man_lapses, 1);
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
}

/// Item 12: an authority naming a market the session's spec table does not hold, which no codec
/// could name in a refresh, is refused when the session is built, and when a replay of one is,
/// naming the market, with nothing planned.
#[test]
fn an_authority_for_a_market_the_spec_table_does_not_hold_is_refused_at_construction() {
    let venue = DeadManToy::leak();
    let url = "ws://127.0.0.1:1/exec";
    let unlisted = InstrumentId::new(99);
    let named = || Some(authority(&[INST_A, unlisted]));
    let why = DeadManRefusal::UnlistedMarket { inst: unlisted };
    let refusal = refused(venue, config(venue, url, Some(usual()), named()));
    assert_eq!(refusal, ExecSessionError::DeadMan(why));
    assert!(refusal.to_string().contains("99"), "{refusal}");
    let config = replay_config(venue, VenueConfig::new(), Some(usual()), named());
    let replay = ExecReplay::new(config, Keep::of_a_replay());
    assert_eq!(replay.err(), Some(ExecSessionError::DeadMan(why)));
}

/// Item 8: a replay is given the settings and the authority its session had, and refuses what
/// the session would, but an authority for another account, since it names no account.
#[test]
fn a_replay_refuses_the_settings_and_authority_its_session_would() {
    let venue = DeadManToy::leak();
    let both = || Some(authority(&[INST_A, INST_B]));
    let built = |dead_man, authority| {
        let mut cfg = VenueConfig::new();
        cfg.insert(URL, "ws://127.0.0.1:1/exec");
        let config = replay_config(venue, cfg, dead_man, authority);
        ExecReplay::new(config, Keep::of_a_replay()).err()
    };
    let short = settings(secs(30), secs(13), secs(5));
    for (dead_man, authority, why) in [
        (None, both(), DeadManRefusal::NoSettings),
        (Some(usual()), None, DeadManRefusal::NoAuthority),
        (Some(short), both(), DeadManRefusal::NoRoom),
    ] {
        let refusal = built(dead_man, authority);
        assert_eq!(refusal, Some(ExecSessionError::DeadMan(why)));
    }
    let another = DeadManAuthority::new(AccountKey::new(5), [INST_A]);
    assert_eq!(built(Some(usual()), Some(another)), None);
    assert_eq!(built(Some(usual()), both()), None);
    assert_eq!(venue.plans(), 2);
}

/// Item 7: the session wakes itself for a refresh. The clock moved on a second at a time, with
/// nothing else falling due at 10 s, both markets' second refreshes go out there, and nothing
/// before.
#[tokio::test(start_paused = true)]
async fn the_session_wakes_itself_as_a_refresh_falls_due() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let (mut session, control, orders, _keep) = keep_session(usual_config(venue, &server.url()));
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        for at in 1..10 {
            advance_to(start + secs(at)).await;
            churn().await;
            assert!(peer.quiet(), "written at {at} s");
        }
        advance_to(start + secs(10)).await;
        churn().await;
        assert_eq!(venue.refreshes().len(), 4);
        let second = [refresh(&mut peer).await, refresh(&mut peer).await];
        assert_eq!(second.map(|r| r.sym), ["TOYA-PERP", "TOYB-PERP"]);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
}

/// Items 5 and 7: the wall clock put back an hour once the first refreshes are accepted, so that
/// it names no interval past, each market's next refresh falls due at 10 s on the monotonic clock
/// alone, and not before.
#[tokio::test(start_paused = true)]
async fn a_refresh_falls_due_when_the_monotonic_clock_alone_has_passed() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let wall = Wall::new();
    let mut config = usual_config(venue, &server.url());
    config.clock = IngestClock::with_wall(wall.clone());
    let (mut session, control, orders, _keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 2, &[]).await;
        wall.behind(secs(3_600));
        advance_to(start + secs(10) - ms(1)).await;
        churn().await;
        assert_eq!(venue.refreshes().len(), 2);
        advance_to(start + secs(10)).await;
        churn().await;
        assert_eq!(venue.refreshes().len(), 4);
        let second = [refresh(&mut peer).await, refresh(&mut peer).await];
        assert_eq!(second.map(|r| r.sym), ["TOYA-PERP", "TOYB-PERP"]);
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
}

/// Item 8, a rotation (decision 0160): on a connection that rotates 10 s after it opened, as the
/// market's second refresh falls due, the cancel waiting goes out and no refresh is asked of the
/// codec; the epoch ends as a rotation, and the next refreshes only once its own resync has ended.
#[tokio::test(start_paused = true)]
async fn nothing_is_refreshed_on_an_epoch_that_rotates() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::living(secs(12));
    let mut config = config(
        venue,
        &server.url(),
        Some(usual()),
        Some(authority(&[INST_A])),
    );
    config.liveness = Liveness::new(secs(3_600), secs(2)).unwrap();
    let (mut session, control, orders, keep) = keep_session(config);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        advance_to(start + secs(10) - ms(1)).await;
        churn().await;
        assert!(peer.quiet());
        let cancel = orders.submit(oms.cancel()).unwrap();
        advance(ms(1)).await;
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        assert_eq!(peer.next().await, None);
        let mut next = server.accept().await;
        assert_eq!(Instant::now(), start + secs(10));
        let wm = login(&mut next).await;
        churn().await;
        assert!(next.quiet());
        assert_eq!(venue.refreshes().len(), 1);
        resynced(&next, &wm, &[]);
        refresh(&mut next).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.rotations, c.dead_man_lapses, c.arm_failures), (1, 0, 0));
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::Rotation);
}

/// Item 9: the session wakes itself as a market's protection ends. A timer of 26 s, its later
/// refreshes refused at 10 and 20 s and the next due at 30 s: the clock moved on a second at a
/// time, nothing else falls due at 26 s, and the epoch ends there, not before.
#[tokio::test(start_paused = true)]
async fn the_session_wakes_itself_as_a_markets_protection_ends() {
    let thaw = freeze();
    let mut server = Stub::start().await;
    let venue = DeadManToy::leak();
    let config = config(
        venue,
        &server.url(),
        Some(settings(secs(26), secs(10), secs(5))),
        Some(authority(&[INST_A])),
    );
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        for at in 1..26 {
            advance_to(start + secs(at)).await;
            churn().await;
            if at % 10 == 0 {
                let refused = refresh(&mut peer).await;
                refuse(&peer, refused.rpc);
                settle(|| answered(&log, refused.rpc)).await;
            }
            assert!(peer.quiet(), "written at {at} s");
            assert_eq!(epochs_ended(&log), 0, "ended at {at} s");
        }
        advance_to(start + secs(26)).await;
        churn().await;
        assert_eq!(epochs_ended(&log), 1);
        assert_eq!(peer.next().await, None);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().dead_man_lapses, 1);
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
}

/// Item 7: a stop, or a drain, that begins as the session tries one market's refresh comes
/// before the next market's: with both due at 10 s, the codec ends the session as it refuses the
/// first, and is asked for no other.
#[tokio::test(start_paused = true)]
async fn a_stop_or_a_drain_between_two_markets_refreshes_holds_the_second() {
    for how in [Ending::Stop, Ending::Drain] {
        let thaw = freeze();
        let mut server = Stub::start().await;
        let venue = DeadManToy::faulty(Fault::Ends(how));
        let (mut session, control, orders, keep) = keep_session(usual_config(venue, &server.url()));
        let script = async move {
            let mut peer = server.accept().await;
            let start = Instant::now();
            ready(&mut peer, &orders, 2, &[]).await;
            *venue.control.lock().unwrap() = Some(control);
            advance_to(start + secs(10)).await;
            assert_eq!(peer.next().await, None);
        };
        let (run, ()) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
        let markets: Vec<DeadManTimer> = venue.refreshes().iter().map(|r| r.0).collect();
        let expected = [INST_A, INST_B, INST_A].map(DeadManTimer::Instrument);
        assert_eq!(markets, expected, "{how:?}");
        let cause = match how {
            Ending::Stop => EndCause::Stopped,
            Ending::Drain => EndCause::Drained,
        };
        assert_eq!(keep.log.causes.of(CONN), [cause]);
    }
}

/// Items 2 and 7: on a venue whose protection is no dead-man timer, the toy as it declares
/// itself, a consumer's `RefreshDeadMan` is `NotSent(Unsupported)` from the session: nothing is
/// written, and the journal holds no context for it, so its codec is not asked.
#[tokio::test(start_paused = true)]
async fn a_consumers_refresh_is_unsupported_on_a_venue_with_no_dead_man_timer() {
    let thaw = freeze();
    let root = fresh_dir("dead-man-none");
    let mut server = Stub::start().await;
    let mut config = session_config(&server.url(), &Reserved::default());
    config.clock = IngestClock::with_wall(Wall::new());
    let (mut session, control, orders, keep) = keep_session(config);
    let writer = journaled(&mut session, &root);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        accept(&peer, 1);
        let wm = watermark(&peer.recv().await);
        resynced(&peer, &wm, &[]);
        settle(|| orders.may_place()).await;
        let refresh = ControlCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST_A),
            ttl: secs(30),
        };
        let rpc = orders.submit_control(refresh).unwrap();
        let got = receipts(&log, &[rpc]).await;
        assert_eq!(got, [Err(NotSentReason::Unsupported)]);
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
        rpc
    };
    let (run, rpc) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    drop(session);
    writer.close().unwrap();
    let mut contexts = Vec::new();
    for record in JournalReader::open(&root, SHARD).unwrap() {
        if let Record::EncodeCtx { rpc, .. } = record.unwrap() {
            contexts.push(rpc);
        }
    }
    assert!(contexts.contains(&Some(RpcId(1))), "{contexts:?}");
    assert!(!contexts.contains(&Some(rpc)), "{contexts:?}");
}

// ---------------------------------------------------------------------------------------------
// One timer for the whole account (FBC-a9ll, decision 0196).
// ---------------------------------------------------------------------------------------------

/// The name the account's leases and authorities are under.
const DESK: &str = "desk";

/// A lease directory of the test's own, holding the lease on [`DESK`] of the toy at will.
struct Leases(PathBuf);

impl Leases {
    fn new(name: &str) -> Leases {
        let dir = fresh_dir(name);
        std::fs::create_dir_all(&dir).unwrap();
        Leases(dir)
    }

    /// The lease on `account` on `venue`, taken now.
    fn on(&self, venue: &str, account: &str) -> Result<AccountLease, NamedLeaseError> {
        AccountLease::acquire(&self.0, venue, account)
    }

    /// The lease on [`DESK`], taken now.
    fn take(&self) -> Result<AccountLease, NamedLeaseError> {
        self.on("TOY-DEAD-MAN", DESK)
    }

    /// Whether another holds the lease on [`DESK`].
    fn held(&self) -> bool {
        match self.take() {
            Ok(_) => false,
            Err(NamedLeaseError::Held { .. }) => true,
            Err(other) => panic!("{other}"),
        }
    }
}

/// The owner's authority for the whole of [`ACCT`], [`DESK`], its session trading `markets`.
fn whole(markets: &[InstrumentId]) -> DeadManAuthority {
    let markets = markets.iter().copied();
    DeadManAuthority::for_account(ACCT, "TOY-DEAD-MAN", DESK, markets)
}

/// [`config`] with `dead_man`, for the whole account, trading `markets`, holding `lease`.
fn whole_config(
    venue: &'static DeadManToy,
    url: &str,
    dead_man: DeadManSettings,
    markets: &[InstrumentId],
    lease: Option<AccountLease>,
) -> ExecSessionConfig {
    let mut config = config(venue, url, Some(dead_man), Some(whole(markets)));
    config.dead_man_lease = lease;
    config
}

/// In a state that holds every market: a place, a batch and an amend `oms` authorizes, each to
/// be reported held, and a cancel, which is written.
async fn held_in(orders: &ExecOrders, oms: &mut Oms, peer: &mut Peer) -> [RpcId; 3] {
    assert!(!orders.may_place_on(INST_A) && !orders.may_place_on(INST_B));
    let held = [oms.place(), oms.batch(2), oms.amend()].map(|auth| orders.submit(auth).unwrap());
    let cancel = orders.submit(oms.cancel()).unwrap();
    let written = peer.recv().await;
    assert!(is(&written, "cancel", cancel), "{written}");
    held
}

/// The first two states of an epoch: until its resync has ended nothing is refreshed, and until
/// its one first refresh is accepted no market takes a place, a batch or an amend, a cancel
/// written in each. One refresh is written, naming the account, whatever markets the session
/// trades, and its acceptance opens every one. A consumer's own refresh of it is
/// `NotSent(Unsupported)`.
#[tokio::test(start_paused = true)]
async fn no_market_takes_a_place_before_the_accounts_first_refresh_is_accepted() {
    let thaw = freeze();
    let leases = Leases::new("account-first");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        advance(secs(20)).await;
        churn().await;
        assert!(peer.quiet());
        let early = held_in(&orders, &mut oms, &mut peer).await;
        resynced(&peer, &wm, &[]);
        let first = refresh(&mut peer).await;
        assert_eq!((first.sym.as_str(), first.ttl), ("account", 30_000));
        churn().await;
        assert!(peer.quiet());
        let mut again = Oms::armed();
        let late = held_in(&orders, &mut again, &mut peer).await;
        let got = receipts(&log, &[early, late].concat()).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected); 6]);
        let own = ControlCommand::RefreshDeadMan {
            timer: DeadManTimer::Account,
            ttl: secs(30),
        };
        let own = orders.submit_control(own).unwrap();
        let got = receipts(&log, &[own]).await;
        assert_eq!(got, [Err(NotSentReason::Unsupported)]);
        assert!(peer.quiet());
        accept(&peer, first.rpc);
        settle(|| orders.may_place()).await;
        assert!(orders.may_place_on(INST_A) && orders.may_place_on(INST_B));
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 1);
    assert_eq!(venue.refreshes()[0].0, DeadManTimer::Account);
    let c = session.counters();
    assert_eq!((c.unready_refusals, c.margin_refusals), (6, 0));
}

/// The end of an epoch's protection: refreshes refused, unanswered and answered past their
/// deadline each leave the first's end standing, counted from that refresh's start, so from the
/// margin before it no market takes a place, a cancel still written; at the end itself the epoch
/// ends, the cancel waiting written first, and the venue's timer cancels what rests on every
/// market. The next epoch holds every market until its own first refresh is accepted.
#[tokio::test(start_paused = true)]
async fn the_accounts_margin_holds_every_market_and_its_protections_end_ends_the_epoch() {
    let thaw = freeze();
    let leases = Leases::new("account-lapse");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let resting = [oms.resting, cid()];
    let script = async move {
        let mut timers = Timers::default();
        let [a, b] = resting;
        let on_b = venue_cancel(b, "V-8").replace("TOYA", "TOYB");
        let rest = vec![venue_cancel(a, "V-1"), on_b.clone()];
        timers.resting.insert("account".to_owned(), rest);
        let mut peer = server.accept().await;
        let wm = login(&mut peer).await;
        let start = Instant::now();
        resynced(&peer, &wm, &[]);
        let first = refresh(&mut peer).await;
        advance(secs(3)).await;
        // The venue counts from when it received it, never earlier than the session's start.
        timers.accept(&peer, &first);
        settle(|| orders.may_place()).await;
        advance_to(start + secs(10)).await;
        let second = refresh(&mut peer).await;
        refuse(&peer, second.rpc);
        advance_to(start + secs(20)).await;
        let third = refresh(&mut peer).await;
        advance_to(start + ms(24_900)).await;
        assert!(orders.may_place_on(INST_A) && orders.may_place_on(INST_B));
        let place = orders.submit(oms.place()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "place", place), "{written}");
        advance_to(start + secs(25)).await;
        // Its deadline handed on, it is accepted too late to count.
        settle(|| answered(&log, third.rpc)).await;
        accept(&peer, third.rpc);
        churn().await;
        let held = held_in(&orders, &mut oms, &mut peer).await;
        let got = receipts(&log, &held).await;
        assert_eq!(got, [Err(NotSentReason::Disconnected); 3]);
        assert!(peer.quiet());
        advance_to(start + ms(29_900)).await;
        assert_eq!(epochs_ended(&log), 0);
        let last = orders.submit(oms.cancel_amendable()).unwrap();
        advance(ms(100)).await;
        let written = peer.recv().await;
        assert!(is(&written, "cancel", last), "{written}");
        assert_eq!(peer.next().await, None);
        assert_eq!(epochs_ended(&log), 1);

        let mut next = reconnected(&mut server).await;
        let wm = login(&mut next).await;
        advance_to(start + secs(33)).await;
        assert_eq!(timers.fire(&next), ["account"]);
        let cancelled = |log: &Log, inst| {
            let by_venue = VenueOrderState::Canceled(CancelReason::Venue);
            let of = |h: &Heard| {
                matches!(h, Heard::Event(ExecEvent::Order(u))
                    if u.state == by_venue && u.inst == inst)
            };
            log.borrow().iter().any(of)
        };
        settle(|| cancelled(&log, INST_A) && cancelled(&log, INST_B)).await;
        resynced(&next, &wm, &[]);
        let again = refresh(&mut next).await;
        churn().await;
        assert!(next.quiet() && !orders.may_place());
        accept(&next, again.rpc);
        settle(|| orders.may_place()).await;
        assert!(orders.may_place_on(INST_A) && orders.may_place_on(INST_B));
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let c = session.counters();
    assert_eq!((c.dead_man_lapses, c.margin_refusals), (1, 3));
    assert_eq!((c.arm_failures, venue.refreshes().len()), (0, 4));
    assert_eq!(keep.log.causes.of(CONN)[0], EndCause::DeadManLapsed);
}

/// One refresh is in flight for the account, whatever markets the session trades: with the
/// interval equal to the toy's request deadline, the next is asked only once the codec has been
/// handed the last one's.
#[tokio::test(start_paused = true)]
async fn one_refresh_is_in_flight_for_the_account() {
    let thaw = freeze();
    let leases = Leases::new("account-in-flight");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let dead_man = settings(secs(15), secs(5), secs(5));
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), dead_man, &[INST_A, INST_B], lease);
    let (mut session, control, orders, _keep) = keep_session(config);
    let mut oms = Oms::armed();
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        advance_to(start + secs(5)).await;
        refresh(&mut peer).await;
        advance_to(start + secs(7)).await;
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        assert!(peer.quiet());
        advance_to(start + secs(10)).await;
        refresh(&mut peer).await;
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let of = |call: &Call| match call {
        Call::Encode(VenueCommand::RefreshDeadMan { timer, .. }, _) => Some(Some(*timer)),
        Call::Timeout(_) => Some(None),
        _ => None,
    };
    let calls: Vec<Option<DeadManTimer>> = venue.calls().iter().filter_map(of).collect();
    let refreshed = Some(DeadManTimer::Account);
    assert_eq!(calls[..4], [refreshed, refreshed, None, refreshed]);
}

/// A first refresh of the account refused, and one unanswered at its deadline, each end the epoch
/// as a failed arm does, no market having taken a place.
#[tokio::test(start_paused = true)]
async fn the_accounts_first_refresh_refused_or_unanswered_ends_the_epoch() {
    let thaw = freeze();
    let leases = Leases::new("account-refused");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
    let (mut session, control, orders, keep) = keep_session(config);
    let script = async move {
        let mut peer = server.accept().await;
        for refused in [true, false] {
            let wm = login(&mut peer).await;
            resynced(&peer, &wm, &[]);
            let first = refresh(&mut peer).await;
            match refused {
                true => refuse(&peer, first.rpc),
                false => advance(secs(5)).await,
            }
            assert_eq!(peer.next().await, None);
            assert!(!orders.may_place());
            peer = reconnected(&mut server).await;
        }
        login(&mut peer).await;
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().arm_failures, 2);
    let told = keep.log.causes.of(CONN);
    assert_eq!(told[..2], [EndCause::ArmFailed, EndCause::ArmFailed]);
}

/// Connections that drop before their resync ends renew nothing, so the venue's timer fires at
/// the first refresh's end and cancels what rests on every market.
#[tokio::test(start_paused = true)]
async fn a_connection_that_keeps_dropping_never_renews_the_accounts_timer() {
    let thaw = freeze();
    let leases = Leases::new("account-drops");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let leases = &leases;
    let script = async move {
        let mut timers = Timers::default();
        let rest = vec![venue_cancel(cid(), "V-1")];
        timers.resting.insert("account".to_owned(), rest);
        let mut peer = server.accept().await;
        let start = Instant::now();
        let first = ready(&mut peer, &orders, 1, &[]).await;
        timers.accept(&peer, &first[0]);
        peer.drop_conn();
        loop {
            let mut next = reconnected(&mut server).await;
            login(&mut next).await;
            assert!(leases.held(), "given up as an epoch dropped");
            advance(secs(8)).await;
            churn().await;
            assert!(next.quiet() && !orders.may_place());
            if timers.fire(&next).is_empty() {
                next.drop_conn();
                continue;
            }
            assert!(Instant::now() >= start + secs(30));
            settle(|| venue_cancelled(&log)).await;
            drop(control);
            while next.next().await.is_some() {}
            break;
        }
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(venue.refreshes().len(), 1);
}

/// A stop and a drain asked as the next refresh comes due: the session writes no refresh and
/// nothing that stops the timer, which runs out by itself.
#[tokio::test(start_paused = true)]
async fn a_stop_and_a_drain_neither_refresh_nor_stop_the_accounts_timer() {
    for (name, drains) in [("account-stop", false), ("account-drain", true)] {
        let thaw = freeze();
        let leases = Leases::new(name);
        let mut server = Stub::start().await;
        let venue = DeadManToy::whole();
        let lease = Some(leases.take().unwrap());
        let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
        let (mut session, control, orders, keep) = keep_session(config);
        let script = async move {
            let mut peer = server.accept().await;
            let start = Instant::now();
            ready(&mut peer, &orders, 1, &[]).await;
            advance_to(start + ms(9_900)).await;
            let control = match drains {
                true => {
                    control.drain_then_stop(DrainBound::new(secs(1)).unwrap());
                    Some(control)
                }
                false => {
                    drop(control);
                    None
                }
            };
            advance(ms(200)).await;
            assert_eq!(peer.next().await, None, "{name}");
            control
        };
        let (run, _control) = tokio::join!(session.run(), script);
        run.unwrap();
        drop(thaw);
        assert_eq!(venue.refreshes().len(), 1, "{name}");
        let cause = match drains {
            true => EndCause::Drained,
            false => EndCause::Stopped,
        };
        assert_eq!(keep.log.causes.of(CONN), [cause], "{name}");
    }
}

/// Item 6: an order of ours a resync shows on a market the session does not trade, which each
/// refresh keeps resting, is told as unprotected once the epoch places; the listed market places,
/// and a place on the other is `NotSent(Unencodable)`, a cancel there written.
#[tokio::test(start_paused = true)]
async fn an_order_on_a_market_the_account_session_does_not_list_is_told_as_unprotected() {
    let thaw = freeze();
    let leases = Leases::new("account-unlisted");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_B], lease);
    let (mut session, control, orders, keep) = keep_session(config);
    let log = Rc::clone(&keep.log);
    let mut oms = Oms::armed();
    let (listed, unlisted) = (cid(), oms.resting);
    let script = async move {
        let mut peer = server.accept().await;
        let rows = [
            row(listed, "V-7", "TOYB-PERP"),
            row(unlisted, "V-1", "TOYA-PERP"),
        ];
        let first = ready(&mut peer, &orders, 1, &rows).await;
        assert_eq!(first[0].sym, "account");
        let told: Vec<Vec<String>> = log
            .borrow()
            .iter()
            .filter_map(|h| match h {
                Heard::Unprotected(o) => Some(o.iter().map(|o| o.vid.as_str().into()).collect()),
                _ => None,
            })
            .collect();
        assert_eq!(told, [["V-1"]]);
        assert!(orders.may_place_on(INST_B) && !orders.may_place_on(INST_A));
        let place = orders.submit(oms.place()).unwrap();
        let cancel = orders.submit(oms.cancel()).unwrap();
        let written = peer.recv().await;
        assert!(is(&written, "cancel", cancel), "{written}");
        let got = receipts(&log, &[place]).await;
        assert_eq!(got, [Err(NotSentReason::Unencodable)]);
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
}

/// Items 4 and 5: each construction refused by its name, with nothing planned: no authority, one
/// that names markets, one for another account or on another venue, a venue whose nonces are per
/// account, no lease, as a second session for a held account has none to give, and a lease on
/// another account or venue; and, on a venue with a timer for each market, an authority for the
/// account and an account's lease. A refused session keeps no lease.
#[test]
fn an_account_session_is_refused_by_name_without_its_authority_and_its_lease() {
    let leases = Leases::new("account-refusals");
    let venue = DeadManToy::whole();
    let url = "ws://127.0.0.1:1/exec";
    let given = |authority: Option<DeadManAuthority>, lease: Option<AccountLease>| {
        let mut config = config(venue, url, Some(usual()), authority);
        config.dead_man_lease = lease;
        config
    };
    let ours = || Some(whole(&[INST_A]));
    let another = DeadManAuthority::for_account(AccountKey::new(9), "TOY-DEAD-MAN", DESK, [INST_A]);
    let elsewhere = DeadManAuthority::for_account(ACCT, "ANOTHER-VENUE", DESK, [INST_A]);
    for (authority, why) in [
        (None, DeadManRefusal::NoAuthority),
        (Some(authority(&[INST_A])), DeadManRefusal::NamesMarkets),
        (Some(another), DeadManRefusal::OtherAccount),
        (Some(elsewhere), DeadManRefusal::OtherVenue),
        (Some(whole(&[])), DeadManRefusal::NoMarket),
    ] {
        let refusal = refused(venue, given(authority, Some(leases.take().unwrap())));
        assert_eq!(refusal, ExecSessionError::DeadMan(why));
        assert!(!leases.held(), "{why:?}");
    }
    let refusal = refused(venue, given(ours(), None));
    assert_eq!(refusal, ExecSessionError::DeadMan(DeadManRefusal::NoLease));
    for (on, name) in [("TOY-DEAD-MAN", "another"), ("ANOTHER-VENUE", DESK)] {
        let lease = Some(leases.on(on, name).unwrap());
        let refusal = refused(venue, given(ours(), lease));
        assert_eq!(
            refusal,
            ExecSessionError::DeadMan(DeadManRefusal::OtherLease)
        );
    }

    let per_account: &'static DeadManToy = Box::leak(Box::new(DeadManToy {
        whole: true,
        nonces: Some(NonceScope::PerAccountMonotonic),
        ..DeadManToy::default()
    }));
    let lease = Some(leases.take().unwrap());
    let refusal = refused(
        per_account,
        whole_config(per_account, url, usual(), &[INST_A], lease),
    );
    let why = DeadManRefusal::AccountNonces;
    assert_eq!(refusal, ExecSessionError::DeadMan(why));

    let each = DeadManToy::leak();
    let refusal = refused(each, whole_config(each, url, usual(), &[INST_A], None));
    let why = DeadManRefusal::NamesAccount;
    assert_eq!(refusal, ExecSessionError::DeadMan(why));
    let mut config = usual_config(each, url);
    config.dead_man_lease = Some(leases.take().unwrap());
    let why = DeadManRefusal::LeaseNotTaken;
    assert_eq!(refused(each, config), ExecSessionError::DeadMan(why));
}

/// Item 4: the session holds the account's lease until it is itself dropped, so none can be taken
/// for a second: built and never run; while it runs; once its run was dropped mid-epoch; once its
/// run has returned; and, on a shard host, as a member never polled, as one polled, its run
/// dropped, and once the host's run has returned. Dropped, each gives it up.
#[tokio::test(start_paused = true)]
async fn a_session_holds_the_accounts_lease_until_it_is_dropped() {
    let thaw = freeze();
    let leases = Leases::new("account-lease");
    let venue = DeadManToy::whole();
    let build = |url: &str| {
        let lease = Some(leases.take().unwrap());
        let config = whole_config(venue, url, usual(), &[INST_A], lease);
        let host = ShardHost::new(config.clock.clone());
        let (session, control, orders, _keep) = keep_session(config);
        (session, control, orders, host)
    };
    // Built, and never run.
    let (session, _control, _orders, _host) = build("ws://127.0.0.1:1/exec");
    assert!(leases.held());
    assert!(matches!(leases.take(), Err(NamedLeaseError::Held { .. })));
    drop(session);
    assert!(!leases.held());

    for hosted in [false, true] {
        let mut server = Stub::start().await;
        let (mut session, control, orders, mut host) = build(&server.url());
        let mut decide = |_: &[InstrumentId], _: &mut Ladder| {};
        // A run dropped before its first poll, then one dropped in an epoch that places.
        for polled in [false, true] {
            let script = async {
                let mut peer = server.accept().await;
                ready(&mut peer, &orders, 1, &[]).await;
                assert!(leases.held());
            };
            if hosted {
                let run = host.run(vec![Member::exec(&mut session)], &mut decide);
                drop_run(run, polled.then_some(script)).await;
            } else {
                drop_run(session.run(), polled.then_some(script)).await;
            }
            assert!(leases.held(), "hosted {hosted}, polled {polled}");
        }
        drop(control);
        drop((host, session));
        assert!(!leases.held(), "hosted {hosted}");

        // A run that returned, its session kept.
        let mut server = Stub::start().await;
        let (mut session, control, orders, mut host) = build(&server.url());
        let script = async {
            let mut peer = server.accept().await;
            ready(&mut peer, &orders, 1, &[]).await;
            drop(control);
            while peer.next().await.is_some() {}
        };
        if hosted {
            let members = vec![Member::exec(&mut session)];
            let (run, ()) = tokio::join!(host.run(members, &mut decide), script);
            run.unwrap();
        } else {
            let (run, ()) = tokio::join!(session.run(), script);
            run.unwrap();
        }
        assert!(leases.held(), "hosted {hosted}");
        drop((host, session));
        assert!(!leases.held(), "hosted {hosted}");
    }
    drop(thaw);
}

/// Notes whether the account's lease is held as it is told an epoch's end and as it is dropped.
struct Last {
    leases: Rc<Leases>,
    held: Rc<RefCell<Vec<(&'static str, bool)>>>,
}

impl ExecHandler for Last {
    fn on_exec(&mut self, _: Envelope<ExecEvent>) {}

    fn on_epoch_end(&mut self, _: ConnKey) {
        self.held.borrow_mut().push(("told", self.leases.held()));
    }
}

impl Drop for Last {
    fn drop(&mut self) {
        self.held.borrow_mut().push(("dropped", self.leases.held()));
    }
}

/// A session dropped with an epoch its dropped run left open gives the lease up last: after its
/// handler is told that epoch's end, and after the handler itself is dropped.
#[tokio::test(start_paused = true)]
async fn the_accounts_lease_is_given_up_after_the_handler_is_told_and_dropped() {
    let thaw = freeze();
    let leases = Rc::new(Leases::new("account-lease-last"));
    let mut server = Stub::start().await;
    let lease = Some(leases.take().unwrap());
    let venue = DeadManToy::whole();
    let config = whole_config(venue, &server.url(), usual(), &[INST_A], lease);
    let held = Rc::new(RefCell::new(Vec::new()));
    let last = Last {
        leases: Rc::clone(&leases),
        held: Rc::clone(&held),
    };
    let (mut session, _control) = ExecSession::new(config, last).unwrap();
    let orders = session.orders();
    let script = async {
        let mut peer = server.accept().await;
        ready(&mut peer, &orders, 1, &[]).await;
    };
    drop_run(session.run(), Some(script)).await;
    assert!(held.borrow().is_empty());
    drop(session);
    assert_eq!(*held.borrow(), [("told", true), ("dropped", true)]);
    assert!(!leases.held());
    drop(thaw);
}

/// Polls `run` beside `script` until that ends, or not at all with none, then drops it.
async fn drop_run<T>(run: impl Future<Output = T>, script: Option<impl Future<Output = ()>>) {
    let mut run = pin!(run);
    if let Some(script) = script {
        tokio::select! {
            biased;
            () = script => {}
            _ = &mut run => panic!("the run ended"),
        }
    }
}

/// A journaled session of the account's (its first refresh accepted, a later one refused, a
/// lapse, and the next epoch's first) replays to the same events, every frame matched, given the
/// same settings and authority and no lease; a replay given an authority for markets is refused.
#[tokio::test(start_paused = true)]
async fn a_replay_of_an_account_sessions_journal_gives_the_same_events() {
    let thaw = freeze();
    let leases = Leases::new("account-replay-leases");
    let root = fresh_dir("account-replay");
    let mut server = Stub::start().await;
    let venue = DeadManToy::whole();
    let lease = Some(leases.take().unwrap());
    let config = whole_config(venue, &server.url(), usual(), &[INST_A, INST_B], lease);
    let cfg = config.cfg.clone();
    let (mut session, control, orders, keep) = keep_session(config);
    let writer = journaled(&mut session, &root);
    let log = Rc::clone(&keep.log);
    let script = async move {
        let mut peer = server.accept().await;
        let start = Instant::now();
        ready(&mut peer, &orders, 1, &[]).await;
        advance_to(start + secs(10)).await;
        let second = refresh(&mut peer).await;
        refuse(&peer, second.rpc);
        settle(|| answered(&log, second.rpc)).await;
        advance_to(start + secs(20)).await;
        refresh(&mut peer).await;
        advance_to(start + secs(30)).await;
        assert_eq!(peer.next().await, None);
        let mut next = reconnected(&mut server).await;
        ready(&mut next, &orders, 1, &[]).await;
        drop(control);
        while next.next().await.is_some() {}
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().dead_man_lapses, 1);
    let live = venue.calls();
    writer_closed(session, writer);

    let both = || Some(whole(&[INST_A, INST_B]));
    let config = replay_config(venue, cfg.clone(), Some(usual()), both());
    let (replay, again) = replayed_as(config, &root, |_| None);
    assert_eq!(events(&again), events(&keep.log));
    assert_eq!(venue.calls()[live.len()..], live[..]);
    let exact = replay.exact().unwrap();
    assert!(exact.is_exact() && exact.matched > 0, "{exact:?}");

    let markets = Some(authority(&[INST_A]));
    let config = replay_config(venue, cfg, Some(usual()), markets);
    let refusal = ExecReplay::new(config, Keep::of_a_replay()).err();
    let why = DeadManRefusal::NamesMarkets;
    assert_eq!(refusal, Some(ExecSessionError::DeadMan(why)));
}

/// Drops `session`, whose journal `writer` then closes.
fn writer_closed(session: ExecSession<Keep>, writer: WriterThread) {
    drop(session);
    writer.close().unwrap();
}
