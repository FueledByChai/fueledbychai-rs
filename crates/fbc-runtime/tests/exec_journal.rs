//! FBC-2pr's done line (decisions 0006, 0009, 0024, 0028, 0078): an order-entry session with a
//! journal records everything that crosses its boundary, in the order it happened. Two sessions
//! are journaled, read back and checked record by record: one of the conformance toy (an
//! authentication frame carrying its token in a redaction span, the venue's acknowledgement
//! echoing it, a ping, the session's cancel-on-disconnect arm and resync, and an order query
//! with its nonce), and one of fbc-core's `auth_toy` (a login over HTTP whose response carries
//! a token, a cookie and a key echoed in a header's name, a refresh timer that logs in again,
//! and a frame echoing a key), its `on_open` and `on_timer` given a nonce each. Each read-back
//! record holds its stamp, its frame's kind and spans, its request id or its context, and the
//! journal files hold none of the synthetic credentials, only their keyed hashes.
//!
//! What an order-entry stream brings is journaled under Safety, since it carries the acks and
//! fills 0006 reserves room for, and so are each epoch's opening and closing and every nonce; an
//! encode's context goes under its command's class (an adding order's Normal); the rest under
//! Normal. Error paths: a nonce source that reserves fewer than asked has what it did
//! reserve journaled and no context, and a run dropped mid-epoch has its epoch journaled closed
//! when the session drops.
//!
//! Every credential of the `auth_toy` session is synthetic and assembled at run time; the
//! conformance toy's token is its own synthetic constant. The expected hashes are computed with
//! `hmac` and `sha2` directly, not through the journal's own code.

mod armed_oms;
#[path = "../../fbc-core/tests/auth_toy/mod.rs"]
mod auth_toy;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use common::{Peer, ScriptedHttp, ScriptedWs};
use fbc_core::{
    AccountKey, AccountSummary, AssetKey, ConfigError, ConnKey, ConnState, CtxCall, DecodeError,
    DecodeScope, Effect, Effects, EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec,
    ExecEndpoint, ExecEvent, ExecSink, FieldSpec, Handshake, HttpFailure, HttpPlan, HttpResponse,
    HttpTag, Inbound, InboundSpans, InstrumentSpecDraft, MdCodec, NonceBlock, NonceSource,
    NotSentReason, OpKind, PathStamps, RateCharge, RawFrame, RpcCall, RpcId, Secrets, SpecTable,
    StreamId, SubmitOutcome, Subscription, SymbolError, TimerTag, TrafficClass, VenueCaps,
    VenueCommand, VenueConfig, VenueError, VenueFactory, WallNs, WireSlice, WireUrl,
};
use fbc_journal::{
    BLANK, ControlEvent, Entry, HeaderRec, JournalReader, JournalSink, JournalWriter,
    NonceSourceId, Opcode, QueueSink, Record, RecordRef, Recorded, RedactionKey, SinkConfig,
    SpanDigest, WriteRes, WsControl, journal_queue,
};
use fbc_oms::ControlCommand;
use fbc_runtime::{
    Connector, ExecControl, ExecOrders, ExecSession, ExecSessionConfig, ExecSessionError,
    IngestClock, Journal, ProxyConfig, RateLimiter, ReconnectPacing, RpcIds, SafetyReserve,
    WriteStall,
};
use hmac::{Hmac, Mac};
use sha2::Sha256;

const SHARD: u16 = 3;
/// The connection number the sessions stamp.
const CONN: u16 = 6;
/// The account the sessions trade.
const ACCT: AccountKey = AccountKey::new(9);
/// The number the consumer gives the sessions' nonce source in the journal: its own, not the
/// account's.
const SOURCE: NonceSourceId = NonceSourceId(41);
/// The order-entry endpoint's URL; required.
const URL: &str = "exec.url";
/// The `auth_toy` login's URL, the scripted HTTP server's.
const LOGIN: &str = "login.url";
/// How many nonces the `auth_toy` session's `on_open` and `on_timer` ask for.
const CALL_NONCES: &str = "call.nonces";
/// Any value: the `auth_toy` session's codec names a span past the end of every frame (a codec
/// defect).
const BAD_SPANS: &str = "bad.spans";
/// A frame the `auth_toy` session's codec panics redacting (a codec defect).
const PANIC_ON: &str = "panic.on";
/// Any value: the `auth_toy` session's codec drops the control in [`STOP`] as it redacts an
/// HTTP result, as a control dropped on another thread may be then.
const DROP_ON_HTTP: &str = "drop.on.http";
/// How many milliseconds the `auth_toy` session's arm waits for its answer; an hour by default.
const ARM_TIMEOUT_MS: &str = "arm.timeout.ms";
/// The conformance toy's acknowledgement of its authentication, echoing its token.
const AUTH_ACK: &str = "auth|ok=1|token=toy-session-token";

fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ---------------------------------------------------------------------------------------------
// The journal and what it holds.
// ---------------------------------------------------------------------------------------------

fn key_bytes() -> Vec<u8> {
    format!("SYNTHKEY-{}-order-entry-journal-test", "q4w").into_bytes()
}

fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&key_bytes()).unwrap())
}

/// HMAC-SHA-256 of `bytes` under the test key, computed without the journal.
fn hmac(bytes: &[u8]) -> SpanDigest {
    let mut mac = Hmac::<Sha256>::new_from_slice(&key_bytes()).unwrap();
    mac.update(bytes);
    SpanDigest(mac.finalize().into_bytes().into())
}

/// A synthetic credential: lower case, as an HTTP header name arrives, and free of `|`.
fn secret(what: &str) -> String {
    format!("synth{what}{}secret", "-x8n")
}

fn blank(n: usize) -> String {
    String::from_utf8(vec![BLANK; n]).unwrap()
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Every byte under `dir` as written, in path order, a closed segment decompressed.
fn written_bytes(dir: &Path) -> Vec<u8> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    paths.sort();
    let mut out = Vec::new();
    for path in paths {
        if path.is_dir() {
            out.extend(written_bytes(&path));
        } else if path.extension().is_some_and(|e| e == "zst") {
            out.extend(zstd::decode_all(fs::File::open(&path).unwrap()).unwrap());
        } else {
            out.extend(fs::read(&path).unwrap());
        }
    }
    out
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// The journal queue's sink, keeping each record it is offered with its class and the wall
/// time it is filed under.
struct Tee {
    queue: QueueSink,
    offered: Vec<(TrafficClass, Record)>,
    filed: Vec<WallNs>,
}

impl JournalSink for Tee {
    fn record(&mut self, class: TrafficClass, now: WallNs, record: &Record) -> Recorded {
        self.offered.push((class, record.clone()));
        self.filed.push(now);
        self.queue.record(class, now, record)
    }

    fn record_ref(&mut self, class: TrafficClass, now: WallNs, record: RecordRef<'_>) -> Recorded {
        self.offered.push((class, record.to_record()));
        self.filed.push(now);
        self.queue.record_ref(class, now, record)
    }

    fn omit(&mut self, class: TrafficClass, now: WallNs) -> Recorded {
        self.queue.omit(class, now)
    }
}

/// What a journaled run left: the records read back, every byte of the files, what the session
/// offered with its class, and how the run ended.
struct Run {
    entries: Vec<Entry>,
    files: Vec<u8>,
    offered: Vec<(TrafficClass, Record)>,
    /// The wall time each offered record was filed under.
    filed: Vec<WallNs>,
    /// Every event the handler heard, with the stamp it carried.
    stamped: Vec<(fbc_core::Stamp, ExecEvent)>,
    ended: Result<(), ExecSessionError>,
}

impl Run {
    /// The class each offered record matching `pick` was offered under.
    fn classes(&self, pick: impl Fn(&Record) -> bool) -> Vec<TrafficClass> {
        let offered = self.offered.iter().filter(|(_, r)| pick(r));
        offered.map(|(class, _)| *class).collect()
    }
}

/// The events the handler heard.
type Heard = Rc<RefCell<Vec<ExecEvent>>>;

/// What the session has offered its journal so far, as a test waits on it.
#[derive(Clone)]
struct Offered(Rc<RefCell<Tee>>);

impl Offered {
    /// Whether epoch `key` has been journaled closed.
    fn closed(&self, key: ConnKey) -> bool {
        let tee = self.0.borrow();
        tee.offered.iter().any(
            |(_, r)| matches!(r, Record::Control { ev: ControlEvent::Closed(k), .. } if *k == key),
        )
    }

    /// How many HTTP results have been journaled.
    fn answers(&self) -> usize {
        let tee = self.0.borrow();
        let answers = tee.offered.iter();
        answers
            .filter(|(_, r)| matches!(r, Record::HttpResult { .. }))
            .count()
    }
}

/// Runs a session built from `config` with a journal, while `play` drives the venue with the
/// session's orders, its control and what its handler hears, and reads back what it journaled.
async fn journaled<F, Fut>(name: &str, config: ExecSessionConfig, play: F) -> Run
where
    F: FnOnce(ExecOrders, ExecControl, Heard) -> Fut,
    Fut: Future<Output = ()>,
{
    let play = |orders, control, heard, _: Offered| play(orders, control, heard);
    journaled_seeing(name, config, play).await
}

/// [`journaled`], `play` also seeing what the session has offered its journal so far.
async fn journaled_seeing<F, Fut>(name: &str, config: ExecSessionConfig, play: F) -> Run
where
    F: FnOnce(ExecOrders, ExecControl, Heard, Offered) -> Fut,
    Fut: Future<Output = ()>,
{
    let root = fresh_dir(name);
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let tee = Rc::new(RefCell::new(Tee {
        queue,
        offered: Vec::new(),
        filed: Vec::new(),
    }));
    let heard = Heard::default();
    let keep = Rc::clone(&heard);
    let stamped = Rc::new(RefCell::new(Vec::new()));
    let keep_stamped = Rc::clone(&stamped);
    let handler = move |env: Envelope<ExecEvent>| {
        keep_stamped
            .borrow_mut()
            .push((env.stamp, env.body.clone()));
        keep.borrow_mut().push(env.body);
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    session.set_journal(Journal::new(tee.clone()));
    let orders = session.orders();
    let offered = Offered(Rc::clone(&tee));
    let (ended, ()) = tokio::join!(session.run(), play(orders, control, heard, offered));
    drop(session);
    writer.close().unwrap();
    let entries: Vec<Entry> = JournalReader::open(&root, SHARD)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    let files = written_bytes(&root);
    fs::remove_dir_all(&root).unwrap();
    let tee = Rc::try_unwrap(tee).ok().unwrap().into_inner();
    Run {
        entries,
        files,
        offered: tee.offered,
        filed: tee.filed,
        stamped: stamped.take(),
        ended,
    }
}

/// Waits, in real time, until `done`.
async fn until(done: impl Fn() -> bool) {
    for _ in 0..5_000 {
        if done() {
            return;
        }
        tokio::time::sleep(ms(2)).await;
    }
    panic!("never happened");
}

/// The next text frame from the client, past the pongs it answers the venue's pings with.
async fn recv_text(peer: &mut Peer) -> String {
    loop {
        let heard = peer.recv().await;
        if heard != "<pong>" {
            return heard;
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The venues: the conformance toy and the `auth_toy`, each on one order-entry endpoint.
// ---------------------------------------------------------------------------------------------

/// A venue declaring the conformance toy's caps, its one order-entry endpoint at [`URL`], and
/// building its codec with `codec`.
struct Venue {
    codec: fn(&VenueConfig) -> Box<dyn ExecCodec>,
}

impl Venue {
    fn leak(codec: fn(&VenueConfig) -> Box<dyn ExecCodec>) -> &'static Venue {
        Box::leak(Box::new(Venue { codec }))
    }
}

impl VenueFactory for Venue {
    fn id(&self) -> &'static str {
        "TOY-JOURNAL"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        &[]
    }

    fn caps(&self, _: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        Ok(exec_toy::caps())
    }

    fn parse_fbc_common_symbol(&self, _: &str) -> Result<AssetKey, SymbolError> {
        Err(SymbolError::NotCommonForm)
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

    /// Never built: nothing is planned for market data. The conformance toy's codec stands in.
    fn md_codec(&self, _: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(exec_toy::ToyMd::new(ep.stream))
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        Ok(vec![ExecEndpoint {
            stream: exec_toy::EXEC_STREAM,
            url: WireUrl::plain(cfg.get(URL).unwrap()),
            handshake: Handshake::NONE,
        }])
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        Some(Ok((self.codec)(cfg)))
    }

    fn test_connection(
        &self,
        _: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}

fn conformance_toy(_: &VenueConfig) -> Box<dyn ExecCodec> {
    Box::new(exec_toy::ToyExec::new(Box::new(exec_toy::ToySigner)))
}

fn auth_toy(cfg: &VenueConfig) -> Box<dyn ExecCodec> {
    Box::new(AuthWrap {
        login: cfg.get(LOGIN).unwrap().to_owned(),
        call_nonces: cfg.get(CALL_NONCES).unwrap().parse().unwrap(),
        bad_spans: cfg.get(BAD_SPANS).is_some(),
        panic_on: cfg.get(PANIC_ON).map(str::to_owned),
        drop_on_http: cfg.get(DROP_ON_HTTP).is_some(),
        arm_timeout: cfg
            .get(ARM_TIMEOUT_MS)
            .map_or(Duration::from_secs(3_600), |v| ms(v.parse().unwrap())),
    })
}

/// fbc-core's `auth_toy` as an order-entry session takes it: its login sent to the scripted
/// HTTP server, `call_nonces` nonces asked for its `on_open` and `on_timer`, and the session's
/// cancel-on-disconnect arm encoded as a `cod|rpc=<id>` frame (the toy encodes no command),
/// answered by nothing within the test.
struct AuthWrap {
    login: String,
    call_nonces: u16,
    bad_spans: bool,
    panic_on: Option<String>,
    drop_on_http: bool,
    arm_timeout: Duration,
}

thread_local! {
    /// The control the `auth_toy` session's codec drops as it redacts an HTTP result, with
    /// [`DROP_ON_HTTP`].
    static STOP: RefCell<Option<ExecControl>> = const { RefCell::new(None) };
    /// How many HTTP results the `auth_toy` session's codec was handed.
    static DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl AuthWrap {
    /// `fx` with every login sent to the scripted server.
    fn relocate(&self, mut fx: Effects, out: &mut Effects) {
        for effect in fx.take() {
            out.push(match effect {
                Effect::Http {
                    tag,
                    mut req,
                    rpc,
                    timeout,
                    class,
                    charge,
                } => {
                    req.url = WireUrl::plain(self.login.as_str());
                    Effect::Http {
                        tag,
                        req,
                        rpc,
                        timeout,
                        class,
                        charge,
                    }
                }
                other => other,
            });
        }
    }
}

impl ExecCodec for AuthWrap {
    fn nonces_for(&self, call: CtxCall) -> u16 {
        match call {
            CtxCall::Open(_) | CtxCall::Timer(_) => self.call_nonces,
            CtxCall::Resync => auth_toy::AuthToy.nonces_for(call),
        }
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        let mut asked = Effects::new();
        auth_toy::AuthToy.on_open(stream, ctx, &mut asked);
        self.relocate(asked, fx);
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
        if *cmd != VenueCommand::ArmCancelOnDisconnect(true) {
            return auth_toy::AuthToy.encode(cmd, rpc, specs, ctx, t, fx);
        }
        fx.push(Effect::Send {
            stream: auth_toy::EXEC_STREAM,
            frame: WireSlice::plain(format!("cod|rpc={}", rpc.0).into_bytes()),
            rpc: Some(RpcCall {
                id: rpc,
                timeout: self.arm_timeout,
            }),
            class: cmd.traffic_class(),
            charge: RateCharge::one(OpKind::Control, None),
        });
        Ok(EncodeReceipt::new())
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
        auth_toy::AuthToy.on_frame(stream, f, scope, specs, sink, fx)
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
        DECODED.with(|n| n.set(n.get() + 1));
        auth_toy::AuthToy.on_http(tag, resp, scope, specs, sink, fx)
    }

    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        let mut asked = Effects::new();
        auth_toy::AuthToy.on_timer(tag, ctx, &mut asked);
        self.relocate(asked, fx);
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        auth_toy::AuthToy.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        auth_toy::AuthToy.resync(ctx, fx);
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        match input {
            Inbound::Frame(f) if self.panic_on.as_deref().map(str::as_bytes) == Some(f.bytes()) => {
                panic!("the codec fails redacting")
            }
            Inbound::Frame(f) if self.bad_spans => {
                let past = u32::try_from(f.bytes().len()).unwrap() + 1;
                let span = 0..past;
                InboundSpans::frame(vec![span])
            }
            Inbound::Http(..) if self.drop_on_http => {
                drop(STOP.with(|stop| stop.borrow_mut().take()));
                auth_toy::AuthToy.redact_inbound(input)
            }
            _ => auth_toy::AuthToy.redact_inbound(input),
        }
    }
}

/// Nonces counted up from 100; with `short`, one fewer than asked. Each reservation takes
/// `delay` of wall time, as a source persisting its nonces might, and logs the wall time it
/// returned at.
#[derive(Default)]
struct Counting {
    short: bool,
    delay: Duration,
    returned: Arc<std::sync::Mutex<Vec<WallNs>>>,
    next: u64,
}

impl Counting {
    fn new() -> Counting {
        Counting {
            next: 100,
            ..Counting::default()
        }
    }
}

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        std::thread::sleep(self.delay);
        let len = len - u16::from(self.short);
        let block = NonceBlock::consecutive(self.next, len).unwrap();
        self.next += u64::from(len);
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        let now = WallNs(i64::try_from(since.unwrap().as_nanos()).unwrap());
        self.returned.lock().unwrap().push(now);
        block
    }
}

/// A session of `venue` at `url`, its venue configured with `cfg`, trading [`ACCT`], reconnecting
/// only after a minute.
fn config(
    venue: &'static Venue,
    url: &str,
    cfg: &[(&'static str, String)],
    nonces: Counting,
) -> ExecSessionConfig {
    let mut venue_cfg = VenueConfig::new();
    venue_cfg.insert(URL, url);
    for (k, v) in cfg {
        venue_cfg.insert(k, v);
    }
    let limits = venue.caps(&venue_cfg).unwrap().limits;
    let minute = Duration::from_secs(60);
    ExecSessionConfig {
        venue,
        cfg: venue_cfg,
        creds: Secrets::new(),
        acct: ACCT,
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: RpcIds::default(),
        ns: exec_toy::OWN_NS,
        specs: exec_toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(minute, minute, 100, minute * 10, ms(5_000)).unwrap(),
        clock: IngestClock::new(),
        nonces: Box::new(nonces),
        nonce_source: SOURCE,
        conn: CONN,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
        resync_deadline: fbc_runtime::ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 4096,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: fbc_runtime::ReservedBound::new(64, 64).unwrap(),
        in_flight: fbc_runtime::InFlight::new(fbc_runtime::ReservedBound::new(64, 64).unwrap()),
    }
}

// ---------------------------------------------------------------------------------------------
// What a record is, for the order checks.
// ---------------------------------------------------------------------------------------------

/// A record's kind, with what the order checks compare: an inbound frame's text as read back
/// (its spans blanked) and its span count, an outbound frame's text, kind and span count, a
/// write's result, a nonce, a context's request id and nonces, a timer's tag, an HTTP request's
/// tag and request id, an HTTP result's tag and status, a control frame's kind, a connection
/// change.
#[derive(Debug, PartialEq)]
enum Seen {
    In(String, usize),
    Out(String, Opcode, usize),
    Wrote(WriteRes),
    Nonce(u64),
    Ctx(Option<RpcId>, Vec<u64>),
    Timer(TimerTag),
    Ask(HttpTag, Option<RpcId>),
    Answer(HttpTag, u16),
    Ping,
    Close,
    Opened(ConnKey),
    Closed(ConnKey),
    TimedOut(RpcId),
}

fn seen(record: &Record) -> Seen {
    let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
    match record {
        Record::Inbound { bytes, redact, .. } => Seen::In(text(&bytes.0), redact.len()),
        Record::Outbound { opcode, frame, .. } => {
            Seen::Out(text(frame.bytes()), *opcode, frame.redactions().len())
        }
        Record::WriteResult { result, .. } => Seen::Wrote(*result),
        Record::Nonce { source, value } => {
            assert_eq!(*source, SOURCE);
            Seen::Nonce(*value)
        }
        Record::EncodeCtx { rpc, ctx } => Seen::Ctx(*rpc, ctx.nonces.as_slice().to_vec()),
        Record::Timer { tag, .. } => Seen::Timer(*tag),
        Record::HttpRequest { tag, rpc, .. } => Seen::Ask(*tag, *rpc),
        Record::HttpResult { tag, result, .. } => {
            Seen::Answer(*tag, result.as_ref().map_or(0, |r| r.status))
        }
        Record::InboundControl {
            frame: WsControl::Ping(_),
            ..
        } => Seen::Ping,
        Record::InboundControl {
            frame: WsControl::Close(_),
            ..
        } => Seen::Close,
        Record::Control {
            ev: ControlEvent::Opened(key),
            ..
        } => Seen::Opened(*key),
        Record::Control {
            ev: ControlEvent::Closed(key),
            ..
        } => Seen::Closed(*key),
        Record::RpcTimeout { rpc, .. } => Seen::TimedOut(*rpc),
        other => panic!("not expected here: {other:?}"),
    }
}

/// The stamp of each stamped record, in journal order.
fn stamps(entries: &[Entry]) -> Vec<fbc_core::Stamp> {
    let stamp = |e: &Entry| match &e.record {
        Record::Inbound { stamp, .. }
        | Record::InboundControl { stamp, .. }
        | Record::HttpResult { stamp, .. }
        | Record::Timer { stamp, .. }
        | Record::RpcTimeout { stamp, .. } => Some(*stamp),
        _ => None,
    };
    entries.iter().filter_map(stamp).collect()
}

/// An order query for venue order `V-1`: one item.
fn query() -> ControlCommand {
    let vid = exec_toy::with_scope(|scope| scope.venue_order_id("V-1")).unwrap();
    ControlCommand::Query(fbc_core::QueryOrder {
        target: fbc_core::OrderRef::Venue(vid),
        inst: exec_toy::INST_A,
        placement_nonce: None,
    })
}

fn is_resync_end(heard: &Heard) -> bool {
    heard.borrow().contains(&ExecEvent::ResyncEnd)
}

fn query_answered(heard: &Heard) -> bool {
    let answer = |ev: &ExecEvent| matches!(ev, ExecEvent::QueryResult(_));
    heard.borrow().iter().any(answer)
}

// ---------------------------------------------------------------------------------------------
// The done line.
// ---------------------------------------------------------------------------------------------

/// The conformance toy's session journals, in order: the epoch opening; `on_open`'s context and
/// the authentication frame it writes (text, its token in a span) with the write's result; the
/// venue's ping; its acknowledgement echoing the token (a span); the arm's nonce, context, frame
/// and write; the resync's context, frame and write; the venue's answers; the query's nonce,
/// context, frame and write; its answer; the epoch closing. Every stamped record carries the
/// next ingest sequence of the epoch. The toy's token is in no file, its keyed hash is. What the
/// stream brought is Safety, as are the epoch's opening and closing and every nonce; the ping
/// and the contexts of `on_open` and the resync are Normal; the arm's and the query's contexts
/// are their commands' class, Safety.
#[tokio::test]
async fn the_conformance_toys_order_entry_session_journals_what_crosses_it_in_order_with_no_credential()
 {
    let mut server = ScriptedWs::start().await;
    let venue = Venue::leak(conformance_toy);
    let config = config(venue, &server.url(), &[], Counting::new());
    let (arm, rpc) = (RpcId(1), RpcId(2));
    let run = journaled(
        "exec_journal_conformance",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            assert!(recv_text(&mut peer).await.starts_with("auth|ts="));
            peer.ping_with(b"hb");
            peer.send(AUTH_ACK);
            assert_eq!(
                recv_text(&mut peer).await,
                format!("cod|rpc={}|on=1", arm.0)
            );
            let resync = recv_text(&mut peer).await;
            let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
            peer.send(&format!("item|rpc={}|i=0|res=ok", arm.0));
            peer.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
            until(|| is_resync_end(&heard)).await;
            assert_eq!(orders.submit_control(query()).unwrap(), rpc);
            let queried = format!("query|rpc={}|vid=V-1|sym=TOYA-PERP", rpc.0);
            assert_eq!(recv_text(&mut peer).await, queried);
            peer.send(&format!("qres|rpc={}|found=0", rpc.0));
            until(|| query_answered(&heard)).await;
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();

    // No credential reaches a file; its keyed hash does.
    let token = exec_toy::TOY_TOKEN;
    assert!(
        !contains(&run.files, token.as_bytes()),
        "the token was written"
    );
    assert!(contains(&run.files, &hmac(token.as_bytes()).0));

    // Everything, in order, as read back.
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let Seen::Out(auth, ..) = &read[2] else {
        panic!("{read:#?}")
    };
    let ts: i64 = auth["auth|ts=".len()..]
        .split('|')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let Seen::Out(resync, ..) = &read[11] else {
        panic!("{read:#?}")
    };
    let wm = resync["resync|ts=".len()..].to_owned();
    let expected = [
        Seen::Opened(key(0)),
        Seen::Ctx(None, vec![]),
        Seen::Out(
            format!("auth|ts={ts}|token={}", blank(token.len())),
            Opcode::Text,
            1,
        ),
        Seen::Wrote(WriteRes::Written),
        Seen::Ping,
        Seen::In(format!("auth|ok=1|token={}", blank(token.len())), 1),
        Seen::Nonce(100),
        Seen::Ctx(Some(arm), vec![100]),
        Seen::Out(format!("cod|rpc={}|on=1", arm.0), Opcode::Text, 0),
        Seen::Wrote(WriteRes::Written),
        Seen::Ctx(None, vec![]),
        Seen::Out(format!("resync|ts={wm}"), Opcode::Text, 0),
        Seen::Wrote(WriteRes::Written),
        Seen::In(format!("item|rpc={}|i=0|res=ok", arm.0), 0),
        Seen::In(format!("rsbegin|wm={wm}"), 0),
        Seen::In("rsend".to_owned(), 0),
        Seen::Nonce(101),
        Seen::Ctx(Some(rpc), vec![101]),
        Seen::Out(
            format!("query|rpc={}|vid=V-1|sym=TOYA-PERP", rpc.0),
            Opcode::Text,
            0,
        ),
        Seen::Wrote(WriteRes::Written),
        Seen::In(format!("qres|rpc={}|found=0", rpc.0), 0),
        Seen::Closed(key(0)),
    ];
    assert_eq!(read, expected);

    // Each context holds the time its call was given; the toy put it in its frames.
    let ctxs: Vec<&EncodeCtx> = run
        .entries
        .iter()
        .filter_map(|e| match &e.record {
            Record::EncodeCtx { ctx, .. } => Some(ctx),
            _ => None,
        })
        .collect();
    assert_eq!(ctxs[0].wall, WallNs(ts));
    assert_eq!(ctxs[2].wall.0.to_string(), wm);

    // Every stamped record is of the epoch, at the next ingest sequence.
    let stamps = stamps(&run.entries);
    assert_eq!(stamps.len(), 6);
    for pair in stamps.windows(2) {
        assert_eq!(pair[1].ingest_seq, pair[0].ingest_seq + 1, "{stamps:?}");
    }
    assert!(stamps.iter().all(|s| s.conn == key(0)));

    // Classes: what the stream brought is Safety, as are the epoch's opening and closing, every
    // nonce, and the commands' contexts.
    let inbound = |r: &Record| matches!(r, Record::Inbound { .. });
    assert_eq!(run.classes(inbound), [TrafficClass::Safety; 5]);
    let ping = |r: &Record| matches!(r, Record::InboundControl { .. });
    assert_eq!(run.classes(ping), [TrafficClass::Normal]);
    let nonce = |r: &Record| matches!(r, Record::Nonce { .. });
    assert_eq!(run.classes(nonce), [TrafficClass::Safety; 2]);
    let encode = |r: &Record| matches!(r, Record::EncodeCtx { rpc: Some(_), .. });
    assert_eq!(run.classes(encode), [TrafficClass::Safety; 2]);
    let call = |r: &Record| matches!(r, Record::EncodeCtx { rpc: None, .. });
    assert_eq!(run.classes(call), [TrafficClass::Normal; 2]);
    let control = |r: &Record| matches!(r, Record::Control { .. });
    assert_eq!(run.classes(control), [TrafficClass::Safety; 2]);
}

/// The `auth_toy` session journals, in order: the epoch opening; `on_open`'s nonce and context
/// and the login request it asks for; the login's result, its token, cookie and echoed key
/// blanked; the arm's nonce, context, frame and write; the resync's context; the refresh
/// timer's firing, `on_timer`'s nonce and context and the second login with its result; the
/// venue's frame echoing a key (a span); the epoch closing. None of the synthetic credentials
/// is in a file; each keyed hash is. The login results are Safety, as everything the stream
/// brings, and so are the nonces `on_open` and `on_timer` reserve; the timer and those calls'
/// contexts are Normal.
#[tokio::test]
async fn the_auth_toys_order_entry_session_journals_its_logins_timer_nonces_and_contexts_with_no_credential()
 {
    let token = [secret("tokena"), secret("tokenb")];
    let cookie = secret("cookie");
    let echoed = format!("x-echo-{}", secret("name"));
    let echoed_value = secret("value");
    let in_frame = secret("frame");
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [(LOGIN, http.url("/auth")), (CALL_NONCES, "1".to_owned())];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let arm = RpcId(1);
    let first = format!("HTTP/1.1 200 OK\r\nSet-Cookie: {cookie}\r\n{echoed}: {echoed_value}");
    let bodies = [
        format!("auth|token={}|refresh=0", token[0]),
        format!("auth|token={}|refresh=3600", token[1]),
    ];
    let hello = format!("hello|key={in_frame}");
    let (live_bodies, live_hello) = (bodies.clone(), hello.clone());
    let run = journaled(
        "exec_journal_auth",
        config,
        |_, control, heard| async move {
            let mut peer = server.accept().await;
            http.request().await.answer(&first, &live_bodies[0]).await;
            assert_eq!(recv_text(&mut peer).await, format!("cod|rpc={}", arm.0));
            http.request()
                .await
                .answer("HTTP/1.1 200 OK", &live_bodies[1])
                .await;
            let authenticated = |heard: &Heard| {
                let state = ConnState::Authenticated;
                let auth = ExecEvent::Conn {
                    stream: auth_toy::EXEC_STREAM,
                    state,
                };
                heard.borrow().iter().filter(|ev| **ev == auth).count()
            };
            until(|| authenticated(&heard) == 2).await;
            peer.send(&live_hello);
            let open = ExecEvent::Conn {
                stream: auth_toy::EXEC_STREAM,
                state: ConnState::Open,
            };
            until(|| heard.borrow().contains(&open)).await;
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();

    // No credential reaches a file; each keyed hash does.
    let secrets = [
        &token[0],
        &token[1],
        &cookie,
        &echoed,
        &echoed_value,
        &in_frame,
    ];
    for leaked in secrets {
        assert!(
            !contains(&run.files, leaked.as_bytes()),
            "{leaked} was written"
        );
    }
    for hash in secrets.map(|s| hmac(s.as_bytes())) {
        assert!(contains(&run.files, &hash.0));
    }

    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let tag = auth_toy::AUTH_TAG;
    let expected = [
        Seen::Opened(key(0)),
        Seen::Nonce(100),
        Seen::Ctx(None, vec![100]),
        Seen::Ask(tag, None),
        Seen::Answer(tag, 200),
        Seen::Nonce(101),
        Seen::Ctx(Some(arm), vec![101]),
        Seen::Out(format!("cod|rpc={}", arm.0), Opcode::Text, 0),
        Seen::Wrote(WriteRes::Written),
        Seen::Ctx(None, vec![]),
        Seen::Timer(auth_toy::REFRESH_TAG),
        Seen::Nonce(102),
        Seen::Ctx(None, vec![102]),
        Seen::Ask(tag, None),
        Seen::Answer(tag, 200),
        Seen::In(format!("hello|key={}", blank(in_frame.len())), 1),
        Seen::Closed(key(0)),
    ];
    assert_eq!(read, expected);

    // The login results read back with what the codec named blanked, the rest verbatim.
    let results: Vec<&Entry> = run
        .entries
        .iter()
        .filter(|e| matches!(e.record, Record::HttpResult { .. }))
        .collect();
    let Record::HttpResult {
        result: Ok(resp), ..
    } = &results[0].record
    else {
        unreachable!()
    };
    let body = bodies[0].replace(&token[0], &blank(token[0].len()));
    assert_eq!(resp.body.0, body.as_bytes());
    assert_eq!(
        resp.headers[..2],
        [
            HeaderRec {
                name: "set-cookie".into(),
                value: blank(cookie.len()),
                redact: true,
                redact_name: false,
            },
            HeaderRec {
                name: blank(echoed.len()),
                value: blank(echoed_value.len()),
                redact: true,
                redact_name: true,
            },
        ]
    );
    // Every stamped record is of the epoch, at the next ingest sequence.
    let stamps = stamps(&run.entries);
    assert_eq!(stamps.len(), 4);
    for pair in stamps.windows(2) {
        assert_eq!(pair[1].ingest_seq, pair[0].ingest_seq + 1, "{stamps:?}");
    }
    let answers = |r: &Record| matches!(r, Record::HttpResult { .. });
    assert_eq!(run.classes(answers), [TrafficClass::Safety; 2]);
    let timer = |r: &Record| matches!(r, Record::Timer { .. });
    assert_eq!(run.classes(timer), [TrafficClass::Normal]);
    let call = |r: &Record| matches!(r, Record::EncodeCtx { rpc: None, .. });
    assert_eq!(run.classes(call), [TrafficClass::Normal; 3]);
    // Reviewer B RB-2pr-4 on PR #115: a call's nonces are Safety, so a restart reads them all.
    let nonce = |r: &Record| matches!(r, Record::Nonce { .. });
    assert_eq!(run.classes(nonce), [TrafficClass::Safety; 3]);
}

/// Reviewer B RB-2pr-10 on PR #115: an adding order, a post-only buy fbc-oms built and
/// authorized (`armed_oms`), splits its records across the classes. Its nonce is Safety, as every
/// nonce is, so a `Degraded` span keeps it; its context goes under its command's class, Normal,
/// as its frame does; the arm's nonce and context are both Safety.
#[tokio::test]
async fn an_adding_orders_nonce_is_journaled_under_safety_and_its_context_under_normal() {
    let mut server = ScriptedWs::start().await;
    let reserved = armed_oms::Reserved::default();
    let mut config = armed_oms::session_config(&server.url(), &reserved);
    config.nonce_source = SOURCE;
    let place = armed_oms::Oms::armed().place();
    let placed = Rc::new(std::cell::Cell::new(None));
    let keep = Rc::clone(&placed);
    let run = journaled(
        "exec_journal_adding_order",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            assert!(recv_text(&mut peer).await.starts_with("auth|ts="));
            peer.send(AUTH_ACK);
            assert_eq!(recv_text(&mut peer).await, "cod|rpc=1|on=1");
            let wm = armed_oms::watermark(&recv_text(&mut peer).await);
            peer.send("item|rpc=1|i=0|res=ok");
            peer.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
            until(|| is_resync_end(&heard)).await;
            assert!(orders.may_place());
            let rpc = orders.submit(place).unwrap();
            keep.set(Some(rpc));
            let written = recv_text(&mut peer).await;
            let prefix = format!("place|rpc={}|", rpc.0);
            assert!(written.starts_with(&prefix), "{written}");
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    let rpc = placed.get().unwrap();
    assert_eq!(*reserved.lock().unwrap(), [vec![0], vec![1]]);

    // The arm's and the place's nonces, in order, both Safety.
    let nonce = |r: &Record| matches!(r, Record::Nonce { .. });
    let offered = run.offered.iter().map(|(_, r)| r);
    let nonces: Vec<Seen> = offered.filter(|r| nonce(r)).map(seen).collect();
    assert_eq!(nonces, [Seen::Nonce(0), Seen::Nonce(1)]);
    assert_eq!(run.classes(nonce), [TrafficClass::Safety; 2]);
    // The arm's context is Safety; the place's, carrying its nonce, is Normal.
    let arm = |r: &Record| {
        matches!(
            r,
            Record::EncodeCtx {
                rpc: Some(RpcId(1)),
                ..
            }
        )
    };
    assert_eq!(run.classes(arm), [TrafficClass::Safety]);
    let adding = |r: &Record| matches!(r, Record::EncodeCtx { rpc: Some(id), .. } if *id == rpc);
    assert_eq!(run.classes(adding), [TrafficClass::Normal]);
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    assert!(read.contains(&Seen::Ctx(Some(rpc), vec![1])), "{read:#?}");
}

// ---------------------------------------------------------------------------------------------
// Error paths.
// ---------------------------------------------------------------------------------------------

/// A nonce source that reserves fewer nonces than `on_open` asks for has the ones it did
/// reserve journaled, each spent, and no context, since no call was made; the session ends with
/// the error, having sent nothing.
#[tokio::test]
async fn a_short_reservation_is_journaled_value_by_value_with_no_context() {
    let mut server = ScriptedWs::start().await;
    let http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [(LOGIN, http.url("/auth")), (CALL_NONCES, "3".to_owned())];
    let short = Counting {
        short: true,
        ..Counting::new()
    };
    let config = config(venue, &server.url(), &cfg, short);
    let run = journaled("exec_journal_short", config, |_, control, _| async move {
        let mut peer = server.accept().await;
        assert_eq!(peer.next().await, None);
        drop(control);
    })
    .await;
    let short = ExecSessionError::Nonces {
        asked: 3,
        reserved: 2,
    };
    assert_eq!(run.ended, Err(short));
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let expected = [
        Seen::Opened(key(0)),
        Seen::Nonce(100),
        Seen::Nonce(101),
        Seen::Closed(key(0)),
    ];
    assert_eq!(read, expected);
    assert_eq!(http.connections(), 0);
}

/// A run dropped while its epoch is connected leaves the epoch to be ended when the session
/// drops: it is journaled closed then, as the handler is told.
#[tokio::test]
async fn an_epoch_a_dropped_run_left_connected_is_journaled_closed_when_the_session_drops() {
    let mut server = ScriptedWs::start().await;
    let venue = Venue::leak(conformance_toy);
    let config = config(venue, &server.url(), &[], Counting::new());
    let root = fresh_dir("exec_journal_dropped_run");
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let queue = Rc::new(RefCell::new(queue));
    let ended = Rc::new(RefCell::new(Vec::new()));
    struct Ends(Rc<RefCell<Vec<ConnKey>>>);
    impl fbc_runtime::ExecHandler for Ends {
        fn on_exec(&mut self, _: Envelope<ExecEvent>) {}
        fn on_epoch_end(&mut self, key: ConnKey) {
            self.0.borrow_mut().push(key);
        }
    }
    let (mut session, _control) = ExecSession::new(config, Ends(Rc::clone(&ended))).unwrap();
    session.set_journal(Journal::new(queue));
    {
        let run = session.run();
        tokio::pin!(run);
        let accepted = async {
            let mut peer = server.accept().await;
            recv_text(&mut peer).await;
            peer
        };
        let _peer = tokio::select! {
            _ = &mut run => panic!("the run ended"),
            peer = accepted => peer,
        };
    }
    assert!(ended.borrow().is_empty());
    drop(session);
    assert_eq!(*ended.borrow(), [key(0)]);
    writer.close().unwrap();
    let entries: Vec<Entry> = JournalReader::open(&root, SHARD)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    fs::remove_dir_all(&root).unwrap();
    let last = entries.last().map(|e| seen(&e.record));
    assert_eq!(last, Some(Seen::Closed(key(0))));
    assert_eq!(seen(&entries[0].record), Seen::Opened(key(0)));
}

/// Codex P1 on PR #115: a frame waiting as the control drops is journaled, reaching no codec,
/// after the epoch's `Closed`, so replay, which feeds a closed epoch nothing, feeds it to no
/// codec either, as the market-data session journals it. The frame is in the session's socket
/// before the session runs again: the session's run is held unpolled while the server writes
/// it and the control drops.
#[tokio::test]
async fn a_frame_waiting_as_the_control_drops_is_journaled_after_the_epoch_closed() {
    let mut server = ScriptedWs::start().await;
    let venue = Venue::leak(conformance_toy);
    let config = config(venue, &server.url(), &[], Counting::new());
    let root = fresh_dir("exec_journal_stop_frame");
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let heard = Heard::default();
    let keep = Rc::clone(&heard);
    let handler = move |env: Envelope<ExecEvent>| keep.borrow_mut().push(env.body);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let late = "qres|rpc=99|found=0";
    let held = Rc::new(std::cell::Cell::new(false));
    let ended = {
        let run = session.run();
        tokio::pin!(run);
        let hold = Rc::clone(&held);
        // The run, not polled while `held` is set; `tokio::join!` polls it again on the task's
        // next wake once it is cleared.
        let gated = std::future::poll_fn(move |cx| {
            if hold.get() {
                return std::task::Poll::Pending;
            }
            run.as_mut().poll(cx)
        });
        let script = async move {
            let mut peer = server.accept().await;
            assert!(recv_text(&mut peer).await.starts_with("auth|ts="));
            held.set(true);
            peer.send(late);
            tokio::time::sleep(ms(100)).await;
            drop(control);
            held.set(false);
            while peer.next().await.is_some() {}
        };
        let (ended, ()) = tokio::join!(gated, script);
        ended
    };
    ended.unwrap();
    assert!(heard.borrow().is_empty());
    drop(session);
    writer.close().unwrap();
    let entries: Vec<Entry> = JournalReader::open(&root, SHARD)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    fs::remove_dir_all(&root).unwrap();
    let read: Vec<Seen> = entries.iter().map(|e| seen(&e.record)).collect();
    let tail = [Seen::Closed(key(0)), Seen::In(late.to_owned(), 0)];
    assert!(read.ends_with(&tail), "{read:#?}");
    let closed = |s: &&Seen| matches!(s, Seen::Closed(_));
    assert_eq!(read.iter().filter(closed).count(), 1, "{read:#?}");
}

/// Codex P2 on PR #115: an encode's context, and its nonces' filing time, come from the clock
/// once the source has reserved them, not before: a source that takes its time (persisting its
/// nonces) leaves the encode a time no earlier than its return.
#[tokio::test]
async fn an_encodes_context_is_timed_after_its_nonces_are_reserved() {
    let mut server = ScriptedWs::start().await;
    let venue = Venue::leak(conformance_toy);
    let slow = Counting {
        delay: ms(30),
        ..Counting::new()
    };
    let returned = Arc::clone(&slow.returned);
    let config = config(venue, &server.url(), &[], slow);
    let run = journaled(
        "exec_journal_slow_source",
        config,
        |_, control, _| async move {
            let mut peer = server.accept().await;
            assert!(recv_text(&mut peer).await.starts_with("auth|ts="));
            peer.send(AUTH_ACK);
            assert!(recv_text(&mut peer).await.starts_with("cod|rpc="));
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    let returned = returned.lock().unwrap().clone();
    let arm = run.entries.iter().find_map(|e| match &e.record {
        Record::EncodeCtx { rpc: Some(_), ctx } => Some(ctx.wall),
        _ => None,
    });
    assert_eq!(returned.len(), 1);
    assert!(arm.unwrap() >= returned[0], "{arm:?} before {returned:?}");
}

/// Codex P2 on PR #115: a codec whose spans do not fit what it named them in is counted, as on a
/// market-data session, and that frame is journaled with all of it hashed.
#[tokio::test]
async fn spans_that_do_not_fit_a_frame_are_counted_and_the_frame_is_hashed_whole() {
    let in_frame = secret("defect");
    let mut server = ScriptedWs::start().await;
    let http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [
        (LOGIN, http.url("/auth")),
        (CALL_NONCES, "0".to_owned()),
        (BAD_SPANS, "1".to_owned()),
    ];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let root = fresh_dir("exec_journal_bad_spans");
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let heard = Heard::default();
    let keep = Rc::clone(&heard);
    let handler = move |env: Envelope<ExecEvent>| keep.borrow_mut().push(env.body);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let hello = format!("hello|key={in_frame}");
    let script = async move {
        let mut peer = server.accept().await;
        peer.send(&hello);
        let open = ExecEvent::Conn {
            stream: auth_toy::EXEC_STREAM,
            state: ConnState::Open,
        };
        until(|| heard.borrow().contains(&open)).await;
        drop(control);
        while peer.next().await.is_some() {}
    };
    let (ended, ()) = tokio::join!(session.run(), script);
    ended.unwrap();
    assert_eq!(session.counters().refused_redactions, 1);
    drop(session);
    writer.close().unwrap();
    let files = written_bytes(&root);
    let entries: Vec<Entry> = JournalReader::open(&root, SHARD)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    fs::remove_dir_all(&root).unwrap();
    assert!(!contains(&files, in_frame.as_bytes()));
    let frame = entries.iter().find_map(|e| match &e.record {
        Record::Inbound { bytes, .. } => Some(bytes.0.clone()),
        _ => None,
    });
    let whole = format!("hello|key={in_frame}").len();
    assert_eq!(frame.unwrap(), blank(whole).into_bytes());
}

/// What a journal under `root` holds, read back once its writer is closed.
fn read_back(root: &Path) -> Vec<Seen> {
    let entries: Vec<Entry> = JournalReader::open(root, SHARD)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    entries.iter().map(|e| seen(&e.record)).collect()
}

/// A journal queue writing under a fresh `root`, and its writer.
fn queue_at(root: &Path) -> (QueueSink, fbc_journal::WriterThread) {
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(root, SHARD, redaction_key()).unwrap())
        .unwrap();
    (queue, writer)
}

/// Codex P2 r4213946637 on PR #115: a session dropped as a panic unwinds through it (its
/// handler panicked mid-epoch) still journals the epoch closed, best effort, though its handler
/// is not called.
#[test]
fn an_epoch_a_panic_unwinds_through_is_journaled_closed() {
    let root = fresh_dir("exec_journal_panic");
    let (queue, writer) = queue_at(&root);
    let queue = Rc::new(RefCell::new(queue));
    let journal = Journal::new(Rc::clone(&queue));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async {
            let mut server = ScriptedWs::start().await;
            let venue = Venue::leak(conformance_toy);
            let config = config(venue, &server.url(), &[], Counting::new());
            let handler = |_: Envelope<ExecEvent>| panic!("the handler fails");
            let (mut session, _control) = ExecSession::new(config, handler).unwrap();
            session.set_journal(journal);
            let script = async move {
                let mut peer = server.accept().await;
                recv_text(&mut peer).await;
                peer.send(AUTH_ACK);
                std::future::pending::<()>().await;
            };
            let _ = tokio::join!(session.run(), script);
        })
    }));
    assert!(unwound.is_err());
    drop(rt);
    drop(queue);
    writer.close().unwrap();
    let read = read_back(&root);
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(read.first(), Some(&Seen::Opened(key(0))));
    assert_eq!(read.last(), Some(&Seen::Closed(key(0))), "{read:#?}");
}

/// Codex P2 r4213946641 on PR #115: a journal set while a dropped run's epoch is still open
/// ends that epoch first, so its `Closed` goes to the journal its `Opened` is in, and the new
/// journal gets nothing of it.
#[tokio::test]
async fn a_journal_set_after_a_dropped_run_gets_none_of_its_epoch() {
    let mut server = ScriptedWs::start().await;
    let venue = Venue::leak(conformance_toy);
    let config = config(venue, &server.url(), &[], Counting::new());
    let (first, second) = (
        fresh_dir("exec_journal_first"),
        fresh_dir("exec_journal_second"),
    );
    let (queue, writer) = queue_at(&first);
    let (next, next_writer) = queue_at(&second);
    let ended = Rc::new(RefCell::new(Vec::new()));
    struct Ends(Rc<RefCell<Vec<ConnKey>>>);
    impl fbc_runtime::ExecHandler for Ends {
        fn on_exec(&mut self, _: Envelope<ExecEvent>) {}
        fn on_epoch_end(&mut self, key: ConnKey) {
            self.0.borrow_mut().push(key);
        }
    }
    let (mut session, _control) = ExecSession::new(config, Ends(Rc::clone(&ended))).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    {
        let run = session.run();
        tokio::pin!(run);
        let accepted = async {
            let mut peer = server.accept().await;
            recv_text(&mut peer).await;
            peer
        };
        let _peer = tokio::select! {
            _ = &mut run => panic!("the run ended"),
            peer = accepted => peer,
        };
    }
    session.set_journal(Journal::new(Rc::new(RefCell::new(next))));
    assert_eq!(*ended.borrow(), [key(0)]);
    drop(session);
    assert_eq!(*ended.borrow(), [key(0)]);
    writer.close().unwrap();
    next_writer.close().unwrap();
    let (read, read_next) = (read_back(&first), read_back(&second));
    fs::remove_dir_all(&first).unwrap();
    fs::remove_dir_all(&second).unwrap();
    assert_eq!(read.first(), Some(&Seen::Opened(key(0))));
    assert_eq!(read.last(), Some(&Seen::Closed(key(0))), "{read:#?}");
    assert!(read_next.is_empty(), "{read_next:#?}");
}

/// Codex P2 r4214053432 on PR #115: the nonces `on_open` asks for, and its context, are filed
/// under the time the source returned them at, so a source that takes its time across midnight
/// files them under the new day; and the context's own time is read then too, as an encode's
/// is, so the codec signs no stale time (Reviewer B RB-2pr-3).
#[tokio::test]
async fn a_calls_nonces_are_filed_after_they_are_reserved() {
    let mut server = ScriptedWs::start().await;
    let http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [(LOGIN, http.url("/auth")), (CALL_NONCES, "1".to_owned())];
    let slow = Counting {
        delay: ms(30),
        ..Counting::new()
    };
    let returned = Arc::clone(&slow.returned);
    let config = config(venue, &server.url(), &cfg, slow);
    let run = journaled(
        "exec_journal_slow_call",
        config,
        |_, control, _| async move {
            let _peer = server.accept().await;
            until(|| http.connections() == 1).await;
            drop(control);
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    let returned = returned.lock().unwrap()[0];
    let at = |pick: fn(&Record) -> bool| {
        let i = run.offered.iter().position(|(_, r)| pick(r)).unwrap();
        (run.filed[i], run.offered[i].1.clone())
    };
    let (nonce_filed, _) = at(|r| matches!(r, Record::Nonce { .. }));
    let (ctx_filed, ctx) = at(|r| matches!(r, Record::EncodeCtx { .. }));
    assert!(
        nonce_filed >= returned,
        "{nonce_filed:?} before {returned:?}"
    );
    assert!(ctx_filed >= returned, "{ctx_filed:?} before {returned:?}");
    let Record::EncodeCtx { ctx, .. } = ctx else {
        unreachable!()
    };
    assert!(ctx.wall >= returned, "{:?} before {returned:?}", ctx.wall);
}

/// Codex P1 r4215753453 on PR #115: an HTTP result the session took while the control stood
/// reaches the codec even when the control drops before it is handed on (here as the codec
/// redacts it, as a drop on another thread may come then). The stop is read once, where the
/// input is taken, so the journal, which holds the result in the open epoch before its
/// `Closed`, never shows the codec an input it was not handed live.
#[tokio::test]
async fn a_result_taken_before_the_control_drops_reaches_the_codec_before_the_epoch_closes() {
    let token = secret("takentoken");
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [
        (LOGIN, http.url("/auth")),
        (CALL_NONCES, "0".to_owned()),
        (DROP_ON_HTTP, "1".to_owned()),
    ];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let body = format!("auth|token={token}|refresh=3600");
    DECODED.with(|n| n.set(0));
    let run = journaled(
        "exec_journal_taken_http",
        config,
        |_, control, _| async move {
            STOP.with(|stop| *stop.borrow_mut() = Some(control));
            let mut peer = server.accept().await;
            http.request().await.answer("HTTP/1.1 200 OK", &body).await;
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    assert!(STOP.with(|stop| stop.borrow().is_none()));
    assert_eq!(DECODED.with(std::cell::Cell::get), 1);
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let answer = read.iter().position(|s| matches!(s, Seen::Answer(..)));
    let closed = read.iter().position(|s| *s == Seen::Closed(key(0)));
    assert!(answer.unwrap() < closed.unwrap(), "{read:#?}");
    assert!(!contains(&run.files, token.as_bytes()));
}

/// Codex P2 r4214053451 on PR #115, answered by P1 r4215070431: an HTTP result that comes back
/// after its epoch ended, while the session waits to reconnect, is hashed whole, all of its body
/// and every header, as a market-data session's is, although one codec serves every epoch: that
/// codec is never handed the result, and any call it took since the request may have changed
/// what its redaction names.
#[tokio::test]
async fn an_ended_epochs_http_result_is_hashed_whole_while_the_session_waits_to_reconnect() {
    let token = secret("staletoken");
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [(LOGIN, http.url("/auth")), (CALL_NONCES, "0".to_owned())];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let body = format!("auth|token={token}|refresh=3600");
    let live_body = body.clone();
    let run = journaled_seeing(
        "exec_journal_stale_http",
        config,
        |_, control, _, offered| async move {
            let peer = server.accept().await;
            let login = http.request().await;
            peer.drop_conn();
            // The epoch ends as the drop is read; the session then waits a minute to reconnect.
            until(|| offered.closed(key(0))).await;
            let answered = login.answer("HTTP/1.1 200 OK\r\nX-Toy: yes", &live_body);
            let _ = tokio::time::timeout(ms(500), answered).await;
            until(|| offered.answers() == 1).await;
            drop(control);
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    assert!(!contains(&run.files, token.as_bytes()));
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let closed = read.iter().position(|s| *s == Seen::Closed(key(0)));
    let answer = read.iter().position(|s| matches!(s, Seen::Answer(..)));
    assert!(closed < answer, "{read:#?}");
    let resp = run.entries.iter().find_map(|e| match &e.record {
        Record::HttpResult { result: Ok(r), .. } => Some(r.clone()),
        _ => None,
    });
    let resp = resp.unwrap();
    assert_eq!(resp.body.0, blank(body.len()).as_bytes());
    assert!(resp.headers.iter().all(|h| h.redact), "{:#?}", resp.headers);
}

/// Codex P1 r4214607580 on PR #115: once the one codec's `on_open` has run for a later epoch,
/// its state may no longer name what an ended epoch's result carries, so a result of an epoch
/// before the one the codec was last opened for is hashed whole.
#[tokio::test]
async fn an_ended_epochs_http_result_is_hashed_whole_once_the_codec_opened_a_later_epoch() {
    let token = secret("stalereopened");
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [(LOGIN, http.url("/auth")), (CALL_NONCES, "0".to_owned())];
    let quick = ReconnectPacing::new(ms(20), ms(20), 100, ms(60_000), ms(5_000)).unwrap();
    let config = ExecSessionConfig {
        pacing: quick,
        ..config(venue, &server.url(), &cfg, Counting::new())
    };
    let body = format!("auth|token={token}|refresh=3600");
    let live_body = body.clone();
    let run = journaled_seeing(
        "exec_journal_stale_reopened",
        config,
        |_, control, _, offered| async move {
            let first = server.accept().await;
            let login = http.request().await;
            first.drop_conn();
            // The next epoch opens and its `on_open` asks for its own login.
            let _second = server.accept().await;
            let _relogin = http.request().await;
            let answered = login.answer("HTTP/1.1 200 OK\r\nX-Toy: yes", &live_body);
            let _ = tokio::time::timeout(ms(500), answered).await;
            until(|| offered.answers() == 1).await;
            drop(control);
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    assert!(!contains(&run.files, token.as_bytes()));
    let resp = run.entries.iter().find_map(|e| match &e.record {
        Record::HttpResult {
            stamp,
            result: Ok(r),
            ..
        } if stamp.conn == key(0) => Some(r.clone()),
        _ => None,
    });
    let resp = resp.expect("epoch 0's login result is journaled");
    assert_eq!(resp.body.0, blank(body.len()).as_bytes());
    assert!(resp.headers.iter().all(|h| h.redact), "{:#?}", resp.headers);
}

/// Codex P1 r4214784284 on PR #115: a request's deadline that falls due while the session waits
/// to reconnect calls the codec's `on_rpc_timeout`, which may change the state its redaction
/// reads; an ended epoch's HTTP result that comes back after that is hashed whole.
#[tokio::test]
async fn an_ended_epochs_http_result_is_hashed_whole_once_a_deadline_reached_the_codec() {
    let body = stale_after_a_deadline("exec_journal_stale_timed_out", false).await;
    assert_eq!(body.0, blank(body.1).as_bytes());
}

/// Codex P1 r4215070431 on PR #115 (Reviewer B RB-2pr-7): so is one whose epoch was still
/// connected when the deadline reached the codec, here the arm's, which fails the epoch.
#[tokio::test]
async fn an_ended_epochs_http_result_is_hashed_whole_after_a_deadline_reached_the_connected_codec()
{
    let body = stale_after_a_deadline("exec_journal_stale_timed_out_connected", true).await;
    assert_eq!(body.0, blank(body.1).as_bytes());
}

/// Runs an `auth_toy` session whose first login asks to be refreshed at once and whose arm is
/// unanswered at its 300 ms deadline: with `connected`, the deadline falls due in the epoch and
/// fails it; else the venue drops the connection first and it falls due while the session waits
/// to reconnect. The refresh is answered once the epoch is journaled closed and the deadline
/// has reached the codec. Returns the refresh result's journaled body and the length of the one
/// sent, having checked that no credential is in the journal and every header is hashed.
async fn stale_after_a_deadline(name: &str, connected: bool) -> (Vec<u8>, usize) {
    let token = secret("staletimedout");
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    let cfg = [
        (LOGIN, http.url("/auth")),
        (CALL_NONCES, "0".to_owned()),
        (ARM_TIMEOUT_MS, "300".to_owned()),
    ];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let body = format!("auth|token={token}|refresh=3600");
    let live_body = body.clone();
    let run = journaled_seeing(name, config, |_, control, heard, offered| async move {
        let mut peer = server.accept().await;
        // A login that asks to be refreshed at once: its refresh waits unanswered.
        let first = "auth|token=tokenfirst|refresh=0";
        http.request().await.answer("HTTP/1.1 200 OK", first).await;
        assert_eq!(recv_text(&mut peer).await, "cod|rpc=1");
        let refresh = http.request().await;
        let unknown = ExecEvent::Outcome {
            rpc: RpcId(1),
            item: None,
            outcome: SubmitOutcome::Unknown,
        };
        if connected {
            until(|| heard.borrow().contains(&unknown)).await;
            until(|| offered.closed(key(0))).await;
        } else {
            peer.drop_conn();
            until(|| offered.closed(key(0))).await;
            until(|| heard.borrow().contains(&unknown)).await;
        }
        let answered = refresh.answer("HTTP/1.1 200 OK\r\nX-Toy: yes", &live_body);
        let _ = tokio::time::timeout(ms(500), answered).await;
        until(|| offered.answers() == 2).await;
        drop(control);
    })
    .await;
    run.ended.as_ref().unwrap();
    assert!(!contains(&run.files, token.as_bytes()));
    // The last result journaled is the refresh's, stamped under the ended epoch.
    let resp = run.entries.iter().rev().find_map(|e| match &e.record {
        Record::HttpResult {
            stamp,
            result: Ok(r),
            ..
        } => Some((stamp.conn, r.clone())),
        _ => None,
    });
    let (conn, resp) = resp.expect("the refresh's result is journaled");
    assert_eq!(conn, key(0));
    assert!(resp.headers.iter().all(|h| h.redact), "{:#?}", resp.headers);
    (resp.body.0, body.len())
}

/// Codex P2 r4214243083 on PR #115 (Reviewer A, Reviewer B RB-2pr-1): an epoch journaled closed
/// as the control drops stays closed once, when the codec panics redacting the frame waiting
/// then and the session is dropped as the panic unwinds.
#[test]
fn an_epoch_closed_at_a_stop_is_journaled_closed_once_when_redacting_a_waiting_frame_panics() {
    let root = fresh_dir("exec_journal_stop_panic");
    let (queue, writer) = queue_at(&root);
    let queue = Rc::new(RefCell::new(queue));
    let journal = Journal::new(Rc::clone(&queue));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let boom = "boom";
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async {
            let mut server = ScriptedWs::start().await;
            let http = ScriptedHttp::start().await;
            let venue = Venue::leak(auth_toy);
            let cfg = [
                (LOGIN, http.url("/auth")),
                (CALL_NONCES, "0".to_owned()),
                (PANIC_ON, boom.to_owned()),
            ];
            let config = config(venue, &server.url(), &cfg, Counting::new());
            let heard = Heard::default();
            let keep = Rc::clone(&heard);
            let handler = move |env: Envelope<ExecEvent>| keep.borrow_mut().push(env.body);
            let (mut session, control) = ExecSession::new(config, handler).unwrap();
            session.set_journal(journal);
            let held = Rc::new(std::cell::Cell::new(false));
            let run = session.run();
            tokio::pin!(run);
            let hold = Rc::clone(&held);
            // The run, not polled while `held` is set, so the frame waits as the control drops.
            let gated = std::future::poll_fn(move |cx| {
                if hold.get() {
                    return std::task::Poll::Pending;
                }
                run.as_mut().poll(cx)
            });
            let script = async move {
                let mut peer = server.accept().await;
                peer.send("hello|key=k");
                let open = ExecEvent::Conn {
                    stream: auth_toy::EXEC_STREAM,
                    state: ConnState::Open,
                };
                until(|| heard.borrow().contains(&open)).await;
                held.set(true);
                peer.send(boom);
                tokio::time::sleep(ms(100)).await;
                drop(control);
                held.set(false);
                while peer.next().await.is_some() {}
            };
            let _ = tokio::join!(gated, script);
        })
    }));
    let why = unwound.unwrap_err();
    assert_eq!(
        why.downcast_ref::<&str>(),
        Some(&"the codec fails redacting")
    );
    drop(rt);
    drop(queue);
    writer.close().unwrap();
    let read = read_back(&root);
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(read.first(), Some(&Seen::Opened(key(0))));
    assert_eq!(read.last(), Some(&Seen::Closed(key(0))), "{read:#?}");
    let closed = |s: &&Seen| matches!(s, Seen::Closed(_));
    assert_eq!(read.iter().filter(closed).count(), 1, "{read:#?}");
}

// ---------------------------------------------------------------------------------------------
// FBC-0hfl: a request deadline the session fires into `on_rpc_timeout` is a record.
// ---------------------------------------------------------------------------------------------

/// FBC-0hfl's done line, connected: the `auth_toy` session's arm, unanswered at its deadline,
/// is handed to the codec's `on_rpc_timeout` in its epoch, and the firing is journaled under
/// Safety, inside the epoch, naming the arm at the stamp its `Unknown` carried, with no gap in
/// the session's ingest sequences.
#[tokio::test]
async fn a_deadline_fired_while_connected_is_journaled_at_the_stamp_its_unknown_carried() {
    let run = deadline_fired("exec_journal_deadline_connected", true).await;
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let at = |want: Seen| read.iter().position(|s| *s == want).unwrap();
    let fired = at(Seen::TimedOut(RpcId(1)));
    assert!(at(Seen::Opened(key(0))) < fired, "{read:#?}");
    assert!(fired < at(Seen::Closed(key(0))), "{read:#?}");
    assert_eq!(fired_stamp(&run).conn, key(0));
}

/// FBC-0hfl's done line, waiting to reconnect: the venue drops the connection before the arm's
/// deadline, which falls due while the session waits to open the next epoch; the firing is
/// journaled after the dropped epoch's `Closed`, under the epoch the session waits to open, at
/// the stamp its `Unknown` carried, with no gap in the session's ingest sequences.
#[tokio::test]
async fn a_deadline_fired_while_waiting_to_reconnect_is_journaled_at_the_stamp_its_unknown_carried()
{
    let run = deadline_fired("exec_journal_deadline_between", false).await;
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let at = |want: Seen| read.iter().position(|s| *s == want).unwrap();
    let fired = at(Seen::TimedOut(RpcId(1)));
    assert!(at(Seen::Closed(key(0))) < fired, "{read:#?}");
    assert!(!read.contains(&Seen::Opened(key(1))), "{read:#?}");
    assert_eq!(fired_stamp(&run).conn, key(1));
}

/// FBC-0hfl's done line, the older format: a journal of format version 6, written before a
/// deadline firing was a record (`fixtures/journal/v6`), still reads, every record of it, with
/// the reader that reads the firings above.
#[test]
fn a_journal_of_the_previous_format_version_still_reads() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/journal/v6");
    let open = fs::read(root.join("20261003/1-000001.fbcj")).unwrap();
    assert_eq!(open[..4], fbc_journal::format::MAGIC);
    assert_eq!(u16::from_le_bytes([open[4], open[5]]), 6);
    const { assert!(fbc_journal::format::VERSION > 6) };
    let entries: Vec<Entry> = JournalReader::open(&root, 1)
        .unwrap()
        .entries()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(entries.len(), 27);
    let stale = |e: &Entry| {
        matches!(
            e.record,
            Record::WriteResult {
                result: WriteRes::NotSent(NotSentReason::StaleAuthorization),
                ..
            }
        )
    };
    assert_eq!(entries.iter().filter(|e| stale(e)).count(), 1);
    let fired = |e: &Entry| matches!(e.record, Record::RpcTimeout { .. });
    assert!(!entries.iter().any(fired));
}

/// The one deadline firing `run` journaled, having checked it names the arm at the stamp the
/// handler's `Unknown` for it carried, was offered under Safety filed under that stamp's wall
/// time, and that the run's stamped records' ingest sequences run on with no gap and no
/// `Degraded` marker to explain one.
fn fired_stamp(run: &Run) -> fbc_core::Stamp {
    let fired: Vec<(fbc_core::Stamp, RpcId)> = run
        .entries
        .iter()
        .filter_map(|e| match &e.record {
            Record::RpcTimeout { stamp, rpc } => Some((*stamp, *rpc)),
            _ => None,
        })
        .collect();
    let [(stamp, rpc)] = fired[..] else {
        panic!("one deadline firing: {fired:?}")
    };
    assert_eq!(rpc, RpcId(1));
    let unknown = ExecEvent::Outcome {
        rpc,
        item: None,
        outcome: SubmitOutcome::Unknown,
    };
    let carried: Vec<_> = run
        .stamped
        .iter()
        .filter(|(_, ev)| *ev == unknown)
        .collect();
    assert_eq!(carried.len(), 1, "{:?}", run.stamped);
    assert_eq!(carried[0].0, stamp);
    // Under Safety, filed under the stamp's wall time.
    let timed_out = |r: &Record| matches!(r, Record::RpcTimeout { .. });
    assert_eq!(run.classes(timed_out), [TrafficClass::Safety]);
    let offered = run.offered.iter().position(|(_, r)| timed_out(r)).unwrap();
    assert_eq!(run.filed[offered], stamp.recv_wall);
    // Every ingest sequence the session gave is journaled, in order, none marked dropped.
    let marker = |e: &Entry| matches!(e.record, Record::Marker(_));
    assert!(!run.entries.iter().any(marker));
    let stamps = stamps(&run.entries);
    assert!(stamps.len() >= 2, "{stamps:?}");
    for pair in stamps.windows(2) {
        assert_eq!(pair[1].ingest_seq, pair[0].ingest_seq + 1, "{stamps:?}");
    }
    stamp
}

/// Runs an `auth_toy` session whose login is answered and whose arm is unanswered at its
/// deadline: with `connected`, the deadline falls due in the epoch, which the arm's failure
/// then ends; else the venue drops the connection as the arm arrives and the deadline falls
/// due while the session waits a minute to reconnect. The control drops once the handler has
/// heard the arm `Unknown` and the epoch is journaled closed.
async fn deadline_fired(name: &str, connected: bool) -> Run {
    let mut server = ScriptedWs::start().await;
    let mut http = ScriptedHttp::start().await;
    let venue = Venue::leak(auth_toy);
    // Long enough that the drop is read before it, while the session waits to reconnect.
    let timeout = if connected { "300" } else { "1500" };
    let cfg = [
        (LOGIN, http.url("/auth")),
        (CALL_NONCES, "0".to_owned()),
        (ARM_TIMEOUT_MS, timeout.to_owned()),
    ];
    let config = config(venue, &server.url(), &cfg, Counting::new());
    let run = journaled_seeing(name, config, |_, control, heard, offered| async move {
        let mut peer = server.accept().await;
        let login = "auth|token=tokenfirst|refresh=3600";
        http.request().await.answer("HTTP/1.1 200 OK", login).await;
        assert_eq!(recv_text(&mut peer).await, "cod|rpc=1");
        if !connected {
            peer.drop_conn();
            until(|| offered.closed(key(0))).await;
        }
        let unknown = ExecEvent::Outcome {
            rpc: RpcId(1),
            item: None,
            outcome: SubmitOutcome::Unknown,
        };
        until(|| heard.borrow().contains(&unknown)).await;
        until(|| offered.closed(key(0))).await;
        drop(control);
    })
    .await;
    run.ended.as_ref().unwrap();
    run
}

// ---------------------------------------------------------------------------------------------
// FBC-3bq4: the production wall-clock nonce source in a session.
// ---------------------------------------------------------------------------------------------

/// A wall time, in microseconds since the Unix epoch, 2026-10-14T17:46:40Z.
const WALL_US: u64 = 1_792_000_000_000_000;
/// Hibachi's documented nonce window, as a consumer would pass it.
const NONCE_WINDOW: Duration = Duration::from_secs(15);
/// How far ahead of the next nonce each nonce lease ceiling reaches, as a consumer would pass it
/// (decision 0133).
const LEASE_SPAN: Duration = Duration::from_secs(2);
/// [`LEASE_SPAN`] in microseconds.
const LEASE_SPAN_US: u64 = 2_000_000;

/// The wall clock a `WallClockNonces` reads, set by the test: a read of a cleared clock panics,
/// so a replay run with it cleared proves it read no clock.
#[derive(Clone, Default)]
struct StubWall(Arc<std::sync::Mutex<Option<i64>>>);

impl StubWall {
    fn at_us(us: u64) -> StubWall {
        let wall = StubWall::default();
        wall.set_us(us);
        wall
    }

    fn set_us(&self, us: u64) {
        *self.0.lock().unwrap() = Some(i64::try_from(us).unwrap() * 1_000);
    }

    fn clear(&self) {
        *self.0.lock().unwrap() = None;
    }
}

impl fbc_runtime::WallClock for StubWall {
    fn now(&self) -> WallNs {
        WallNs(
            self.0
                .lock()
                .unwrap()
                .expect("the wall clock was read while cleared"),
        )
    }
}

/// A nonce lease store in memory, persisting each ceiling at once: the lease of the sessions
/// here whose test is not about it (the lease's own are FBC-ak22's, below and in
/// `wall_nonces.rs`).
#[derive(Default)]
struct MemLease(Option<u64>);

impl fbc_runtime::LeaseStore for MemLease {
    fn ceiling(&self) -> Option<u64> {
        self.0
    }

    fn persist(&mut self, ceiling: u64) -> std::io::Result<()> {
        self.0 = Some(ceiling);
        Ok(())
    }
}

fn mem_lease() -> fbc_runtime::NonceLease<MemLease> {
    fbc_runtime::NonceLease {
        store: MemLease::default(),
        span: LEASE_SPAN,
    }
}

/// The toy's session over `server`, its nonces from a `WallClockNonces` reading `wall`
/// (resumed after `last` when given), journaled as [`SOURCE`].
fn wall_config(server: &ScriptedWs, wall: &StubWall, last: Option<u64>) -> ExecSessionConfig {
    let reserved = armed_oms::Reserved::default();
    let mut config = armed_oms::session_config(&server.url(), &reserved);
    let (clock, lease) = (wall.clone(), mem_lease());
    let nonces = match last {
        None => fbc_runtime::WallClockNonces::new(clock, NONCE_WINDOW, lease),
        Some(last) => fbc_runtime::WallClockNonces::resuming(clock, NONCE_WINDOW, last, lease),
    };
    config.nonces = Box::new(nonces.unwrap());
    config.nonce_source = SOURCE;
    config
}

/// Takes the toy's authentication, cancel-on-disconnect arm and resync on `peer` until the
/// session may place.
async fn armed_and_resynced(peer: &mut Peer, orders: &ExecOrders, heard: &Heard) {
    assert!(recv_text(peer).await.starts_with("auth|ts="));
    peer.send(AUTH_ACK);
    assert!(recv_text(peer).await.starts_with("cod|rpc="));
    let wm = armed_oms::watermark(&recv_text(peer).await);
    peer.send("item|rpc=1|i=0|res=ok");
    peer.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
    until(|| is_resync_end(heard)).await;
    assert!(orders.may_place());
}

/// The `nonce=` field of each line of a frame that carries one.
fn frame_nonces(frame: &str) -> Vec<u64> {
    let field = |line: &str| {
        let nonce = line.split('|').find_map(|f| f.strip_prefix("nonce="));
        nonce.map(|n| n.parse().unwrap())
    };
    frame.lines().filter_map(field).collect()
}

/// FBC-3bq4's done line, the session's half: a session whose nonces come from a
/// `WallClockNonces` over a stalled clock journals each one it reserves (the arm's, a place's
/// and a batch's three, increasing in item order, every one above every earlier one), the
/// frames carry them, and each encode replays from its journaled context alone, with the clock
/// cleared, to the bytes journaled as written. A source then resumed from the journal's last
/// nonce, its clock stepped back a second, never reissues one.
#[tokio::test]
async fn a_wall_clock_sources_nonces_are_journaled_and_each_encode_replays_byte_identically_without_the_clock()
 {
    let mut server = ScriptedWs::start().await;
    let wall = StubWall::at_us(WALL_US);
    let config = wall_config(&server, &wall, None);
    let mut oms = armed_oms::Oms::armed();
    let (place, batch) = (oms.place(), oms.batch(3));
    let commands = [place.command().clone(), batch.command().clone()];
    let sent = Rc::new(RefCell::new(Vec::new()));
    let keep = Rc::clone(&sent);
    let run = journaled(
        "exec_journal_wall_nonces",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            armed_and_resynced(&mut peer, &orders, &heard).await;
            for auth in [place, batch] {
                let rpc = orders.submit(auth).unwrap();
                let written = recv_text(&mut peer).await;
                keep.borrow_mut().push((rpc, frame_nonces(&written)));
            }
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();

    // Every nonce reserved is journaled, under Safety: the arm's at the clock's microsecond,
    // then, the clock stalled, one above the last each, in item order.
    let nonce = |r: &Record| matches!(r, Record::Nonce { .. });
    let journaled: Vec<u64> = run
        .entries
        .iter()
        .filter_map(|e| match e.record {
            Record::Nonce { source, value } if source == SOURCE => Some(value),
            _ => None,
        })
        .collect();
    let expected: Vec<u64> = (0..5).map(|i| WALL_US + i).collect();
    assert_eq!(journaled, expected);
    assert_eq!(run.classes(nonce), [TrafficClass::Safety; 5]);
    // The frames carry them: the place's one, the batch's three item by item.
    let sent = sent.take();
    let carried: Vec<Vec<u64>> = sent.iter().map(|(_, n)| n.clone()).collect();
    assert_eq!(carried, [expected[1..2].to_vec(), expected[2..5].to_vec()]);

    // Replay: the clock cleared, a fresh codec encodes each command from its journaled context
    // alone, to the bytes journaled as written for its request.
    wall.clear();
    let specs = exec_toy::specs();
    for ((rpc, _), cmd) in sent.iter().zip(&commands) {
        let ctx = run.entries.iter().find_map(|e| match &e.record {
            Record::EncodeCtx { rpc: Some(id), ctx } if id == rpc => Some(ctx.clone()),
            _ => None,
        });
        let ctx = ctx.unwrap();
        let written = run.entries.iter().find_map(|e| match &e.record {
            Record::Outbound {
                rpc: Some(id),
                frame,
                ..
            } if id == rpc => Some(frame.bytes().to_vec()),
            _ => None,
        });
        let mut codec = exec_toy::ToyExec::new(Box::new(exec_toy::ToySigner));
        let mut fx = Effects::new();
        let mut t = PathStamps::off();
        let receipt = codec.encode(cmd, *rpc, &specs, &ctx, &mut t, &mut fx);
        let replayed: Vec<Vec<u8>> = fx
            .as_slice()
            .iter()
            .filter_map(|e| match e {
                Effect::Send { frame, .. } => Some(frame.bytes().to_vec()),
                _ => None,
            })
            .collect();
        assert_eq!(replayed, [written.unwrap()], "rpc {rpc:?}");
        let used: Vec<u64> = receipt.unwrap().nonces().iter().map(|(_, n)| *n).collect();
        assert_eq!(used, ctx.nonces.as_slice());
    }

    // A restart: a source resumed from the journal's last nonce, its clock a second behind it,
    // issues only nonces above every one journaled.
    let records: Vec<Record> = run.entries.iter().map(|e| e.record.clone()).collect();
    let last = fbc_runtime::last_nonce(&records, SOURCE).unwrap().unwrap();
    assert_eq!(last, WALL_US + 4);
    let behind = StubWall::at_us(WALL_US - 1_000_000);
    let mut resumed =
        fbc_runtime::WallClockNonces::resuming(behind, NONCE_WINDOW, last, mem_lease()).unwrap();
    let next = resumed.try_reserve(2).unwrap();
    assert_eq!(next.as_slice(), [WALL_US + 5, WALL_US + 6]);
    assert!(
        next.as_slice()
            .iter()
            .all(|n| journaled.iter().all(|j| n > j))
    );
}

/// A clock stepped back further than the window behind the source's last nonce refuses the
/// next place's nonce: the session ends with the refusal, the place unwritten, and the journal
/// holds no nonce for it and no context, since none was reserved.
#[tokio::test]
async fn a_nonce_the_wall_clock_source_refuses_ends_the_session_with_the_place_unwritten() {
    let mut server = ScriptedWs::start().await;
    let wall = StubWall::at_us(WALL_US);
    let config = wall_config(&server, &wall, None);
    let place = armed_oms::Oms::armed().place();
    let stepped = wall.clone();
    let run = journaled(
        "exec_journal_wall_nonce_refused",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            armed_and_resynced(&mut peer, &orders, &heard).await;
            // 20 s back: the place's nonce would lie 20 s ahead of the clock, past the 15 s
            // window.
            stepped.set_us(WALL_US - 20_000_000);
            orders.submit(place).unwrap();
            // The session ends, closing the connection having written nothing more.
            assert_eq!(peer.next().await, None);
            drop(control);
        },
    )
    .await;
    let refused = fbc_core::NonceRefused::OutsideWindow {
        ahead: Duration::from_micros(20_000_001),
        window: NONCE_WINDOW,
    };
    assert_eq!(run.ended, Err(ExecSessionError::NonceRefused(refused)));
    assert_eq!(
        ExecSessionError::NonceRefused(refused).to_string(),
        "the nonce source refused a reservation: the next nonce would lie 20.000001s ahead of \
         the clock, past the 15s window"
    );
    // Only the arm's nonce, and no context but the arm's.
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let nonces: Vec<&Seen> = read
        .iter()
        .filter(|s| matches!(s, Seen::Nonce(_)))
        .collect();
    assert_eq!(nonces, [&Seen::Nonce(WALL_US)]);
    let encodes = read.iter().filter(|s| matches!(s, Seen::Ctx(Some(_), _)));
    assert_eq!(encodes.count(), 1, "{read:#?}");
    let places = |s: &&Seen| matches!(s, Seen::Out(text, ..) if text.starts_with("place|"));
    assert_eq!(read.iter().filter(places).count(), 0);
}

/// Randomness that gives the draws it holds, first to last, then fails.
struct Draws(Vec<u32>);

impl fbc_runtime::Randomness for Draws {
    fn draw(&mut self) -> Result<u32, fbc_runtime::RandomnessFailed> {
        if self.0.is_empty() {
            return Err(fbc_runtime::RandomnessFailed);
        }
        Ok(self.0.remove(0))
    }
}

/// FBC-fxrw: a source of random nonces whose randomness fails refuses the next place's nonce:
/// the session ends with the refusal, nothing written for the place, and the journal holds no
/// nonce for it and no context. The arm, signed under the one draw that did not fail, is the
/// last frame the venue got but the resync's.
#[tokio::test]
async fn a_random_nonce_source_whose_draw_fails_ends_the_session_with_the_place_unwritten() {
    const DRAWN: u32 = 0xF00D_0001;
    let mut server = ScriptedWs::start().await;
    let reserved = armed_oms::Reserved::default();
    let mut config = armed_oms::session_config(&server.url(), &reserved);
    config.nonces = Box::new(fbc_runtime::RandomNonces::new(Draws(vec![DRAWN])));
    config.nonce_source = SOURCE;
    let place = armed_oms::Oms::armed().place();
    let run = journaled(
        "exec_journal_random_nonce_refused",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            armed_and_resynced(&mut peer, &orders, &heard).await;
            orders.submit(place).unwrap();
            // The session ends, closing the connection having written nothing more.
            assert_eq!(peer.next().await, None);
            drop(control);
        },
    )
    .await;
    let refused = fbc_core::NonceRefused::RandomnessFailed;
    assert_eq!(run.ended, Err(ExecSessionError::NonceRefused(refused)));
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    let nonces: Vec<&Seen> = read
        .iter()
        .filter(|s| matches!(s, Seen::Nonce(_)))
        .collect();
    assert_eq!(nonces, [&Seen::Nonce(u64::from(DRAWN))]);
    let encodes = read.iter().filter(|s| matches!(s, Seen::Ctx(Some(_), _)));
    assert_eq!(encodes.count(), 1, "{read:#?}");
    let places = |s: &&Seen| matches!(s, Seen::Out(text, ..) if text.starts_with("place|"));
    assert_eq!(read.iter().filter(places).count(), 0);
}

/// A source resumed past its clock by more than the window, as after a restart whose clock is
/// behind the journal, refuses the session's first reservation, its cancel-on-disconnect arm:
/// the session ends before it may place, nothing reserved for it. The journal still names the
/// nonce the source resumed after, so a restart from it resumes above that one, whatever its
/// clock reads, though this process issued none (Reviewer B, RB187-1 on PR #187).
#[tokio::test]
async fn a_source_resumed_past_its_clock_by_more_than_the_window_refuses_the_arm() {
    let mut server = ScriptedWs::start().await;
    let wall = StubWall::at_us(WALL_US);
    let last = WALL_US + 16_000_000;
    let config = wall_config(&server, &wall, Some(last));
    let run = journaled(
        "exec_journal_wall_nonce_resumed_ahead",
        config,
        |orders, control, _| async move {
            let mut peer = server.accept().await;
            assert!(recv_text(&mut peer).await.starts_with("auth|ts="));
            peer.send(AUTH_ACK);
            assert_eq!(peer.next().await, None);
            assert!(!orders.may_place());
            drop(control);
        },
    )
    .await;
    let refused = fbc_core::NonceRefused::OutsideWindow {
        ahead: Duration::from_micros(16_000_001),
        window: NONCE_WINDOW,
    };
    assert_eq!(run.ended, Err(ExecSessionError::NonceRefused(refused)));
    let read: Vec<Seen> = run.entries.iter().map(|e| seen(&e.record)).collect();
    // The one nonce journaled is the one the source resumed after, under Safety; none reserved.
    let nonces: Vec<&Seen> = read
        .iter()
        .filter(|s| matches!(s, Seen::Nonce(_)))
        .collect();
    assert_eq!(nonces, [&Seen::Nonce(last)], "{read:#?}");
    let nonce = |r: &Record| matches!(r, Record::Nonce { .. });
    assert_eq!(run.classes(nonce), [TrafficClass::Safety]);
    assert!(
        !read.iter().any(|s| matches!(s, Seen::Ctx(Some(_), _))),
        "{read:#?}"
    );

    // The next restart reads it as the last nonce: a source resumed after it, its clock where
    // this one's was or back within the window of it, issues only above it.
    let records: Vec<Record> = run.entries.iter().map(|e| e.record.clone()).collect();
    assert_eq!(fbc_runtime::last_nonce(&records, SOURCE), Ok(Some(last)));
    let near = StubWall::at_us(last - 1_000_000);
    let mut next =
        fbc_runtime::WallClockNonces::resuming(near, NONCE_WINDOW, last, mem_lease()).unwrap();
    assert_eq!(next.try_reserve(1).unwrap().as_slice(), [last + 1]);
    let behind = fbc_runtime::WallClockNonces::resuming(wall, NONCE_WINDOW, last, mem_lease());
    assert!(behind.unwrap().try_reserve(1).is_err());
}

/// A session whose source already issued nonces before its journal was set, as when a
/// consumer starts a new journal, writes the source's last nonce first, so the new journal
/// alone names it for a restart (RB187-1 on PR #187). A source that names none (the test
/// counters, `high_water` defaulting to `None`) writes nothing.
#[tokio::test]
async fn a_journal_set_after_the_source_issued_names_its_last_nonce_first() {
    let mut server = ScriptedWs::start().await;
    let wall = StubWall::at_us(WALL_US);
    let mut config = wall_config(&server, &wall, None);
    let issued = config.nonces.try_reserve(3).unwrap();
    assert_eq!(config.nonces.high_water(), Some(WALL_US + 2));
    assert_eq!(issued.as_slice().last(), Some(&(WALL_US + 2)));
    let run = journaled(
        "exec_journal_wall_nonce_high_water",
        config,
        |orders, control, heard| async move {
            let mut peer = server.accept().await;
            armed_and_resynced(&mut peer, &orders, &heard).await;
            drop(control);
            while peer.next().await.is_some() {}
        },
    )
    .await;
    run.ended.as_ref().unwrap();
    let journaled: Vec<u64> = run
        .entries
        .iter()
        .filter_map(|e| match e.record {
            Record::Nonce { source, value } if source == SOURCE => Some(value),
            _ => None,
        })
        .collect();
    // The high-water first, then the arm's, above it.
    assert_eq!(journaled, [WALL_US + 2, WALL_US + 3]);
    assert!(matches!(run.entries[0].record, Record::Nonce { .. }));
}

// ---------------------------------------------------------------------------------------------
// FBC-ak22: the nonce lease in a session (decision 0133).
// ---------------------------------------------------------------------------------------------

/// What the test holds a lease file's writes with, and sees whether one is under way through.
#[derive(Default)]
struct Gate {
    held: std::sync::Mutex<bool>,
    released: std::sync::Condvar,
    writing: std::sync::atomic::AtomicBool,
}

impl Gate {
    fn hold(&self) {
        *self.held.lock().unwrap() = true;
    }

    fn release(&self) {
        *self.held.lock().unwrap() = false;
        self.released.notify_all();
    }

    fn writing(&self) -> bool {
        self.writing.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A lease file whose every write waits while its gate is held, then goes to the file.
struct HeldFile {
    file: fbc_runtime::LeaseFile,
    gate: Arc<Gate>,
}

impl fbc_runtime::LeaseStore for HeldFile {
    fn ceiling(&self) -> Option<u64> {
        self.file.ceiling()
    }

    fn persist(&mut self, ceiling: u64) -> std::io::Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        self.gate.writing.store(true, SeqCst);
        let mut held = self.gate.held.lock().unwrap();
        while *held {
            held = self.gate.released.wait(held).unwrap();
        }
        drop(held);
        let done = fbc_runtime::LeaseStore::persist(&mut self.file, ceiling);
        self.gate.writing.store(false, SeqCst);
        done
    }
}

/// A journal sink whose records reach the journal's writer until its process dies; from then on
/// each is taken and kept in memory, never written, as the records still queued in a sink are
/// when its process dies. It never blocks either way.
struct Dying {
    queue: QueueSink,
    dead: bool,
    unwritten: Vec<Record>,
}

impl JournalSink for Dying {
    fn record(&mut self, class: TrafficClass, now: WallNs, record: &Record) -> Recorded {
        if self.dead {
            self.unwritten.push(record.clone());
            return Recorded::Ok;
        }
        self.queue.record(class, now, record)
    }

    fn record_ref(&mut self, class: TrafficClass, now: WallNs, record: RecordRef<'_>) -> Recorded {
        if self.dead {
            self.unwritten.push(record.to_record());
            return Recorded::Ok;
        }
        self.queue.record_ref(class, now, record)
    }

    fn omit(&mut self, class: TrafficClass, now: WallNs) -> Recorded {
        if self.dead {
            return Recorded::Ok;
        }
        self.queue.omit(class, now)
    }
}

/// FBC-ak22's done line, the session's half (decision 0133): a session whose nonces come from a
/// `WallClockNonces` over a lease file writes a cancel with its nonce while the lease's renewal is
/// held mid-write and the cancel's journal records are taken but never written: no cancel waits
/// on a journal or lease write (0006), its nonce issued under the ceiling the file already held.
/// The process then dies. Its journal on disk ends before the cancel's nonce, so the journal
/// alone would have a restart reissue it; a source resumed from that journal and the lease file
/// the process left issues no nonce at or below it, whatever the restart's clock reads.
#[tokio::test]
async fn a_cancel_goes_out_with_its_lease_and_journal_writes_pending_and_a_restart_never_reissues_its_nonce()
 {
    let window_us = u64::try_from(NONCE_WINDOW.as_micros()).unwrap();
    let mut server = ScriptedWs::start().await;
    let root = fresh_dir("exec_journal_nonce_lease");
    let leases = fresh_dir("exec_journal_nonce_lease_files");
    fs::create_dir_all(&leases).unwrap();
    let path = leases.join("account.lease");
    let gate = Arc::new(Gate::default());
    let store = HeldFile {
        file: fbc_runtime::LeaseFile::create(&path).unwrap(),
        gate: Arc::clone(&gate),
    };
    let wall = StubWall::at_us(WALL_US);
    let reserved = armed_oms::Reserved::default();
    let mut config = armed_oms::session_config(&server.url(), &reserved);
    let lease = fbc_runtime::NonceLease {
        store,
        span: LEASE_SPAN,
    };
    let nonces = fbc_runtime::WallClockNonces::new(wall.clone(), NONCE_WINDOW, lease).unwrap();
    config.nonces = Box::new(nonces);
    config.nonce_source = SOURCE;
    // The lease's first ceiling is on disk before the source has issued anything.
    let ceiling = WALL_US + LEASE_SPAN_US;
    let text = fs::read_to_string(&path).unwrap();
    assert_eq!(text, format!("{ceiling}\n"));
    let cancel = armed_oms::Oms::armed().cancel();

    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, redaction_key()).unwrap())
        .unwrap();
    let sink = Rc::new(RefCell::new(Dying {
        queue,
        dead: false,
        unwritten: Vec::new(),
    }));
    let heard = Heard::default();
    let keep = Rc::clone(&heard);
    let handler = move |env: Envelope<ExecEvent>| keep.borrow_mut().push(env.body);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    session.set_journal(Journal::new(Rc::clone(&sink)));
    let orders = session.orders();
    let crashed = leases.join("crashed.lease");
    let (dying, held, stepped) = (Rc::clone(&sink), Arc::clone(&gate), wall.clone());
    let (lease_file, left) = (path.clone(), crashed.clone());
    let play = async move {
        let mut peer = server.accept().await;
        armed_and_resynced(&mut peer, &orders, &heard).await;
        // Three quarters of the lease's span on, a quarter is left: its writer renews, and the
        // test holds the write.
        held.hold();
        stepped.set_us(WALL_US + 3 * LEASE_SPAN_US / 4);
        until(|| held.writing()).await;
        // From here the journal's writer is given nothing: every record is queued, unwritten.
        dying.borrow_mut().dead = true;
        orders.submit(cancel).unwrap();
        let written = recv_text(&mut peer).await;
        assert!(written.starts_with("cancel|"), "{written}");
        // Written with both writes pending: the lease's renewal held, the journal's records
        // never written.
        assert!(held.writing());
        // The process dies here: what its lease file holds now is what a restart reads.
        fs::copy(&lease_file, &left).unwrap();
        drop(control);
        while peer.next().await.is_some() {}
        frame_nonces(&written)
    };
    let (ended, carried) = tokio::join!(session.run(), play);
    ended.unwrap();
    drop(session);
    gate.release();
    writer.close().unwrap();

    // The cancel's nonce, issued under the ceiling the lease file already held.
    let late = WALL_US + 3 * LEASE_SPAN_US / 4;
    assert_eq!(carried, [late]);
    let sent = late;
    assert!(sent <= ceiling);
    // The session offered it to the journal, which never wrote it: the journal on disk holds only
    // the arm's nonce, below it.
    let offered = Record::Nonce {
        source: SOURCE,
        value: sent,
    };
    assert!(sink.borrow().unwritten.contains(&offered));
    let records: Vec<Record> = JournalReader::open(&root, SHARD)
        .unwrap()
        .entries()
        .map(|e| e.unwrap().record)
        .collect();
    let journaled: Vec<u64> = records
        .iter()
        .filter_map(|r| match r {
            Record::Nonce { source, value } if *source == SOURCE => Some(*value),
            _ => None,
        })
        .collect();
    assert_eq!(journaled, [WALL_US]);
    let last = fbc_runtime::last_nonce(&records, SOURCE).unwrap().unwrap();
    assert!(last < sent);

    // The journal alone would reissue it: a source resumed after the journal's last nonce, over
    // a store that never held the lease, issues the cancel's nonce again at the cancel's clock.
    let at_cancel = StubWall::at_us(sent);
    let mut journal_only =
        fbc_runtime::WallClockNonces::resuming(at_cancel, NONCE_WINDOW, last, mem_lease()).unwrap();
    assert_eq!(journal_only.try_reserve(1).unwrap().as_slice(), [sent]);

    // The lease file the process left holds the ceiling the cancel's nonce was issued under; a
    // source resumed from it never issues at or below the cancel's nonce, whatever its clock.
    let left = fbc_runtime::LeaseFile::open(&crashed).unwrap().ceiling();
    assert_eq!(left, Some(ceiling));
    let clocks = [
        WALL_US - 3_600_000_000,
        WALL_US - 20_000_000,
        WALL_US,
        sent,
        sent + 1,
        WALL_US + 30_000_000,
    ];
    let mut refused = 0;
    for (i, at) in clocks.into_iter().enumerate() {
        let copy = leases.join(format!("restart-{i}.lease"));
        fs::copy(&crashed, &copy).unwrap();
        let lease = fbc_runtime::NonceLease {
            store: fbc_runtime::LeaseFile::open(&copy).unwrap(),
            span: LEASE_SPAN,
        };
        let clock = StubWall::at_us(at);
        let mut resumed =
            fbc_runtime::WallClockNonces::resuming(clock, NONCE_WINDOW, last, lease).unwrap();
        let next = at.max(ceiling + 1);
        match resumed.try_reserve(2) {
            Ok(block) => assert_eq!(block.as_slice(), [next, next + 1], "clock {at}"),
            Err(why) => {
                let outside = matches!(why, fbc_core::NonceRefused::OutsideWindow { .. });
                assert!(outside && next + 1 - at > window_us, "clock {at}: {why}");
                refused += 1;
            }
        }
        assert!(next > sent);
    }
    // The clocks stepped back past the window were refused; the rest issued above the cancel's.
    assert_eq!(refused, 2);
}
