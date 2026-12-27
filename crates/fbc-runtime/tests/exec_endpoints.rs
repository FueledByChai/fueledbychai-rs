//! FBC-tnsf's done line: one order-entry session drives every connection the venue plans, here
//! the conformance toy's order-entry codec planned on two endpoints against local WebSocket
//! servers (decision 0115). Each endpoint's `on_open` is called once per its own epoch with
//! exactly the nonces it asks for; a frame is written to the endpoint its effect names; a drop
//! of one endpoint reconnects it through the consumer's pacing while the other's epoch stays
//! open; and the events of both are stamped in one ingest order.
//!
//! Also: what each endpoint asks for (a timer, an HTTP request, a reconnect, a frame for the
//! other) reaches only the epoch that asked or the connection it names; an event of another
//! endpoint never readies the order connection; and the session ends every endpoint's epoch on
//! a stop, an error, a dropped run and a drop as it does its order connection's.
//!
//! And a session's drain (FBC-s3p2, decision 0169), which hands on what the kernel holds as it
//! begins wherever on a current-thread runtime the session runs (FBC-0imh).

mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;
mod places;

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, Shutdown, TcpStream};
use std::num::NonZeroU32;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::thread;
use std::time::Duration;

use common::causes::HeardLog;
use common::toy::ToyVenue;
use common::{ScriptedHttp, ScriptedWs, hanging, refusing};
use exec_toy::{EXEC_STREAM, OWN_NS, ToyExec, ToySigner};
use fbc_core::{
    AccountSummary, AssetKey, ConfigError, ConnKey, ConnState, CtxCall, DecodeError, DecodeScope,
    Effect, Effects, EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec, ExecEndpoint,
    ExecEvent, ExecSink, FieldSpec, Handshake, HttpFailure, HttpMethod, HttpPlan, HttpRequest,
    HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId, InstrumentSpecDraft, LimitScope,
    MdCodec, ModeScope, MonoNs, NonceBlock, NonceRefused, NonceSource, NotSentReason, OpKind,
    PathStamps, RateCharge, RateLimit, RawFrame, RpcId, Secrets, SpecTable, StreamId, SubmitHandle,
    SubmitOutcome, Subscription, SymbolError, TagSet, TimerTag, TrafficClass, VenueCaps,
    VenueCommand, VenueConfig, VenueError, VenueFactory, VenueMeta, VenueMode, WallNs, WireSlice,
    WireUrl,
};
use fbc_journal::{ControlEvent, JournalSink, Record, RecordRef, Recorded, WsControl};
use fbc_oms::ControlCommand;
use fbc_runtime::{
    BucketKey, Cause, Connector, DrainBound, EndCause, ExecControl, ExecCounters, ExecHandler,
    ExecOrders, ExecReplay, ExecReplayConfig, ExecReplayCounters, ExecSession, ExecSessionConfig,
    ExecSessionError, InProcessStream, IngestClock, Input, Journal, Ladder, Member, OrderEntryPeer,
    ProxyConfig, RateLimiter, ReconnectPacing, ResyncRefusal, SafetyReserve, SessionError,
    ShardHost, SubmitRefusal, WriteStall,
};
use futures_util::{FutureExt, StreamExt};
use places::{PLACES, Place, Sibling, run_at, run_every};
use tokio::net::TcpListener;
use tokio::time::{Instant, advance};

// ---------------------------------------------------------------------------------------------
// The venue: the conformance toy's order entry, planned on two endpoints.
// ---------------------------------------------------------------------------------------------

/// The order connection's URL, the first endpoint planned, on [`EXEC_STREAM`].
const TRADE: &str = "two.trade";
/// The second endpoint's URL, on [`ACCOUNT`].
const ACCOUNT_URL: &str = "two.account";
/// `same`: the second endpoint is planned on the order connection's stream too.
const STREAMS: &str = "two.streams";
/// Any value: the second endpoint's `on_open` also sends a frame heavier than the toy's limit.
const HEAVY: &str = "two.heavy";
/// The base URL the codec's HTTP requests go to.
const HTTP: &str = "two.http";
/// A count: the venue also declares a limit of that many connections a minute.
const CONNECTS: &str = "two.connects";
/// Milliseconds: the venue declares that it closes an order-entry connection this long after it
/// opened (decision 0160).
const LIFETIME_MS: &str = "two.lifetime_ms";

/// Any value: the venue plans the order connection alone, as an in-process session needs.
const SINGLE: &str = "two.single";

/// Any value: the order connection's `on_open` also asks to reconnect it.
const OPEN_BYE: &str = "two.open_bye";

/// The second endpoint's stream: an account stream, as Hibachi's.
const ACCOUNT: StreamId = StreamId(2);

/// Every `on_open` call the codec saw: its stream and context.
type Opens = Arc<Mutex<Vec<(StreamId, EncodeCtx)>>>;

#[derive(Default)]
struct Two {
    opens: Opens,
}

impl Two {
    fn leak() -> &'static Two {
        Box::leak(Box::default())
    }

    /// The contexts `on_open` was called with on `stream`, in order.
    fn opens_on(&self, stream: StreamId) -> Vec<EncodeCtx> {
        let opens = self.opens.lock().unwrap();
        let on = opens.iter().filter(|(s, _)| *s == stream);
        on.map(|(_, ctx)| ctx.clone()).collect()
    }
}

/// A limit of `units` connections a minute.
fn connects(units: u32) -> RateLimit {
    RateLimit {
        scope: LimitScope::Ip,
        ops: TagSet::of(&[OpKind::Connect]),
        per: Duration::from_secs(60),
        units,
    }
}

impl VenueFactory for Two {
    fn id(&self) -> &'static str {
        "TOY-TWO"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        &[]
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = exec_toy::caps();
        if let Some(n) = cfg.get(CONNECTS) {
            caps.limits.push(connects(n.parse().unwrap()));
        }
        let lifetime = cfg.get(LIFETIME_MS).map(|n| ms(n.parse().unwrap()));
        caps.exec.as_mut().unwrap().max_conn_lifetime = lifetime;
        Ok(caps)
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

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        ToyVenue::leak().md_codec(cfg, ep)
    }

    /// The order connection first, then the account stream's.
    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        let url = |key| WireUrl::plain(cfg.get(key).unwrap());
        let second = match cfg.get(STREAMS) {
            Some("same") => EXEC_STREAM,
            _ => ACCOUNT,
        };
        let mut plan = vec![
            ExecEndpoint {
                stream: EXEC_STREAM,
                url: url(TRADE),
                handshake: Handshake::NONE,
            },
            ExecEndpoint {
                stream: second,
                url: url(ACCOUNT_URL),
                handshake: Handshake::NONE,
            },
        ];
        if cfg.get(SINGLE).is_some() {
            plan.truncate(1);
        }
        Ok(plan)
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        _: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        Some(Ok(Box::new(Split {
            inner: ToyExec::new(Box::new(ToySigner)),
            opens: self.opens.clone(),
            http: cfg.get(HTTP).map(str::to_owned),
            heavy: cfg.get(HEAVY).is_some(),
            open_bye: cfg.get(OPEN_BYE).is_some(),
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

/// The conformance toy's codec over both streams, recording each `on_open`. Its `on_open` asks
/// for one nonce on the order connection and for two on the account stream's first epoch,
/// three on its second, and so on, so each reservation differs. Frames of the test's own, on
/// either stream: `relay|to=<n>` asks to send `said|from=<stream>` on stream `n`; `bye|to=<n>`
/// asks to reconnect stream `n`; `arm|ms=<t>` sets a timer, tagged with the stream it came
/// on, which sends `rang|on=<stream>` there; `bin|to=<n>` asks to send the binary frame
/// `ff <stream>` on stream `n`; `both|kb=<n>` asks to send an `n` KiB frame on the account
/// stream, then to reconnect its own; `big|kb=<n>` asks to send an `n` KiB frame on its own
/// stream; `away|to=<n>|kb=<k>` asks to reconnect stream `n`, then to send a `k` KiB frame on
/// its own stream; `last|to=<n>[,<m>...][|kb=<k>]` asks to send a `k` KiB frame on its own stream
/// when `kb` is given, then to reconnect each stream listed, in order; `ask|path=<p>` asks for a
/// GET of `p` under the configured base URL, tagged with its stream, whose result pushes an
/// account `Halted` mode and sends `got|on=<stream>` there; `ready` pushes the order stream
/// authenticated, wherever it is read; `note|to=<n>` pushes an account `PostOnly` mode and asks
/// to send `said|from=<stream>` on stream `n`; `quit` pushes an account `CancelOnly` mode and
/// asks to reconnect its own stream. With `open_bye`, the order connection's `on_open` also asks
/// to reconnect it.
struct Split {
    inner: ToyExec,
    opens: Opens,
    http: Option<String>,
    heavy: bool,
    open_bye: bool,
}

/// The value of `name` in a test frame `kind|name=value|...`.
fn field<'a>(text: &'a str, name: &str) -> &'a str {
    let found = text.split('|').find_map(|part| {
        let (key, value) = part.split_once('=')?;
        (key == name).then_some(value)
    });
    found.unwrap_or_else(|| panic!("{name} in {text}"))
}

/// A frame `text` on `stream`, of one `Control` unit.
fn send(stream: StreamId, text: String) -> Effect {
    Effect::Send {
        stream,
        frame: WireSlice::plain(text.into_bytes()),
        rpc: None,
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Control, None),
    }
}

impl ExecCodec for Split {
    fn nonces_for(&self, call: CtxCall) -> u16 {
        let opened = |s| {
            self.opens
                .lock()
                .unwrap()
                .iter()
                .filter(|o| o.0 == s)
                .count()
        };
        match call {
            CtxCall::Open(EXEC_STREAM) => 1,
            CtxCall::Open(stream) => 2 + opened(stream) as u16,
            other => self.inner.nonces_for(other),
        }
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.opens.lock().unwrap().push((stream, ctx.clone()));
        self.inner.on_open(stream, ctx, fx);
        if self.heavy && stream != EXEC_STREAM {
            fx.push(Effect::Send {
                stream,
                frame: WireSlice::plain(b"heavy".to_vec()),
                rpc: None,
                class: TrafficClass::Safety,
                charge: RateCharge {
                    weight: NonZeroU32::new(51).unwrap(),
                    ..RateCharge::one(OpKind::Control, None)
                },
            });
        }
        if self.open_bye && stream == EXEC_STREAM {
            let reason = "open";
            fx.push(Effect::Reconnect { stream, reason });
        }
    }

    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, fbc_core::NotSentReason> {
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
        let to = |text: &str| StreamId(field(text, "to").parse().unwrap());
        match f {
            RawFrame::Text(text) if text.starts_with("relay|") => {
                fx.push(send(to(text), format!("said|from={}", stream.0)));
            }
            RawFrame::Text(text) if text.starts_with("both|") => {
                let kb: usize = field(text, "kb").parse().unwrap();
                fx.push(Effect::Send {
                    stream: ACCOUNT,
                    frame: WireSlice::plain(vec![b'x'; kb * 1024]),
                    rpc: None,
                    class: TrafficClass::Normal,
                    charge: RateCharge::one(OpKind::Control, None),
                });
                let reason = "both";
                fx.push(Effect::Reconnect { stream, reason });
            }
            RawFrame::Text(text) if text.starts_with("away|") => {
                let reason = "away";
                fx.push(Effect::Reconnect {
                    stream: to(text),
                    reason,
                });
                let kb: usize = field(text, "kb").parse().unwrap();
                fx.push(Effect::Send {
                    stream,
                    frame: WireSlice::plain(vec![b'x'; kb * 1024]),
                    rpc: None,
                    class: TrafficClass::Normal,
                    charge: RateCharge::one(OpKind::Control, None),
                });
            }
            RawFrame::Text(text) if text.starts_with("last|") => {
                let kb = text.split('|').find_map(|part| part.strip_prefix("kb="));
                if let Some(kb) = kb {
                    let kb: usize = kb.parse().unwrap();
                    fx.push(Effect::Send {
                        stream,
                        frame: WireSlice::plain(vec![b'x'; kb * 1024]),
                        rpc: None,
                        class: TrafficClass::Normal,
                        charge: RateCharge::one(OpKind::Control, None),
                    });
                }
                for to in field(text, "to").split(',') {
                    let reason = "last";
                    let stream = StreamId(to.parse().unwrap());
                    fx.push(Effect::Reconnect { stream, reason });
                }
            }
            RawFrame::Text(text) if text.starts_with("big|") => {
                let kb: usize = field(text, "kb").parse().unwrap();
                fx.push(Effect::Send {
                    stream,
                    frame: WireSlice::plain(vec![b'x'; kb * 1024]),
                    rpc: None,
                    class: TrafficClass::Normal,
                    charge: RateCharge::one(OpKind::Control, None),
                });
            }
            RawFrame::Text(text) if text.starts_with("bin|") => {
                fx.push(Effect::Send {
                    stream: to(text),
                    frame: WireSlice::plain(vec![0xff, stream.0 as u8]),
                    rpc: None,
                    class: TrafficClass::Normal,
                    charge: RateCharge::one(OpKind::Control, None),
                });
            }
            RawFrame::Text(text) if text.starts_with("bye|") => {
                let reason = "bye";
                fx.push(Effect::Reconnect {
                    stream: to(text),
                    reason,
                });
            }
            RawFrame::Text(text) if text.starts_with("arm|") => {
                let after = Duration::from_millis(field(text, "ms").parse().unwrap());
                let tag = TimerTag(u64::from(stream.0));
                fx.push(Effect::Timer { tag, after });
            }
            RawFrame::Text(text) if text.starts_with("ask|") => {
                let base = self.http.as_deref().unwrap();
                let url = WireUrl::plain(format!("{base}{}", field(text, "path")));
                fx.push(Effect::Http {
                    tag: HttpTag(u64::from(stream.0)),
                    req: HttpRequest {
                        method: HttpMethod::Get,
                        url,
                        headers: Vec::new(),
                        body: WireSlice::plain(Vec::new()),
                    },
                    rpc: None,
                    timeout: Duration::from_secs(5),
                    class: TrafficClass::Normal,
                    charge: RateCharge::one(OpKind::Query, None),
                });
            }
            RawFrame::Text("ready") => {
                let state = ConnState::Authenticated;
                let stream = EXEC_STREAM;
                sink.push(VenueMeta::NONE, ExecEvent::Conn { stream, state });
            }
            RawFrame::Text(text) if text.starts_with("note|") => {
                sink.push(VenueMeta::NONE, mode(VenueMode::PostOnly));
                fx.push(send(to(text), format!("said|from={}", stream.0)));
            }
            RawFrame::Text("quit") => {
                sink.push(VenueMeta::NONE, mode(VenueMode::CancelOnly));
                let reason = "quit";
                fx.push(Effect::Reconnect { stream, reason });
            }
            _ => return self.inner.on_frame(stream, f, scope, specs, sink, fx),
        }
        Ok(())
    }

    fn on_http(
        &mut self,
        tag: HttpTag,
        _: Result<HttpResponse<'_>, HttpFailure>,
        _: &DecodeScope<'_>,
        _: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let halted = ExecEvent::Mode {
            scope: ModeScope::Account,
            mode: VenueMode::Halted,
        };
        sink.push(VenueMeta::NONE, halted);
        let stream = StreamId(u16::try_from(tag.0).unwrap());
        fx.push(send(stream, format!("got|on={}", tag.0)));
        Ok(())
    }

    fn on_timer(&mut self, tag: TimerTag, _: &EncodeCtx, fx: &mut Effects) {
        let stream = StreamId(u16::try_from(tag.0).unwrap());
        fx.push(send(stream, format!("rang|on={}", tag.0)));
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.inner.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        self.inner.resync(ctx, fx);
    }

    /// Panics on a frame `boom`, as a codec defect would.
    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        if let Inbound::Frame(RawFrame::Text("boom")) = input {
            panic!("the codec failed");
        }
        self.inner.redact_inbound(input)
    }
}

/// Nonces counted up from 0, each reservation logged; with `refuse_from`, a reservation of that
/// many or more is refused.
struct Counting {
    next: u64,
    refuse_from: u16,
    log: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.next, len).unwrap();
        self.next += u64::from(len);
        self.log.lock().unwrap().push(block.as_slice().to_vec());
        block
    }

    fn try_reserve(&mut self, len: u16) -> Result<NonceBlock, NonceRefused> {
        if len >= self.refuse_from {
            return Err(NonceRefused::Exhausted);
        }
        Ok(self.reserve(len))
    }
}

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

/// The connection number the tests stamp the order connection with; the account stream's is
/// the next.
const CONN: u16 = 3;

fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn acct(epoch: u32) -> ConnKey {
    ConnKey {
        conn: CONN + 1,
        epoch,
    }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A reconnect floor of `floor` ms, so a drop reconnects no sooner.
fn floor(floor: u64) -> ReconnectPacing {
    ReconnectPacing::new(
        ms(floor),
        ms(floor),
        100,
        Duration::from_secs(60),
        ms(5_000),
    )
    .unwrap()
}

/// A session of `venue` with its order connection at `trade` and its account stream at
/// `account`, paced by `pacing`; its nonce reservations logged.
fn setup(
    venue: &'static Two,
    trade: &str,
    account: &str,
    pacing: ReconnectPacing,
) -> (ExecSessionConfig, Arc<Mutex<Vec<Vec<u64>>>>) {
    let log = Arc::default();
    let mut cfg = VenueConfig::new();
    cfg.insert(TRADE, trade);
    cfg.insert(ACCOUNT_URL, account);
    let nonces = Counting {
        next: 0,
        refuse_from: u16::MAX,
        log: Arc::clone(&log),
    };
    let limits = exec_toy::caps().limits;
    let config = ExecSessionConfig {
        venue,
        cfg,
        creds: Secrets::new(),
        acct: fbc_core::AccountKey::new(1),
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: fbc_runtime::RpcIds::default(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing,
        clock: IngestClock::new(),
        nonces: Box::new(nonces),
        nonce_source: fbc_journal::NonceSourceId(0),
        conn: CONN,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
        resync_deadline: fbc_runtime::ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 4096,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: fbc_runtime::ReservedBound::new(64, 64).unwrap(),
        in_flight: fbc_runtime::InFlight::new(fbc_runtime::ReservedBound::new(64, 64).unwrap()),
    };
    (config, log)
}

/// What the handler heard: an event, an epoch's end, or a frame it could not decode.
#[derive(Debug)]
enum Heard {
    Event(Box<Envelope<ExecEvent>>),
    End(ConnKey),
    Undecoded(ConnKey),
}

type Log = Rc<HeardLog<Heard>>;

/// A handler that keeps what it hears; holding the session's control, it drops it on the first
/// `ReduceOnly` mode.
struct Keep {
    log: Log,
    control: Rc<RefCell<Option<ExecControl>>>,
}

impl Keep {
    fn new(log: &Log) -> Keep {
        Keep {
            log: Rc::clone(log),
            control: Rc::default(),
        }
    }
}

impl ExecHandler for Keep {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.log.causes.other();
        if matches!(env.body, ExecEvent::Mode { mode, .. } if mode == VenueMode::ReduceOnly) {
            drop(self.control.borrow_mut().take());
        }
        self.log.borrow_mut().push(Heard::Event(Box::new(env)));
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.log.causes.cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.log.causes.end(key);
        self.log.borrow_mut().push(Heard::End(key));
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.log.causes.other();
        self.log.borrow_mut().push(Heard::Undecoded(key));
    }
}

/// The events the handler heard, in order.
fn events(log: &Log) -> Vec<Envelope<ExecEvent>> {
    let log = log.borrow();
    let events = log.iter().filter_map(|h| match h {
        Heard::Event(env) => Some((**env).clone()),
        _ => None,
    });
    events.collect()
}

/// The epochs the handler was told ended, each with how many events it had heard by then.
fn ends(log: &Log) -> Vec<(usize, ConnKey)> {
    let (mut heard, mut ends) = (0, Vec::new());
    for h in log.borrow().iter() {
        match h {
            Heard::Event(_) => heard += 1,
            Heard::End(key) => ends.push((heard, *key)),
            Heard::Undecoded(_) => {}
        }
    }
    ends
}

/// Why each epoch ended, as the handler was told right before its end (FBC-dmlw), in order.
fn why(log: &Log) -> Vec<(ConnKey, EndCause)> {
    log.causes.told()
}

/// The venue's close frame that carried neither a code nor a reason, as [`common::Peer`] sends.
const CLOSED: EndCause = EndCause::VenueClosed(None);

/// The codec's reconnect for `reason`.
fn asked(reason: &'static str) -> EndCause {
    EndCause::Reconnect { reason }
}

/// Waits, in real time, until `done` holds.
async fn until(done: impl Fn() -> bool) {
    for _ in 0..5_000 {
        if done() {
            return;
        }
        tokio::time::sleep(ms(2)).await;
    }
    panic!("never happened");
}

fn auth(ctx: &EncodeCtx) -> String {
    format!("auth|ts={}|token={}", ctx.wall.0, exec_toy::TOY_TOKEN)
}

const AUTH_ACK: &str = "auth|ok=1|token=toy-session-token";

fn mode(mode: VenueMode) -> ExecEvent {
    ExecEvent::Mode {
        scope: ModeScope::Account,
        mode,
    }
}

// ---------------------------------------------------------------------------------------------
// The done line.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn each_endpoint_opens_its_own_epochs_with_its_nonces_routes_frames_and_reconnects_alone() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let venue = Two::leak();
    let (config, reserved) = setup(venue, &trade.url(), &account.url(), floor(200));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let orders = session.orders();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let (t_auth, a_auth) = (t.recv().await, a.recv().await);
        // Each connection's frames go on it: the account stream authenticates there.
        a.send(AUTH_ACK);
        a.send("mode|m=halted");
        a.send_binary(b"\xff");
        until(|| events(&watch).len() == 2).await;
        // A frame the account stream's input asks for on the order stream is written there, and
        // the other way round.
        a.send("relay|to=1");
        assert_eq!(t.recv().await, "said|from=2");
        t.send("relay|to=2");
        assert_eq!(a.recv().await, "said|from=1");
        // An event of the account stream claiming the order stream authenticated readies
        // nothing: no arm, no resync, no place (decisions 0058, 0115).
        a.send("ready");
        until(|| events(&watch).len() == 3).await;
        assert!(!orders.may_place());
        // A drop of the account stream reconnects it through its own pacing; the order
        // connection's epoch stays open meanwhile.
        let dropped = Instant::now();
        a.drop_conn();
        let mut a2 = account.accept().await;
        let waited = dropped.elapsed();
        let a2_auth = a2.recv().await;
        t.send("mode|m=postonly");
        until(|| events(&watch).len() == 4).await;
        a2.send("mode|m=cancelonly");
        until(|| events(&watch).len() == 5).await;
        assert!(t.quiet());
        drop(control);
        // Both connections closed, having sent nothing more.
        assert_eq!((t.next().await, a2.next().await), (None, None));
        (t_auth, a_auth, a2_auth, waited)
    };
    let (run, (t_auth, a_auth, a2_auth, waited)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert!(waited >= ms(200), "reconnected after {waited:?}");

    // One `on_open` per epoch of each endpoint, each with exactly the nonces it asked for: one
    // on the order connection, two then three on the account stream's two epochs.
    let (trades, accounts) = (venue.opens_on(EXEC_STREAM), venue.opens_on(ACCOUNT));
    let blocks = |opens: &[EncodeCtx]| -> Vec<usize> {
        opens
            .iter()
            .map(|ctx| ctx.nonces.as_slice().len())
            .collect()
    };
    assert_eq!((blocks(&trades), blocks(&accounts)), (vec![1], vec![2, 3]));
    // Reserved from the consumer's one source, every value once.
    let reserved = reserved.lock().unwrap().clone();
    let given: Vec<Vec<u64>> = venue
        .opens
        .lock()
        .unwrap()
        .iter()
        .map(|(_, ctx)| ctx.nonces.as_slice().to_vec())
        .collect();
    assert_eq!(reserved, given);
    let all: BTreeSet<u64> = reserved.iter().flatten().copied().collect();
    assert_eq!(all.len(), 6);
    // What each `on_open` sent went on its own connection.
    assert_eq!(t_auth, auth(&trades[0]));
    assert_eq!(a_auth, auth(&accounts[0]));
    assert_eq!(a2_auth, auth(&accounts[1]));

    // One ingest order over both endpoints, each event stamped with its own connection's epoch.
    let envs = events(&log);
    let stamps: Vec<_> = envs.iter().map(|e| e.stamp.conn).collect();
    assert_eq!(stamps, [acct(0), acct(0), acct(0), key(0), acct(1)]);
    assert!(
        envs.windows(2)
            .all(|w| w[0].stamp.ingest_seq < w[1].stamp.ingest_seq)
    );
    let bodies: Vec<_> = envs.iter().map(|e| e.body.clone()).collect();
    let authenticated = |stream| ExecEvent::Conn {
        stream,
        state: ConnState::Authenticated,
    };
    assert_eq!(
        bodies,
        [
            authenticated(ACCOUNT),
            mode(VenueMode::Halted),
            authenticated(EXEC_STREAM),
            mode(VenueMode::PostOnly),
            mode(VenueMode::CancelOnly),
        ]
    );
    // The account stream's first epoch ended alone, after its events and before its second's;
    // the stop ended both connections' epochs.
    assert_eq!(ends(&log), [(3, acct(0)), (5, key(0)), (5, acct(1))]);
    let causes = [
        (acct(0), CLOSED),
        (key(0), EndCause::Stopped),
        (acct(1), EndCause::Stopped),
    ];
    assert_eq!(why(&log), causes);
    let undecoded = log.borrow();
    let undecoded = undecoded.iter().filter_map(|h| match h {
        Heard::Undecoded(key) => Some(*key),
        _ => None,
    });
    assert_eq!(undecoded.collect::<Vec<_>>(), [acct(0)]);
    assert_eq!(session.current(), key(0));
    assert_eq!(session.current_on(EXEC_STREAM), Some(key(0)));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
    assert_eq!(session.current_on(StreamId(9)), None);
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.failed_attempts), (3, 0));
    assert_eq!((counters.decode_errors, counters.refused_effects), (1, 0));
    assert_eq!(session.stale(Input::Event), 0);
    // Each epoch of each endpoint journaled opened and closed under its own connection.
    let controls: Vec<ControlEvent> = kept
        .borrow()
        .0
        .iter()
        .filter_map(|r| match r {
            Record::Control { ev, .. } => Some(ev.clone()),
            _ => None,
        })
        .collect();
    for k in [key(0), acct(0), acct(1)] {
        assert!(controls.contains(&ControlEvent::Opened(k)), "{k:?}");
        assert!(controls.contains(&ControlEvent::Closed(k)), "{k:?}");
    }
}

#[tokio::test]
async fn a_drop_of_the_order_connection_reconnects_it_paced_while_the_account_stream_keeps_going() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let venue = Two::leak();
    let (config, _) = setup(venue, &trade.url(), &account.url(), floor(300));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let dropped = Instant::now();
        t.drop_conn();
        until(|| ends(&watch) == [(0, key(0))]).await;
        // While the order connection waits on its floor, the account stream's frames are read
        // and its timers fire; a frame it asks for on the order stream is refused and counted.
        a.send("mode|m=halted");
        a.send("relay|to=1");
        a.send("arm|ms=0");
        assert_eq!(a.recv().await, "rang|on=2");
        assert_eq!(events(&watch).len(), 1);
        let mut t2 = trade.accept().await;
        let waited = dropped.elapsed();
        let _ = t2.recv().await;
        t2.send("relay|to=2");
        assert_eq!(a.recv().await, "said|from=1");
        drop(control);
        assert_eq!((t2.next().await, a.next().await), (None, None));
        waited
    };
    let (run, waited) = tokio::join!(session.run(), script);
    run.unwrap();
    assert!(waited >= ms(300), "reconnected after {waited:?}");
    assert_eq!(venue.opens_on(EXEC_STREAM).len(), 2);
    assert_eq!(venue.opens_on(ACCOUNT).len(), 1);
    let envs = events(&log);
    assert_eq!(envs[0].stamp.conn, acct(0));
    assert_eq!(ends(&log), [(0, key(0)), (1, key(1)), (1, acct(0))]);
    let causes = [
        (key(0), CLOSED),
        (key(1), EndCause::Stopped),
        (acct(0), EndCause::Stopped),
    ];
    assert_eq!(why(&log), causes);
    assert_eq!(session.counters().refused_effects, 1);
    assert_eq!(session.current(), key(1));
}

/// Only the order connection's own report authenticates its epoch; once it has, the arm's
/// answer and the resync's end count for that epoch wherever they are heard, as an account
/// stream carries a venue's answers (decisions 0058, 0115).
#[tokio::test]
async fn the_arm_and_resync_answered_on_the_account_stream_ready_the_order_connections_epoch() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let orders = session.orders();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // Before the order connection authenticated, the account stream's answers count for
        // no epoch (here one the codec cannot read: no resync was asked for).
        a.send("rsend");
        until(|| matches!(watch.borrow()[..], [Heard::Undecoded(k)] if k == acct(0))).await;
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        assert_eq!(armed, format!("cod|rpc={rpc}|on=1"));
        let resync = t.recv().await;
        let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
        assert!(!orders.may_place());
        a.send(&format!("item|rpc={rpc}|i=0|res=ok"));
        a.send(&format!("rsbegin|wm={wm}"));
        a.send("rsend");
        until(|| events(&watch).len() == 4).await;
        assert!(orders.may_place());
        drop(control);
        assert_eq!((t.next().await, a.next().await), (None, None));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let stamps: Vec<_> = events(&log).iter().map(|e| e.stamp.conn).collect();
    assert_eq!(stamps, [key(0), acct(0), acct(0), acct(0)]);
    assert_eq!(session.counters().arm_failures, 0);
}

/// FBC-dmlw: the account stream's ends are told as the order connection's are. The venue's close
/// frame is told with its code and its reason, here one that holds a token, which neither `Debug`
/// nor `Display` shows; a connection that ends with no close frame is told lost.
#[tokio::test]
async fn an_account_stream_the_venue_closes_and_one_that_is_lost_are_told_apart() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let reason = format!("token {} expired", exec_toy::TOY_TOKEN);
    let sent = reason.clone();
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        a.close_with(1008, &sent);
        let mut a2 = account.accept().await;
        let _ = a2.recv().await;
        a2.cut();
        let mut a3 = account.accept().await;
        let _ = a3.recv().await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let told = why(&log);
    let [
        (first, EndCause::VenueClosed(Some(close))),
        (second, EndCause::Lost(Cause::Io(_) | Cause::Protocol(_))),
        (order, EndCause::Stopped),
        (third, EndCause::Stopped),
    ] = &told[..]
    else {
        panic!("{told:?}");
    };
    assert_eq!([*first, *second, *third], [acct(0), acct(1), acct(2)]);
    assert_eq!(*order, key(0));
    assert_eq!((close.code(), close.raw_reason()), (1008, reason.as_str()));
    for text in [format!("{told:?}"), told[0].1.to_string()] {
        assert!(!text.contains(exec_toy::TOY_TOKEN), "{text}");
    }
}

// ---------------------------------------------------------------------------------------------
// What each endpoint asks for.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_reconnect_one_endpoints_input_asks_for_ends_only_the_epoch_of_the_stream_it_names() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let venue = Two::leak();
    let (config, _) = setup(venue, &trade.url(), &account.url(), floor(300));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The order connection's input reconnects the account stream; meanwhile a frame for it
        // is refused and counted, and the order connection's epoch stays open.
        t.send("bye|to=2");
        assert_eq!(a.next().await, None);
        t.send("relay|to=2");
        // A stream no endpoint carries is a codec defect, refused and counted.
        t.send("relay|to=9");
        t.send("mode|m=halted");
        let mut a2 = account.accept().await;
        let _ = a2.recv().await;
        assert_eq!(events(&watch).len(), 1);
        // A binary frame goes on the endpoint it names as one.
        t.send("bin|to=2");
        assert_eq!(a2.recv().await, common::heard_binary(&[0xff, 1]));
        // The account stream's input reconnects the order connection.
        a2.send("bye|to=1");
        assert_eq!(t.next().await, None);
        let mut t2 = trade.accept().await;
        let _ = t2.recv().await;
        drop(control);
        assert_eq!((t2.next().await, a2.next().await), (None, None));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let envs = events(&log);
    assert_eq!(envs[0].stamp.conn, key(0));
    assert_eq!(
        ends(&log),
        [(0, acct(0)), (1, key(0)), (1, key(1)), (1, acct(1))]
    );
    // Each told the reason the codec gave, though another connection's input asked (FBC-dmlw).
    let causes = [
        (acct(0), asked("bye")),
        (key(0), asked("bye")),
        (key(1), EndCause::Stopped),
        (acct(1), EndCause::Stopped),
    ];
    assert_eq!(why(&log), causes);
    assert_eq!(session.counters().refused_effects, 2);
    assert_eq!(venue.opens_on(EXEC_STREAM).len(), 2);
    assert_eq!(venue.opens_on(ACCOUNT).len(), 2);
}

#[tokio::test]
async fn each_endpoints_timers_and_http_results_reach_only_the_epoch_that_asked() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let venue = Two::leak();
    let (mut config, _) = setup(venue, &trade.url(), &account.url(), floor(300));
    config.cfg.insert(HTTP, &http.url(""));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The account stream's first epoch asks, arms a timer, and drops: the result and the
        // firing come back while it waits to reconnect, into nothing.
        a.send("ask|path=/one");
        let one = http.request().await;
        a.send("arm|ms=100");
        a.drop_conn();
        until(|| ends(&watch) == [(0, acct(0))]).await;
        one.answer("HTTP/1.1 200 OK", "late").await;
        let mut a2 = account.accept().await;
        let _ = a2.recv().await;
        // Its second epoch's timer and result reach the codec, and what they send goes there.
        a2.send("arm|ms=0");
        assert_eq!(a2.recv().await, "rang|on=2");
        a2.send("ask|path=/two");
        http.request().await.answer("HTTP/1.1 200 OK", "now").await;
        assert_eq!(a2.recv().await, "got|on=2");
        // The order connection's own.
        t.send("arm|ms=0");
        assert_eq!(t.recv().await, "rang|on=1");
        drop(control);
        assert_eq!((t.next().await, a2.next().await), (None, None));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let envs = events(&log);
    assert_eq!(envs.len(), 1);
    assert_eq!(
        (envs[0].stamp.conn, &envs[0].body),
        (acct(1), &mode(VenueMode::Halted))
    );
    assert_eq!(session.stale(Input::Timer), 1);
    assert_eq!(session.stale(Input::Http), 1);
    // Both results journaled, each under the account stream's epoch that asked.
    let answers: Vec<ConnKey> = kept
        .borrow()
        .0
        .iter()
        .filter_map(|r| match r {
            Record::HttpResult { stamp, .. } => Some(stamp.conn),
            _ => None,
        })
        .collect();
    assert_eq!(answers, [acct(0), acct(1)]);
}

// ---------------------------------------------------------------------------------------------
// Stops, errors and drops.
// ---------------------------------------------------------------------------------------------

/// The journal's records, as offered.
#[derive(Default)]
struct Kept(Vec<Record>);

impl JournalSink for Kept {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        self.0.push(record.clone());
        Recorded::Ok
    }

    fn record_ref(&mut self, _: TrafficClass, _: WallNs, record: RecordRef<'_>) -> Recorded {
        self.0.push(record.to_record());
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::Ok
    }
}

/// Whether `r` is the close frame the session heard in epoch `on`.
fn closing_heard(r: &Record, on: ConnKey) -> bool {
    matches!(r, Record::InboundControl { stamp, frame: WsControl::Close(_) } if stamp.conn == on)
}

/// Has the venue's `peer` of epoch `on` send a close frame and hold the connection open behind
/// it, until the returned sender drops; returns once the session has heard the frame, as `kept`
/// shows (FBC-dmlw).
async fn close_heard(
    peer: &common::Peer,
    kept: &RefCell<Kept>,
    on: ConnKey,
) -> tokio::sync::oneshot::Sender<()> {
    peer.close_with(1000, "done");
    let held = peer.hold();
    until(|| kept.borrow().0.iter().any(|r| closing_heard(r, on))).await;
    held
}

#[tokio::test]
async fn a_stop_on_an_account_event_closes_both_epochs_and_journals_the_frame_waiting_behind_it() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let handler = Keep::new(&log);
    let slot = Rc::clone(&handler.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The handler stops the session on the first; the second waits behind it.
        a.send_all(["mode|m=reduceonly".to_owned(), "mode|m=halted".to_owned()]);
        assert_eq!((t.next().await, a.next().await), (None, None));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let envs = events(&log);
    assert_eq!(envs.len(), 1);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    let causes = [(key(0), EndCause::Stopped), (acct(0), EndCause::Stopped)];
    assert_eq!(why(&log), causes);
    // Each connection's epoch journaled opened and closed once, the frame that waited stamped
    // after the account stream's close, so replay hands it to no codec.
    let records = kept.borrow().0.clone();
    let control = |ev: ControlEvent| {
        let at = |r: &Record| matches!(r, Record::Control { ev: e, .. } if *e == ev);
        records.iter().filter(|r| at(r)).count()
    };
    for k in [key(0), acct(0)] {
        assert_eq!(control(ControlEvent::Opened(k)), 1, "{k:?}");
        assert_eq!(control(ControlEvent::Closed(k)), 1, "{k:?}");
    }
    let closed = records.iter().position(
        |r| matches!(r, Record::Control { ev: ControlEvent::Closed(k), .. } if *k == acct(0)),
    );
    let waited = records.iter().position(|r| {
        matches!(r, Record::Inbound { stamp, bytes, .. }
            if stamp.conn == acct(0) && bytes.0 == b"mode|m=halted")
    });
    assert!(closed.unwrap() < waited.unwrap(), "{records:?}");
    assert_eq!(session.current_on(ACCOUNT), Some(acct(0)));
}

#[tokio::test]
async fn a_stop_while_the_order_connection_connects_closes_the_account_stream() {
    let (trade, _accepts) = hanging().await;
    let mut account = ScriptedWs::start().await;
    let trade = format!("ws://{trade}/trade");
    let (config, _) = setup(Two::leak(), &trade, &account.url(), floor(10));
    let log = Log::default();
    let handler = Keep::new(&log);
    let slot = Rc::clone(&handler.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut a = account.accept().await;
        let _ = a.recv().await;
        a.send("mode|m=halted");
        a.send("mode|m=reduceonly");
        assert_eq!(a.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(events(&log).len(), 2);
    assert_eq!(ends(&log), [(2, acct(0))]);
    assert_eq!(why(&log), [(acct(0), EndCause::Stopped)]);
    // A stop, not a drop: no epoch opened after it.
    assert_eq!(session.current_on(ACCOUNT), Some(acct(0)));
}

#[tokio::test]
async fn an_account_stream_that_never_opens_is_paced_while_the_order_connection_runs() {
    let mut trade = ScriptedWs::start().await;
    let (account, mut accepts) = refusing().await;
    let account = format!("ws://{account}/account");
    let (config, _) = setup(Two::leak(), &trade.url(), &account, floor(20));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let _ = t.recv().await;
        for _ in 0..3 {
            accepts.recv().await.unwrap();
        }
        t.send("mode|m=halted");
        until(|| events(&watch).len() == 1).await;
        drop(control);
        assert_eq!(t.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let counters = session.counters();
    assert!(counters.failed_attempts >= 2, "{counters:?}");
    assert_eq!(ends(&log), [(1, key(0))]);
}

#[tokio::test]
async fn an_account_attempt_that_runs_out_its_deadline_fails_and_is_paced_again() {
    let mut trade = ScriptedWs::start().await;
    let (account, mut accepts) = hanging().await;
    let account = format!("ws://{account}/account");
    let pacing = ReconnectPacing::new(ms(10), ms(10), 100, Duration::from_secs(60), ms(50));
    let (config, _) = setup(Two::leak(), &trade.url(), &account, pacing.unwrap());
    let (mut session, control) = ExecSession::new(config, |_| {}).unwrap();
    let script = async move {
        let mut t = trade.accept().await;
        let _ = t.recv().await;
        // Each attempt is held unanswered past its deadline, and the next one comes.
        for _ in 0..3 {
            accepts.recv().await.unwrap();
        }
        drop(control);
        assert_eq!(t.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let counters = session.counters();
    assert!(counters.failed_attempts >= 2, "{counters:?}");
    assert_eq!(session.current_on(ACCOUNT), Some(acct(0)));
}

#[tokio::test]
async fn an_attempt_the_connection_limit_refuses_waits_for_it() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let venue = Two::leak();
    let (mut config, _) = setup(venue, &trade.url(), &account.url(), floor(10));
    config.cfg.insert(CONNECTS, "2");
    let limits = venue.caps(&config.cfg).unwrap().limits;
    config.limiter = RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap();
    let (mut session, control) = ExecSession::new(config, |_| {}).unwrap();
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // Both connections spent the minute's two: the account stream's next attempt waits.
        a.drop_conn();
        tokio::time::sleep(ms(300)).await;
        assert!(account.try_accept().is_none());
        drop(control);
        assert_eq!(t.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(session.counters().attempts, 2);
}

#[tokio::test]
async fn account_on_open_frames_that_can_never_fit_together_end_the_session() {
    let (trade, _accepts) = hanging().await;
    let mut account = ScriptedWs::start().await;
    let venue = Two::leak();
    let (mut config, _) = setup(venue, &format!("ws://{trade}/t"), &account.url(), floor(10));
    config.cfg.insert(HEAVY, "yes");
    let log = Log::default();
    let (mut session, _control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let script = async move {
        let mut a = account.accept().await;
        assert_eq!(a.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    assert_eq!(run.err(), Some(ExecSessionError::OpenNeverFits));
    // The epoch it opened is ended, the handler told, and retired as a drop.
    assert_eq!(ends(&log), [(0, acct(0))]);
    assert_eq!(why(&log), [(acct(0), EndCause::Failed)]);
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

#[tokio::test]
async fn a_nonce_source_refusing_the_account_streams_open_ends_the_session() {
    // While the order connection still connects, and once it is open, its venue's close frame
    // heard.
    for trade_open in [false, true] {
        let mut trade = ScriptedWs::start().await;
        let (hung, _accepts) = hanging().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let account = format!("ws://{}/account", listener.local_addr().unwrap());
        let trade_url = if trade_open {
            trade.url()
        } else {
            format!("ws://{hung}/trade")
        };
        let (mut config, log) = setup(Two::leak(), &trade_url, &account, floor(10));
        config.nonces = Box::new(Counting {
            next: 0,
            refuse_from: 2,
            log,
        });
        let log = Log::default();
        let (mut session, _control) = ExecSession::new(config, Keep::new(&log)).unwrap();
        let kept = Rc::new(RefCell::new(Kept::default()));
        session.set_journal(Journal::new(Rc::clone(&kept)));
        let script = async move {
            let mut held = None;
            if trade_open {
                let mut t = trade.accept().await;
                let _ = t.recv().await;
                held = Some((close_heard(&t, &kept, key(0)).await, t));
            }
            // The account stream opens only now.
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(_)) = ws.next().await {}
            drop(held);
        };
        let (run, ()) = tokio::join!(session.run(), script);
        let refused = ExecSessionError::NonceRefused(NonceRefused::Exhausted);
        assert_eq!(
            run.err(),
            Some(refused),
            "order connection open: {trade_open}"
        );
        // The error is told over the close frame (FBC-dmlw).
        let mut causes = vec![(acct(0), EndCause::Failed)];
        if trade_open {
            causes.insert(0, (key(0), EndCause::Failed));
        }
        assert_eq!(why(&log), causes);
    }
}

#[tokio::test]
async fn a_run_dropped_with_both_endpoints_open_has_their_epochs_ended_once() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, _control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&log);
    // Each connection held open behind the close frame its venue sent, until the run is dropped.
    let _held = tokio::select! {
        _ = session.run() => panic!("the run ended"),
        held = async {
            let mut t = trade.accept().await;
            let mut a = account.accept().await;
            let _ = (t.recv().await, a.recv().await);
            a.send("mode|m=halted");
            until(|| events(&watch).len() == 1).await;
            (close_heard(&t, &kept, key(0)).await, close_heard(&a, &kept, acct(0)).await)
        } => held,
    };
    assert!(ends(&log).is_empty());
    assert_eq!(session.run().await.err(), Some(ExecSessionError::Ended));
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    drop(session);
    assert_eq!(ends(&log).len(), 2);
    // The drop is told over the close frames (FBC-dmlw).
    let dropped = EndCause::RunDropped;
    assert_eq!(why(&log), [(key(0), dropped.clone()), (acct(0), dropped)]);
    // Each journaled closed once.
    let closed: Vec<ConnKey> = kept
        .borrow()
        .0
        .iter()
        .filter_map(|r| match r {
            Record::Control {
                ev: ControlEvent::Closed(k),
                ..
            } => Some(*k),
            _ => None,
        })
        .collect();
    assert_eq!(closed, [key(0), acct(0)]);
}

/// Hands each call on to a [`Drains`], keeping what called and what
/// [`ExecOrders::ended`] read then (decision 0172 item 2).
struct ReadsEnded {
    on: Drains,
    read: Rc<RefCell<Vec<(&'static str, bool)>>>,
}

impl ReadsEnded {
    fn note(&self, call: &'static str) {
        let orders = self.on.orders.borrow();
        let ended = orders.as_ref().expect("the session's orders").ended();
        self.read.borrow_mut().push((call, ended));
    }
}

impl ExecHandler for ReadsEnded {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.on.on_exec(env);
        self.note("event");
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.on.on_epoch_cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.on.on_epoch_end(key);
        self.note("epoch end");
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.on.on_submitted(handle);
        self.note("report");
    }
}

/// FBC-aaeu, decision 0172 item 2: the orders of a session say it has ended once its run is
/// dropped after a poll, before the session is run again, given a journal or dropped, and refuse
/// what comes after; a command that waited is never reported; each epoch's end is told as before,
/// once the session drops. A run dropped before its first poll started no run: its session's
/// orders have not ended, and it runs later.
#[tokio::test]
async fn a_run_dropped_after_a_poll_ends_its_orders_and_one_never_polled_does_not() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, _control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    assert!(!orders.ended());
    drop(session.run());
    assert!(!orders.ended(), "a run never polled ended the orders");
    let (watch, held) = (Rc::clone(&log), orders.clone());
    tokio::select! {
        _ = session.run() => panic!("the run ended"),
        () = async {
            let mut t = trade.accept().await;
            let mut a = account.accept().await;
            let _ = (t.recv().await, a.recv().await);
            a.send("mode|m=halted");
            until(|| events(&watch).len() == 1).await;
            assert!(!held.ended());
            // Waiting as the run drops: the session had no turn since.
            held.submit_control(ControlCommand::FeeQuery).unwrap();
        } => {}
    }
    assert!(orders.ended());
    assert_eq!(orders.resync(), Err(ResyncRefusal::Ended));
    let refused = orders.submit_control(ControlCommand::FeeQuery);
    assert_eq!(refused, Err(SubmitRefusal::Ended));
    // Neither epoch's end is told yet, only as the session drops; the command never is.
    assert!(ends(&log).is_empty());
    drop(session);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    assert!(reports.borrow().is_empty());
}

/// FBC-aaeu, decision 0172 item 2: the orders say the session has ended once its run returned,
/// once the session dropped with no run, and from a drain's beginning (0169 item 5), not from
/// the ask.
#[tokio::test]
async fn ended_is_true_once_a_run_returned_and_once_its_session_dropped() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let config = || setup(Two::leak(), &trade.url(), &account.url(), floor(10)).0;
    // A session dropped with no run.
    let (session, _control) = ExecSession::new(config(), Keep::new(&Log::default())).unwrap();
    let orders = session.orders();
    assert!(!orders.ended());
    drop(session);
    assert!(orders.ended());

    // A run that returned as its control dropped.
    let (mut session, control) = ExecSession::new(config(), Keep::new(&Log::default())).unwrap();
    let orders = session.orders();
    drop(control);
    assert!(!orders.ended());
    session.run().await.unwrap();
    assert!(orders.ended());

    // A drain: the event that asks it, then the command waiting reported as the drain begins,
    // before either epoch ends.
    let log = Log::default();
    let on = Drains::new(&log, vec![(VenueMode::Halted, Hook::SubmitThenDrain(1))]);
    let (slot, hold, read) = (
        Rc::clone(&on.orders),
        Rc::clone(&on.keep.control),
        Rc::default(),
    );
    let handler = ReadsEnded {
        on,
        read: Rc::clone(&read),
    };
    let (mut session, control) = ExecSession::new(config(), handler).unwrap();
    *slot.borrow_mut() = Some(session.orders());
    *hold.borrow_mut() = Some(control);
    let script = async {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        a.send("mode|m=halted");
        (t, a)
    };
    let (ran, _peers) = tokio::join!(session.run(), script);
    ran.unwrap();
    let told = [
        ("event", false),
        ("report", true),
        ("epoch end", true),
        ("epoch end", true),
    ];
    assert_eq!(*read.borrow(), told);
}

/// FBC-aaeu, decision 0172 item 2: under a shard host the orders of an order-entry member say
/// its session has ended once the host's run returned or was dropped after a poll of it, and
/// not before.
#[tokio::test]
async fn ended_is_true_once_a_shard_hosts_run_returned_or_dropped() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut decide = |_: &[InstrumentId], _: &mut Ladder| {};
    // Dropped, its member connected and an event heard.
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let mut host = ShardHost::new(config.clock.clone());
    let log = Log::default();
    let (mut session, _control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let orders = session.orders();
    drop(host.run(vec![Member::exec(&mut session)], &mut decide));
    assert!(
        !orders.ended(),
        "a host's run never polled ended the orders"
    );
    tokio::select! {
        _ = host.run(vec![Member::exec(&mut session)], &mut decide) => panic!("the run ended"),
        () = async {
            let mut t = trade.accept().await;
            let mut a = account.accept().await;
            let _ = (t.recv().await, a.recv().await);
            a.send("mode|m=halted");
            until(|| events(&log).len() == 1).await;
            assert!(!orders.ended());
        } => {}
    }
    assert!(orders.ended());

    // Returned, as its member's control dropped.
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let mut host = ShardHost::new(config.clock.clone());
    let (mut session, control) = ExecSession::new(config, Keep::new(&Log::default())).unwrap();
    let orders = session.orders();
    drop(control);
    assert!(!orders.ended());
    let ran = host
        .run(vec![Member::exec(&mut session)], &mut decide)
        .await;
    assert_eq!(ran, Ok(()));
    assert!(orders.ended());
}

/// A handler whose every call panics, counting its calls.
struct AlwaysPanics(Arc<AtomicU32>);

impl ExecHandler for AlwaysPanics {
    fn on_exec(&mut self, _: Envelope<ExecEvent>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("the handler failed");
    }

    fn on_epoch_end(&mut self, _: ConnKey) {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("the handler failed again");
    }
}

#[tokio::test]
async fn a_session_dropped_as_its_handler_panics_tells_no_endpoints_end() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (trade_url, account_url) = (trade.url(), account.url());
    let calls = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&calls);
    let venue = Two::leak();
    let driver = thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (config, _) = setup(venue, &trade_url, &account_url, floor(10));
        let (mut session, _control) = ExecSession::new(config, AlwaysPanics(seen)).unwrap();
        rt.block_on(session.run())
    });
    let mut t = trade.accept().await;
    let mut a = account.accept().await;
    let _ = (t.recv().await, a.recv().await);
    a.send("mode|m=halted");
    let joined = tokio::task::spawn_blocking(move || driver.join());
    assert!(joined.await.unwrap().is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------------------------
// What a session refuses to drive.
// ---------------------------------------------------------------------------------------------

/// An in-process venue end that answers nothing.
struct Silent;

impl OrderEntryPeer for Silent {
    fn open(&mut self, _: MonoNs, _: WallNs) {}
    fn close(&mut self, _: MonoNs, _: WallNs) {}
    fn on_frame(&mut self, _: &[u8]) {}
    fn on_market(&mut self, _: &Envelope<fbc_core::MdEvent>) {}
    fn on_market_epoch_end(&mut self, _: ConnKey) {}
    fn next_due(&self) -> Option<MonoNs> {
        None
    }
    fn take_due(&mut self, _: MonoNs) -> Vec<Vec<u8>> {
        Vec::new()
    }
}

#[test]
fn a_session_refuses_endpoints_it_cannot_tell_apart_number_or_open() {
    let config = |account: &str| setup(Two::leak(), "ws://127.0.0.1:1/t", account, floor(10)).0;
    // Two endpoints on one stream.
    let mut same = config("ws://127.0.0.1:1/a");
    same.cfg.insert(STREAMS, "same");
    let err = ExecSession::new(same, |_| {}).err().unwrap();
    assert_eq!(err, ExecSessionError::SharedStream(EXEC_STREAM));
    // No connection number left for the second.
    let mut last = config("ws://127.0.0.1:1/a");
    last.conn = u16::MAX;
    let err = ExecSession::new(last, |_| {}).err().unwrap();
    assert_eq!(
        err,
        ExecSessionError::Session(SessionError::NoConnectionLeft)
    );
    // A second URL that cannot be opened.
    let err = ExecSession::new(config("http://127.0.0.1:1/a"), |_| {});
    assert!(matches!(
        err.err().unwrap(),
        ExecSessionError::Session(SessionError::Url(_))
    ));
    // An in-process stream stands in for exactly one connection (decision 0104).
    let stream = InProcessStream::new(Rc::new(RefCell::new(Silent)));
    let codec = Box::new(ToyExec::new(Box::new(ToySigner)));
    let err = ExecSession::in_process(config("ws://127.0.0.1:1/a"), codec, stream, |_| {});
    assert_eq!(err.err().unwrap(), ExecSessionError::Endpoints(2));
}

// ---------------------------------------------------------------------------------------------
// Codex's review of PR #188.
// ---------------------------------------------------------------------------------------------

/// A journal sink another thread reads: the records offered, as `Kept` keeps them.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<Record>>>);

impl JournalSink for Shared {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        self.0.lock().unwrap().push(record.clone());
        Recorded::Ok
    }

    fn record_ref(&mut self, _: TrafficClass, _: WallNs, record: RecordRef<'_>) -> Recorded {
        self.0.lock().unwrap().push(record.to_record());
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::Ok
    }
}

/// Codex P2 r4323792811: a codec that panics as the run's end stamps the frame waiting on the
/// account stream leaves that epoch journaled closed once, not again as the session drops while
/// unwinding.
#[tokio::test]
async fn a_codec_panicking_as_a_stop_stamps_an_account_frame_journals_its_epoch_closed_once() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (trade_url, account_url) = (trade.url(), account.url());
    let records = Shared::default();
    let journal = records.clone();
    let venue = Two::leak();
    let driver = thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (config, _) = setup(venue, &trade_url, &account_url, floor(10));
        let log = Log::default();
        let handler = Keep::new(&log);
        let slot = Rc::clone(&handler.control);
        let (mut session, control) = ExecSession::new(config, handler).unwrap();
        session.set_journal(Journal::new(Rc::new(RefCell::new(journal))));
        *slot.borrow_mut() = Some(control);
        rt.block_on(session.run())
    });
    let mut t = trade.accept().await;
    let mut a = account.accept().await;
    let _ = (t.recv().await, a.recv().await);
    // The handler stops the session on the first; the second waits behind it.
    a.send_all(["mode|m=reduceonly".to_owned(), "boom".to_owned()]);
    let joined = tokio::task::spawn_blocking(move || driver.join());
    assert!(joined.await.unwrap().is_err());
    let records = records.0.lock().unwrap();
    let closed = records.iter().filter(
        |r| matches!(r, Record::Control { ev: ControlEvent::Closed(k), .. } if *k == acct(0)),
    );
    assert_eq!(closed.count(), 1, "{records:?}");
}

/// A handler that notes, for each event, whether the session took places then.
struct Placing {
    orders: Rc<RefCell<Option<ExecOrders>>>,
    seen: Rc<RefCell<Vec<(ExecEvent, bool)>>>,
}

impl ExecHandler for Placing {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let placing = self.orders.borrow().as_ref().unwrap().may_place();
        self.seen.borrow_mut().push((env.body, placing));
    }
}

/// Codex P2 r4323792819: once the order connection's epoch ends in a batch that also wrote to
/// the account stream, an event heard while that write waits finds the session taking no
/// places.
#[tokio::test]
async fn an_event_heard_while_a_routed_write_waits_after_the_order_epoch_closed_takes_no_places() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let venue = Two::leak();
    let (mut config, _) = setup(venue, &trade.url(), &account.url(), floor(10));
    config.cfg.insert(HTTP, &http.url(""));
    let (orders, seen) = (Rc::default(), Rc::default());
    let handler = Placing {
        orders: Rc::clone(&orders),
        seen: Rc::clone(&seen),
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *orders.borrow_mut() = Some(session.orders());
    let watch = Rc::clone(&seen);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The order connection armed and resynced: it takes places.
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        let resync = t.recv().await;
        let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
        t.send(&format!("item|rpc={rpc}|i=0|res=ok"));
        t.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
        until(|| watch.borrow().len() == 4).await;
        assert!(watch.borrow().iter().any(|(_, placing)| *placing));
        // An account request out; the account stream stops reading.
        a.send("ask|path=/x");
        let asked = http.request().await;
        let release = a.hold();
        // One batch writes 64 MiB to the account stream, which waits, and ends the order
        // connection's epoch.
        t.send("both|kb=65536");
        assert_eq!(t.next().await, None);
        asked.answer("HTTP/1.1 200 OK", "now").await;
        until(|| watch.borrow().len() == 5).await;
        drop(control);
        release
    };
    let (run, release) = tokio::join!(session.run(), script);
    drop(release);
    run.unwrap();
    let seen = seen.borrow();
    assert_eq!(seen[4], (mode(VenueMode::Halted), false), "{seen:?}");
}

/// A handler that submits a fee query again each time one is not sent, from the order
/// connection's first end until it hears an account event.
struct Resubmitting {
    orders: Rc<RefCell<Option<ExecOrders>>>,
    on: bool,
    log: Log,
}

impl Resubmitting {
    fn submit(&self) {
        let orders = self.orders.borrow();
        let _ = orders
            .as_ref()
            .unwrap()
            .submit_control(ControlCommand::FeeQuery);
    }
}

impl ExecHandler for Resubmitting {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.on = false;
        self.log.borrow_mut().push(Heard::Event(Box::new(env)));
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        if key == self::key(0) {
            self.on = true;
            self.submit();
        }
    }

    fn on_submitted(&mut self, handle: fbc_core::SubmitHandle) {
        if self.on && handle.receipt.is_err() {
            self.submit();
        }
    }
}

/// Codex P2 r4323792829: while the order connection waits to reconnect, a handler that submits
/// again from every refusal does not starve the account stream.
#[tokio::test]
async fn commands_submitted_without_end_while_the_order_connection_is_down_starve_no_account_frame()
{
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let venue = Two::leak();
    let (config, _) = setup(venue, &trade.url(), &account.url(), floor(60_000));
    let (orders, log) = (Rc::default(), Log::default());
    let handler = Resubmitting {
        orders: Rc::clone(&orders),
        on: false,
        log: Rc::clone(&log),
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *orders.borrow_mut() = Some(session.orders());
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.drop_conn();
        a.send("mode|m=halted");
        until(|| events(&watch).len() == 1).await;
        drop(control);
        assert_eq!(a.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(events(&log)[0].stamp.conn, acct(0));
}

// ---------------------------------------------------------------------------------------------
// Each endpoint's silence window and rotation (FBC-ai32, decisions 0115 and 0160), on the
// paused clock.
// ---------------------------------------------------------------------------------------------

/// Stops tokio's paused clock from jumping while socket I/O is under way: it moves only by
/// `advance`, until the returned sender drops.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Lets every task run a while without moving the clock.
async fn churn() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

/// Lets the session run, without moving the clock, until `done`.
async fn settle(done: impl Fn() -> bool) {
    for _ in 0..100_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("not settled");
}

/// The epochs the handler was told ended, in order.
fn ended(log: &Log) -> Vec<ConnKey> {
    ends(log).into_iter().map(|(_, key)| key).collect()
}

/// The connection `server` accepts next, the clock held still.
async fn accepted(server: &mut ScriptedWs) -> common::Peer {
    for _ in 0..100_000 {
        if let Some(peer) = server.try_accept() {
            return peer;
        }
        tokio::task::yield_now().await;
    }
    panic!("not accepted");
}

/// The next connection `server` accepts, not before a 10 ms floor and as soon as it.
async fn after_the_floor(server: &mut ScriptedWs) -> common::Peer {
    advance(ms(9)).await;
    churn().await;
    assert!(
        server.try_accept().is_none(),
        "reconnected before the floor"
    );
    advance(ms(1)).await;
    accepted(server).await
}

/// A session of the two endpoints under `liveness`, a drop reconnecting after 10 ms; with
/// `lifetime_ms`, the venue declares that order-entry lifetime.
fn living(
    trade: &ScriptedWs,
    account: &ScriptedWs,
    liveness: fbc_runtime::Liveness,
    lifetime_ms: Option<&str>,
) -> ExecSessionConfig {
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.liveness = liveness;
    if let Some(lifetime) = lifetime_ms {
        config.cfg.insert(LIFETIME_MS, lifetime);
    }
    config
}

/// The account stream hears nothing within the window while the order connection hears the
/// venue's pings: the account's epoch alone ends, at the window, with no close frame and before
/// a codec timer due then fires on it, and it reconnects through its own pacing while the order
/// connection's epoch stays open. Which of the two deadlines due at once the session sees first
/// turns on the polling order, so it is tried on four epochs, each reached by another number of
/// turns.
#[tokio::test(start_paused = true)]
async fn a_silent_account_stream_ends_only_its_own_epoch_and_fires_no_timer_due_then() {
    const EPOCHS: u32 = 4;
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(5_000), ms(1)).unwrap();
    let config = living(&trade, &account, liveness, None);
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        assert!(t.recv().await.starts_with("auth|ts="));
        for epoch in 0..EPOCHS {
            assert!(a.recv().await.starts_with("auth|ts="));
            // The order connection hears a ping each time the account stream reopens.
            t.ping();
            assert_eq!(t.recv().await, common::PONG);
            // A timer due as the account's window runs out, then `epoch` frames more; each
            // relay shows the frames before it heard.
            a.send("arm|ms=5000");
            for _ in 0..=epoch {
                a.send("relay|to=1");
                assert_eq!(t.recv().await, "said|from=2");
            }
            let heard = Instant::now();
            advance(ms(4_000)).await;
            t.ping();
            assert_eq!(t.recv().await, common::PONG);
            advance(heard + ms(5_000) - ms(1) - Instant::now()).await;
            churn().await;
            let before: Vec<_> = (0..epoch).map(acct).collect();
            assert_eq!(ended(&watch), before);
            advance(ms(1)).await;
            let after: Vec<_> = (0..=epoch).map(acct).collect();
            settle(|| ended(&watch) == after).await;
            // Let go with no timer's frame and no close frame written first.
            assert_eq!(a.next().await, None);
            assert!(!a.client_closed());
            a = after_the_floor(&mut account).await;
        }
        assert!(a.recv().await.starts_with("auth|ts="));
        // The order connection's epoch stayed open throughout.
        t.ping();
        assert_eq!(t.recv().await, common::PONG);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, u64::from(EPOCHS));
    assert_eq!(session.current(), key(0));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(EPOCHS)));
    let mut told: Vec<_> = (0..EPOCHS).map(|e| (acct(e), EndCause::Silence)).collect();
    told.push((key(0), EndCause::Stopped));
    assert_eq!(why(&log)[..told.len()], told);
}

/// The reverse: the order connection hears nothing within the window while the account stream
/// hears the venue's pings. The order connection's epoch alone ends, and the account stream's
/// stays open through its reconnect.
#[tokio::test(start_paused = true)]
async fn a_silent_order_connection_leaves_the_account_stream_open() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(5_000), ms(1)).unwrap();
    let config = living(&trade, &account, liveness, None);
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        advance(ms(4_000)).await;
        a.ping();
        assert_eq!(a.recv().await, common::PONG);
        advance(ms(999)).await;
        churn().await;
        assert!(ended(&watch).is_empty());
        advance(ms(1)).await;
        settle(|| ended(&watch) == [key(0)]).await;
        assert_eq!(t.next().await, None);
        assert!(!t.client_closed());
        let mut t2 = after_the_floor(&mut trade).await;
        assert!(t2.recv().await.starts_with("auth|ts="));
        // The account stream's epoch stayed open through the reconnect.
        advance(ms(3_000)).await;
        a.ping();
        assert_eq!(a.recv().await, common::PONG);
        assert_eq!(ended(&watch), [key(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, 1);
    assert_eq!(session.current(), key(1));
    let causes = [
        (key(0), EndCause::Silence),
        (key(1), EndCause::Stopped),
        (acct(0), EndCause::Stopped),
    ];
    assert_eq!(why(&log), causes);
}

/// A venue that declares a 10 s order-entry lifetime, under a 2 s margin: each endpoint rotates
/// 8 s after its own epoch opened, alone, with no close frame, and reopens at once. The account
/// stream, dropped 3 s in and reopened after its floor, rotates 8 s after that reopening.
#[tokio::test(start_paused = true)]
async fn each_endpoint_rotates_alone_before_the_venues_lifetime() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(3_600_000), ms(2_000)).unwrap();
    let config = living(&trade, &account, liveness, Some("10000"));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        advance(ms(3_000)).await;
        a.drop_conn();
        settle(|| ended(&watch) == [acct(0)]).await;
        let mut a2 = after_the_floor(&mut account).await;
        let reopened = Instant::now();
        assert!(a2.recv().await.starts_with("auth|ts="));

        // The order connection alone rotates 8 s after it opened, and reopens at once.
        advance(opened + ms(8_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert_eq!(ended(&watch), [acct(0)]);
        advance(ms(1)).await;
        settle(|| ended(&watch) == [acct(0), key(0)]).await;
        assert_eq!(t.next().await, None);
        assert!(!t.client_closed());
        let mut t2 = accepted(&mut trade).await;
        assert!(t2.recv().await.starts_with("auth|ts="));

        // The account stream rotates 8 s after its own reopening, and reopens at once.
        advance(reopened + ms(8_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert_eq!(ended(&watch), [acct(0), key(0)]);
        advance(ms(1)).await;
        settle(|| ended(&watch) == [acct(0), key(0), acct(1)]).await;
        assert_eq!(a2.next().await, None);
        assert!(!a2.client_closed());
        let mut a3 = accepted(&mut account).await;
        assert!(a3.recv().await.starts_with("auth|ts="));
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.silences), (2, 0));
    let causes = [
        (acct(0), CLOSED),
        (key(0), EndCause::Rotation),
        (acct(1), EndCause::Rotation),
        (key(1), EndCause::Stopped),
        (acct(2), EndCause::Stopped),
    ];
    assert_eq!(why(&log), causes);
    assert_eq!(session.current(), key(1));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(2)));
}

/// What the handler heard of epoch `key`, its events and the frames it could not decode: how
/// many before it was told `key` ended, and how many after.
fn heard_around_its_end(log: &Log, key: ConnKey) -> (usize, usize) {
    let (mut before, mut after, mut over) = (0, 0, false);
    for h in log.borrow().iter() {
        let of_it = match h {
            Heard::Event(env) => env.stamp.conn == key,
            Heard::Undecoded(k) => *k == key,
            Heard::End(k) => {
                over |= *k == key;
                false
            }
        };
        match (of_it, over) {
            (true, false) => before += 1,
            (true, true) => after += 1,
            (false, _) => {}
        }
    }
    (before, after)
}

/// A handler that keeps what it hears, as [`Keep`] does, and moves the paused clock by `by` as
/// it first hears epoch `on`, an event or a frame it cannot decode, so the session takes the
/// rest of that input, and every input after it, with the clock moved, whatever its socket
/// already holds.
struct MovesTheClock {
    keep: Keep,
    on: ConnKey,
    by: Option<Duration>,
}

impl MovesTheClock {
    fn new(log: &Log, on: ConnKey, by: Duration) -> MovesTheClock {
        MovesTheClock {
            keep: Keep::new(log),
            on,
            by: Some(by),
        }
    }

    /// Moves the clock, once, when `key` is the epoch it waits to hear.
    fn heard(&mut self, key: ConnKey) {
        if key == self.on
            && let Some(by) = self.by.take()
        {
            // `advance` moves the clock as it is first polled, then yields; the yield is not
            // waited for here.
            let _ = advance(by).now_or_never();
        }
    }
}

impl ExecHandler for MovesTheClock {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let key = env.stamp.conn;
        self.keep.on_exec(env);
        self.heard(key);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.keep.on_epoch_cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.keep.on_epoch_end(key);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.keep.on_decode_error(key);
        self.heard(key);
    }
}

/// The order connection `t`, dropped 1 s in, then its next epoch, opened after its 10 ms floor
/// and authenticating, so it rotates after the account stream does.
async fn the_order_connection_reopened(
    trade: &mut ScriptedWs,
    t: common::Peer,
    log: &Log,
) -> common::Peer {
    advance(ms(1_000)).await;
    t.drop_conn();
    settle(|| ended(log) == [key(0)]).await;
    let mut t2 = after_the_floor(trade).await;
    assert!(t2.recv().await.starts_with("auth|ts="));
    t2
}

/// An account stream whose frames are still waiting as its rotation falls due rotates on the
/// turn that finds it due, after the one frame that turn read, and not only once its socket is
/// empty (decision 0160 items 6 and 8; Codex P2 r4734784268 on PR #310): counted, let go with no
/// close frame and reopened at once, while the order connection, reopened later, stays open.
/// The burst goes out in one flushed write, so the frames after its first are as good as
/// certain to be waiting when the handler moves the clock to the rotation as it hears that
/// first frame's event. Whatever is waiting, the account stream rotates after that one frame:
/// the frame is heard before the epoch's end (item 4), what it asked for on the order
/// connection goes out there before anything later, as an order connection's input's effects
/// go out before it rotates (item 6), and nothing after it is heard.
#[tokio::test(start_paused = true)]
async fn an_account_stream_whose_frames_keep_arriving_rotates_as_its_rotation_falls_due() {
    /// The frames of the burst, about 7 KiB in all.
    const BURST: usize = 1_000;
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(3_600_000), ms(2_000)).unwrap();
    let config = living(&trade, &account, liveness, Some("10000"));
    let log = Log::default();
    let handler = MovesTheClock::new(&log, acct(0), ms(1));
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        let mut t2 = the_order_connection_reopened(&mut trade, t, &watch).await;
        advance(opened + ms(8_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert_eq!(ended(&watch), [key(0)]);

        // A frame whose event moves the clock to the rotation and which asks for a frame on the
        // order connection, then frames the codec cannot decode, each asking for nothing.
        let first = std::iter::once("note|to=1".to_owned());
        a.send_all(first.chain(std::iter::repeat_n("noise".to_owned(), BURST - 1)));
        settle(|| ended(&watch).contains(&acct(0))).await;
        let heard = heard_around_its_end(&watch, acct(0));
        assert_eq!(
            heard,
            (1, 0),
            "of the {BURST} frames, those the account stream heard before and after its end"
        );
        assert_eq!(a.next().await, None);
        assert!(!a.client_closed());
        let mut a2 = accepted(&mut account).await;
        assert!(a2.recv().await.starts_with("auth|ts="));
        // What the first frame asked for went out on the order connection before anything
        // after it, and that connection's epoch stayed open throughout.
        t2.ping();
        assert_eq!(t2.recv().await, "said|from=2");
        assert_eq!(t2.recv().await, common::PONG);
        assert_eq!(ended(&watch), [key(0), acct(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.silences), (1, 0));
    assert_eq!(session.current(), key(1));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

/// An input of the account stream that ends its epoch on the turn its rotation falls due ends
/// it as a drop, not a rotation (decision 0160 items 6 and 8): its epoch ended once, counted as
/// neither a rotation nor a silence, and its next opened only after the pacing's floor, while
/// the order connection, reopened later, stays open.
#[tokio::test(start_paused = true)]
async fn an_account_input_that_ends_its_epoch_as_its_rotation_falls_due_is_a_drop() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(3_600_000), ms(2_000)).unwrap();
    let config = living(&trade, &account, liveness, Some("10000"));
    let log = Log::default();
    let handler = MovesTheClock::new(&log, acct(0), ms(1));
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        let mut t2 = the_order_connection_reopened(&mut trade, t, &watch).await;
        advance(opened + ms(8_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert_eq!(ended(&watch), [key(0)]);

        // A frame whose event moves the clock to the rotation and which asks to reconnect its
        // own stream.
        a.send("quit");
        settle(|| ended(&watch).contains(&acct(0))).await;
        assert_eq!(a.next().await, None);
        let mut a2 = after_the_floor(&mut account).await;
        assert!(a2.recv().await.starts_with("auth|ts="));
        // The order connection's epoch stayed open throughout.
        t2.ping();
        assert_eq!(t2.recv().await, common::PONG);
        assert_eq!(ended(&watch), [key(0), acct(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.silences), (0, 0));
    assert_eq!(log.causes.of(CONN + 1)[0], asked("quit"));
    assert_eq!(heard_around_its_end(&log, acct(0)), (1, 0));
    assert_eq!(session.current(), key(1));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

/// On the account stream, a window that runs out during an input, on the turn its rotation
/// falls due, is a silence and not a rotation (decision 0160 items 3, 6 and 8): its next epoch
/// waits the pacing's floor, while the order connection, heard since and reopened later, stays
/// open. The input is an HTTP result, which starts no window again (item 2), and the handler
/// moves the clock onto both deadlines as it hears that result's event.
#[tokio::test(start_paused = true)]
async fn an_account_window_run_out_by_an_input_on_its_rotations_turn_is_a_silence() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    // A 6 s window; each connection rotates 8 s after it opened.
    let liveness = fbc_runtime::Liveness::new(ms(6_000), ms(2_000)).unwrap();
    let mut config = living(&trade, &account, liveness, Some("10000"));
    config.cfg.insert(HTTP, &http.url(""));
    let log = Log::default();
    let handler = MovesTheClock::new(&log, acct(0), ms(2_000));
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        let mut t2 = the_order_connection_reopened(&mut trade, t, &watch).await;
        // The account stream last hears a frame 2 s in, which asks for a request, so its window
        // runs out 8 s in, as its rotation falls due.
        advance(opened + ms(2_000) - Instant::now()).await;
        a.send("ask|path=/x");
        let asked = http.request().await;
        // The order connection is heard 4 s in, so its window outlasts the account stream's.
        advance(ms(2_000)).await;
        t2.ping();
        assert_eq!(t2.recv().await, common::PONG);
        // The answer comes 6 s in; the handler moves the clock 2 s as it hears its event.
        advance(opened + ms(6_000) - Instant::now()).await;
        churn().await;
        assert_eq!(ended(&watch), [key(0)]);
        asked.answer("HTTP/1.1 200 OK", "now").await;
        settle(|| ended(&watch).contains(&acct(0))).await;
        // What the result asked for went out, then the socket was let go with no close frame.
        assert_eq!(a.recv().await, "got|on=2");
        assert_eq!(a.next().await, None);
        assert!(!a.client_closed());
        let mut a2 = after_the_floor(&mut account).await;
        assert!(a2.recv().await.starts_with("auth|ts="));
        // The order connection's epoch stayed open throughout.
        t2.ping();
        assert_eq!(t2.recv().await, common::PONG);
        assert_eq!(ended(&watch), [key(0), acct(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.silences), (0, 1));
    assert_eq!(log.causes.of(CONN + 1)[0], EndCause::Silence);
    assert_eq!(session.current(), key(1));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

/// An account stream that hears nothing from its open ends one window after it, its window
/// running from the open as the order connection's does (decision 0160 items 2 and 8), with no
/// close frame, and reconnects after its floor, while the order connection, which hears the
/// venue's ping, stays open.
#[tokio::test(start_paused = true)]
async fn an_account_stream_that_hears_nothing_ends_one_window_after_its_open() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(5_000), ms(1)).unwrap();
    let config = living(&trade, &account, liveness, None);
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        advance(ms(4_000)).await;
        t.ping();
        assert_eq!(t.recv().await, common::PONG);
        advance(opened + ms(5_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert!(ended(&watch).is_empty());
        advance(ms(1)).await;
        settle(|| ended(&watch) == [acct(0)]).await;
        assert_eq!(a.next().await, None);
        assert!(!a.client_closed());
        let mut a2 = after_the_floor(&mut account).await;
        assert!(a2.recv().await.starts_with("auth|ts="));
        t.ping();
        assert_eq!(t.recv().await, common::PONG);
        assert_eq!(ended(&watch), [acct(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, 1);
    assert_eq!(why(&log)[0], (acct(0), EndCause::Silence));
    assert_eq!(session.current(), key(0));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

/// On the account stream, a window that runs out as the rotation falls due is a silence
/// (decision 0160 items 3 and 8): its next epoch waits the pacing's floor, while the order
/// connection, heard meanwhile, rotates at the same instant and reopens at once.
#[tokio::test(start_paused = true)]
async fn an_account_window_that_runs_out_as_its_rotation_falls_due_is_a_silence() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    // Both fall due 5 s after the open, where the account stream heard nothing.
    let liveness = fbc_runtime::Liveness::new(ms(5_000), ms(5_000)).unwrap();
    let config = living(&trade, &account, liveness, Some("10000"));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let opened = Instant::now();
        let _ = (t.recv().await, a.recv().await);
        advance(ms(4_000)).await;
        t.ping();
        assert_eq!(t.recv().await, common::PONG);
        advance(opened + ms(5_000) - ms(1) - Instant::now()).await;
        churn().await;
        assert!(ended(&watch).is_empty());
        advance(ms(1)).await;
        settle(|| ended(&watch).len() == 2).await;
        let seen = ended(&watch);
        assert!(
            seen.contains(&key(0)) && seen.contains(&acct(0)),
            "{seen:?}"
        );
        assert_eq!((t.next().await, a.next().await), (None, None));
        assert!(!t.client_closed() && !a.client_closed());
        let mut t2 = accepted(&mut trade).await;
        let mut a2 = after_the_floor(&mut account).await;
        assert!(t2.recv().await.starts_with("auth|ts="));
        assert!(a2.recv().await.starts_with("auth|ts="));
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.silences, counters.rotations), (1, 1));
    assert_eq!(log.causes.of(CONN + 1)[0], EndCause::Silence);
    assert_eq!(log.causes.of(CONN)[0], EndCause::Rotation);
    assert_eq!(session.current(), key(1));
    assert_eq!(session.current_on(ACCOUNT), Some(acct(1)));
}

/// A frame that arrives on the account stream while a write there holds the session past the
/// window is heard once the write is done (decision 0160 items 2 and 8): the account's epoch
/// stays open, the frame is decoded, and no silence is counted. The order connection's window
/// runs out meanwhile too, behind the venue's ping, which is heard as well.
#[tokio::test(start_paused = true)]
async fn a_frame_that_waited_behind_a_held_account_write_is_heard_not_silence() {
    // A play the kernel refused its 64 MiB write is played again, at most three times (the
    // kernel's refusal of such a write, as exec_session.rs's `replayed` says).
    let mut plays = 0;
    let (said, silences, ends) = loop {
        plays += 1;
        let (seen, refused) = play_a_frame_behind_a_held_account_write().await;
        if !refused || plays == 3 {
            break seen;
        }
    };
    assert!(said, "the relay was not heard");
    assert_eq!(silences, 0);
    assert!(ends.is_empty(), "{ends:?}");
}

/// One play of the test above: whether the relay behind the write was heard, the silences
/// counted and the epochs ended before the stop; and whether the kernel refused the write.
async fn play_a_frame_behind_a_held_account_write() -> ((bool, u64, Vec<ConnKey>), bool) {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let liveness = fbc_runtime::Liveness::new(ms(5_000), ms(1)).unwrap();
    let config = living(&trade, &account, liveness, None);
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Keep::new(&log)).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // A 64 MiB frame on the account stream, which its peer holds back, and a relay behind
        // it; the venue pings the order connection meanwhile, and both windows run out.
        a.send("big|kb=65536");
        a.send("relay|to=1");
        let release = a.hold();
        churn().await;
        t.ping();
        churn().await;
        advance(ms(6_000)).await;
        churn().await;
        release.send(()).unwrap();
        let big = a.next().await;
        let mut said = false;
        if big.is_some() {
            assert_eq!(big.map(|text| text.len()), Some(65_536 * 1024));
            // Read what the order connection's peer heard as it comes, without waiting for a
            // relay that may never come.
            for _ in 0..50 {
                churn().await;
                while let Some(Some(text)) = t.next().now_or_never() {
                    said |= text == "said|from=2";
                }
            }
        }
        let early = ended(&watch);
        drop(control);
        (said, early)
    };
    let (run, (said, early)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    let refused = !said && counters.silences == 0 && counters.write_stalls == 0;
    ((said, counters.silences, early), refused)
}

// ---------------------------------------------------------------------------------------------
// Drain then stop (FBC-s3p2, decision 0169).
// ---------------------------------------------------------------------------------------------

/// What a drain test's handler does as it hears an event of a mode.
#[derive(Clone, Copy, Debug)]
enum Hook {
    /// Asks the session to drain within the first bound, then asks again within the second.
    Drain(Duration, Option<Duration>),
    /// Submits that many fee queries, then asks the session to drain within a second.
    SubmitThenDrain(usize),
    /// Submits that many fee queries.
    Submit(usize),
    /// Sleeps that long in real time.
    Sleep(Duration),
    /// Spends the task's cooperative budget, so the session's next read or poll finds it spent.
    Spend,
    /// Notes what the session's orders read.
    Look,
    /// Hands the control the handler holds to a task of its own, which drops it once the
    /// session's task next yields (the test's runtime has one thread, so the task runs no
    /// sooner).
    StopNext,
    /// A [`Hook::StopNext`], then spends the budget, so the session's next read or poll yields
    /// first.
    SpendThenStop,
    /// Has a task of its own move the paused clock on by that much once the session's task next
    /// yields, as a [`Hook::StopNext`] drops the control.
    PassNext(Duration),
    /// Drops the control the handler holds at once, as the handler is handed the event.
    StopNow,
    /// Spends the task's cooperative budget down to that many units. With one, the session's next
    /// read finds one left and its second read of the socket finds none.
    Leave(usize),
    /// Writes this text on the handler's [`Plain`] connection, from the session's own thread,
    /// and returns once it has been delivered to the session's socket.
    Write(&'static str),
    /// Writes the first half of a frame of this text on the handler's [`Plain`] connection, as
    /// [`Hook::Write`] does, keeping the second half for a [`Hook::Rest`].
    Half(&'static str),
    /// Hands the second half of the frame a [`Hook::Half`] began to a task of its own, which
    /// writes it once the session's task next yields (the test's runtime has one thread, so the
    /// task runs no sooner) and ends once it has been delivered.
    Rest,
    /// Answers the handler's held HTTP request with a header of that many bytes, from the
    /// session's own thread ([`answer_now`]), and returns once the answer has been delivered.
    Answer(usize),
}

/// Spends the cooperative budget of the task's poll down to `left` units, if it has more.
fn leave(left: usize) {
    let spend = std::future::poll_fn(|cx| {
        let mut units = Vec::new();
        while tokio::task::coop::has_budget_remaining()
            && let Poll::Ready(unit) = tokio::task::coop::poll_proceed(cx)
        {
            units.push(unit);
        }
        // A unit given back puts the budget where it stood before it was taken.
        let given_back = units.len().saturating_sub(left);
        for (n, unit) in units.into_iter().enumerate() {
            if n != given_back {
                unit.made_progress();
            }
        }
        Poll::Ready(())
    });
    let _ = spend.now_or_never();
}

/// What a drain test's handler read of the session's orders at a [`Hook::Look`].
#[derive(Debug, PartialEq)]
struct Looked {
    may_place: bool,
    may_place_on: bool,
    unprotected: usize,
    submit: Result<RpcId, SubmitRefusal>,
}

/// Which outcomes a [`Drains`] handler asks the drain on.
type OutcomeTest = fn(&SubmitOutcome) -> bool;

/// Each command's report: its request id, and whether it was sent or why not.
type Reports = Rc<RefCell<Vec<(RpcId, Result<(), NotSentReason>)>>>;

/// A handler that keeps what it hears, as [`Keep`] does (dropping the control it holds on the
/// first `ReduceOnly` mode), and does what `hooks` say on each event of their mode, in order;
/// with `drain_on_sent`, it asks the drain once the first command is reported sent, and with
/// `drain_on_outcome` once it is first handed an outcome its test holds for. It keeps every
/// report of a command and every look at the session's orders.
struct Drains {
    keep: Keep,
    hooks: Vec<(VenueMode, Hook)>,
    drain_on_sent: Option<Duration>,
    drain_on_outcome: Option<(Duration, OutcomeTest)>,
    /// Drops the control it holds on the first command reported not sent.
    drop_on_not_sent: bool,
    orders: Rc<RefCell<Option<ExecOrders>>>,
    reports: Reports,
    looked: Rc<RefCell<Vec<Looked>>>,
    /// The connection a [`Hook::Write`] writes on, once the test has accepted it.
    plain: Rc<RefCell<Option<Plain>>>,
    /// The connection of the request a [`Hook::Answer`] answers, once the test holds it.
    asked: Rc<RefCell<Option<TcpStream>>>,
}

impl Drains {
    fn new(log: &Log, hooks: Vec<(VenueMode, Hook)>) -> Drains {
        Drains {
            keep: Keep::new(log),
            hooks,
            drain_on_sent: None,
            drain_on_outcome: None,
            drop_on_not_sent: false,
            orders: Rc::default(),
            reports: Rc::default(),
            looked: Rc::default(),
            plain: Rc::default(),
            asked: Rc::default(),
        }
    }

    /// Asks the session to drain within `within`, while the handler holds its control.
    fn drain(&self, within: Duration) {
        if let Some(control) = &*self.keep.control.borrow() {
            control.drain_then_stop(bound(within));
        }
    }

    fn submit(&self, n: usize) {
        let orders = self.orders.borrow();
        let orders = orders.as_ref().expect("the session's orders");
        for _ in 0..n {
            orders.submit_control(ControlCommand::FeeQuery).unwrap();
        }
    }

    fn run(&self, hook: Hook) {
        match hook {
            Hook::Drain(first, again) => {
                self.drain(first);
                if let Some(again) = again {
                    self.drain(again);
                }
            }
            Hook::SubmitThenDrain(n) => {
                self.submit(n);
                self.drain(Duration::from_secs(1));
            }
            Hook::Submit(n) => self.submit(n),
            Hook::Sleep(d) => thread::sleep(d),
            Hook::Spend => {
                while tokio::task::coop::has_budget_remaining() {
                    let _ = tokio::task::coop::consume_budget().now_or_never();
                }
            }
            Hook::StopNext => {
                if let Some(control) = self.keep.control.borrow_mut().take() {
                    tokio::spawn(async move { drop(control) });
                }
            }
            Hook::SpendThenStop => {
                self.run(Hook::StopNext);
                self.run(Hook::Spend);
            }
            Hook::PassNext(d) => {
                tokio::spawn(tokio::time::advance(d));
            }
            Hook::StopNow => drop(self.keep.control.borrow_mut().take()),
            Hook::Leave(units) => leave(units),
            Hook::Write(text) => {
                let mut plain = self.plain.borrow_mut();
                plain.as_mut().expect("the plain connection").write(text);
            }
            Hook::Half(text) => {
                let mut plain = self.plain.borrow_mut();
                plain.as_mut().expect("the plain connection").half(text);
            }
            Hook::Rest => {
                let mut plain = self.plain.borrow_mut();
                plain.as_mut().expect("the plain connection").rest();
            }
            Hook::Answer(header) => {
                let asked = self.asked.borrow_mut().take();
                answer_now(vec![asked.expect("the held request")], header);
            }
            Hook::Look => {
                let orders = self.orders.borrow();
                let orders = orders.as_ref().expect("the session's orders");
                let inst = exec_toy::specs().iter().next().unwrap().id;
                self.looked.borrow_mut().push(Looked {
                    may_place: orders.may_place(),
                    may_place_on: orders.may_place_on(inst),
                    unprotected: orders.unprotected().len(),
                    submit: orders.submit_control(ControlCommand::FeeQuery),
                });
            }
        }
    }
}

impl ExecHandler for Drains {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        if let ExecEvent::Mode { mode, .. } = env.body {
            let hooks = self.hooks.iter().filter(|(m, _)| *m == mode);
            let hooks: Vec<Hook> = hooks.map(|(_, hook)| *hook).collect();
            for hook in hooks {
                self.run(hook);
            }
        }
        if let ExecEvent::Outcome { outcome, .. } = &env.body
            && let Some((within, holds)) = self.drain_on_outcome
            && holds(outcome)
        {
            self.drain_on_outcome = None;
            self.drain(within);
        }
        self.keep.on_exec(env);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.keep.on_epoch_cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.keep.on_epoch_end(key);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.keep.on_decode_error(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let receipt = handle.receipt.map(|_| ());
        let sent = receipt.is_ok();
        self.reports.borrow_mut().push((handle.rpc, receipt));
        if sent && let Some(within) = self.drain_on_sent.take() {
            self.drain(within);
        }
        if !sent && self.drop_on_not_sent {
            drop(self.keep.control.borrow_mut().take());
        }
    }
}

fn bound(within: Duration) -> DrainBound {
    DrainBound::new(within).unwrap()
}

/// Waits `d` in real time while the paused clock, held still by [`freeze`], does not move; the
/// runtime parks on its I/O driver meanwhile.
async fn real_wait(d: Duration) {
    tokio::task::spawn_blocking(move || thread::sleep(d))
        .await
        .unwrap();
}

/// A frame of 64 MiB, the order connection's held write.
const BIG: usize = 64 << 20;

/// Whether the order connection's write of a 64 MiB frame is under way: the session journals a
/// frame just before it writes it.
fn in_write(kept: &RefCell<Kept>) -> bool {
    in_write_on(kept, key(0))
}

/// Whether a write of a 64 MiB frame on epoch `on` is under way, as [`in_write`] tells.
fn in_write_on(kept: &RefCell<Kept>, on: ConnKey) -> bool {
    let kept = kept.borrow();
    let big = |r: &Record| {
        matches!(r, Record::Outbound { conn, frame, .. }
            if *conn == on && frame.bytes().len() >= BIG)
    };
    kept.0.iter().any(big)
}

/// Everything the handler heard, in order, as text.
fn told(log: &Log) -> Vec<String> {
    log.borrow().iter().map(|h| format!("{h:?}")).collect()
}

/// A decoder replay of `records`, as the session with venue configuration `cfg` journaled
/// them, through a fresh venue (its codec counts the `on_open` calls it saw, so it must not
/// share the live one's), comparing what the codec asks for with what the journal holds: what
/// its handler heard, its counters and its exact report.
fn replayed(
    records: &[Record],
    cfg: &VenueConfig,
) -> (Log, ExecReplayCounters, fbc_runtime::ExactReport) {
    let log = Log::new(HeardLog::of_a_replay());
    let config = ExecReplayConfig {
        venue: Two::leak(),
        cfg: cfg.clone(),
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: true,
        dead_man: None,
        dead_man_authority: None,
    };
    let (mut replay, _control) = ExecReplay::new(config, Keep::new(&log)).unwrap();
    for record in records {
        replay.feed(record).unwrap();
    }
    let exact = replay.exact().expect("compared");
    (log, replay.counters(), exact)
}

/// The position of the first of `records` that `is` holds for.
fn first(records: &[Record], is: impl Fn(&Record) -> bool) -> usize {
    let found = records.iter().position(is);
    found.unwrap_or_else(|| panic!("not journaled"))
}

fn is_control(r: &Record, ev: &ControlEvent) -> bool {
    matches!(r, Record::Control { ev: e, .. } if e == ev)
}

/// The number of `records` journaling `ev`.
fn controls(records: &[Record], ev: ControlEvent) -> usize {
    records.iter().filter(|r| is_control(r, &ev)).count()
}

fn inbound(r: &Record, on: ConnKey, text: &str) -> bool {
    matches!(r, Record::Inbound { stamp, bytes, .. }
        if stamp.conn == on && bytes.0 == text.as_bytes())
}

/// The order connection's frames of the done line: one whose write its peer holds back, then
/// those waiting behind it.
const BEHIND: [&str; 6] = [
    "big|kb=65536",
    "mode|m=halted",
    "relay|to=2",
    "arm|ms=0",
    "ask|path=/never",
    "mode|m=bogus",
];

/// The account stream's frames of the done line, which arrive while that write waits.
const AFTER: [&str; 3] = ["mode|m=postonly", "mode|m=cancelonly", "relay|to=1"];

/// The done line (decision 0169 items 2 to 4, 6 and 8): the drain asked from another thread
/// while the order connection's write waits on a peer that stopped reading. What was already
/// waiting on the order connection, what came to the account stream meanwhile, each with its
/// close frame, and an HTTP result on each connection (one on each kept alive, whose exchange
/// ends only on a later poll than the one that read it) are each handed on once the write
/// completes, journaled before its epoch's `Closed`, with nothing they ask for written, no timer
/// due meanwhile fired, and the cooperative budget spent twice on the way; a decoder replay of the
/// journal hands on the same, and exact replay counts what was not written.
#[tokio::test(start_paused = true)]
async fn a_drain_hands_on_every_frame_and_http_result_received_on_both_connections_and_replays_them()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.cfg.insert(HTTP, &http.url(""));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = Drains::new(&log, vec![(VenueMode::Halted, Hook::Spend)]);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // A timer and two requests out on the order connection, one on the account stream.
        t.send_all(["arm|ms=50", "ask|path=/held", "ask|path=/held3"].map(str::to_owned));
        let (one, two) = (http.request().await, http.request().await);
        let (held, held3) = if one.line.ends_with("/held") {
            (one, two)
        } else {
            (two, one)
        };
        a.send("ask|path=/held2");
        let held2 = http.request().await;
        // Frames, then a close frame, waiting behind one whose write the order connection's peer
        // holds back.
        t.send_all(BEHIND.map(str::to_owned));
        t.close_with(1000, "done");
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        // The call, from another thread; the timer falls due while the write waits.
        thread::scope(|s| {
            s.spawn(|| control.drain_then_stop(bound(Duration::MAX)));
        });
        advance(ms(100)).await;
        // Both connections' answers, the account's frames and its close frame arrive.
        tokio::spawn(held.answer_keep_alive("HTTP/1.1 200 OK", "late"));
        tokio::spawn(held3.answer("HTTP/1.1 200 OK", "too"));
        tokio::spawn(held2.answer_keep_alive("HTTP/1.1 200 OK", "now"));
        a.send_all(AFTER.map(str::to_owned));
        a.close_with(1000, "done");
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let mut heard = Vec::new();
        while let Some(text) = t.next().await {
            heard.push(text.len());
        }
        let account_heard = a.next().await;
        (heard, account_heard, t, a, http, trade, control)
    };
    let (run, (heard, account_heard, t, a, mut http, mut trade, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    // Every frame and result already received, handed on, each epoch's end told after them.
    let envs = events(&log);
    let on: Vec<_> = envs
        .iter()
        .map(|e| (e.stamp.conn, e.body.clone()))
        .collect();
    let halted = mode(VenueMode::Halted);
    let want = [
        (key(0), halted.clone()),
        (key(0), halted.clone()),
        (key(0), halted.clone()),
        (acct(0), mode(VenueMode::PostOnly)),
        (acct(0), mode(VenueMode::CancelOnly)),
        (acct(0), halted),
    ];
    assert_eq!(on, want);
    assert_eq!(ends(&log), [(6, key(0)), (6, acct(0))]);
    // Both by the drain, told apart from a stop: the control dropped only once the run returned
    // (FBC-dmlw); the close frame each connection's venue sent before it is not why it ended.
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let undecoded = log
        .borrow()
        .iter()
        .position(|h| matches!(h, Heard::Undecoded(k) if *k == key(0)));
    assert!(
        undecoded.is_some_and(|at| at > 0 && at < 3),
        "{:?}",
        told(&log)
    );
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (13, 0));
    assert_eq!((counters.decode_errors, counters.attempts), (1, 2));
    assert_eq!(counters.refused_effects, 0);
    assert_eq!(session.stale(Input::Event), 0);
    assert_eq!(session.stale(Input::Timer), 0);
    assert_eq!(session.current_on(ACCOUNT), Some(acct(0)));
    // The held write completed, and nothing any drained input asked for was written.
    assert_eq!(heard, [BIG]);
    assert_eq!(account_heard, None);
    assert!(http.try_request().is_none());
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none());
    // The journal: each drained input after the held frame and before both epochs' `Closed`.
    let records = &kept.borrow().0;
    assert!(!records.iter().any(|r| matches!(r, Record::Timer { .. })));
    for k in [key(0), acct(0)] {
        assert_eq!(controls(records, ControlEvent::Opened(k)), 1, "{k:?}");
        assert_eq!(controls(records, ControlEvent::Closed(k)), 1, "{k:?}");
    }
    let big = first(
        records,
        |r| matches!(r, Record::Outbound { frame, .. } if frame.bytes().len() >= BIG),
    );
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(key(0))));
    let closed_acct = first(records, |r| is_control(r, &ControlEvent::Closed(acct(0))));
    assert!(closed < closed_acct);
    let drained = |r: &Record| {
        let on_trade = BEHIND[1..].iter().any(|text| inbound(r, key(0), text));
        let on_acct = AFTER.iter().any(|text| inbound(r, acct(0), text));
        let closing = closing_heard(r, key(0)) || closing_heard(r, acct(0));
        on_trade || on_acct || closing || matches!(r, Record::HttpResult { .. })
    };
    let at: Vec<usize> = (0..records.len())
        .filter(|&i| drained(&records[i]))
        .collect();
    assert_eq!(at.len(), 13, "{at:?}");
    assert!(at.iter().all(|&i| big < i && i < closed), "{at:?}");
    let written = big + first(&records[big..], |r| matches!(r, Record::WriteResult { .. }));
    let out = |r: &Record| matches!(r, Record::Outbound { .. } | Record::HttpRequest { .. });
    assert!(!records[written..].iter().any(out));
    // Decoder replay hands on the same, and counts what the session did not write.
    let (replay_log, replay_counters, exact) = replayed(records, &cfg);
    assert_eq!(told(&replay_log), told(&log));
    assert_eq!(replay_counters.lost_contexts, 0);
    assert_eq!(replay_counters.stale, 0);
    assert!(exact.differences.is_empty(), "{:?}", exact.differences);
    assert_eq!(exact.unwritten, 6);
}

/// The drain the handler asks as it is handed an event hands on the rest of that event's batch,
/// but writes nothing the event asked for; the command it submitted first is reported not
/// sent, and from the drain's beginning the session takes no command and places nothing,
/// though its epoch is armed and resynced (decision 0169 items 2 and 5).
#[tokio::test]
async fn a_drain_the_handler_asks_on_an_event_hands_on_the_rest_of_its_batch_reports_what_waits_and_places_nothing()
 {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![
        (VenueMode::PostOnly, Hook::SubmitThenDrain(1)),
        (VenueMode::Halted, Hook::Look),
    ];
    let handler = Drains::new(&log, hooks);
    let (slot, held, reports, looked) = (
        Rc::clone(&handler.keep.control),
        Rc::clone(&handler.orders),
        Rc::clone(&handler.reports),
        Rc::clone(&handler.looked),
    );
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let orders = session.orders();
    *held.borrow_mut() = Some(session.orders());
    let watch = orders.clone();
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // Armed and resynced: the epoch places.
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        let resync = t.recv().await;
        let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
        t.send(&format!("item|rpc={rpc}|i=0|res=ok"));
        t.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
        until(|| watch.may_place()).await;
        t.send_all(["note|to=1", "mode|m=halted"].map(str::to_owned));
        (t.next().await, a.next().await)
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, (None, None));
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    let tail = &modes[modes.len() - 2..];
    assert_eq!(tail, [mode(VenueMode::PostOnly), mode(VenueMode::Halted)]);
    let reports = reports.borrow();
    assert_eq!(reports.len(), 1, "{reports:?}");
    let (fee, receipt) = reports[0];
    assert_eq!(receipt, Err(NotSentReason::Disconnected));
    let none = Looked {
        may_place: false,
        may_place_on: false,
        unprotected: 0,
        submit: Err(SubmitRefusal::Ended),
    };
    assert_eq!(*looked.borrow(), [none]);
    assert_eq!(
        orders.submit_control(ControlCommand::FeeQuery),
        Err(SubmitRefusal::Ended)
    );
    let records = &kept.borrow().0;
    let encoded = |r: &Record| matches!(r, Record::EncodeCtx { rpc: Some(rpc), .. } if *rpc == fee);
    assert!(!records.iter().any(encoded));
    assert_eq!(session.counters().drained, 1);
}

/// A drain asked as the handler is told its command was sent writes that command, and reports
/// the command submitted after it not sent, nothing of it encoded (decision 0169 items 2 and
/// 5).
#[tokio::test]
async fn a_drain_asked_from_on_submitted_writes_the_command_reported_sent_and_reports_the_next_not_sent()
 {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let mut handler = Drains::new(&log, vec![(VenueMode::PostOnly, Hook::Submit(2))]);
    handler.drain_on_sent = Some(Duration::from_secs(1));
    let (slot, held, reports) = (
        Rc::clone(&handler.keep.control),
        Rc::clone(&handler.orders),
        Rc::clone(&handler.reports),
    );
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    *held.borrow_mut() = Some(session.orders());
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // Authenticated, the arm left pending: control commands still go out (0058).
        t.send(AUTH_ACK);
        let (_armed, _resync) = (t.recv().await, t.recv().await);
        t.send_all(["mode|m=postonly", "mode|m=halted"].map(str::to_owned));
        (t.next().await, t.next().await, a.next().await)
    };
    let (run, (sent, then, account_heard)) = tokio::join!(session.run(), script);
    run.unwrap();
    let reports = reports.borrow();
    let [(a, sent_a), (b, sent_b)] = reports[..] else {
        panic!("{reports:?}");
    };
    assert_eq!((sent_a, sent_b), (Ok(()), Err(NotSentReason::Disconnected)));
    assert_eq!(sent, Some(format!("fees|rpc={}", a.0)));
    assert_eq!((then, account_heard), (None, None));
    let records = &kept.borrow().0;
    let encoded =
        |r: &Record, id| matches!(r, Record::EncodeCtx { rpc: Some(rpc), .. } if *rpc == id);
    let written =
        |r: &Record, id| matches!(r, Record::Outbound { rpc: Some(rpc), .. } if *rpc == id);
    assert!(records.iter().any(|r| encoded(r, a)) && records.iter().any(|r| written(r, a)));
    assert!(!records.iter().any(|r| encoded(r, b) || written(r, b)));
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    let tail = &modes[modes.len() - 2..];
    assert_eq!(tail, [mode(VenueMode::PostOnly), mode(VenueMode::Halted)]);
    assert_eq!(session.counters().drained, 1);
    assert_eq!(ended(&log), [key(0), acct(0)]);
}

/// A drain asked while the order connection waits to reconnect begins at once: the command
/// waiting is reported not sent by the drain's beginning, the account stream alone is drained
/// and let go with a close frame, and nothing reconnects (decision 0169 items 2, 5 and 6).
#[tokio::test]
async fn a_drain_while_the_order_connection_waits_to_reconnect_drains_the_account_stream_alone() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(60_000));
    let log = Log::default();
    let handler = Drains::new(&log, vec![(VenueMode::Halted, Hook::SubmitThenDrain(1))]);
    let (slot, held, reports) = (
        Rc::clone(&handler.keep.control),
        Rc::clone(&handler.orders),
        Rc::clone(&handler.reports),
    );
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    *held.borrow_mut() = Some(session.orders());
    let watch = Rc::clone(&log);
    let script = async move {
        let t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = a.recv().await;
        t.drop_conn();
        until(|| ends(&watch) == [(0, key(0))]).await;
        a.send_all(["mode|m=halted", "mode|m=postonly"].map(str::to_owned));
        let heard = a.next().await;
        (heard, a, trade)
    };
    let (run, (heard, a, mut trade)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, None);
    let on: Vec<_> = events(&log)
        .into_iter()
        .map(|e| (e.stamp.conn, e.body))
        .collect();
    let want = [
        (acct(0), mode(VenueMode::Halted)),
        (acct(0), mode(VenueMode::PostOnly)),
    ];
    assert_eq!(on, want);
    assert_eq!(ends(&log), [(0, key(0)), (2, acct(0))]);
    let causes = [(key(0), CLOSED), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let reports = reports.borrow();
    assert!(
        matches!(reports[..], [(_, Err(NotSentReason::Disconnected))]),
        "{reports:?}"
    );
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.drained), (2, 1));
    assert!(trade.try_accept().is_none());
    assert!(a.client_closed());
}

/// A drain whose bound passes while the handler holds the session is cut: nothing more is read
/// once it has, and it is counted cut; a second call does not move the first call's bound
/// (decision 0169 items 1 and 4).
#[tokio::test]
async fn a_drain_whose_bound_passes_is_cut_and_a_second_call_keeps_the_first_bound() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![
        (
            VenueMode::PostOnly,
            Hook::Drain(ms(200), Some(Duration::from_secs(3_600))),
        ),
        (VenueMode::Halted, Hook::Sleep(ms(300))),
    ];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let modes = ["mode|m=postonly", "mode|m=halted", "mode|m=cancelonly"];
        t.send_all(modes.map(str::to_owned));
        (t.next().await, a.next().await)
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, (None, None));
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    assert_eq!(modes, [mode(VenueMode::PostOnly), mode(VenueMode::Halted)]);
    let records = &kept.borrow().0;
    assert!(
        !records
            .iter()
            .any(|r| inbound(r, key(0), "mode|m=cancelonly"))
    );
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 1));
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
}

/// Dropping the control while the drain runs, here as the handler is handed a drained event,
/// stops it at once: the order connection's epoch is journaled closed, and the frame waiting
/// behind is stamped after its close and handed to no codec (decision 0169 item 7).
#[tokio::test]
async fn dropping_the_control_during_a_drain_stops_it_and_stamps_the_frame_waiting_behind_the_close()
 {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![(
        VenueMode::PostOnly,
        Hook::Drain(Duration::from_secs(1), None),
    )];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let modes = ["mode|m=postonly", "mode|m=reduceonly", "mode|m=halted"];
        t.send_all(modes.map(str::to_owned));
        (t.next().await, a.next().await)
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, (None, None));
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    assert_eq!(
        modes,
        [mode(VenueMode::PostOnly), mode(VenueMode::ReduceOnly)]
    );
    let records = &kept.borrow().0;
    for k in [key(0), acct(0)] {
        assert_eq!(controls(records, ControlEvent::Opened(k)), 1, "{k:?}");
        assert_eq!(controls(records, ControlEvent::Closed(k)), 1, "{k:?}");
    }
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(key(0))));
    let waited = first(records, |r| inbound(r, key(0), "mode|m=halted"));
    assert!(closed < waited, "{records:?}");
    assert_eq!(session.counters().drained, 1);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    // A stop during the drain is a stop, on both (0169 item 7).
    let causes = [(key(0), EndCause::Stopped), (acct(0), EndCause::Stopped)];
    assert_eq!(why(&log), causes);
}

/// A drain asked before the run connects nothing: the run takes nothing, reports the command
/// waiting not sent, and ends (decision 0169 items 1, 2 and 5).
#[tokio::test]
async fn a_drain_asked_before_the_run_connects_nothing() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let fee = session.orders().submit_control(ControlCommand::FeeQuery);
    control.drain_then_stop(bound(Duration::from_secs(1)));
    session.run().await.unwrap();
    drop(control);
    assert_eq!(
        *reports.borrow(),
        [(fee.unwrap(), Err(NotSentReason::Disconnected))]
    );
    assert!(log.borrow().is_empty(), "{:?}", told(&log));
    let counters = session.counters();
    assert_eq!(counters.attempts, 0);
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
}

/// A drain asked while the session waits on both connections, with nothing to take, ends both
/// epochs with a close frame; a command submitted after the call and before the drain began is
/// taken and reported not sent (decision 0169 items 2, 5 and 6).
#[tokio::test]
async fn a_drain_asked_while_the_session_waits_closes_both_connections() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        control.drain_then_stop(bound(Duration::from_secs(1)));
        let fee = orders.submit_control(ControlCommand::FeeQuery);
        let heard = (t.next().await, a.next().await);
        (fee, heard, t, a, control)
    };
    let (run, (fee, heard, t, a, control)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(control);
    assert_eq!(heard, (None, None));
    assert_eq!(
        *reports.borrow(),
        [(fee.unwrap(), Err(NotSentReason::Disconnected))]
    );
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert!(t.client_closed() && a.client_closed());
}

/// A drained input asking to reconnect a stream ends that stream's drain, its own or another's,
/// and nothing reconnects (decision 0169 items 2 and 3).
#[tokio::test]
async fn a_drained_input_that_asks_to_reconnect_ends_that_connections_drain_and_nothing_reconnects()
{
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![(
        VenueMode::PostOnly,
        Hook::Drain(Duration::from_secs(1), None),
    )];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let frames = [
            "mode|m=postonly",
            "bye|to=2",
            "mode|m=halted",
            "bye|to=1",
            "mode|m=cancelonly",
        ];
        t.send_all(frames.map(str::to_owned));
        let heard = (t.next().await, a.next().await);
        (heard, t, a, trade, account)
    };
    let (run, (heard, t, a, mut trade, mut account)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, (None, None));
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    assert_eq!(modes, [mode(VenueMode::PostOnly), mode(VenueMode::Halted)]);
    let records = &kept.borrow().0;
    assert!(
        !records
            .iter()
            .any(|r| inbound(r, key(0), "mode|m=cancelonly"))
    );
    let counters = session.counters();
    assert_eq!((counters.drained, counters.attempts), (3, 2));
    assert_eq!(ended(&log), [key(0), acct(0)]);
    // The reconnects the drained inputs asked for end its reads alone.
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
}

/// An in-process venue end that makes `frames` due together `after` its stream opened, and
/// counts the closes it is told.
struct Burst {
    frames: Vec<Vec<u8>>,
    after: Duration,
    due: Option<MonoNs>,
    closes: u32,
}

impl OrderEntryPeer for Burst {
    fn open(&mut self, mono: MonoNs, _: WallNs) {
        let after = u64::try_from(self.after.as_nanos()).unwrap();
        self.due = Some(MonoNs(mono.0 + after));
    }
    fn close(&mut self, _: MonoNs, _: WallNs) {
        self.closes += 1;
    }
    fn on_frame(&mut self, _: &[u8]) {}
    fn on_market(&mut self, _: &Envelope<fbc_core::MdEvent>) {}
    fn on_market_epoch_end(&mut self, _: ConnKey) {}
    fn next_due(&self) -> Option<MonoNs> {
        self.due.filter(|_| !self.frames.is_empty())
    }
    fn take_due(&mut self, now: MonoNs) -> Vec<Vec<u8>> {
        if self.due.is_some_and(|due| now >= due) {
            std::mem::take(&mut self.frames)
        } else {
            Vec::new()
        }
    }
}

/// An in-process stream's drain hands on every frame its peer has made due (decision 0169 item
/// 3 (b), 0104), and its end tells the peer the close once.
#[tokio::test(start_paused = true)]
async fn an_in_process_drain_hands_on_every_frame_its_peer_has_made_due() {
    let (mut config, _) = setup(
        Two::leak(),
        "ws://127.0.0.1:1/t",
        "ws://127.0.0.1:1/a",
        floor(10),
    );
    config.cfg.insert(SINGLE, "1");
    let frames = ["mode|m=postonly", "mode|m=halted", "mode|m=cancelonly"];
    let peer = Rc::new(RefCell::new(Burst {
        frames: frames.map(|f| f.as_bytes().to_vec()).to_vec(),
        after: ms(10),
        due: None,
        closes: 0,
    }));
    let stream = InProcessStream::new(Rc::clone(&peer));
    let codec = Box::new(ToyExec::new(Box::new(ToySigner)));
    let log = Log::default();
    let hooks = vec![(
        VenueMode::PostOnly,
        Hook::Drain(Duration::from_secs(1), None),
    )];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::in_process(config, codec, stream, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async {
        advance(ms(10)).await;
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let modes: Vec<_> = events(&log).into_iter().map(|e| e.body).collect();
    let want = [
        VenueMode::PostOnly,
        VenueMode::Halted,
        VenueMode::CancelOnly,
    ]
    .map(mode);
    assert_eq!(modes, want);
    assert_eq!(session.counters().drained, 2);
    assert_eq!(ended(&log), [key(0)]);
    assert_eq!(why(&log), [(key(0), EndCause::Drained)]);
    assert_eq!(peer.borrow().closes, 1);
}

/// A journal sink that keeps what it is offered, as [`Kept`] does, and, as it records the order
/// connection's first epoch opened, asks the drain through the control it holds and submits a
/// fee query.
struct OpenDrain {
    kept: Kept,
    control: Option<ExecControl>,
    orders: Option<ExecOrders>,
    submitted: Option<Result<RpcId, SubmitRefusal>>,
    /// Asks at the context the order connection's `on_open` is given, not at its opening.
    at_on_open: bool,
    /// Whether the order connection's opening has been journaled.
    opened: bool,
}

impl JournalSink for OpenDrain {
    fn record(&mut self, class: TrafficClass, wall: WallNs, record: &Record) -> Recorded {
        let opening = is_control(record, &ControlEvent::Opened(key(0)));
        self.opened |= opening;
        let on_open = matches!(record, Record::EncodeCtx { rpc: None, .. }) && self.opened;
        let due = if self.at_on_open { on_open } else { opening };
        if due && let Some(control) = self.control.as_ref() {
            control.drain_then_stop(bound(Duration::from_secs(1)));
            let orders = self.orders.as_ref().unwrap();
            self.submitted = Some(orders.submit_control(ControlCommand::FeeQuery));
            self.at_on_open = false;
            self.opened = false;
        }
        self.kept.record(class, wall, record)
    }

    fn record_ref(&mut self, class: TrafficClass, wall: WallNs, record: RecordRef<'_>) -> Recorded {
        self.kept.record_ref(class, wall, record)
    }

    fn omit(&mut self, class: TrafficClass, wall: WallNs) -> Recorded {
        self.kept.omit(class, wall)
    }
}

/// A drain asked as the order connection opens ends that epoch before `on_open`, nothing read
/// or written on it but the close, journaled opened then closed, reports the command waiting
/// not sent, and then drains the account stream; decoder replay counts no lost context (decision
/// 0169 items 2, 5, 6 and 8).
#[tokio::test]
async fn a_drain_asked_as_the_order_connection_opens_ends_it_before_on_open_and_drains_the_account_stream()
 {
    // The order connection's server answers its upgrade only once the test has heard the
    // account stream authenticate, so the account stream is open as the drain begins.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let trade_url = format!("ws://{}/t", listener.local_addr().unwrap());
    let mut account = ScriptedWs::start().await;
    let (config, _) = setup(Two::leak(), &trade_url, &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let sink = Rc::new(RefCell::new(OpenDrain {
        kept: Kept::default(),
        control: Some(control),
        orders: Some(session.orders()),
        submitted: None,
        at_on_open: false,
        opened: false,
    }));
    session.set_journal(Journal::new(Rc::clone(&sink)));
    let script = async move {
        let mut a = account.accept().await;
        assert!(a.recv().await.starts_with("auth|ts="));
        let (stream, _) = listener.accept().await.unwrap();
        let mut t = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut heard = Vec::new();
        while let Some(Ok(message)) = t.next().await {
            heard.push(message);
        }
        (heard, a.next().await, a)
    };
    let (run, (heard, account_heard, a)) = tokio::join!(session.run(), script);
    run.unwrap();
    // The trade server heard the close alone.
    assert!(
        matches!(
            heard[..],
            [tokio_tungstenite::tungstenite::Message::Close(_)]
        ),
        "{heard:?}"
    );
    assert_eq!(account_heard, None);
    assert!(a.client_closed());
    let fee = sink.borrow().submitted.unwrap().unwrap();
    assert_eq!(*reports.borrow(), [(fee, Err(NotSentReason::Disconnected))]);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let sink = sink.borrow();
    let records = &sink.kept.0;
    let opened = first(records, |r| is_control(r, &ControlEvent::Opened(key(0))));
    assert!(
        is_control(&records[opened + 1], &ControlEvent::Closed(key(0))),
        "{records:?}"
    );
    assert_eq!(session.counters().drained, 0);
    let (_, replay_counters, _) = replayed(records, &cfg);
    assert_eq!(replay_counters.lost_contexts, 0);
}

/// A drain asked while `on_open` runs executes nothing it asked for: the order connection's
/// epoch, journaled opened with the context `on_open` was given, writes nothing but its close,
/// reports the command waiting not sent and is drained, then the account stream (decision 0169
/// items 2, 5 and 6).
#[tokio::test]
async fn a_drain_asked_as_on_open_runs_executes_nothing_it_asked_for() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let trade_url = format!("ws://{}/t", listener.local_addr().unwrap());
    let mut account = ScriptedWs::start().await;
    let (config, _) = setup(Two::leak(), &trade_url, &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let sink = Rc::new(RefCell::new(OpenDrain {
        kept: Kept::default(),
        control: Some(control),
        orders: Some(session.orders()),
        submitted: None,
        at_on_open: true,
        opened: false,
    }));
    session.set_journal(Journal::new(Rc::clone(&sink)));
    let script = async move {
        let mut a = account.accept().await;
        assert!(a.recv().await.starts_with("auth|ts="));
        let (stream, _) = listener.accept().await.unwrap();
        let mut t = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut heard = Vec::new();
        while let Some(Ok(message)) = t.next().await {
            heard.push(message);
        }
        (heard, a.next().await, a)
    };
    let (run, (heard, account_heard, a)) = tokio::join!(session.run(), script);
    run.unwrap();
    // `on_open`'s authentication was never written: the trade server heard the close alone.
    assert!(
        matches!(
            heard[..],
            [tokio_tungstenite::tungstenite::Message::Close(_)]
        ),
        "{heard:?}"
    );
    assert_eq!(account_heard, None);
    assert!(a.client_closed());
    let fee = sink.borrow().submitted.unwrap().unwrap();
    assert_eq!(*reports.borrow(), [(fee, Err(NotSentReason::Disconnected))]);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let sink = sink.borrow();
    let records = &sink.kept.0;
    let opened = first(records, |r| is_control(r, &ControlEvent::Opened(key(0))));
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(key(0))));
    let ctx = records[opened..closed]
        .iter()
        .filter(|r| matches!(r, Record::EncodeCtx { rpc: None, .. }))
        .count();
    assert_eq!(ctx, 1, "{records:?}");
    assert_eq!(session.counters().drained, 0);
    let (_, replay_counters, _) = replayed(records, &cfg);
    assert_eq!(replay_counters.lost_contexts, 0);
}

/// A drain asked from another task while the order connection waits to reconnect ends that
/// wait at once: the account stream is drained and closed, and nothing reconnects (decision
/// 0169 items 1, 2 and 6).
#[tokio::test]
async fn a_drain_asked_from_another_task_while_the_order_connection_waits_ends_the_wait_at_once() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(60_000));
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = a.recv().await;
        t.drop_conn();
        until(|| ends(&watch) == [(0, key(0))]).await;
        control.drain_then_stop(bound(Duration::from_secs(1)));
        let heard = a.next().await;
        (heard, a, trade, control)
    };
    let (run, (heard, a, mut trade, control)) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(control);
    assert_eq!(heard, None);
    assert!(events(&log).is_empty());
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let counters = session.counters();
    assert_eq!(
        (counters.attempts, counters.drained, counters.drains_cut),
        (2, 0, 0)
    );
    assert!(trade.try_accept().is_none());
    assert!(a.client_closed());
}

/// A drain waits for no HTTP request that has not come back: the order connection's request
/// still unanswered as the drain polls it is left, nothing of it handed on, and the drain is not
/// cut (decision 0169 items 3 and 4).
#[tokio::test]
async fn a_drain_leaves_an_http_request_that_has_not_come_back_and_waits_for_none() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.cfg.insert(HTTP, &http.url(""));
    let log = Log::default();
    let hooks = vec![(
        VenueMode::PostOnly,
        Hook::Drain(Duration::from_secs(1), None),
    )];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send("ask|path=/held");
        let held = http.request().await;
        t.send("mode|m=postonly");
        let heard = (t.next().await, a.next().await);
        (heard, held, http, t, a)
    };
    let (run, (heard, held, http, t, a)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, (None, None));
    assert_eq!(
        events(&log).into_iter().map(|e| e.body).collect::<Vec<_>>(),
        [mode(VenueMode::PostOnly)]
    );
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert_eq!(session.stale(Input::Http), 0);
    assert!(t.client_closed() && a.client_closed());
    drop((held, http));
}

/// Dropping the control as the drain reports the commands waiting stops it there: the rest are
/// not reported, nothing more is read, and nothing reconnects (decision 0169 items 5 and 7).
#[tokio::test]
async fn dropping_the_control_as_the_drain_reports_what_waits_reports_no_more() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(60_000));
    let log = Log::default();
    let mut handler = Drains::new(&log, vec![(VenueMode::Halted, Hook::SubmitThenDrain(2))]);
    handler.drop_on_not_sent = true;
    let (slot, held, reports) = (
        Rc::clone(&handler.keep.control),
        Rc::clone(&handler.orders),
        Rc::clone(&handler.reports),
    );
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    *held.borrow_mut() = Some(session.orders());
    let watch = Rc::clone(&log);
    let script = async move {
        let t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = a.recv().await;
        t.drop_conn();
        until(|| ends(&watch) == [(0, key(0))]).await;
        a.send_all(["mode|m=halted", "mode|m=postonly"].map(str::to_owned));
        let heard = a.next().await;
        (heard, a, trade)
    };
    let (run, (heard, _a, mut trade)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, None);
    assert_eq!(
        events(&log).into_iter().map(|e| e.body).collect::<Vec<_>>(),
        [mode(VenueMode::Halted)]
    );
    let reports = reports.borrow();
    assert!(
        matches!(reports[..], [(_, Err(NotSentReason::Disconnected))]),
        "{reports:?}"
    );
    assert!(slot.borrow().is_none());
    assert_eq!(session.counters().drained, 0);
    assert!(trade.try_accept().is_none());
}

/// The order connection's frames heard by its peer until it closed, a held 64 MiB frame read
/// as `big`.
async fn heard_until_closed(peer: &mut common::Peer) -> Vec<String> {
    let mut heard = Vec::new();
    while let Some(text) = peer.next().await {
        heard.push(if text.len() >= BIG {
            "big".to_owned()
        } else {
            text
        });
    }
    heard
}

/// Each mode the handler heard, with the connection it came on.
fn modes_on(log: &Log) -> Vec<(ConnKey, ExecEvent)> {
    let events = events(log).into_iter();
    let modes = events.filter(|e| matches!(e.body, ExecEvent::Mode { .. }));
    modes.map(|e| (e.stamp.conn, e.body)).collect()
}

/// A drain the handler asks as it is told a command was sent, in the turn that found the order
/// connection's rotation due, takes no rotation: the epoch is drained, the frame waiting behind
/// the one whose write was held handed on, and let go with a close frame, nothing reconnecting
/// (decision 0169 item 2; 0160 item 6).
#[tokio::test(start_paused = true)]
async fn a_drain_asked_as_a_rotating_turn_sends_a_command_takes_no_rotation() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.cfg.insert(LIFETIME_MS, "1000");
    let log = Log::default();
    let mut handler = Drains::new(&log, Vec::new());
    handler.drain_on_sent = Some(Duration::from_secs(1));
    let (slot, reports) = (
        Rc::clone(&handler.keep.control),
        Rc::clone(&handler.reports),
    );
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let orders = session.orders();
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // Authenticated, the arm and the resync left pending: a fee query still goes out.
        t.send(AUTH_ACK);
        let (_armed, _resync) = (t.recv().await, t.recv().await);
        // While a write is held, a fee query waits and the rotation falls due.
        t.send_all(["big|kb=65536", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        let fee = orders.submit_control(ControlCommand::FeeQuery).unwrap();
        advance(ms(2_000)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (fee, heard, account_heard, t, a, trade)
    };
    let (run, (fee, heard, account_heard, t, a, mut trade)) = tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    assert_eq!(heard, ["big".to_owned(), format!("fees|rpc={}", fee.0)]);
    assert_eq!(account_heard, None);
    assert_eq!(*reports.borrow(), [(fee, Ok(()))]);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.drained), (0, 1));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none());
}

/// Whether `outcome` is `Unknown`, a request's deadline as the toy hands it on.
fn is_unknown(outcome: &SubmitOutcome) -> bool {
    *outcome == SubmitOutcome::Unknown
}

/// The `Unknown` outcomes the handler heard, and the deadlines journaled.
fn deadlines(log: &Log, kept: &RefCell<Kept>) -> (usize, usize) {
    let unknown = |e: &Envelope<ExecEvent>| matches!(&e.body, ExecEvent::Outcome { outcome, .. } if is_unknown(outcome));
    let told = events(log).iter().filter(|e| unknown(e)).count();
    let records = &kept.borrow().0;
    let fired = records
        .iter()
        .filter(|r| matches!(r, Record::RpcTimeout { .. }));
    (told, fired.count())
}

/// Two fee queries whose deadlines fall due together on an open epoch: the drain the handler
/// asks as it is handed the first hands the second on to no codec, nor journals it (decision
/// 0169 item 2).
#[tokio::test(start_paused = true)]
async fn a_drain_asked_as_a_deadline_is_handed_on_hands_on_no_other_due_with_it() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let mut handler = Drains::new(&log, Vec::new());
    handler.drain_on_outcome = Some((Duration::from_secs(1), is_unknown));
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let orders = session.orders();
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        let resync = t.recv().await;
        let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
        t.send(&format!("item|rpc={rpc}|i=0|res=ok"));
        t.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
        settle(|| orders.may_place()).await;
        // Two fee queries out together, neither answered.
        let fees = [(); 2].map(|()| orders.submit_control(ControlCommand::FeeQuery).unwrap());
        let sent = [t.recv().await, t.recv().await];
        advance(exec_toy::RPC_TIMEOUT).await;
        let heard = (t.next().await, a.next().await);
        (fees, sent, heard, t, a)
    };
    let (run, (fees, sent, heard, t, a)) = tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    assert_eq!(sent, fees.map(|fee| format!("fees|rpc={}", fee.0)));
    assert_eq!(heard, (None, None));
    assert_eq!(deadlines(&log, &kept), (1, 1));
    assert_eq!(ended(&log), [key(0), acct(0)]);
    assert!(t.client_closed() && a.client_closed());
}

/// The same while the order connection waits to reconnect: the drain asked as the first
/// deadline is handed on hands the second on to no codec, and drains the account stream alone
/// (decision 0169 item 2).
#[tokio::test(start_paused = true)]
async fn a_drain_asked_as_a_deadline_is_handed_on_between_epochs_hands_on_no_other_due_with_it() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(60_000));
    let log = Log::default();
    let mut handler = Drains::new(&log, Vec::new());
    handler.drain_on_outcome = Some((Duration::from_secs(1), is_unknown));
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let orders = session.orders();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        let resync = t.recv().await;
        let wm = resync.strip_prefix("resync|ts=").unwrap().to_owned();
        t.send(&format!("item|rpc={rpc}|i=0|res=ok"));
        t.send_all([format!("rsbegin|wm={wm}"), "rsend".to_owned()]);
        settle(|| orders.may_place()).await;
        let fees = [(); 2].map(|()| orders.submit_control(ControlCommand::FeeQuery).unwrap());
        let sent = [t.recv().await, t.recv().await];
        // The order connection drops; its requests' deadlines fall due as it waits.
        t.drop_conn();
        settle(|| ended(&watch) == [key(0)]).await;
        advance(exec_toy::RPC_TIMEOUT).await;
        let heard = a.next().await;
        (fees, sent, heard, a, trade)
    };
    let (run, (fees, sent, heard, a, mut trade)) = tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    assert_eq!(sent, fees.map(|fee| format!("fees|rpc={}", fee.0)));
    assert_eq!(heard, None);
    assert_eq!(deadlines(&log, &kept), (1, 1));
    assert_eq!(ended(&log), [key(0), acct(0)]);
    assert!(a.client_closed());
    assert_eq!(session.counters().attempts, 2);
    assert!(trade.try_accept().is_none());
}

/// A codec timer on each connection and the arm's and resync's deadlines fall due as the drain
/// is asked, `extra` turns later than with none: whichever of them the turn wakes on, the
/// order connection's or the account stream's, none fires or is handed on, and the drain ends
/// both epochs with a close frame (decision 0169 item 2).
async fn due_as_the_drain_is_asked(extra: usize) {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let (watch, watch_log) = (Rc::clone(&kept), Rc::clone(&log));
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The arm's and the resync's deadlines, a request's timeout from now.
        t.send(AUTH_ACK);
        let (_armed, _resync) = (t.recv().await, t.recv().await);
        t.send_all(vec!["mode|m=postonly".to_owned(); extra]);
        // A timer due then on each connection.
        let arm = "arm|ms=5000";
        t.send(arm);
        a.send(arm);
        settle(|| {
            let records = &watch.borrow().0;
            let armed = |on| records.iter().any(|r| inbound(r, on, arm));
            modes_on(&watch_log).len() == extra && armed(key(0)) && armed(acct(0))
        })
        .await;
        advance(exec_toy::RPC_TIMEOUT).await;
        control.drain_then_stop(bound(Duration::from_secs(1)));
        let heard = (t.next().await, a.next().await);
        (heard, t, a, control)
    };
    let (script, run) = tokio::join!(biased; script, session.run());
    let (heard, t, a, control) = script;
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!(heard, (None, None), "{extra}");
    let records = &kept.borrow().0;
    let fired = |r: &Record| matches!(r, Record::Timer { .. } | Record::RpcTimeout { .. });
    assert!(!records.iter().any(fired), "{extra}");
    assert_eq!(deadlines(&log, &kept), (0, 0), "{extra}");
    assert_eq!(session.stale(Input::Timer), 0, "{extra}");
    assert_eq!(ended(&log), [key(0), acct(0)], "{extra}");
    assert!(t.client_closed() && a.client_closed(), "{extra}");
    assert_eq!(session.counters().attempts, 2, "{extra}");
}

/// [`due_as_the_drain_is_asked`] reached by each of the seven ways a turn polls its wakes in,
/// so the order connection's timer, the deadlines, the stop's wake and the account stream's
/// timer each come first in one of them (0107 item 6).
#[tokio::test(start_paused = true)]
async fn a_timer_or_deadline_due_as_the_drain_is_asked_fires_on_no_connection() {
    for extra in 0..7 {
        due_as_the_drain_is_asked(extra).await;
    }
}

/// A drain asked while the order connection's write waits on a peer that stopped reading: the
/// write-stall window ends that epoch, counted, and the drain takes the account stream alone,
/// handing on what came to it meanwhile and letting it go with a close frame, nothing
/// reconnecting (decision 0169 item 2; 0036).
#[tokio::test(start_paused = true)]
async fn a_write_stalled_after_the_drain_is_asked_ends_its_epoch_and_the_drain_takes_the_account_stream()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.write_stall = WriteStall::new(ms(500)).unwrap();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["big|kb=65536", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        advance(ms(600)).await;
        let heard = a.next().await;
        drop(release);
        (heard, a, trade, account, control)
    };
    let (run, (heard, a, mut trade, mut account, control)) = tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!(heard, None);
    let want = [
        (acct(0), mode(VenueMode::PostOnly)),
        (acct(0), mode(VenueMode::CancelOnly)),
    ];
    assert_eq!(modes_on(&log), want);
    assert_eq!(ends(&log), [(0, key(0)), (2, acct(0))]);
    let causes = [
        (key(0), EndCause::WriteStalled),
        (acct(0), EndCause::Drained),
    ];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.write_stalls, counters.drained), (1, 2));
    assert_eq!(counters.attempts, 2);
    assert!(a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
}

/// A drained input of the order connection asking the account stream to reconnect ends that
/// stream's drain before it begins: the frames that came to it while the order connection's
/// write waited are not read, though nothing reconnects and it is let go with a close frame
/// (decision 0169 items 3 and 6).
#[tokio::test(start_paused = true)]
async fn a_drained_input_asking_the_account_stream_to_reconnect_leaves_what_waits_on_it_unread() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["big|kb=65536", "bye|to=2", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    let records = &kept.borrow().0;
    let on_account =
        |r: &Record| matches!(r, Record::Inbound { stamp, .. } if stamp.conn == acct(0));
    let account_frames = records.iter().filter(|r| on_account(r)).count();
    // The account stream's authentication answer alone was read on it: none came.
    assert_eq!(account_frames, 0);
    assert_eq!(session.counters().drained, 2);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
}

/// A drain asked while the session's turn waits on nothing else wakes the turn through the
/// stop's wake and ends the order connection's epoch as a drain ends it, with a close frame,
/// not as a drop (decision 0169 items 2 and 6).
#[tokio::test]
async fn a_drain_asked_while_the_turn_waits_on_nothing_else_closes_the_order_connection() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send("mode|m=postonly");
        until(|| events(&watch).len() == 1).await;
        control.drain_then_stop(bound(Duration::from_secs(1)));
        let heard = (t.next().await, a.next().await);
        (heard, t, a, trade, control)
    };
    let both = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(session.run(), script)
    });
    let (run, (heard, t, a, mut trade, control)) = both.await.expect("the drain ended");
    run.unwrap();
    drop(control);
    assert_eq!(heard, (None, None));
    assert_eq!(ended(&log), [key(0), acct(0)]);
    assert_eq!(session.counters().attempts, 2);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none());
}

/// Whether `outcome` is a refusal.
fn is_rejected(outcome: &SubmitOutcome) -> bool {
    matches!(outcome, SubmitOutcome::Rejected(_))
}

/// A drain the handler asks as it is handed the venue's refusal of the epoch's arm ends no
/// epoch as an arm failure: the epoch is drained, the frame behind the refusal handed on, and
/// let go with a close frame (decision 0169 item 2; 0058).
#[tokio::test]
async fn a_drain_asked_as_the_arm_is_refused_ends_the_epoch_as_a_drain() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let log = Log::default();
    let mut handler = Drains::new(&log, Vec::new());
    handler.drain_on_outcome = Some((Duration::from_secs(1), is_rejected));
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send(AUTH_ACK);
        let armed = t.recv().await;
        let rpc = field(&armed, "rpc").to_owned();
        let _resync = t.recv().await;
        let refused = format!("item|rpc={rpc}|i=0|res=rej|code=1005");
        t.send_all([refused, "mode|m=halted".to_owned()]);
        let heard = (t.next().await, a.next().await);
        (heard, t, a, trade)
    };
    let (run, (heard, t, a, mut trade)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, (None, None));
    let counters = session.counters();
    assert_eq!((counters.arm_failures, counters.drained), (0, 1));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none());
}

/// Each endpoint's first epoch journaled opened and closed once in `records`, and a decoder
/// replay of them, as the session with venue configuration `cfg` journaled them, handing on what
/// `log` heard, with no lost context, nothing stale and no difference (decision 0169 item 8).
fn closed_once_and_replayed(records: &[Record], cfg: &VenueConfig, log: &Log) {
    closed_once_and_replayed_behind(records, cfg, log, 0);
}

/// As [`closed_once_and_replayed`], but with `behind` inputs journaled after their epoch's
/// `Closed`, which the replay counts stale, reaching no codec, as the live session's did (0078
/// item 4).
fn closed_once_and_replayed_behind(records: &[Record], cfg: &VenueConfig, log: &Log, behind: u64) {
    for k in [key(0), acct(0)] {
        assert_eq!(controls(records, ControlEvent::Opened(k)), 1, "{k:?}");
        assert_eq!(controls(records, ControlEvent::Closed(k)), 1, "{k:?}");
    }
    let (replay_log, replay_counters, exact) = replayed(records, cfg);
    assert_eq!(told(&replay_log), told(log));
    let replayed = (replay_counters.lost_contexts, replay_counters.stale);
    assert_eq!(replayed, (0, behind));
    assert!(exact.differences.is_empty(), "{:?}", exact.differences);
}

/// An input taken before the session read the drain call, here the one the handler asks the
/// drain on as it is handed its event, asking to reconnect the order connection: its reconnect,
/// reached only after the call, is not made, but the epoch ends there, before the drain begins
/// (decision 0169 item 2). The frame received with it is neither read nor journaled, nothing
/// reconnects, and the epoch is let go with a close frame, journaled closed and its end told
/// once; decoder replay hands on the same.
#[tokio::test]
async fn a_reconnect_of_the_order_connection_asked_before_the_drain_call_ends_its_drain() {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let hooks = vec![(
        VenueMode::CancelOnly,
        Hook::Drain(Duration::from_secs(1), None),
    )];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["quit", "mode|m=halted"].map(str::to_owned));
        let heard = (t.next().await, a.next().await);
        (heard, t, a, trade, account)
    };
    let (run, (heard, t, a, mut trade, mut account)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(heard, (None, None));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::CancelOnly))]);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    let causes = [(key(0), asked("quit")), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert_eq!(counters.attempts, 2);
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    let unread = |r: &Record| inbound(r, key(0), "mode|m=halted");
    assert!(!records.iter().any(unread));
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the account stream taken before the drain call asking to reconnect that stream,
/// its reconnect reached only once the write before it, held by a peer that stopped reading,
/// completes after the call: the frame received behind it on the account stream is neither
/// read nor journaled, while the order connection's frame is drained, nothing reconnects, and
/// both epochs are let go as the drain's end lets them go; decoder replay hands on the same
/// (decision 0169 item 2).
#[tokio::test(start_paused = true)]
async fn a_reconnect_of_the_account_stream_asked_before_the_drain_call_ends_its_drain() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        a.send_all(["both|kb=65536", "mode|m=postonly"].map(str::to_owned));
        let release = a.hold();
        settle(|| in_write_on(&watch, acct(0))).await;
        control.drain_then_stop(bound(Duration::MAX));
        t.send("mode|m=halted");
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let account_heard = heard_until_closed(&mut a).await;
        let heard = t.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (None, vec!["big".to_owned()]));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    // Read no more, but open until the drain ended it.
    let causes = [(key(0), EndCause::Drained), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 0));
    assert_eq!(counters.attempts, 2);
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    let unread = |r: &Record| inbound(r, acct(0), "mode|m=postonly");
    assert!(!records.iter().any(unread));
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the order connection taken before the drain call asking the account stream to
/// reconnect, routed there (0115 item 4) behind a write that completes after the call: the
/// account stream's drain ends before it begins, so the frames that came to it meanwhile are
/// neither read nor journaled, while the frame behind the input on the order connection is
/// drained and nothing reconnects; decoder replay hands on the same (decision 0169 item 2).
#[tokio::test(start_paused = true)]
async fn a_reconnect_routed_to_the_account_stream_before_the_drain_call_ends_its_drain() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["away|to=2|kb=65536", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 0));
    assert_eq!((counters.attempts, counters.refused_effects), (2, 0));
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    let on_account =
        |r: &Record| matches!(r, Record::Inbound { stamp, .. } if stamp.conn == acct(0));
    assert_eq!(records.iter().filter(|r| on_account(r)).count(), 0);
    closed_once_and_replayed(records, &cfg, &log);
}

/// Accepts one connection on `listener` and answers its upgrade by hand, the text frame `text` in
/// the same write as the `101`, so the client holds the frame once its handshake has ended, with
/// no read of its own to wait for; then hands the connection over as the server's end.
async fn accept_with_frame(
    listener: &TcpListener,
    text: &str,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    use tokio_tungstenite::tungstenite::protocol::Role;
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut seen = Vec::new();
    while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).await.unwrap();
        seen.push(byte[0]);
    }
    let head = String::from_utf8(seen).unwrap();
    let key = head.split("\r\n").find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("sec-websocket-key")
            .then(|| value.trim().to_owned())
    });
    let accept = derive_accept_key(key.unwrap().as_bytes());
    let mut out = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    )
    .into_bytes();
    out.extend_from_slice(&[0x81, u8::try_from(text.len()).unwrap()]);
    out.extend_from_slice(text.as_bytes());
    stream.write_all(&out).await.unwrap();
    tokio_tungstenite::WebSocketStream::from_raw_socket(stream, Role::Server, None).await
}

/// A drain asked while the order connection's `on_open` runs, which also asks to reconnect it:
/// none of what `on_open` asked for is executed, and its reconnect, not made, ends the epoch
/// before the drain begins (decision 0169 item 2), so the frame its server sent in the write that
/// opened the connection, there to be read without waiting, is neither read nor journaled; the
/// trade server hears the close alone, nothing reconnects, and decoder replay hands on the same.
#[tokio::test]
async fn a_reconnect_on_open_asks_as_the_drain_is_asked_ends_the_order_connections_drain() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let trade_url = format!("ws://{}/t", listener.local_addr().unwrap());
    let mut account = ScriptedWs::start().await;
    let (mut config, _) = setup(Two::leak(), &trade_url, &account.url(), floor(10));
    config.cfg.insert(OPEN_BYE, "1");
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = Drains::new(&log, Vec::new());
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let sink = Rc::new(RefCell::new(OpenDrain {
        kept: Kept::default(),
        control: Some(control),
        orders: Some(session.orders()),
        submitted: None,
        at_on_open: true,
        opened: false,
    }));
    session.set_journal(Journal::new(Rc::clone(&sink)));
    let script = async move {
        let mut a = account.accept().await;
        assert!(a.recv().await.starts_with("auth|ts="));
        let mut t = accept_with_frame(&listener, "mode|m=halted").await;
        let mut heard = Vec::new();
        while let Some(Ok(message)) = t.next().await {
            heard.push(message);
        }
        (heard, a.next().await, a, account)
    };
    let (run, (heard, account_heard, a, mut account)) = tokio::join!(session.run(), script);
    run.unwrap();
    assert!(
        matches!(
            heard[..],
            [tokio_tungstenite::tungstenite::Message::Close(_)]
        ),
        "{heard:?}"
    );
    assert_eq!(account_heard, None);
    assert!(a.client_closed());
    assert!(account.try_accept().is_none());
    let fee = sink.borrow().submitted.unwrap().unwrap();
    assert_eq!(*reports.borrow(), [(fee, Err(NotSentReason::Disconnected))]);
    assert!(events(&log).is_empty(), "{:?}", told(&log));
    assert_eq!(ends(&log), [(0, key(0)), (0, acct(0))]);
    let causes = [(key(0), asked("open")), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert_eq!(counters.attempts, 2);
    let sink = sink.borrow();
    let records = &sink.kept.0;
    let unread = |r: &Record| inbound(r, key(0), "mode|m=halted");
    assert!(!records.iter().any(unread));
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the order connection taken before the drain call asking to reconnect that
/// connection, its reconnect reached only once the write before it, held by a peer that stopped
/// reading, completes after the call: the reconnect is not made, but the epoch ends there, its
/// end told before the drain begins, and the drain takes the account stream alone (decision 0169
/// items 2 and 6). What came to the account stream meanwhile is handed on after the order
/// connection's end, while neither the frame waiting on the order connection nor the result of
/// its request that came back is read or journaled; the order connection is let go with a close
/// frame, nothing reconnects, and decoder replay hands on the same.
#[tokio::test(start_paused = true)]
async fn an_order_connection_reconnect_asked_before_the_drain_call_ends_its_epoch_before_the_drain()
{
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    config.cfg.insert(HTTP, &http.url(""));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send("ask|path=/late");
        let late = http.request().await;
        t.send_all(["last|kb=65536|to=1", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        tokio::spawn(late.answer("HTTP/1.1 200 OK", "late"));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, http, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, mut http, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    let want = [
        (acct(0), mode(VenueMode::PostOnly)),
        (acct(0), mode(VenueMode::CancelOnly)),
    ];
    assert_eq!(modes_on(&log), want);
    assert_eq!(ends(&log), [(0, key(0)), (2, acct(0))]);
    let causes = [(key(0), asked("last")), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (2, 0));
    assert_eq!((counters.attempts, counters.write_stalls), (2, 0));
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    assert!(http.try_request().is_none());
    let records = &kept.borrow().0;
    assert!(!records.iter().any(|r| inbound(r, key(0), "mode|m=halted")));
    assert!(
        !records
            .iter()
            .any(|r| matches!(r, Record::HttpResult { .. }))
    );
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(key(0))));
    let drained = first(records, |r| inbound(r, acct(0), "mode|m=postonly"));
    assert!(closed < drained, "{closed} {drained}");
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the order connection taken before the drain call asking to reconnect that
/// connection, then the account stream, both reconnects reached only after the call: the first
/// ends the order connection's epoch before the drain begins, and the second, which that end
/// would have kept from being reached, ends no drain, so the account stream is drained as it
/// would have stayed open (decision 0169 items 2 and 3).
#[tokio::test(start_paused = true)]
async fn a_reconnect_behind_one_ending_the_order_connections_epoch_before_the_drain_call_ends_no_drain()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["last|kb=65536|to=1,2", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    let want = [
        (acct(0), mode(VenueMode::PostOnly)),
        (acct(0), mode(VenueMode::CancelOnly)),
    ];
    assert_eq!(modes_on(&log), want);
    assert_eq!(ends(&log), [(0, key(0)), (2, acct(0))]);
    let causes = [(key(0), asked("last")), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (2, 0));
    assert_eq!(counters.attempts, 2);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    assert!(!records.iter().any(|r| inbound(r, key(0), "mode|m=halted")));
    closed_once_and_replayed(records, &cfg, &log);
}

/// A drained input of the order connection asking to reconnect that connection, then the
/// account stream: the drain reads nothing more on the order connection, but the account
/// stream's reconnect, which the first would have kept from being reached, ends no drain, so
/// what came to that stream is handed on; both epochs end at the drain's end (decision 0169
/// items 3 and 6).
#[tokio::test(start_paused = true)]
async fn a_drained_input_reconnecting_its_own_stream_first_leaves_the_account_stream_drained() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let frames = ["big|kb=65536", "last|to=1,2", "mode|m=halted"];
        t.send_all(frames.map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    let want = [
        (acct(0), mode(VenueMode::PostOnly)),
        (acct(0), mode(VenueMode::CancelOnly)),
    ];
    assert_eq!(modes_on(&log), want);
    assert_eq!(ends(&log), [(2, key(0)), (2, acct(0))]);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (3, 0));
    assert_eq!(counters.attempts, 2);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    assert!(!records.iter().any(|r| inbound(r, key(0), "mode|m=halted")));
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the order connection taken before the drain call asking, behind a write its peer
/// holds back, to reconnect the account stream: that reconnect, reached only after the call, is
/// never routed there, and ends the account stream's drain before it begins, so what came to
/// that stream meanwhile is neither read nor journaled, while the frame behind the input on the
/// order connection is drained; nothing reconnects, and decoder replay hands on the same
/// (decision 0169 item 2).
#[tokio::test(start_paused = true)]
async fn a_reconnect_of_the_account_stream_asked_behind_a_write_before_the_drain_call_ends_its_drain()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send_all(["last|kb=65536|to=2", "mode|m=halted"].map(str::to_owned));
        let release = t.hold();
        settle(|| in_write(&watch)).await;
        control.drain_then_stop(bound(Duration::MAX));
        a.send_all(["mode|m=postonly", "mode|m=cancelonly"].map(str::to_owned));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let heard = heard_until_closed(&mut t).await;
        let account_heard = a.next().await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (vec!["big".to_owned()], None));
    assert_eq!(modes_on(&log), [(key(0), mode(VenueMode::Halted))]);
    assert_eq!(ends(&log), [(1, key(0)), (1, acct(0))]);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 0));
    assert_eq!((counters.attempts, counters.refused_effects), (2, 0));
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    let on_account =
        |r: &Record| matches!(r, Record::Inbound { stamp, .. } if stamp.conn == acct(0));
    assert_eq!(records.iter().filter(|r| on_account(r)).count(), 0);
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the account stream taken while the order connection waits to reconnect, asking,
/// behind a write its peer holds back, to reconnect its own stream: that reconnect, reached only
/// after the drain call, is not made, and ends the account stream's drain, which begins with the
/// order connection still waiting, so the frame behind the input is neither read nor journaled;
/// nothing reconnects, and the account stream is let go with a close frame (decision 0169 item
/// 2).
#[tokio::test(start_paused = true)]
async fn a_reconnect_asked_before_the_drain_call_while_the_order_connection_waits_ends_that_streams_drain()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(60_000));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let (watch, told_ends) = (Rc::clone(&kept), Rc::clone(&log));
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        // The order connection drops, and waits out its floor on the held clock.
        t.drop_conn();
        settle(|| ended(&told_ends) == [key(0)]).await;
        a.send_all(["both|kb=65536", "mode|m=postonly"].map(str::to_owned));
        let release = a.hold();
        settle(|| in_write_on(&watch, acct(0))).await;
        control.drain_then_stop(bound(Duration::MAX));
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let account_heard = heard_until_closed(&mut a).await;
        (account_heard, a, trade, account, control)
    };
    let (run, (account_heard, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!(account_heard, ["big".to_owned()]);
    assert!(events(&log).is_empty(), "{:?}", told(&log));
    assert_eq!(ends(&log), [(0, key(0)), (0, acct(0))]);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (0, 0));
    assert_eq!(counters.attempts, 2);
    assert!(a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    assert!(
        !records
            .iter()
            .any(|r| inbound(r, acct(0), "mode|m=postonly"))
    );
    closed_once_and_replayed(records, &cfg, &log);
}

/// An input of the account stream taken before the drain call asking, behind a write its peer
/// holds back, to reconnect the order connection (0115 item 4): that reconnect, reached only
/// after the call, is not made, but the order connection's epoch ends there, its end told before
/// the drain begins, so the frame waiting on it is neither read nor journaled, while the frame
/// behind the input on the account stream is drained after that end; nothing reconnects, and
/// decoder replay hands on the same (decision 0169 items 2 and 6).
#[tokio::test(start_paused = true)]
async fn an_account_stream_input_asking_before_the_drain_call_to_reconnect_the_order_connection_ends_its_epoch()
 {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let (mut session, control) = ExecSession::new(config, Drains::new(&log, Vec::new())).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    let watch = Rc::clone(&kept);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        a.send_all(["last|kb=65536|to=1", "mode|m=postonly"].map(str::to_owned));
        let release = a.hold();
        settle(|| in_write_on(&watch, acct(0))).await;
        control.drain_then_stop(bound(Duration::MAX));
        t.send("mode|m=halted");
        real_wait(ms(200)).await;
        release.send(()).unwrap();
        let account_heard = heard_until_closed(&mut a).await;
        let heard = heard_until_closed(&mut t).await;
        (heard, account_heard, t, a, trade, account, control)
    };
    let (run, (heard, account_heard, t, a, mut trade, mut account, control)) =
        tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    drop(control);
    assert_eq!((heard, account_heard), (Vec::new(), vec!["big".to_owned()]));
    assert_eq!(modes_on(&log), [(acct(0), mode(VenueMode::PostOnly))]);
    assert_eq!(ends(&log), [(0, key(0)), (1, acct(0))]);
    let causes = [(key(0), asked("last")), (acct(0), EndCause::Drained)];
    assert_eq!(why(&log), causes);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 0));
    assert_eq!((counters.attempts, counters.refused_effects), (2, 0));
    assert_eq!(session.stale(Input::Event), 0);
    assert!(t.client_closed() && a.client_closed());
    assert!(trade.try_accept().is_none() && account.try_accept().is_none());
    let records = &kept.borrow().0;
    assert!(!records.iter().any(|r| inbound(r, key(0), "mode|m=halted")));
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(key(0))));
    let drained = first(records, |r| inbound(r, acct(0), "mode|m=postonly"));
    assert!(closed < drained, "{closed} {drained}");
    closed_once_and_replayed(records, &cfg, &log);
}

// ---------------------------------------------------------------------------------------------
// A stop as the drain yields (Codex P2 r4835814292 on PR #332), and what the drain's yields and
// guards hold (the independent review's mutants on PR #332).
// ---------------------------------------------------------------------------------------------

/// Two ends of a loopback connection: a byte written on one and read back on the other tells
/// the writer that what it wrote before on another loopback socket has been delivered too,
/// since loopback delivers in order (as `shard_host.rs` has it).
struct Delivered {
    tx: TcpStream,
    rx: TcpStream,
}

impl Delivered {
    fn new() -> Delivered {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let tx = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        tx.set_nodelay(true).unwrap();
        let (rx, _) = listener.accept().unwrap();
        Delivered { tx, rx }
    }

    /// Returns once what was written on loopback before it has been delivered.
    fn pass(&mut self) {
        self.tx.write_all(&[1]).unwrap();
        let mut byte = [0u8; 1];
        self.rx.read_exact(&mut byte).unwrap();
    }
}

/// An HTTP server on a 127.0.0.1 ephemeral port, on a thread of its own, that hands the test
/// each connection once it has read a request's head on it, for [`answer_now`]: its base URL,
/// and the connections.
fn held_http() -> (String, tokio::sync::mpsc::UnboundedReceiver<TcpStream>) {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut seen = Vec::new();
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut chunk = [0u8; 1024];
                match stream.read(&mut chunk) {
                    Ok(n) if n > 0 => seen.extend_from_slice(&chunk[..n]),
                    _ => return,
                }
            }
            if tx.send(stream).is_err() {
                return;
            }
        }
    });
    (url, rx)
}

/// Answers every connection of `held` with a `200 OK` that carries a header of `header` bytes,
/// ending each, from the caller's thread, and returns once every answer has been delivered to the
/// session's sockets.
fn answer_now(held: Vec<TcpStream>, header: usize) {
    let pad = "x".repeat(header);
    let answer = format!(
        "HTTP/1.1 200 OK\r\nX-Pad: {pad}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
    );
    for mut stream in held {
        stream.write_all(answer.as_bytes()).unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
    }
    Delivered::new().pass();
}

/// The number of `records` holding an HTTP result.
fn http_results(records: &[Record]) -> usize {
    let result = |r: &&Record| matches!(r, Record::HttpResult { .. });
    records.iter().filter(result).count()
}

/// Three frames each pushing a `mode` arrive together on `on`'s connection: the first asks the
/// drain, and the second, taken in the drain, drops the control at `hook`. The third is then not
/// read in the drain but stamped behind the epoch's `Closed`, reaching no codec, no event is
/// dropped stale, and decoder replay hands on the same (decision 0169 items 3, 7 and 8, 0115
/// item 8; Codex P2 r4835814292 on PR #332).
async fn a_stop_in_the_drain_between_reads_of(on: StreamId, hook: Hook) {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let hooks = vec![
        (
            VenueMode::PostOnly,
            Hook::Drain(Duration::from_secs(3_600), None),
        ),
        (VenueMode::Halted, hook),
    ];
    let handler = Drains::new(&log, hooks);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let modes = ["mode|m=postonly", "mode|m=halted", "mode|m=cancelonly"].map(str::to_owned);
        if on == EXEC_STREAM {
            t.send_all(modes);
        } else {
            a.send_all(modes);
        }
        (t.next().await, a.next().await)
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, (None, None));
    let conn = if on == EXEC_STREAM { key(0) } else { acct(0) };
    let want = [
        (conn, mode(VenueMode::PostOnly)),
        (conn, mode(VenueMode::Halted)),
    ];
    assert_eq!(modes_on(&log), want);
    assert_eq!(session.stale(Input::Event), 0);
    assert_eq!(session.counters().drained, 1);
    let records = &kept.borrow().0;
    let closed = first(records, |r| is_control(r, &ControlEvent::Closed(conn)));
    let behind = first(records, |r| inbound(r, conn, "mode|m=cancelonly"));
    assert!(closed < behind, "{closed} {behind}");
    assert_eq!(ended(&log), [key(0), acct(0)]);
    // The frame stamped behind the `Closed` reaches no codec in the replay either.
    closed_once_and_replayed_behind(records, &cfg, &log, 1);
}

/// The stop comes as the drain yields, its budget spent, between two reads of the order
/// connection.
#[tokio::test]
async fn a_stop_as_the_drain_yields_between_reads_of_the_order_connection_reads_no_more() {
    a_stop_in_the_drain_between_reads_of(EXEC_STREAM, Hook::SpendThenStop).await;
}

/// The stop comes as the drain yields, its budget spent, between two reads of the account
/// stream, which `legs::drain` reads.
#[tokio::test]
async fn a_stop_as_the_drain_yields_between_reads_of_the_account_stream_reads_no_more() {
    a_stop_in_the_drain_between_reads_of(ACCOUNT, Hook::SpendThenStop).await;
}

/// The stop comes as the handler is handed the account stream's drained event, with budget
/// left, so no yield comes before the next read (the independent review's mutant
/// legs-read-stopped on PR #332).
#[tokio::test]
async fn a_stop_as_a_drained_account_event_is_handed_on_reads_no_more() {
    a_stop_in_the_drain_between_reads_of(ACCOUNT, Hook::StopNow).await;
}

/// The HTTP results each pushing an account `Halted` mode, as the codec's are, two of which
/// have come back on `on`'s requests when the drain is asked: the first taken in the drain drops
/// the control at `hook`, and the second is then not taken, journaled or handed on, and decoder
/// replay hands on the same (decision 0169 items 3, 7 and 8; Codex P2 r4835814292 on PR #332).
/// The requests are asked and answered, and the drain asked, before the session's turn is
/// polled again, so no turn takes a result before the drain.
async fn a_stop_in_the_drain_between_polls_of(on: StreamId, hook: Hook) {
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (mut config, _) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let (url, mut heads) = held_http();
    config.cfg.insert(HTTP, &url);
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = Drains::new(&log, vec![(VenueMode::Halted, hook)]);
    let slot = Rc::clone(&handler.keep.control);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let asking = Rc::clone(&slot);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        let asks = ["ask|path=/a", "ask|path=/b"].map(str::to_owned);
        if on == EXEC_STREAM {
            t.send_all(asks);
        } else {
            a.send_all(asks);
        }
        let held = vec![heads.recv().await.unwrap(), heads.recv().await.unwrap()];
        answer_now(held, 0);
        let ask = bound(Duration::from_secs(3_600));
        asking
            .borrow()
            .as_ref()
            .expect("the control")
            .drain_then_stop(ask);
        (t.next().await, a.next().await)
    };
    let (after, run) = tokio::join!(biased; script, session.run());
    run.unwrap();
    assert_eq!(after, (None, None));
    let conn = if on == EXEC_STREAM { key(0) } else { acct(0) };
    assert_eq!(modes_on(&log), [(conn, mode(VenueMode::Halted))]);
    assert_eq!(session.stale(Input::Event), 0);
    assert_eq!(session.counters().drained, 1);
    assert!(slot.borrow().is_none());
    let records = &kept.borrow().0;
    assert_eq!(http_results(records), 1);
    assert_eq!(ended(&log), [key(0), acct(0)]);
    closed_once_and_replayed(records, &cfg, &log);
}

/// The stop comes as the drain yields, its budget spent, between two polls of the order
/// connection's requests.
#[tokio::test]
async fn a_stop_as_the_drain_yields_between_polls_of_the_order_connections_requests_takes_no_more()
{
    a_stop_in_the_drain_between_polls_of(EXEC_STREAM, Hook::SpendThenStop).await;
}

/// The stop comes as the drain yields, its budget spent, between two polls of the account
/// stream's requests, which `legs::drain` polls.
#[tokio::test]
async fn a_stop_as_the_drain_yields_between_polls_of_the_account_streams_requests_takes_no_more() {
    a_stop_in_the_drain_between_polls_of(ACCOUNT, Hook::SpendThenStop).await;
}

/// The stop comes as the handler is handed the event of an order connection's result taken in
/// the drain, with budget left, so no yield comes before the next poll (the independent
/// review's mutant open-poll-stopped on PR #332).
#[tokio::test]
async fn a_stop_as_a_drained_order_connection_result_is_handed_on_takes_no_more() {
    a_stop_in_the_drain_between_polls_of(EXEC_STREAM, Hook::StopNow).await;
}

/// The stop comes as the handler is handed the event of an account stream's result taken in
/// the drain, with budget left, so no yield comes before the next poll (the independent
/// review's mutant legs-poll-stopped on PR #332).
#[tokio::test]
async fn a_stop_as_a_drained_account_stream_result_is_handed_on_takes_no_more() {
    a_stop_in_the_drain_between_polls_of(ACCOUNT, Hook::StopNow).await;
}

/// One WebSocket connection the test accepts and writes on without the runtime, from the thread
/// that calls [`Plain::write`]: a frame it writes is on the session's socket before the
/// runtime's I/O driver can have reported it.
struct Plain {
    ws: tokio_tungstenite::tungstenite::WebSocket<TcpStream>,
    delivered: Delivered,
    /// The second half of the frame [`Plain::half`] began.
    second: Vec<u8>,
}

impl Plain {
    /// A server on a 127.0.0.1 ephemeral port: its URL, and its one connection, once it has
    /// been accepted on a blocking thread and its first frame read.
    fn listen() -> (String, tokio::task::JoinHandle<Plain>) {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let accepted = tokio::task::spawn_blocking(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut ws = tokio_tungstenite::tungstenite::accept(stream).unwrap();
            let _first = ws.read().unwrap();
            let delivered = Delivered::new();
            let second = Vec::new();
            Plain {
                ws,
                delivered,
                second,
            }
        });
        (url, accepted)
    }

    /// Writes `text` and returns once it has been delivered to the session's socket.
    fn write(&mut self, text: &str) {
        let message = tokio_tungstenite::tungstenite::Message::text(text);
        self.ws.send(message).unwrap();
        self.delivered.pass();
    }

    /// Writes every text of `texts` as a frame, all in one write, and returns once they have
    /// been delivered to the session's socket.
    fn write_all(&mut self, texts: &[&str]) {
        for text in texts {
            let message = tokio_tungstenite::tungstenite::Message::text(*text);
            self.ws.write(message).unwrap();
        }
        self.ws.flush().unwrap();
        self.delivered.pass();
    }

    /// Writes the first half of an unmasked text frame of `text`, of fewer than 126 bytes, and
    /// returns once it has been delivered, keeping the second half for [`Plain::rest`].
    fn half(&mut self, text: &str) {
        let len = u8::try_from(text.len()).ok().filter(|&n| n < 126);
        let mut frame = vec![0x81, len.expect("a short text")];
        frame.extend_from_slice(text.as_bytes());
        self.second = frame.split_off(frame.len() / 2);
        self.ws.get_mut().write_all(&frame).unwrap();
        self.delivered.pass();
    }

    /// Hands the second half [`Plain::half`] kept to a task of its own, which writes it once the
    /// caller's task next yields (the test's runtime has one thread, so the task runs no sooner)
    /// and ends once it has been delivered.
    fn rest(&mut self) {
        let second = std::mem::take(&mut self.second);
        let mut stream = self.ws.get_ref().try_clone().unwrap();
        tokio::spawn(async move {
            stream.write_all(&second).unwrap();
            Delivered::new().pass();
        });
    }
}

/// What the drain's first yield buys (decision 0169 item 3): a frame delivered to the order
/// connection's socket after the session last polled the runtime's I/O driver, here as the
/// handler is handed an account event, just before it asks the drain, is read by the drain,
/// since the drain yields once before its first read and the driver then reports the socket
/// readable (the independent review's mutant no-yield on PR #332).
#[tokio::test]
async fn the_drains_first_yield_lets_it_read_a_frame_delivered_before_the_driver_reported_it() {
    let (url, plain) = Plain::listen();
    let mut account = ScriptedWs::start().await;
    let (config, _) = setup(Two::leak(), &url, &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![
        (VenueMode::PostOnly, Hook::Write("mode|m=halted")),
        (
            VenueMode::PostOnly,
            Hook::Drain(Duration::from_secs(3_600), None),
        ),
    ];
    let handler = Drains::new(&log, hooks);
    let (slot, held) = (Rc::clone(&handler.keep.control), Rc::clone(&handler.plain));
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut a = account.accept().await;
        let _ = a.recv().await;
        *held.borrow_mut() = Some(plain.await.unwrap());
        a.send("mode|m=postonly");
        a.next().await
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, None);
    let want = [
        (acct(0), mode(VenueMode::PostOnly)),
        (key(0), mode(VenueMode::Halted)),
    ];
    assert_eq!(modes_on(&log), want);
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (1, 0));
    assert_eq!(ended(&log), [key(0), acct(0)]);
}

/// A frame that takes more than one read of the socket is taken whole by the drain when its
/// budget runs out partway through the frame: here the frame's first half has reached the socket
/// as the drain begins, the drain reads it with the budget's last unit and finds the budget
/// spent as it reads again, and the second half reaches the socket as the drain then yields. The
/// read the spent budget cut short is tried again once the drain has yielded (decision 0169
/// item 3; the independent review's mutant budget-waits on PR #332).
#[tokio::test]
async fn a_drain_whose_budget_runs_out_partway_through_a_frame_takes_it_whole_after_its_yield() {
    a_frame_whose_rest_comes_as_the_drain_yields_is_taken_whole().await;
}

/// The same wherever the session runs and whatever else wakes its task: the drain's yield ends
/// once the runtime has polled its I/O driver, so the rest of the frame is readable by then
/// (FBC-0imh). With a `yield_now` there, the frame was left in a spawned task a sibling had
/// awake.
#[test]
fn in_every_place_a_drain_whose_budget_runs_out_partway_through_a_frame_takes_it_whole() {
    for place in PLACES {
        for sibling in [Sibling::None, Sibling::Wakes, Sibling::Spends] {
            println!("{place:?} {sibling:?}");
            let run = a_frame_whose_rest_comes_as_the_drain_yields_is_taken_whole();
            run_at(place, sibling, run);
        }
    }
}

async fn a_frame_whose_rest_comes_as_the_drain_yields_is_taken_whole() {
    let (url, plain) = Plain::listen();
    let mut account = ScriptedWs::start().await;
    let (config, _) = setup(Two::leak(), &url, &account.url(), floor(10));
    let log = Log::default();
    let hooks = vec![
        (VenueMode::PostOnly, Hook::Half("mode|m=cancelonly")),
        (
            VenueMode::PostOnly,
            Hook::Drain(Duration::from_secs(3_600), None),
        ),
        (VenueMode::Halted, Hook::Leave(1)),
        (VenueMode::Halted, Hook::Rest),
    ];
    let handler = Drains::new(&log, hooks);
    let (slot, held) = (Rc::clone(&handler.keep.control), Rc::clone(&handler.plain));
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut a = account.accept().await;
        let _ = a.recv().await;
        let mut plain = plain.await.unwrap();
        // Read together, so the second waits in the WebSocket layer's buffer for the drain.
        plain.write_all(&["mode|m=postonly", "mode|m=halted"]);
        *held.borrow_mut() = Some(plain);
        a.next().await
    };
    let (run, after) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(after, None);
    let want = [
        VenueMode::PostOnly,
        VenueMode::Halted,
        VenueMode::CancelOnly,
    ];
    assert_eq!(modes_on(&log), want.map(|m| (key(0), mode(m))));
    let counters = session.counters();
    assert_eq!((counters.drained, counters.drains_cut), (2, 0));
    assert_eq!(ended(&log), [key(0), acct(0)]);
}

/// A handler that keeps what it hears, as [`Keep`] does, and asks the drain as it is handed the
/// order connection's authentication, noting then, and as that epoch's end is told, the units
/// the venue's account bucket holds; it keeps every report of a command.
struct DrainOnAuth {
    keep: Keep,
    limiter: RateLimiter,
    used: Rc<RefCell<Vec<u64>>>,
    reports: Reports,
}

impl DrainOnAuth {
    fn note(&self) {
        let used = self.limiter.used(Instant::now(), 0, BucketKey::Shared);
        self.used.borrow_mut().push(used);
    }
}

impl ExecHandler for DrainOnAuth {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let authenticated = ExecEvent::Conn {
            stream: EXEC_STREAM,
            state: ConnState::Authenticated,
        };
        if env.body == authenticated {
            self.note();
            if let Some(control) = &*self.keep.control.borrow() {
                control.drain_then_stop(bound(Duration::from_secs(3_600)));
            }
        }
        self.keep.on_exec(env);
    }

    fn on_epoch_cause(&mut self, k: ConnKey, cause: &EndCause) {
        self.keep.on_epoch_cause(k, cause);
    }

    fn on_epoch_end(&mut self, k: ConnKey) {
        if k == key(0) {
            self.note();
        }
        self.keep.on_epoch_end(k);
    }

    fn on_decode_error(&mut self, k: ConnKey) {
        self.keep.on_decode_error(k);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let receipt = handle.receipt.map(|_| ());
        self.reports.borrow_mut().push((handle.rpc, receipt));
    }
}

/// A drain the handler asks as it is handed the order connection's authentication arms
/// nothing: the arm is never encoded, so no context is journaled for it, no nonce reserved, no
/// unit charged and nothing sent or reported (decision 0169 item 2; the independent review's
/// mutant arm-after-call on PR #332). Decoder replay hands on the same.
#[tokio::test(start_paused = true)]
async fn a_drain_asked_as_the_handler_is_handed_the_authentication_encodes_no_arm() {
    let thaw = freeze();
    let (mut trade, mut account) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let (config, nonces) = setup(Two::leak(), &trade.url(), &account.url(), floor(10));
    let cfg = config.cfg.clone();
    let log = Log::default();
    let handler = DrainOnAuth {
        keep: Keep::new(&log),
        limiter: config.limiter.clone(),
        used: Rc::default(),
        reports: Rc::default(),
    };
    let (slot, used) = (Rc::clone(&handler.keep.control), Rc::clone(&handler.used));
    let reports = Rc::clone(&handler.reports);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let kept = Rc::new(RefCell::new(Kept::default()));
    session.set_journal(Journal::new(Rc::clone(&kept)));
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut t = trade.accept().await;
        let mut a = account.accept().await;
        let _ = (t.recv().await, a.recv().await);
        t.send(AUTH_ACK);
        (t.next().await, a.next().await)
    };
    let (run, after) = tokio::join!(session.run(), script);
    drop(thaw);
    run.unwrap();
    assert_eq!(after, (None, None));
    assert!(reports.borrow().is_empty(), "{:?}", reports.borrow());
    // Only the two `on_open` calls reserved nonces: one on the order connection, two on the
    // account stream.
    let reserved: usize = nonces.lock().unwrap().iter().map(Vec::len).sum();
    assert_eq!(reserved, 3);
    let records = &kept.borrow().0;
    let arm_ctx = |r: &Record| matches!(r, Record::EncodeCtx { rpc: Some(_), .. });
    assert!(!records.iter().any(arm_ctx), "{records:?}");
    // Between the authentication and the order connection's end, only its close frame was
    // charged.
    let used = used.borrow();
    assert_eq!(used.len(), 2, "{used:?}");
    assert_eq!(used[1] - used[0], 1, "{used:?}");
    assert_eq!(ended(&log), [key(0), acct(0)]);
    closed_once_and_replayed(records, &cfg, &log);
}

// ---------------------------------------------------------------------------------------------
// What the kernel holds as the drain begins, wherever the session runs (FBC-0imh, decision 0169
// item 3).
// ---------------------------------------------------------------------------------------------

/// What the kernel holds for one connection as a drain begins.
#[derive(Copy, Clone, Debug)]
enum Holds {
    /// A frame on the connection's socket.
    Frame,
    /// Two, the first of which, as the drain hands it on, spends the task's budget: the drain
    /// waits before it reads the second.
    Frames,
    /// The answer to an HTTP request the connection's calls asked for, on that request's socket,
    /// with a header of that many bytes.
    Answer(usize),
    /// A [`LONG`] answer, longer than one read of its socket takes, behind a frame on the
    /// connection's that, as the drain hands it on, leaves the task's budget at [`LEFT`]: the
    /// drain's poll of the request has one unit to spend, and it is spent with the answer part
    /// read.
    LongAnswer,
}

/// The units of the budget that leave one for the drain's first poll of a connection's requests,
/// the drain's read that finds nothing more on the connection coming between. On Linux that read
/// takes a unit: the session reads its sockets with a call of its own there (`src/tcp.rs`), and a
/// socket it has read stays marked readable until a read finds nothing on it. Elsewhere tokio
/// unmarks a socket as a read of it comes back short, and a read that waits takes none.
const LEFT: usize = if cfg!(target_os = "linux") { 2 } else { 1 };

/// The header of an answer that takes the HTTP client more than one read: it reads 8 KiB at
/// first, and has nothing to hand on until it has read every header.
const LONG: usize = 12 << 10;

/// The bound of these tests' drains: the paused clock passes it only where a test moves it on.
const HOUR: Duration = Duration::from_secs(3_600);

/// What the handler of a [`drained_from_the_kernel`] runs for a test, by the wait of the drain
/// that it comes in.
#[derive(Copy, Clone, Debug)]
enum In {
    /// The drain's first: run right after the drain is asked.
    First(Hook),
    /// Its next, between two reads or two polls of a request: run as the handler is handed the
    /// first frame of a [`Holds::Frames`], or the one of a [`Holds::LongAnswer`].
    Next(Hook),
}

/// What a run of [`drained_from_the_kernel`] came to.
#[derive(Debug, PartialEq)]
struct Came {
    /// The modes the handler heard.
    modes: Vec<(ConnKey, ExecEvent)>,
    /// [`ExecCounters::drained`](fbc_runtime::ExecCounters::drained).
    drained: u64,
    /// [`ExecCounters::drains_cut`](fbc_runtime::ExecCounters::drains_cut).
    cut: u64,
    ended: Vec<ConnKey>,
}

/// What a drain that hands on all that `holds` says comes to, the kernel holding it for `conn`
/// and the handler having asked the drain on an event of `other`.
fn all_of(holds: Holds, conn: ConnKey, other: ConnKey) -> Came {
    let modes = match holds {
        Holds::Frame | Holds::Answer(_) => vec![VenueMode::Halted],
        Holds::Frames | Holds::LongAnswer => vec![VenueMode::CancelOnly, VenueMode::Halted],
    };
    let asked_on = (other, mode(VenueMode::PostOnly));
    Came {
        drained: modes.len() as u64,
        modes: [asked_on]
            .into_iter()
            .chain(modes.into_iter().map(|of| (conn, mode(of))))
            .collect(),
        cut: 0,
        ended: vec![key(0), acct(0)],
    }
}

/// Runs a session whose drain begins with what `holds` says in the kernel for `on`'s connection:
/// the handler, as it is handed an event of the other connection, writes it from the session's
/// own thread, sees it delivered and asks the drain, all in one poll of the session, so the
/// runtime has not polled its I/O driver since and holds that socket not readable. The handler
/// runs `hook` too, where that says.
async fn drained_from_the_kernel(on: StreamId, holds: Holds, hook: Option<In>) -> Came {
    let log = Log::default();
    let (run, counters) = draining_from_the_kernel(&log, on, holds, hook).await;
    run.unwrap();
    Came {
        modes: modes_on(&log),
        drained: counters.drained,
        cut: counters.drains_cut,
        ended: ended(&log),
    }
}

/// [`drained_from_the_kernel`]'s run, its handler keeping what it hears in `log`.
async fn draining_from_the_kernel(
    log: &Log,
    on: StreamId,
    holds: Holds,
    hook: Option<In>,
) -> (Result<(), ExecSessionError>, ExecCounters) {
    let (url, plain) = Plain::listen();
    let mut other = ScriptedWs::start().await;
    let (trade, account) = if on == EXEC_STREAM {
        (url, other.url())
    } else {
        (other.url(), url)
    };
    let (mut config, _) = setup(Two::leak(), &trade, &account, floor(10));
    let (base, mut heads) = held_http();
    config.cfg.insert(HTTP, &base);
    let (first_frame, halted) = (
        Hook::Write("mode|m=cancelonly"),
        Hook::Write("mode|m=halted"),
    );
    let (mut first, spend) = match holds {
        Holds::Frame => (vec![halted], None),
        Holds::Frames => (vec![first_frame, halted], Some(Hook::Spend)),
        Holds::Answer(header) => (vec![Hook::Answer(header)], None),
        Holds::LongAnswer => {
            let hooks = vec![first_frame, Hook::Answer(LONG)];
            (hooks, Some(Hook::Leave(LEFT)))
        }
    };
    first.push(Hook::Drain(HOUR, None));
    let mut next = Vec::new();
    match hook {
        Some(In::First(hook)) => first.push(hook),
        Some(In::Next(hook)) => next.push(hook),
        None => {}
    }
    next.extend(spend);
    let first = first.into_iter().map(|hook| (VenueMode::PostOnly, hook));
    let next = next.into_iter().map(|hook| (VenueMode::CancelOnly, hook));
    let handler = Drains::new(log, first.chain(next).collect());
    let (slot, held) = (Rc::clone(&handler.keep.control), Rc::clone(&handler.plain));
    let asked = Rc::clone(&handler.asked);
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    *slot.borrow_mut() = Some(control);
    let script = async move {
        let mut other = other.accept().await;
        let _ = other.recv().await;
        let mut plain = plain.await.unwrap();
        // A second request of the connection's, held unanswered until the session has ended.
        // With it in flight a poll of the requests that the budget cuts short wakes nothing;
        // alone, the request cut short would have the set wake its task.
        let mut unanswered = None;
        if let Holds::LongAnswer = holds {
            plain.write("ask|path=/never");
            unanswered = Some(heads.recv().await.unwrap());
        }
        if let Holds::Answer(_) | Holds::LongAnswer = holds {
            plain.write("ask|path=/a");
            *asked.borrow_mut() = Some(heads.recv().await.unwrap());
        }
        *held.borrow_mut() = Some(plain);
        other.send("mode|m=postonly");
        assert_eq!(other.next().await, None);
        drop(unanswered);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    (run, session.counters())
}

/// Each endpoint of [`Two`] the kernel may hold something for: its stream, its connection and
/// the other's.
fn each_endpoint() -> [(StreamId, ConnKey, ConnKey); 2] {
    [(EXEC_STREAM, key(0), acct(0)), (ACCOUNT, acct(0), key(0))]
}

/// A drain on a session run at `place` hands on, before the session ends, the frame and the HTTP
/// result the kernel holds as it begins, on the order connection and on the account stream, alone
/// in its task and beside a sibling that has the task awake already or spends its budget.
///
/// With the drain's one `yield_now` in place of its wait for a driver poll, every case beside a
/// sibling failed in a spawned task, a `LocalSet`'s and a `LocalRuntime`'s, and none of the frame
/// and the short answer failed on `block_on` or with no sibling. The long answer failed in every
/// place, with and without a sibling: the drain took a request its spent budget had cut short
/// for one that waits.
#[track_caller]
fn a_drain_hands_on_what_the_kernel_holds_at(place: Place) {
    let mut left = Vec::new();
    for sibling in [Sibling::None, Sibling::Wakes, Sibling::Spends] {
        for (on, conn, other) in each_endpoint() {
            for holds in [Holds::Frame, Holds::Answer(0), Holds::LongAnswer] {
                let came = run_at(place, sibling, drained_from_the_kernel(on, holds, None));
                if came != all_of(holds, conn, other) {
                    left.push(format!("{sibling:?} {conn:?} {holds:?}: {came:?}"));
                }
            }
        }
    }
    assert!(left.is_empty(), "{place:?}: {left:#?}");
}

#[test]
fn on_block_on_a_drain_hands_on_what_the_kernel_holds_as_it_begins() {
    a_drain_hands_on_what_the_kernel_holds_at(Place::BlockOn);
}

#[test]
fn in_a_spawned_task_a_drain_hands_on_what_the_kernel_holds_as_it_begins() {
    a_drain_hands_on_what_the_kernel_holds_at(Place::Spawn);
}

#[test]
fn in_a_local_sets_task_a_drain_hands_on_what_the_kernel_holds_as_it_begins() {
    a_drain_hands_on_what_the_kernel_holds_at(Place::LocalSet);
}

#[test]
fn in_a_local_runtimes_task_a_drain_hands_on_what_the_kernel_holds_as_it_begins() {
    a_drain_hands_on_what_the_kernel_holds_at(Place::LocalRuntime);
}

/// `then`, in the drain's first wait, has it hand on nothing of a frame and an HTTP result the
/// kernel holds, in every place and beside every sibling, and count `cut` drains cut.
#[track_caller]
fn the_drains_first_wait_is_not_past(then: Hook, cut: u64) {
    for place in PLACES {
        for sibling in [Sibling::None, Sibling::Wakes, Sibling::Spends] {
            for (on, _, other) in each_endpoint() {
                for holds in [Holds::Frame, Holds::Answer(0)] {
                    let run = drained_from_the_kernel(on, holds, Some(In::First(then)));
                    let want = Came {
                        modes: vec![(other, mode(VenueMode::PostOnly))],
                        drained: 0,
                        cut,
                        ended: vec![key(0), acct(0)],
                    };
                    let case = format!("{place:?} {sibling:?} {on:?} {holds:?}");
                    assert_eq!(run_at(place, sibling, run), want, "{case}");
                }
            }
        }
    }
}

/// A control dropped while the drain waits for the runtime to poll its I/O driver ends the drain
/// as a stop does: nothing more is read, and no drain is counted cut (decision 0169 item 7).
#[test]
fn a_control_dropped_in_the_drains_first_wait_leaves_what_the_kernel_holds_unread() {
    the_drains_first_wait_is_not_past(Hook::StopNext, 0);
}

/// A bound that passes while the drain waits for the runtime to poll its I/O driver cuts it:
/// nothing more is read (decision 0169 item 4).
#[test]
fn a_bound_that_passes_in_the_drains_first_wait_cuts_it_with_nothing_read() {
    the_drains_first_wait_is_not_past(Hook::PassNext(HOUR), 1);
}

/// A control dropped, or a bound passed, in a later wait of the drain, between two reads of a
/// connection or two polls of a request the spent budget cut short, ends the drain there in every
/// place too: the second frame, or the answer, is left (decision 0169 items 4 and 7).
#[test]
fn a_stop_or_a_passed_bound_in_a_later_wait_of_the_drain_leaves_the_rest_unread() {
    for (then, cut) in [(Hook::StopNext, 0), (Hook::PassNext(HOUR), 1)] {
        for place in PLACES {
            for sibling in [Sibling::None, Sibling::Spends] {
                for (on, conn, other) in each_endpoint() {
                    for holds in [Holds::Frames, Holds::LongAnswer] {
                        let run = drained_from_the_kernel(on, holds, Some(In::Next(then)));
                        let want = Came {
                            modes: vec![
                                (other, mode(VenueMode::PostOnly)),
                                (conn, mode(VenueMode::CancelOnly)),
                            ],
                            drained: 1,
                            cut,
                            ended: vec![key(0), acct(0)],
                        };
                        let case = format!("{then:?} {place:?} {sibling:?} {on:?} {holds:?}");
                        assert_eq!(run_at(place, sibling, run), want, "{case}");
                    }
                }
            }
        }
    }
}

/// The units of the budget a branch beside the session leaves it at the branch's poll of this
/// number; `None`, all of them.
type Leaves = fn(usize) -> Option<usize>;

/// [`drained_from_the_kernel`] of the order connection beside a branch of the session's own task
/// that keeps the task awake and, from the poll after the drain began, spends the budget before
/// the session down to the units `leaves` gives for the poll's number, if it gives any. At the
/// `LAST` such poll the branch passes the drain's bound, so a drain that reads nothing ends
/// there, cut; it then spends no more, since the script shares this task's budget.
async fn drained_beside_a_spender(holds: Holds, leaves: Leaves) -> Came {
    // A drain that reads is over within 500: its waits take 61 polls each in a `LocalSet`.
    const LAST: usize = 2_000;
    let log = Log::default();
    let mut polls = 0;
    let spender = std::future::poll_fn(|cx| {
        // The drain has begun once the handler has heard the mode it asks on.
        if !modes_on(&log).is_empty() && polls < LAST {
            polls += 1;
            if let Some(units) = leaves(polls) {
                leave(units);
            }
            if polls == LAST {
                let _ = tokio::time::advance(HOUR).now_or_never();
            }
        }
        cx.waker().wake_by_ref();
        Poll::<std::convert::Infallible>::Pending
    });
    let (run, counters) = tokio::select! {
        biased;
        never = spender => match never {},
        ran = draining_from_the_kernel(&log, EXEC_STREAM, holds, None) => ran,
    };
    run.unwrap();
    Came {
        modes: modes_on(&log),
        drained: counters.drained,
        cut: counters.drains_cut,
        ended: ended(&log),
    }
}

/// A branch that leaves the drain some of the budget, at some polls or a part of each, keeps
/// nothing the kernel holds from it, though the runtime polls its driver after every fourth poll
/// at the latest here.
///
/// With that interval, one of the two branches that spend every other poll's budget spends it at
/// each poll a wait for the driver ends on. The drain reads at the next poll that has some; had it
/// waited for the driver again it would have read nothing in a spawned task or a `LocalRuntime`'s,
/// and come to its bound. The third leaves one unit at each poll, so the budget runs out again
/// partway through a request polled after such a wait, and the drain waits for the driver again,
/// which is what wakes that request.
#[test]
fn a_branch_that_leaves_the_drain_some_of_the_budget_keeps_nothing_from_it() {
    let branches: [(&str, Leaves); 3] = [
        ("none at even polls", |n| (n % 2 == 0).then_some(0)),
        ("none at odd polls", |n| (n % 2 == 1).then_some(0)),
        ("one unit", |_| Some(1)),
    ];
    let mut left = Vec::new();
    for place in PLACES {
        for (name, leaves) in branches {
            for holds in [Holds::Frame, Holds::Answer(LONG), Holds::LongAnswer] {
                let run = drained_beside_a_spender(holds, leaves);
                let came = run_every(Some(4), place, Sibling::None, run);
                if came != all_of(holds, key(0), acct(0)) {
                    left.push(format!("{place:?} {name} {holds:?}: {came:?}"));
                }
            }
        }
    }
    assert!(left.is_empty(), "{left:#?}");
}

/// What the drain cannot guard against (the session's module docs): a branch of the session's
/// own task that spends the whole budget before the session at every poll. The drain reads
/// nothing, however often it is polled, and its bound ends it, counted cut.
#[test]
fn a_branch_that_spends_every_budget_before_the_session_holds_the_drain_to_its_bound() {
    for place in PLACES {
        let run = drained_beside_a_spender(Holds::Frame, |_| Some(0));
        let want = Came {
            modes: vec![(acct(0), mode(VenueMode::PostOnly))],
            drained: 0,
            cut: 1,
            ended: vec![key(0), acct(0)],
        };
        assert_eq!(run_at(place, Sibling::None, run), want, "{place:?}");
    }
}

/// A session run alone on a multi-thread runtime's `block_on`, where no scheduler polls its task
/// and nothing says when a driver is polled, still drains: it yields as it can, hands on what the
/// kernel held if a worker had polled the driver by then, and ends, its budget spent on the way
/// or not (the session's module docs).
#[test]
fn on_a_multi_thread_runtimes_block_on_a_drain_still_ends() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    for holds in [Holds::Frame, Holds::LongAnswer] {
        let mut came = runtime.block_on(drained_from_the_kernel(EXEC_STREAM, holds, None));
        let read = came.modes.split_off(1);
        assert_eq!(came.modes, [(acct(0), mode(VenueMode::PostOnly))]);
        assert_eq!(came.drained, read.len() as u64);
        let mut held = [VenueMode::CancelOnly, VenueMode::Halted]
            .map(|of| (key(0), mode(of)))
            .into_iter();
        assert!(read.iter().all(|one| held.any(|of| of == *one)), "{read:?}");
        assert_eq!((came.cut, came.ended), (0, vec![key(0), acct(0)]));
    }
}
