//! FBC-kxc9's done line (decision 0195): an order-entry connection whose planned endpoint names a
//! login ([`Handshake::Login`]) logs in before each opening, the first and every reconnect, and
//! that opening's handshake alone carries what the login gave. A login refused, unanswered, or
//! that gives no usable value for a named header fails the attempt under the pacing, once, with
//! nothing opened, and is told by step, status and class; so is one whose URL would cross the
//! network in the clear, and a redirect is not followed. Its requests are charged to the limits
//! the codec names. A stop, a drain and a dropped run end a login under way. Nothing of one is
//! journaled, so decoder and exact replay of a session that logged in are unchanged, and the key,
//! the cookies and the account id are in no journal byte, log line, error or count.
//!
//! The login is answered by the conformance stub ([`StubLogin`]), included by path since that
//! crate depends on this one. Every server is local; nothing reaches the internet. The clock is
//! paused and moves only as a test moves it. The key, the cookies and the account id are
//! synthetic, assembled at run time.

mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;
#[path = "../../fbc-conformance/src/routes.rs"]
#[allow(dead_code)]
mod routes;
#[path = "../../fbc-conformance/src/script.rs"]
#[allow(dead_code)]
mod script;
#[path = "../../fbc-conformance/src/server.rs"]
#[allow(dead_code)]
mod server;
#[path = "../../fbc-conformance/src/serving.rs"]
#[allow(dead_code)]
mod serving;

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::io::{ErrorKind, Read};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::posts::Posts;
use common::tls::TestCa;
use common::toy::ToyVenue;
use common::{Answer, Peer, ScriptedWs, Socks5Stub, Upgrade};
use exec_toy::{EXEC_STREAM, OWN_NS, ToyExec, ToySigner};
use fbc_core::{
    AccountSummary, AssetKey, ConfigError, ConnKey, CtxCall, DecodeError, DecodeScope, Effect,
    Effects, EncodeCtx, EncodeReceipt, EndpointPlan, Envelope, ExecCodec, ExecEndpoint, ExecEvent,
    ExecSink, FieldSpec, Handshake, HttpFailure, HttpMethod, HttpPlan, HttpRequest, HttpResponse,
    HttpTag, Inbound, InboundSpans, InstrumentSpecDraft, LimitScope, LoginPlan, LoginRefusal,
    MdCodec, MonoNs, NextRound, NonceBlock, NonceSource, NotSentReason, OpKind, PathStamps,
    PlanError, PlanStep, RateCharge, RateLimit, RawFrame, RpcId, Secret, Secrets, SpecTable,
    StreamId, Subscription, SymbolError, TagSet, TimerTag, TrafficClass, VenueCaps, VenueCommand,
    VenueConfig, VenueError, VenueFactory, WallNs, WireSlice, WireUrl,
};
use fbc_journal::{
    JournalReader, JournalWriter, Record as Journaled, RedactionKey, SinkConfig, WriterThread,
    journal_queue,
};
use fbc_runtime::http::Method;
use fbc_runtime::{
    BucketKey, Connector, DrainBound, ExecControl, ExecCounters, ExecHandler, ExecReplay,
    ExecReplayConfig, ExecSession, ExecSessionConfig, ExecSessionError, IngestClock, Journal,
    LoginFailure, LoginStep, ProxyConfig, RateLimiter, ReconnectPacing, SafetyReserve, WallClock,
    WriteStall,
};
use log::{LevelFilter, Log, Metadata, Record};
use routes::{HttpReply, HttpRouter, HttpRoutes, PathPattern, StubLogin};
use script::WsScript;
use server::StubServer;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::time::{Instant, advance};

// ---------------------------------------------------------------------------------------------
// Synthetic values.
// ---------------------------------------------------------------------------------------------

/// The `Secrets` key the codec logs in with.
const KEY: &str = "door.key";

/// A synthetic API key, assembled at run time.
fn synthetic_key() -> String {
    format!("SYNTH{}-login-{}", "apikey", "kxc9-0123456789")
}

/// The synthetic session cookie of the `n`th login.
fn cookie(n: usize) -> String {
    format!("SYNTH{}-{}-{n}", "cookie", "kxc9")
}

/// A synthetic account id.
fn account() -> String {
    format!("{}{}", "8888", "535353")
}

// ---------------------------------------------------------------------------------------------
// The venue: the conformance toy's order entry, some of its endpoints behind a login.
// ---------------------------------------------------------------------------------------------

const TRADE: &str = "door.trade";
/// A second endpoint, when set.
const ACCOUNT_URL: &str = "door.account";
const LOGIN: &str = "door.login";
/// How long the codec gives each login request, in milliseconds.
const TIMEOUT_MS: &str = "door.timeout_ms";
/// Which endpoints log in: `trade`, `account`, or both when unset.
const WHO: &str = "door.who";
/// The headers the endpoints name, by comma, when not [`NAMES`].
const NAMED: &str = "door.names";
/// What login the codec plans, when not one plain request ([`DoorCodec::login`]).
const SHAPE: &str = "door.shape";
/// A limit of this many requests a minute, as `rest:3` or `connect:3`.
const LIMIT: &str = "door.limit";
const NAMES: [&str; 2] = ["Cookie", "X-Account"];
/// The second endpoint's stream.
const SECOND: StreamId = StreamId(2);
const LOGIN_TAG: HttpTag = HttpTag(77);

/// The venue, counting the logins its codecs planned and keeping what else they were handed.
#[derive(Default)]
struct Door {
    planned: Arc<AtomicUsize>,
    /// The stream each login was asked for, and the time it was given.
    asked: Arc<Mutex<Vec<(StreamId, MonoNs, WallNs)>>>,
    /// Every frame, and every HTTP answer's headers and body, a codec was handed, as text.
    handed: Arc<Mutex<Vec<String>>>,
}

impl Door {
    fn leak() -> &'static Door {
        Box::leak(Box::default())
    }
}

impl VenueFactory for Door {
    fn id(&self) -> &'static str {
        "TOY-DOOR"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        &[]
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = exec_toy::caps();
        if let Some((op, units)) = cfg.get(LIMIT).and_then(|l| l.split_once(':')) {
            let op = match op {
                "rest" => OpKind::Rest,
                _ => OpKind::Connect,
            };
            caps.limits = vec![RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[op]),
                per: s(60),
                units: units.parse().unwrap(),
            }];
        }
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

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        let names: Vec<&'static str> = match cfg.get(NAMED) {
            Some("reserved") => vec!["Host"],
            Some("twice") => vec!["Cookie", "cookie"],
            _ => NAMES.to_vec(),
        };
        let endpoint = |key: &'static str, who: &str, stream| {
            let url = cfg.get(key)?;
            let logs_in = cfg.get(WHO).is_none_or(|w| w == who);
            Some(ExecEndpoint {
                stream,
                url: WireUrl::plain(url),
                handshake: match logs_in {
                    true => Handshake::Login(names.clone()),
                    false => Handshake::NONE,
                },
            })
        };
        let trade = endpoint(TRADE, "trade", EXEC_STREAM);
        let second = endpoint(ACCOUNT_URL, "account", SECOND);
        Ok(trade.into_iter().chain(second).collect())
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        Some(Ok(Box::new(DoorCodec {
            inner: ToyExec::new(Box::new(ToySigner)),
            key: creds
                .get(KEY)
                .map(|k| k.expose().to_owned())
                .unwrap_or_default(),
            cfg: cfg.clone(),
            planned: Arc::clone(&self.planned),
            asked: Arc::clone(&self.asked),
            handed: Arc::clone(&self.handed),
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

/// The conformance toy's codec with a login of its own.
struct DoorCodec {
    inner: ToyExec,
    key: String,
    cfg: VenueConfig,
    planned: Arc<AtomicUsize>,
    asked: Arc<Mutex<Vec<(StreamId, MonoNs, WallNs)>>>,
    handed: Arc<Mutex<Vec<String>>>,
}

/// One login request to `url`, its body holding the key.
fn login_request(url: &str, key: &str, tag: HttpTag, timeout: Duration) -> Effect {
    let body = format!("{{\"api_key\":\"{key}\"}}");
    Effect::Http {
        tag,
        req: HttpRequest {
            method: HttpMethod::Post,
            url: WireUrl::plain(url),
            headers: Vec::new(),
            body: WireSlice::plain(body.into_bytes()),
        },
        rpc: None,
        timeout,
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Rest, None),
    }
}

/// What the codec reads in a login's answer: the cookie's value and the account's header, as many
/// as it holds, or the class of a refusal.
fn read(response: &HttpResponse<'_>) -> Result<Vec<(&'static str, Secret)>, LoginRefusal> {
    match response.status {
        200 => {}
        451 => return Err(LoginRefusal::Region),
        401 | 403 => return Err(LoginRefusal::Credential),
        _ => return Err(LoginRefusal::Other),
    }
    let mut values = Vec::new();
    for (name, value) in response.headers {
        if name.eq_ignore_ascii_case("set-cookie") {
            let pair = value.split(';').next().unwrap();
            values.push(("Cookie", Secret::new(pair.to_owned())));
        } else if name.eq_ignore_ascii_case("x-account") {
            values.push(("X-Account", Secret::new((*value).to_owned())));
        }
    }
    Ok(values)
}

fn effects(requests: impl IntoIterator<Item = Effect>) -> Effects {
    let mut fx = Effects::new();
    requests.into_iter().for_each(|effect| fx.push(effect));
    fx
}

impl ExecCodec for DoorCodec {
    fn login(&self, stream: StreamId, ctx: &EncodeCtx) -> Result<LoginPlan, PlanError> {
        let before = self.planned.fetch_add(1, Ordering::SeqCst);
        let asked = (stream, ctx.mono, ctx.wall);
        self.asked.lock().unwrap().push(asked);
        assert_eq!(ctx.nonces, NonceBlock::EMPTY);
        let url = self.cfg.get(LOGIN).unwrap().to_owned();
        let timeout = self
            .cfg
            .get(TIMEOUT_MS)
            .map_or(2_000, |t| t.parse().unwrap());
        let ask = {
            let key = self.key.clone();
            move |url: &str| login_request(url, &key, LOGIN_TAG, ms(timeout))
        };
        let plan = |requests: Effects| HttpPlan::new(requests, |r, _| Ok(read(&r[0])));
        let shape = match self.cfg.get(SHAPE) {
            // Two rounds at first, then one.
            Some("fewer") if before == 0 => Some("two_rounds"),
            Some("fewer") => None,
            shape => shape,
        };
        match shape {
            None => plan(effects([ask(&url)])),
            // A challenge first, whose answer the login's round quotes.
            Some("two_rounds") => {
                let first = effects([ask(&format!("{url}/challenge"))]);
                HttpPlan::then(first, move |answers, _| {
                    let nonce = String::from_utf8(answers[0].body.to_vec()).unwrap();
                    let build = move |ctx: &EncodeCtx| {
                        assert_eq!(ctx.nonces, NonceBlock::EMPTY);
                        plan(effects([ask(&format!("{url}?challenge={nonce}"))]))
                    };
                    Ok(PlanStep::Next(NextRound::new(0, build)))
                })
            }
            Some("asks_a_nonce") => Ok(HttpPlan::later(1, move |_| plan(effects([ask(&url)])))),
            Some("names_an_order_request") => {
                let mut effect = ask(&url);
                if let Effect::Http { rpc, .. } = &mut effect {
                    *rpc = Some(RpcId(1));
                }
                plan(effects([effect]))
            }
            Some("cannot_be_made") => plan(effects([ask("https://")])),
            // The first request's URL is private, the second's is not.
            Some("one_in_the_clear") => {
                let clear = login_request("http://10.0.0.1:9/login", "", HttpTag(78), ms(timeout));
                plan(effects([ask(&url), clear]))
            }
            Some("unreadable") => HttpPlan::new(effects([ask(&url)]), |_, _| {
                Err(PlanError::Missing("session"))
            }),
            // Two requests in one round, the first the one that says.
            Some("two_requests") => {
                let more = login_request(&url, &self.key, HttpTag(78), ms(timeout));
                HttpPlan::new(effects([ask(&url), more]), |r, _| {
                    assert_eq!(r.len(), 2);
                    Ok(Err(read(&r[0]).err().unwrap_or(LoginRefusal::Other)))
                })
            }
            // One request that weighs three.
            Some("heavy") => {
                let mut effect = ask(&url);
                if let Effect::Http { charge, .. } = &mut effect {
                    charge.weight = NonZeroU32::new(3).unwrap();
                }
                plan(effects([effect]))
            }
            // The cookie, smuggling a header line of its own.
            Some("unsendable") => HttpPlan::new(effects([ask(&url)]), |r, _| {
                let mut values = read(&r[0]).unwrap();
                values.retain(|(name, _)| *name != "Cookie");
                values.push(("Cookie", Secret::new("a=b\r\nX-Other: 1".to_owned())));
                Ok(Ok(values))
            }),
            Some("none") => Err(PlanError::NoLogin),
            // As many values as names, one under a name of no header the endpoint names.
            Some("misnamed") => HttpPlan::new(effects([ask(&url)]), |r, _| {
                let mut values = read(&r[0]).unwrap();
                values.retain(|(name, _)| *name != "Cookie");
                values.push(("X-Other", Secret::new("made-up".to_owned())));
                Ok(Ok(values))
            }),
            // Each value under its header's name in another case.
            Some("recased") => HttpPlan::new(effects([ask(&url)]), |r, _| {
                let values = read(&r[0]).unwrap().into_iter();
                let recased = values.map(|(name, value)| match name {
                    "Cookie" => ("cookie", value),
                    _ => ("X-ACCOUNT", value),
                });
                Ok(Ok(recased.collect()))
            }),
            Some(more) => {
                let twice = more == "twice";
                HttpPlan::new(effects([ask(&url)]), move |r, _| {
                    let mut values = read(&r[0]).unwrap();
                    let again = if twice { "Cookie" } else { "X-Other" };
                    values.push((again, Secret::new("made-up".to_owned())));
                    Ok(Ok(values))
                })
            }
        }
    }

    fn nonces_for(&self, call: CtxCall) -> u16 {
        self.inner.nonces_for(call)
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        if stream == EXEC_STREAM {
            self.inner.on_open(stream, ctx, fx);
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
        let text = match f {
            RawFrame::Text(text) => text.to_owned(),
            RawFrame::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        };
        self.handed.lock().unwrap().push(text);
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
        let mut text = format!("{tag:?}");
        if let Ok(response) = &resp {
            text += &format!(" {:?} ", response.headers);
            text += &String::from_utf8_lossy(response.body);
        }
        self.handed.lock().unwrap().push(text);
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
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.inner.redact_inbound(input)
    }
}

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

const CONN: u16 = 4;
/// The pacing: every attempt a second after the last ended, given up after 5 s.
const FLOOR: Duration = Duration::from_secs(1);
const DEADLINE: Duration = Duration::from_secs(5);

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

const fn s(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// The order connection's epoch, and the second endpoint's.
fn trade(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn second(epoch: u32) -> ConnKey {
    let conn = CONN + 1;
    ConnKey { conn, epoch }
}

/// What a handler heard, in order.
#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Event(Box<Envelope<ExecEvent>>),
    Ended(ConnKey),
    DecodeError(ConnKey),
    Login(ConnKey, LoginFailure),
}

#[derive(Clone, Default)]
struct Seen(Rc<RefCell<Vec<Heard>>>);

impl Seen {
    fn all(&self) -> Vec<Heard> {
        self.0.borrow().clone()
    }

    fn logins(&self) -> Vec<(ConnKey, LoginFailure)> {
        let login = |h: &Heard| match h {
            Heard::Login(key, failure) => Some((*key, *failure)),
            _ => None,
        };
        self.0.borrow().iter().filter_map(login).collect()
    }
}

impl ExecHandler for Seen {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.0.borrow_mut().push(Heard::Event(Box::new(env)));
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.0.borrow_mut().push(Heard::Ended(key));
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.0.borrow_mut().push(Heard::DecodeError(key));
    }

    fn on_login_failed(&mut self, key: ConnKey, failure: &LoginFailure) {
        self.0.borrow_mut().push(Heard::Login(key, *failure));
    }
}

/// A failure at `step`.
fn failed(step: LoginStep, status: Option<u16>, class: LoginRefusal) -> LoginFailure {
    LoginFailure {
        step,
        status,
        class,
    }
}

/// Nonces counted up from 0, how many calls reserved kept.
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

fn direct() -> Connector {
    Connector::new(ProxyConfig::Direct)
}

fn creds() -> Secrets {
    let mut creds = Secrets::new();
    creds.insert(KEY, Secret::new(synthetic_key()));
    creds
}

fn venue_config(values: &[(&'static str, &str)]) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in values {
        cfg.insert(key, value);
    }
    cfg
}

fn setup(venue: &'static Door, cfg: VenueConfig, connector: Connector) -> ExecSessionConfig {
    let limits = venue.caps(&cfg).unwrap().limits;
    ExecSessionConfig {
        venue,
        cfg,
        creds: creds(),
        acct: fbc_core::AccountKey::new(1),
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: fbc_runtime::RpcIds::default(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        connector,
        pacing: ReconnectPacing::new(FLOOR, FLOOR, 100, s(3_600), DEADLINE).unwrap(),
        clock: IngestClock::new(),
        nonces: Box::new(Counting(0)),
        nonce_source: fbc_journal::NonceSourceId(0),
        conn: CONN,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(s(3_600)).unwrap(),
        resync_deadline: fbc_runtime::ResyncDeadline::new(s(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, ms(1)).unwrap(),
        http_max_body: 4096,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: fbc_runtime::ReservedBound::new(64, 64).unwrap(),
        in_flight: fbc_runtime::InFlight::new(fbc_runtime::ReservedBound::new(64, 64).unwrap()),
    }
}

/// Stops tokio's paused clock from jumping while socket I/O is under way: it moves only by
/// `advance`, until the returned sender drops.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Lets every task run until `done`, the clock still.
async fn settle(what: &str, done: impl Fn() -> bool) {
    for _ in 0..200_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("not settled: {what}");
}

/// Lets every task run a while, the clock still, so what should not happen has its chance.
async fn churn() {
    for _ in 0..2_000 {
        tokio::task::yield_now().await;
    }
}

/// The next connection `server` accepts, the clock still.
async fn accepted(server: &mut ScriptedWs) -> Peer {
    for _ in 0..200_000 {
        if let Some(peer) = server.try_accept() {
            return peer;
        }
        tokio::task::yield_now().await;
    }
    panic!("nothing opened");
}

/// The next connection `server` accepts, once the session has read the answer to its upgrade: a
/// test that then moves the clock leaves no attempt past its deadline.
async fn opened(server: &mut ScriptedWs, seen: &Seen) -> Peer {
    let peer = accepted(server).await;
    has_opened(&peer, seen).await;
    peer
}

/// Waits, the clock still, until the session behind `peer` has its stream open: it tells of a
/// frame it cannot decode.
async fn has_opened(peer: &Peer, seen: &Seen) {
    let told = || {
        let all = seen.0.borrow();
        let told = all.iter().filter(|h| matches!(h, Heard::DecodeError(_)));
        told.count()
    };
    let before = told();
    peer.send("item|rpc=99|i=0|res=ok");
    settle("the stream open", || told() > before).await;
}

/// The next connection any of `servers` accepts, the clock still, or `None` once `failed`.
async fn first_of<const N: usize>(
    mut servers: [&mut ScriptedWs; N],
    failed: impl Fn() -> bool,
) -> Option<Peer> {
    for _ in 0..200_000 {
        let peer = servers.iter_mut().find_map(|server| server.try_accept());
        if peer.is_some() || failed() {
            return peer;
        }
        tokio::task::yield_now().await;
    }
    panic!("nothing opened, and nothing failed");
}

/// What `wait` gives, the clock still, panicking when every task has run a long while without it.
async fn bounded<T>(what: &str, wait: impl Future<Output = T>) -> T {
    tokio::select! {
        biased;
        done = wait => done,
        () = settle(what, || false) => unreachable!(),
    }
}

/// The conformance stub taking each login as `login` says for its number, counted from 0.
async fn stub(login: impl Fn(usize) -> StubLogin + Send + Sync + 'static) -> StubServer {
    let taken = AtomicUsize::new(0);
    let router = HttpRouter::new()
        .login(Method::POST, PathPattern::exact("/login"), move |request| {
            // Every login carries the key.
            let body = String::from_utf8(request.body.clone()).unwrap();
            assert!(body.contains(&synthetic_key()));
            login(taken.fetch_add(1, Ordering::SeqCst))
        })
        .route(
            Method::POST,
            PathPattern::exact("/login/challenge"),
            HttpReply {
                status: 200,
                body: b"made-up-challenge".to_vec(),
            },
        );
    StubServer::start(WsScript::new(Vec::new()), router)
        .await
        .unwrap()
}

/// The answer of the `n`th login: the account id and its own cookie, in another order than
/// [`NAMES`].
fn answers(n: usize) -> StubLogin {
    let set = format!("{}; Path=/; HttpOnly", cookie(n));
    StubLogin::Answers(vec![
        ("X-Account".into(), account()),
        ("Set-Cookie".into(), set),
    ])
}

/// The header lines of [`answers`], as [`Posts`] sends them.
fn given(n: usize) -> String {
    let StubLogin::Answers(headers) = answers(n) else {
        unreachable!()
    };
    let line = |(name, value): (String, String)| format!("{name}: {value}\r\n");
    headers.into_iter().map(line).collect()
}

fn refuses(status: u16) -> StubLogin {
    // As a venue may, the refusal quotes the key.
    let reply = HttpReply {
        status,
        body: format!("refused {}", synthetic_key()).into_bytes(),
    };
    StubLogin::Refuses {
        reply,
        headers: Vec::new(),
    }
}

/// Asserts `upgrade` carries the `n`th login's values and no other's.
fn assert_carries(upgrade: &Upgrade, n: usize) {
    assert_eq!(
        upgrade.values("cookie"),
        [cookie(n).as_str()],
        "{upgrade:?}"
    );
    assert_eq!(upgrade.values("x-account"), [account().as_str()]);
}

/// Asserts `upgrade` carries no login's value.
fn assert_carries_none(upgrade: &Upgrade) {
    assert!(upgrade.values("cookie").is_empty(), "{upgrade:?}");
    assert!(upgrade.values("x-account").is_empty(), "{upgrade:?}");
}

/// Runs `session` beside `script`, the clock moved only by `script`, which ends the session.
async fn run<T>(
    session: &mut ExecSession<Seen>,
    script: impl Future<Output = T>,
) -> (Result<(), ExecSessionError>, T) {
    let thaw = freeze();
    let done = tokio::join!(session.run(), script);
    drop(thaw);
    done
}

// ---------------------------------------------------------------------------------------------
// The done line: a fresh login before each opening, its values in that handshake alone.
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn each_opening_logs_in_afresh_and_its_handshake_alone_carries_what_the_login_gave() {
    let venue = Door::leak();
    let (mut server, login) = (ScriptedWs::start().await, stub(answers).await);
    let cfg = venue_config(&[(TRADE, &server.url()), (LOGIN, &login.http_url("/login"))]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(venue, cfg, direct()), seen.clone()).unwrap();
    let script = async {
        for n in 0..4 {
            let mut peer = accepted(&mut server).await;
            assert_carries(&peer.upgrade().await, n);
            assert!(peer.recv().await.starts_with("auth|ts="));
            peer.send(&format!("auth|ok=1|token=opened-{n}"));
            settle("its answer", || venue.handed.lock().unwrap().len() == n + 1).await;
            // One login an opening, none kept for the next, none made while it is open.
            churn().await;
            assert_eq!(login.http_requests().len(), n + 1);
            peer.drop_conn();
            settle("the epoch's end", || {
                seen.all().contains(&Heard::Ended(trade(n as u32)))
            })
            .await;
            churn().await;
            assert_eq!(login.http_requests().len(), n + 1);
            advance(FLOOR).await;
        }
        let peer = accepted(&mut server).await;
        drop(control);
        drop(peer);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(login.http_requests(), ["POST /login"; 5]);
    assert_eq!(venue.planned.load(Ordering::SeqCst), 5);
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.failed_attempts), (5, 0));
    assert_eq!((counters.failed_logins, seen.logins().len()), (0, 0));
    // The values went to the handshakes alone: the codec was handed no answer of a login.
    let handed = venue.handed.lock().unwrap().join("\n");
    assert!(!handed.contains(&format!("{LOGIN_TAG:?}")), "{handed}");
    assert!(!handed.contains("SYNTHcookie"), "{handed}");
    assert!(handed.contains("token=opened-0"), "{handed}");
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_logs_in_while_another_stays_open_and_each_carries_its_own_values() {
    // Both endpoints log in, the order connection's first or the other's: each its own values.
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(|n| match n {
        // The second endpoint's login on its reconnect is not answered.
        2 => StubLogin::Never,
        n => answers(n),
    })
    .await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (ACCOUNT_URL, &other.url()),
        (LOGIN, &login.http_url("/login")),
    ]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        let (mut t, mut a) = (accepted(&mut server).await, accepted(&mut other).await);
        let (t_first, a_first) = (t.upgrade().await, a.upgrade().await);
        let carried = |u: &Upgrade| u.values("cookie")[0].to_owned();
        let mut cookies = [carried(&t_first), carried(&a_first)];
        cookies.sort();
        assert_eq!(cookies, [cookie(0), cookie(1)]);
        a.drop_conn();
        settle("the second endpoint's end", || {
            seen.all().contains(&Heard::Ended(second(0)))
        })
        .await;
        advance(FLOOR).await;
        settle("its login", || login.http_requests().len() == 3).await;
        // The order connection stays open, read and written meanwhile.
        assert!(t.recv().await.starts_with("auth|ts="));
        t.send("auth|ok=1|token=toy-session-token");
        assert_eq!(t.recv().await, "cod|rpc=1|on=1");
        assert!(other.try_accept().is_none());
        // Its request's own timeout ends the login, and the attempt; the next logs in afresh.
        advance(s(2)).await;
        settle("the failed login", || !seen.logins().is_empty()).await;
        advance(FLOOR).await;
        let mut again = accepted(&mut other).await;
        assert_carries(&again.upgrade().await, 3);
        assert!(!seen.all().contains(&Heard::Ended(trade(0))));
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    let step = LoginStep::Request(HttpFailure::TimedOut);
    let unanswered = failed(step, None, LoginRefusal::Other);
    assert_eq!(seen.logins(), [(second(1), unanswered)]);
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.failed_attempts), (4, 1));
    assert_eq!(counters.failed_logins, 1);
}

#[tokio::test(start_paused = true)]
async fn only_an_endpoint_that_names_a_login_logs_in() {
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(answers).await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (ACCOUNT_URL, &other.url()),
        (LOGIN, &login.http_url("/login")),
        (WHO, "account"),
    ]);
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), Seen::default()).unwrap();
    let script = async {
        let (mut t, mut a) = (accepted(&mut server).await, accepted(&mut other).await);
        assert_carries_none(&t.upgrade().await);
        assert_carries(&a.upgrade().await, 0);
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(login.http_requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_login_of_two_rounds_builds_the_second_from_the_first_s_answer() {
    let (mut server, login) = (ScriptedWs::start().await, stub(answers).await);
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (LOGIN, &login.http_url("/login")),
        (SHAPE, "two_rounds"),
    ]);
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), Seen::default()).unwrap();
    let script = async {
        let mut peer = accepted(&mut server).await;
        assert_carries(&peer.upgrade().await, 0);
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(
        login.http_requests(),
        [
            "POST /login/challenge",
            "POST /login?challenge=made-up-challenge"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_value_named_in_another_case_is_its_header_s() {
    let (mut server, login) = (ScriptedWs::start().await, stub(answers).await);
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (LOGIN, &login.http_url("/login")),
        (SHAPE, "recased"),
    ]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        let opened = first_of([&mut server], || !seen.logins().is_empty()).await;
        let upgrade = bounded("the upgrade", opened.unwrap().upgrade()).await;
        drop(control);
        upgrade
    };
    let (ran, upgrade) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(seen.logins(), []);
    assert_carries(&upgrade, 0);
}

#[tokio::test(start_paused = true)]
async fn a_login_over_https_and_its_opening_go_through_the_proxy() {
    let ca = TestCa::new();
    let mut login = Posts::start_tls(ca.server(&["login.invalid"])).await;
    let mut server = ScriptedWs::start_tls(ca.server(&["trade.invalid"])).await;
    let local = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let names = [("login.invalid", local), ("trade.invalid", local)];
    let proxy = Socks5Stub::start(&names, Answer::Relay).await;
    let mut socks = Connector::new(ProxyConfig::Socks5 {
        host: proxy.addr.ip().to_string(),
        port: proxy.addr.port(),
    });
    socks.add_trust_anchor(&ca.der()).unwrap();
    let cfg = venue_config(&[
        (TRADE, &server.wss_url("trade.invalid")),
        (
            LOGIN,
            &format!("https://login.invalid:{}/login", login.addr.port()),
        ),
    ]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, socks), seen.clone()).unwrap();
    let script = async {
        let post = bounded("the login", login.post()).await;
        assert!(post.body.contains(&synthetic_key()));
        post.answer_as("200 OK", &given(0), "");
        let mut peer = accepted(&mut server).await;
        let upgrade = bounded("the upgrade", peer.upgrade()).await;
        assert_carries(&upgrade, 0);
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    assert!(seen.logins().is_empty());
    let hosts: Vec<_> = proxy.targets().into_iter().map(|t| t.host).collect();
    assert_eq!(hosts, ["login.invalid", "trade.invalid"]);
}

/// A wall clock a test sets, in nanoseconds.
struct Wall(Arc<AtomicI64>);

impl WallClock for Wall {
    fn now(&self) -> WallNs {
        WallNs(self.0.load(Ordering::SeqCst))
    }
}

#[tokio::test(start_paused = true)]
async fn each_login_is_planned_for_its_endpoint_with_the_time_its_attempt_starts() {
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(answers).await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (ACCOUNT_URL, &other.url()),
        (LOGIN, &login.http_url("/login")),
    ]);
    let venue = Door::leak();
    let (seen, wall) = (Seen::default(), Arc::new(AtomicI64::new(5_000)));
    let mut config = setup(venue, cfg, direct());
    config.clock = IngestClock::with_wall(Wall(Arc::clone(&wall)));
    let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
    let script = async {
        let (_t, a) = (accepted(&mut server).await, accepted(&mut other).await);
        a.drop_conn();
        settle("the second endpoint's end", || {
            seen.all().contains(&Heard::Ended(second(0)))
        })
        .await;
        wall.store(9_000, Ordering::SeqCst);
        advance(FLOOR).await;
        accepted(&mut other).await;
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    let mut asked = venue.asked.lock().unwrap().clone();
    asked[..2].sort_by_key(|(stream, ..)| stream.0);
    let later = MonoNs(u64::try_from(FLOOR.as_nanos()).unwrap());
    assert_eq!(
        asked,
        [
            (EXEC_STREAM, MonoNs(0), WallNs(5_000)),
            (SECOND, MonoNs(0), WallNs(5_000)),
            (SECOND, later, WallNs(9_000)),
        ]
    );
}

// ---------------------------------------------------------------------------------------------
// The done line: a login that fails fails its attempt, once, under the pacing, opening nothing.
// ---------------------------------------------------------------------------------------------

/// Runs a session whose first login goes as `first` and the plan's `shape` say, and whose later
/// ones are answered, on the order connection or, `leg`, on a second endpoint: asserts that
/// attempt failed once as `expected`, with nothing opened before the pacing's next attempt, which
/// opens with its own login's values unless the shape fails it too.
async fn fails_once(first: StubLogin, shape: Option<&str>, expected: LoginFailure, leg: bool) {
    let what = format!("{expected:?} {shape:?} leg={leg}");
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(move |n| match n {
        0 => first.clone(),
        n => answers(n),
    })
    .await;
    let mut values = vec![
        (TRADE, server.url()),
        (ACCOUNT_URL, other.url()),
        (LOGIN, login.http_url("/login")),
        (WHO, if leg { "account" } else { "trade" }.to_owned()),
    ];
    values.extend(shape.map(|shape| (SHAPE, shape.to_owned())));
    let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let seen = Seen::default();
    let config = setup(Door::leak(), venue_config(&values), direct());
    let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
    let key = if leg { second } else { trade };
    let script = async {
        let (behind, open) = match leg {
            true => (&mut other, &mut server),
            false => (&mut server, &mut other),
        };
        // The endpoint that names no login opens; the other's attempt fails with its login.
        let mut peer = accepted(open).await;
        assert_carries_none(&peer.upgrade().await);
        settle(&what, || !seen.logins().is_empty()).await;
        assert_eq!(seen.logins(), [(key(0), expected)], "{what}");
        advance(FLOOR - ms(1)).await;
        churn().await;
        assert!(behind.try_accept().is_none(), "{what}");
        let asked = login.http_requests().len();
        advance(ms(1)).await;
        if shape.is_none() {
            let mut opened = accepted(behind).await;
            assert_carries(&opened.upgrade().await, 1);
            assert_eq!(login.http_requests().len(), asked + 1);
        } else {
            settle(&what, || seen.logins().len() == 2).await;
            assert!(behind.try_accept().is_none(), "{what}");
        }
        drop(control);
        peer
    };
    let (ran, _peer) = run(&mut session, script).await;
    ran.unwrap();
    let failures = if shape.is_none() { 1 } else { 2 };
    let counters = session.counters();
    assert_eq!(counters.attempts, 3, "{what}");
    assert_eq!(counters.failed_attempts, failures, "{what}");
    assert_eq!(counters.failed_logins, failures, "{what}");
}

#[tokio::test(start_paused = true)]
async fn a_login_refused_or_lacking_a_header_fails_its_attempt_and_nothing_opens() {
    use LoginRefusal::{Credential, Other, Region};
    let gives = |headers: &[(&str, &str)]| {
        let owned = headers.iter().map(|(n, v)| (n.to_string(), v.to_string()));
        StubLogin::Answers(owned.collect())
    };
    let refused = |status, class| failed(LoginStep::Answer, Some(status), class);
    let unusable = failed(LoginStep::Values, Some(200), Other);
    for leg in [false, true] {
        for (first, expected) in [
            (refuses(451), refused(451, Region)),
            (refuses(403), refused(403, Credential)),
            (refuses(500), refused(500, Other)),
            // A named header without a value, or one with an empty value.
            (gives(&[("Set-Cookie", "a=b")]), unusable),
            (gives(&[("Set-Cookie", "a=b"), ("X-Account", "")]), unusable),
        ] {
            fails_once(first, None, expected, leg).await;
        }
        // The first of a round's two requests refused, the second answered.
        fails_once(
            refuses(403),
            Some("two_requests"),
            refused(403, Credential),
            leg,
        )
        .await;
        // A value no header can carry, one for a header not named, in place of one that is or
        // beside both, two for one, and an answer the codec cannot read.
        fails_once(answers(0), Some("unsendable"), unusable, leg).await;
        fails_once(answers(0), Some("misnamed"), unusable, leg).await;
        fails_once(answers(0), Some("extra"), unusable, leg).await;
        fails_once(answers(0), Some("twice"), unusable, leg).await;
        fails_once(answers(0), Some("unreadable"), refused(200, Other), leg).await;
    }
}

/// What a consumer that logs a failure shows: where it stopped, the class of a refusal and the
/// status, when one was heard.
#[test]
fn each_failure_says_where_the_login_stopped_and_the_status_heard() {
    use LoginRefusal::{Credential, Other, Region};
    for (step, status, class, said) in [
        (
            LoginStep::Plan,
            None,
            Other,
            "the codec planned none the runtime can send",
        ),
        (
            LoginStep::Cleartext,
            None,
            Other,
            "its URL would send a credential in the clear",
        ),
        (
            LoginStep::RateBudget,
            Some(200),
            Other,
            "the rate limits had no room for it, status 200",
        ),
        (
            LoginStep::Request(HttpFailure::TimedOut),
            None,
            Other,
            "no response (TimedOut)",
        ),
        (
            LoginStep::Answer,
            Some(451),
            Region,
            "the answer was a refusal or could not be read (refused by region), status 451",
        ),
        (
            LoginStep::Answer,
            Some(403),
            Credential,
            "the answer was a refusal or could not be read (credential refused), status 403",
        ),
        (
            LoginStep::Values,
            Some(200),
            Other,
            "it gave no usable value for a header named, status 200",
        ),
    ] {
        let text = failed(step, status, class).to_string();
        assert_eq!(text, format!("the login before an opening failed: {said}"));
    }
}

/// A handler that hears events and leaves every other call its default.
struct EventsOnly;

impl ExecHandler for EventsOnly {
    fn on_exec(&mut self, _: Envelope<ExecEvent>) {}
}

/// A consumer that does not hear of failed logins loses nothing by it: the attempt fails, is
/// counted, and the next one logs in and opens. In real time, with a minute for every wait, since
/// nothing but the opening shows the test that the first login failed.
#[tokio::test]
async fn a_handler_that_takes_no_failed_login_still_opens_at_the_next_attempt() {
    let mut server = ScriptedWs::start().await;
    let login = stub(|n| match n {
        0 => refuses(500),
        n => answers(n),
    })
    .await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (LOGIN, &login.http_url("/login")),
        (TIMEOUT_MS, "60000"),
    ]);
    let mut config = setup(Door::leak(), cfg, direct());
    config.pacing = ReconnectPacing::new(ms(10), ms(10), 100, s(3_600), s(60)).unwrap();
    let (mut session, control) = ExecSession::new(config, EventsOnly).unwrap();
    let script = async {
        let mut peer = server.accept().await;
        assert_carries(&peer.upgrade().await, 1);
        drop(control);
        peer
    };
    let both = async { tokio::join!(session.run(), script) };
    let (ran, _peer) = tokio::time::timeout(s(60), both).await.expect("no opening");
    ran.unwrap();
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.failed_logins), (2, 1));
}

#[tokio::test(start_paused = true)]
async fn a_login_the_runtime_cannot_send_fails_its_attempt_with_nothing_sent() {
    let plan = failed(LoginStep::Plan, None, LoginRefusal::Other);
    let clear = failed(LoginStep::Cleartext, None, LoginRefusal::Other);
    for (shape, expected) in [
        ("none", plan),
        ("asks_a_nonce", plan),
        ("names_an_order_request", plan),
        ("one_in_the_clear", clear),
        // No scheme and host a request could go to: no private wire either.
        ("cannot_be_made", clear),
    ] {
        for leg in [false, true] {
            // The stub, were it asked, would answer.
            fails_once(answers(0), Some(shape), expected, leg).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_redirect_is_a_refusal_and_is_not_followed() {
    let (mut server, elsewhere) = (ScriptedWs::start().await, stub(answers).await);
    let to = elsewhere.http_url("/login");
    let login = stub(move |n| match n {
        0 => StubLogin::Refuses {
            reply: HttpReply {
                status: 307,
                body: Vec::new(),
            },
            headers: vec![("Location".into(), to.clone())],
        },
        n => answers(n),
    })
    .await;
    let cfg = venue_config(&[(TRADE, &server.url()), (LOGIN, &login.http_url("/login"))]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        settle("the redirect", || !seen.logins().is_empty()).await;
        advance(FLOOR).await;
        let mut peer = accepted(&mut server).await;
        assert_carries(&peer.upgrade().await, 1);
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    let refused = failed(LoginStep::Answer, Some(307), LoginRefusal::Other);
    assert_eq!(seen.logins(), [(trade(0), refused)]);
    assert!(elsewhere.http_requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_login_never_answered_ends_at_its_timeout_or_the_attempt_s_deadline() {
    // Its own timeout first, then the attempt's deadline first: the attempt fails once either
    // way, and nothing opens before it.
    for (timeout, ends) in [("2000", s(2)), ("60000", DEADLINE)] {
        for (key, who) in [(trade(0), "trade"), (second(0), "account")] {
            let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
            let login = stub(|_| StubLogin::Never).await;
            let cfg = venue_config(&[
                (TRADE, &server.url()),
                (ACCOUNT_URL, &other.url()),
                (LOGIN, &login.http_url("/login")),
                (TIMEOUT_MS, timeout),
                (WHO, who),
            ]);
            let seen = Seen::default();
            let (mut session, control) =
                ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
            let script = async {
                settle("the login", || login.http_requests() == ["POST /login"]).await;
                advance(ends - ms(1)).await;
                churn().await;
                assert!(seen.logins().is_empty());
                advance(ms(1)).await;
                settle("the failed login", || !seen.logins().is_empty()).await;
                let (t, a) = (server.try_accept(), other.try_accept());
                let opened = if who == "trade" { t } else { a };
                assert!(opened.is_none());
                drop(control);
            };
            let (ran, ()) = run(&mut session, script).await;
            ran.unwrap();
            let step = LoginStep::Request(HttpFailure::TimedOut);
            assert_eq!(
                seen.logins(),
                [(key, failed(step, None, LoginRefusal::Other))]
            );
            let counters = session.counters();
            assert_eq!((counters.attempts, counters.failed_attempts), (2, 1));
            assert_eq!(counters.failed_logins, 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_opening_has_only_what_its_login_left_of_the_attempt_s_deadline() {
    for who in ["trade", "account"] {
        // The login takes 3 s of the 5, and the opening hangs.
        let (mut server, mut login) = (ScriptedWs::start().await, Posts::start().await);
        let (addr, mut accepts) = common::hanging().await;
        let hangs = format!("ws://{addr}/md");
        let mut values = vec![
            (LOGIN, format!("http://{}/login", login.addr)),
            (TIMEOUT_MS, "60000".to_owned()),
            (WHO, who.to_owned()),
        ];
        match who {
            "trade" => values.push((TRADE, hangs)),
            _ => values.extend([(TRADE, server.url()), (ACCOUNT_URL, hangs)]),
        }
        let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let seen = Seen::default();
        let (mut session, control) = ExecSession::new(
            setup(Door::leak(), venue_config(&values), direct()),
            seen.clone(),
        )
        .unwrap();
        let script = async {
            let kept = match who {
                "trade" => None,
                _ => Some(accepted(&mut server).await),
            };
            let post = bounded("the login", login.post()).await;
            advance(s(3)).await;
            post.answer_as("200 OK", &given(0), "");
            bounded("the opening", accepts.recv()).await.unwrap();
            // Its attempt fails at 5 s, so the next one logs in at 6 s and no sooner.
            advance(s(2)).await;
            churn().await;
            advance(FLOOR - ms(1)).await;
            churn().await;
            assert!(login.quiet(), "{who}");
            advance(ms(1)).await;
            bounded("the next login", login.post()).await;
            drop(control);
            drop(kept);
        };
        let (ran, ()) = run(&mut session, script).await;
        ran.unwrap();
        // The attempt failed, but no login did.
        let counters = session.counters();
        assert_eq!(counters.failed_attempts, 1, "{who}");
        assert_eq!((counters.failed_logins, seen.logins().len()), (0, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn a_second_endpoint_s_attempt_is_let_go_at_its_deadline() {
    // Its login is answered, and its upgrade never: the socket closes as the deadline passes, not
    // as the next attempt starts a second later.
    let (mut server, login) = (ScriptedWs::start().await, stub(answers).await);
    let (addr, asked, closed) = silent().await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (ACCOUNT_URL, &format!("ws://{addr}/ws")),
        (LOGIN, &login.http_url("/login")),
        (WHO, "account"),
    ]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        let kept = opened(&mut server, &seen).await;
        settle("the upgrade", || asked.load(Ordering::SeqCst) == 1).await;
        advance(DEADLINE - ms(1)).await;
        churn().await;
        assert_eq!(closed.load(Ordering::SeqCst), 0);
        advance(ms(1)).await;
        settle("its socket closed", || closed.load(Ordering::SeqCst) == 1).await;
        drop(control);
        kept
    };
    let (ran, _kept) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_login_takes_one_step_of_the_backoff_and_one_attempt_of_the_budget() {
    for who in ["trade", "account"] {
        let mut server = ScriptedWs::start().await;
        let never = ScriptedWs::start().await;
        let login = stub(|_| refuses(403)).await;
        let (trade_url, account_url) = match who {
            "trade" => (never.url(), None),
            _ => (server.url(), Some(never.url())),
        };
        let login_url = login.http_url("/login");
        let mut values = vec![(TRADE, trade_url.as_str()), (LOGIN, &login_url), (WHO, who)];
        values.extend(account_url.as_deref().map(|url| (ACCOUNT_URL, url)));
        let seen = Seen::default();
        let mut config = setup(Door::leak(), venue_config(&values), direct());
        // From 1 s doubling to 8 s, five attempts a minute.
        config.pacing = ReconnectPacing::new(FLOOR, s(8), 5, s(60), DEADLINE).unwrap();
        let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
        let script = async {
            let kept = match who {
                "trade" => None,
                _ => Some(accepted(&mut server).await),
            };
            let mut at = Vec::new();
            for secs in 0..70 {
                churn().await;
                at.extend((at.len()..seen.logins().len()).map(|_| secs));
                advance(s(1)).await;
            }
            drop(control);
            drop(kept);
            at
        };
        let (ran, at) = run(&mut session, script).await;
        ran.unwrap();
        // The backoff to the fifth, then the first attempt's minute, then the ceiling.
        assert_eq!(at, [0, 1, 3, 7, 15, 60, 68], "{who}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_longer_than_the_session_s_body_limit_is_not_read() {
    let server = ScriptedWs::start().await;
    let login = stub(|_| StubLogin::Refuses {
        reply: HttpReply {
            status: 403,
            body: vec![b'x'; 4097],
        },
        headers: Vec::new(),
    })
    .await;
    let cfg = venue_config(&[(TRADE, &server.url()), (LOGIN, &login.http_url("/login"))]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        settle("the failed login", || !seen.logins().is_empty()).await;
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    let step = LoginStep::Request(HttpFailure::Lost);
    let cut = failed(step, Some(403), LoginRefusal::Other);
    assert_eq!(seen.logins(), [(trade(0), cut)]);
}

// ---------------------------------------------------------------------------------------------
// A stop, a drain and a dropped run during a login.
// ---------------------------------------------------------------------------------------------

/// A server that reads what each connection sends and answers nothing, counting the connections
/// it has read a request from and those the client has closed since.
async fn silent() -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (asked, closed) = (Arc::default(), Arc::default());
    let counts: (Arc<AtomicUsize>, Arc<AtomicUsize>) = (Arc::clone(&asked), Arc::clone(&closed));
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (asked, closed) = counts.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                if stream.read(&mut buf).await.is_ok_and(|n| n > 0) {
                    asked.fetch_add(1, Ordering::SeqCst);
                }
                while stream.read(&mut buf).await.is_ok_and(|n| n > 0) {}
                closed.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    (addr, asked, closed)
}

#[tokio::test(start_paused = true)]
async fn a_stop_a_drain_or_a_dropped_run_ends_a_login_under_way_and_tells_nothing() {
    for how in ["stop", "drain", "dropped"] {
        let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
        // Both endpoints are logging in.
        let (addr, asked, closed) = silent().await;
        let cfg = venue_config(&[
            (TRADE, &server.url()),
            (ACCOUNT_URL, &other.url()),
            (LOGIN, &format!("http://{addr}/login")),
        ]);
        let seen = Seen::default();
        let (mut session, control) =
            ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
        let thaw = freeze();
        let both = || settle("both logins", || asked.load(Ordering::SeqCst) == 2);
        if how == "dropped" {
            tokio::select! {
                biased;
                ran = session.run() => panic!("{ran:?}"),
                () = both() => {}
            }
        } else {
            let script = async {
                both().await;
                end(how, control)
            };
            let (ran, _control) = tokio::join!(session.run(), script);
            ran.unwrap();
        }
        // The session still stands: its logins and their sockets do not.
        settle(how, || closed.load(Ordering::SeqCst) == 2).await;
        assert!(server.try_accept().is_none() && other.try_accept().is_none());
        assert!(seen.logins().is_empty(), "{how}");
        let counters = session.counters();
        assert_eq!(counters.attempts, 2, "{how}");
        assert_eq!((counters.failed_attempts, counters.failed_logins), (0, 0));
        drop(thaw);
    }
}

/// Ends the session `control` controls, by a drain or a stop, and gives it back undropped after a
/// drain, which dropping it would turn into a stop.
fn end(how: &str, control: ExecControl) -> Option<ExecControl> {
    (how == "drain").then(|| {
        control.drain_then_stop(DrainBound::new(s(1)).unwrap());
        control
    })
}

/// Asks a session to drain as it hears its first undecodable frame, and at its [`BY`]th holds the
/// session where it is until the peer of another connection sees it closed. The session runs on
/// this one thread, so only what it had closed by then can be seen, however late the kernel tells.
#[derive(Clone, Default)]
struct Draining(Rc<RefCell<DrainWatch>>);

/// The few frames a drain may hand on before another endpoint's attempt is gone.
const BY: usize = 50;

#[derive(Default)]
struct DrainWatch {
    control: Option<ExecControl>,
    /// The venue's end of the other connection.
    peer: Option<std::net::TcpStream>,
    /// The frames heard, and whether the peer saw its connection closed at the [`BY`]th.
    heard: usize,
    closed: bool,
    /// What was told of a login.
    logins: usize,
}

impl ExecHandler for Draining {
    fn on_exec(&mut self, _: Envelope<ExecEvent>) {}

    fn on_decode_error(&mut self, _: ConnKey) {
        let mut watch = self.0.borrow_mut();
        watch.heard += 1;
        if watch.heard == 1 {
            let control = watch.control.as_ref().unwrap();
            control.drain_then_stop(DrainBound::new(s(60)).unwrap());
        }
        if watch.heard == BY {
            let peer = watch.peer.as_mut().unwrap();
            peer.set_nonblocking(false).unwrap();
            peer.set_read_timeout(Some(s(10))).unwrap();
            let read = peer.read(&mut [0u8; 64]);
            let gone = |e: &std::io::Error| e.kind() == ErrorKind::ConnectionReset;
            watch.closed = read.map_or_else(|e| gone(&e), |n| n == 0);
        }
    }

    fn on_login_failed(&mut self, _: ConnKey, _: &LoginFailure) {
        self.0.borrow_mut().logins += 1;
    }
}

/// Lets every task run until `listener`, which never blocks, has a connection whose request has
/// come whole: that connection.
async fn asked_of(listener: &std::net::TcpListener) -> std::net::TcpStream {
    let (mut stream, mut request) = (None, Vec::new());
    for _ in 0..200_000 {
        if stream.is_none()
            && let Ok((accepted, _)) = listener.accept()
        {
            accepted.set_nonblocking(true).unwrap();
            stream = Some(accepted);
        }
        let mut chunk = [0u8; 4096];
        if let Some(Ok(n)) = stream.as_mut().map(|stream| stream.read(&mut chunk)) {
            request.extend_from_slice(&chunk[..n]);
        }
        let text = String::from_utf8_lossy(&request);
        // An upgrade has no body, and a login's ends its JSON.
        if text.starts_with("GET") && text.ends_with("\r\n\r\n") || text.ends_with('}') {
            return stream.unwrap();
        }
        tokio::task::yield_now().await;
    }
    panic!("nothing asked");
}

#[tokio::test(start_paused = true)]
async fn a_drain_lets_another_endpoint_s_login_go_as_it_begins() {
    const FRAMES: usize = 400;
    // The second endpoint waits for its login's answer, or for its upgrade behind it.
    for waits_for in ["login", "upgrade"] {
        let (mut server, login) = (ScriptedWs::start().await, stub(answers).await);
        let silent = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        silent.set_nonblocking(true).unwrap();
        let addr = silent.local_addr().unwrap();
        let (account_url, login_url) = match waits_for {
            "login" => (
                "ws://127.0.0.1:9/ws".to_owned(),
                format!("http://{addr}/login"),
            ),
            _ => (format!("ws://{addr}/ws"), login.http_url("/login")),
        };
        let cfg = venue_config(&[
            (TRADE, &server.url()),
            (ACCOUNT_URL, &account_url),
            (LOGIN, &login_url),
            (WHO, "account"),
        ]);
        let watch = Draining::default();
        let config = setup(Door::leak(), cfg, direct());
        let (mut session, control) = ExecSession::new(config, watch.clone()).unwrap();
        watch.0.borrow_mut().control = Some(control);
        let thaw = freeze();
        let script = async {
            let peer = accepted(&mut server).await;
            watch.0.borrow_mut().peer = Some(asked_of(&silent).await);
            // Written at once, so the drain finds them waiting behind the first.
            peer.send_all((0..FRAMES).map(|_| "item|rpc=99|i=0|res=ok".to_owned()));
            peer
        };
        let (ran, _peer) = tokio::join!(session.run(), script);
        drop(thaw);
        ran.unwrap();
        let watch = watch.0.borrow();
        assert_eq!(watch.heard, FRAMES, "{waits_for}");
        assert!(watch.closed, "{waits_for}: open after {BY} frames");
        // Nothing of it is told or counted.
        let counters = session.counters();
        assert_eq!(watch.logins, 0, "{waits_for}");
        assert_eq!((counters.failed_attempts, counters.failed_logins), (0, 0));
        assert_eq!(counters.attempts, 2, "{waits_for}");
    }
}

// ---------------------------------------------------------------------------------------------
// The done line: the charge to the limits the codec names.
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_login_the_limits_have_no_room_for_is_not_sent_and_the_next_waits_for_them() {
    // The login's one Rest request fills its minute, or its connection, beside the opening's,
    // leaves room for one more connection only.
    for limit in ["rest:1", "connect:3"] {
        for who in ["trade", "account"] {
            let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
            let login = stub(answers).await;
            let mut values = vec![
                (TRADE, server.url()),
                (LOGIN, login.http_url("/login")),
                (WHO, who.to_owned()),
                (LIMIT, limit.to_owned()),
            ];
            if who == "account" {
                values.push((ACCOUNT_URL, other.url()));
                // The order connection's own opening takes one more.
                if limit == "connect:3" {
                    values[3].1 = "connect:4".to_owned();
                }
            }
            let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let seen = Seen::default();
            let config = setup(Door::leak(), venue_config(&values), direct());
            let limiter = config.limiter.clone();
            let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
            let key = if who == "trade" { trade } else { second };
            let what = format!("{limit} {who}");
            let script = async {
                let kept = match who {
                    "trade" => None,
                    _ => Some(accepted(&mut server).await),
                };
                let behind = if who == "trade" {
                    &mut server
                } else {
                    &mut other
                };
                let mut peer = accepted(behind).await;
                assert_carries(&peer.upgrade().await, 0);
                assert_eq!(limiter.counts().refused.ip, 0);
                peer.drop_conn();
                settle(&what, || seen.all().contains(&Heard::Ended(key(0)))).await;
                advance(FLOOR).await;
                settle(&what, || !seen.logins().is_empty()).await;
                let refused = failed(LoginStep::RateBudget, None, LoginRefusal::Other);
                assert_eq!(seen.logins(), [(key(1), refused)], "{what}");
                assert_eq!(limiter.counts().refused.ip, 1, "{what}");
                // Nothing of it was sent, and no attempt spent, until the limits admit it.
                for _ in 0..58 {
                    advance(s(1)).await;
                    churn().await;
                }
                assert_eq!(login.http_requests().len(), 1, "{what}");
                assert_eq!(seen.logins().len(), 1, "{what}");
                assert_eq!(limiter.counts().refused.ip, 1, "{what}");
                advance(s(2)).await;
                let mut again = accepted(behind).await;
                assert_carries(&again.upgrade().await, 1);
                // The wait was that login's alone: the next is tried as its attempt starts.
                if (limit, who) == ("connect:3", "account") {
                    // The one more the order connection's opening took has expired.
                    limiter.connect(Instant::now()).unwrap();
                }
                again.drop_conn();
                settle(&what, || seen.all().contains(&Heard::Ended(key(1)))).await;
                advance(FLOOR).await;
                settle(&what, || seen.logins().len() == 2).await;
                drop(control);
                drop(kept);
            };
            let (ran, ()) = run(&mut session, script).await;
            ran.unwrap();
            let counters = session.counters();
            assert_eq!(counters.failed_attempts, 2, "{what}");
            assert_eq!(counters.failed_logins, 2, "{what}");
        }
    }
}

/// How a session starved of connections goes ([`starved`]).
struct Starved {
    /// The endpoint that logs in.
    who: &'static str,
    /// How many connections a minute the venue takes.
    limit: &'static str,
    /// The login's shape.
    shape: Option<&'static str>,
    /// When other connections were charged, in seconds. The session starts at 45.
    charged: &'static [u64],
    /// When something else, a market-data session say, takes a connection as the session waits.
    taken: Option<u64>,
    /// When the endpoint opens.
    opens: u64,
}

/// Runs a session whose first attempt fills its limit on connections before its login is through,
/// so it opens nothing, and asserts that the next one opens at the second it fits whole, with
/// nothing refused or failed in between.
async fn starved(case: Starved) {
    let Starved { who, limit, .. } = case;
    let what = format!("{who} {limit} {:?} {:?}", case.shape, case.taken);
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(answers).await;
    let mut values = vec![
        (TRADE, server.url()),
        (LOGIN, login.http_url("/login")),
        (WHO, who.to_owned()),
        (LIMIT, limit.to_owned()),
    ];
    if who == "account" {
        values.push((ACCOUNT_URL, other.url()));
    }
    values.extend(case.shape.map(|shape| (SHAPE, shape.to_owned())));
    let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let seen = Seen::default();
    let config = setup(Door::leak(), venue_config(&values), direct());
    let limiter = config.limiter.clone();
    let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
    let start = Instant::now();
    let thaw = freeze();
    let at = |secs: u64| advance((start + s(secs)).duration_since(Instant::now()));
    for &secs in case.charged {
        at(secs).await;
        limiter.connect(Instant::now()).unwrap();
    }
    at(45).await;
    let script = async {
        let kept = match who {
            "trade" => None,
            _ => Some(accepted(&mut server).await),
        };
        let behind = if who == "trade" {
            &mut server
        } else {
            &mut other
        };
        let mut opened = None;
        for secs in 46..240 {
            at(secs).await;
            churn().await;
            if case.taken == Some(secs) {
                limiter
                    .connect(Instant::now())
                    .expect("a slot the wait does not hold");
            }
            if let Some(peer) = behind.try_accept() {
                opened = Some((secs, peer));
                break;
            }
        }
        // The login's own refusal: no other is counted.
        let refused = limiter.counts().refused.ip;
        drop(control);
        drop(kept);
        (opened.map(|(secs, _)| secs), refused)
    };
    let (ran, (opened, refused)) = tokio::join!(session.run(), script);
    drop(thaw);
    ran.unwrap();
    assert_eq!(
        opened,
        Some(case.opens),
        "{what}: {:?}",
        seen.logins().len()
    );
    assert_eq!(seen.logins().len(), 1, "{what}");
    assert_eq!(refused, 1, "{what}");
    let counters = session.counters();
    let openings = if who == "trade" { 2 } else { 3 };
    assert_eq!((counters.attempts, counters.failed_attempts), (openings, 1));
    assert_eq!(counters.failed_logins, 1, "{what}");
}

#[tokio::test(start_paused = true)]
async fn an_opening_and_its_login_wait_for_room_for_both_and_starve_neither() {
    // Slots that free one at a time: were the opening to take each as it came, no login would
    // ever have one.
    let one_by_one: &[u64] = &[0, 15, 30];
    // The order connection's own opening takes one more.
    for (who, limit) in [("trade", "connect:4"), ("account", "connect:5")] {
        let case = |shape, charged, taken, opens| Starved {
            who,
            limit,
            shape,
            charged,
            taken,
            opens,
        };
        starved(case(None, one_by_one, None, 75)).await;
        // The slot freed at 60 is another's to take, and the wait goes on for the next one.
        starved(case(None, one_by_one, Some(61), 90)).await;
        // The first round goes and the second has no room: what the next attempt waits for is the
        // opening and both rounds.
        starved(case(Some("two_rounds"), &[0, 30], None, 105)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn two_endpoints_that_log_in_on_one_limit_open_one_after_the_other() {
    // Room for one opening and its login a minute: both openings take it first, and neither
    // login has any. Were both to do so again each minute, neither would ever open.
    let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let login = stub(answers).await;
    let cfg = venue_config(&[
        (TRADE, &server.url()),
        (ACCOUNT_URL, &other.url()),
        (LOGIN, &login.http_url("/login")),
        (LIMIT, "connect:2"),
    ]);
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(Door::leak(), cfg, direct()), seen.clone()).unwrap();
    let script = async {
        let mut opened = Vec::new();
        for secs in 0..200 {
            churn().await;
            for server in [&mut server, &mut other] {
                opened.extend(server.try_accept().map(|peer| (secs, peer)));
            }
            advance(s(1)).await;
        }
        drop(control);
        opened.iter().map(|(secs, _)| *secs).collect::<Vec<_>>()
    };
    let (ran, opened) = run(&mut session, script).await;
    ran.unwrap();
    assert_eq!(opened, [60, 120]);
    assert_eq!(seen.logins().len(), 2);
}

/// The two connections are one session's endpoints, then the order connections of two sessions
/// that share one limiter.
#[tokio::test(start_paused = true)]
async fn two_logins_of_two_rounds_on_one_limit_open_one_after_the_other() {
    for sessions in [1, 2] {
        let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
        let mut login = Posts::start().await;
        let login_url = format!("http://{}/login", login.addr);
        let values = |trade: &str, account: Option<&str>| {
            let mut values = vec![
                (TRADE, trade),
                (LOGIN, &login_url),
                (SHAPE, "two_rounds"),
                // Room for one opening and its login's two rounds, and one connection over.
                (LIMIT, "connect:4"),
            ];
            values.extend(account.map(|url| (ACCOUNT_URL, url)));
            venue_config(&values)
        };
        let seen = Seen::default();
        let (server_url, other_url) = (server.url(), other.url());
        let mut built = Vec::new();
        let mut limiter = None;
        for n in 0..sessions {
            let cfg = match (sessions, n) {
                (1, _) => values(&server_url, Some(&other_url)),
                (_, 0) => values(&server_url, None),
                _ => values(&other_url, None),
            };
            let mut config = setup(Door::leak(), cfg, direct());
            config.conn = CONN + 10 * n;
            config.limiter = limiter.get_or_insert(config.limiter).clone();
            built.push(ExecSession::new(config, seen.clone()).unwrap());
        }
        let limiter = limiter.unwrap();
        let (mut running, controls): (Vec<_>, Vec<_>) = built.into_iter().unzip();
        const CHALLENGE: &str = "POST /login/challenge";
        let script = async {
            // Both openings and both first rounds fill the minute, whichever comes first, so
            // neither second round has room.
            let first = bounded("a challenge", login.post()).await;
            let second = bounded("the other's challenge", login.post()).await;
            for post in [first, second] {
                assert_eq!(post.line, CHALLENGE);
                post.answer("made-up");
            }
            settle("both refused", || seen.logins().len() == 2).await;
            advance(s(59)).await;
            churn().await;
            assert!(login.quiet());
            advance(s(1)).await;
            let mut peers = Vec::new();
            for n in 0..2 {
                let what = format!("{sessions} sessions, opening {n}");
                let challenge = bounded(&what, login.post()).await;
                assert_eq!(challenge.line, CHALLENGE, "{what}");
                // The room for its second round is spoken for while its first is unanswered: the
                // other one waits, and so does any other opening.
                churn().await;
                assert!(login.quiet(), "{what}: the other logs in beside it");
                assert_eq!(limiter.used(Instant::now(), 0, BucketKey::Shared), 3);
                challenge.answer("made-up");
                let round = bounded(&what, login.post()).await;
                assert_eq!(round.line, "POST /login?challenge=made-up", "{what}");
                round.answer_as("200 OK", &given(n), "");
                let failed = || seen.logins().len() > 2;
                let opened = first_of([&mut server, &mut other], failed).await;
                let mut peer = opened.expect(&what);
                assert_carries(&peer.upgrade().await, n);
                has_opened(&peer, &seen).await;
                peers.push(peer);
                assert_eq!(limiter.used(Instant::now(), 0, BucketKey::Shared), 3);
                if n == 0 {
                    advance(s(59)).await;
                    churn().await;
                    assert!(login.quiet(), "{what}");
                    advance(s(1)).await;
                }
            }
            churn().await;
            assert!(login.quiet());
            drop(controls);
            peers
        };
        let thaw = freeze();
        let runs = futures_util::future::join_all(running.iter_mut().map(|s| s.run()));
        let (ran, _peers) = tokio::join!(runs, script);
        drop(thaw);
        ran.into_iter().for_each(|ran| ran.unwrap());
        // One failed login each, and nothing refused since.
        assert_eq!(seen.logins().len(), 2, "{sessions}");
        assert_eq!(limiter.counts().refused.ip, 2, "{sessions}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_attempt_that_ends_gives_back_what_its_login_did_not_use() {
    for who in ["trade", "account"] {
        for how in ["done", "failed", "deadline", "stop", "drain", "dropped"] {
            let what = format!("{who} {how}");
            let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
            let mut login = Posts::start().await;
            let shape = if how == "done" { "fewer" } else { "two_rounds" };
            // The order connection's own opening takes one more.
            let limit = if who == "trade" {
                "connect:4"
            } else {
                "connect:5"
            };
            let mut values = vec![
                (TRADE, server.url()),
                (LOGIN, format!("http://{}/login", login.addr)),
                (TIMEOUT_MS, "60000".to_owned()),
                (WHO, who.to_owned()),
                (SHAPE, shape.to_owned()),
                (LIMIT, limit.to_owned()),
            ];
            if who == "account" {
                values.push((ACCOUNT_URL, other.url()));
            }
            let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let seen = Seen::default();
            let config = setup(Door::leak(), venue_config(&values), direct());
            let limiter = config.limiter.clone();
            let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
            let used = || limiter.used(Instant::now(), 0, BucketKey::Shared);
            // Two connections of another's leave the first login no room for its second round.
            limiter.connect(Instant::now()).unwrap();
            limiter.connect(Instant::now()).unwrap();
            let thaw = freeze();
            let script = async {
                let mut kept = match who {
                    "trade" => Vec::new(),
                    _ => vec![opened(&mut server, &seen).await],
                };
                bounded(&what, login.post()).await.answer("made-up");
                settle(&what, || seen.logins().len() == 1).await;
                advance(s(60)).await;
                // The opening and the round sent, and the round still to come, charged ahead.
                let post = bounded(&what, login.post()).await;
                assert_eq!(used(), 3, "{what}");
                let mut control = Some(control);
                match how {
                    "done" => {
                        post.answer_as("200 OK", &given(0), "");
                        let behind = if who == "trade" {
                            &mut server
                        } else {
                            &mut other
                        };
                        kept.push(accepted(behind).await);
                        // Once the session has read the answer to its upgrade.
                        settle(&what, || used() == 2).await;
                    }
                    "failed" => {
                        drop(post);
                        settle(&what, || seen.logins().len() == 2).await;
                    }
                    "deadline" => {
                        advance(DEADLINE).await;
                        settle(&what, || used() == 2).await;
                        drop(post);
                    }
                    "dropped" => return (control, kept, used()),
                    _ => control = end(how, control.take().unwrap()),
                }
                let left = used();
                drop(control.take_if(|_| how != "drain"));
                (control, kept, left)
            };
            let (control, kept, left) = if how == "dropped" {
                tokio::select! {
                    biased;
                    ran = session.run() => panic!("{what}: {ran:?}"),
                    done = script => done,
                }
            } else {
                let (ran, done) = tokio::join!(session.run(), script);
                ran.unwrap();
                done
            };
            // At once where the session goes on, and by the run's end where that is what ends it.
            if ["done", "failed", "deadline"].contains(&how) {
                assert_eq!(left, 2, "{what}");
            }
            assert_eq!(used(), 2, "{what}");
            drop((thaw, control, kept));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_opening_and_a_login_that_never_fit_together_end_the_session() {
    for (limit, shape, sent) in [
        // One request over the cap, and two of one round.
        ("rest:2", Some("heavy"), 0),
        ("rest:1", Some("two_requests"), 0),
        // The opening takes the one connection the login's request needs.
        ("connect:1", None, 0),
        // The opening and the first round leave none for the second.
        ("connect:2", Some("two_rounds"), 1),
    ] {
        for who in ["trade", "account"] {
            let what = format!("{limit} {shape:?} {who}");
            let (mut server, mut other) = (ScriptedWs::start().await, ScriptedWs::start().await);
            let login = stub(answers).await;
            let mut values = vec![
                (LOGIN, login.http_url("/login")),
                (WHO, who.to_owned()),
                (LIMIT, limit.to_owned()),
                (TRADE, server.url()),
            ];
            if who == "account" {
                values.push((ACCOUNT_URL, other.url()));
            }
            values.extend(shape.map(|shape| (SHAPE, shape.to_owned())));
            let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let seen = Seen::default();
            let config = setup(Door::leak(), venue_config(&values), direct());
            let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
            let thaw = freeze();
            let waits = async {
                for _ in 0..130 {
                    churn().await;
                    advance(s(1)).await;
                }
            };
            let ran = tokio::select! {
                ran = session.run() => ran,
                () = waits => panic!("{what}: still running"),
            };
            drop((thaw, control));
            let why = ran.expect_err(&what);
            assert_eq!(why, ExecSessionError::LoginNeverFits, "{what}");
            // Told once, as any failed login, before the run ended.
            let key = if who == "trade" { trade(0) } else { second(0) };
            let status = (sent == 1).then_some(200);
            let refused = failed(LoginStep::RateBudget, status, LoginRefusal::Other);
            let told = seen.logins();
            assert_eq!(told.last(), Some(&(key, refused)), "{what}");
            // The order connection's own opening leaves the first attempt no room for a round
            // that fits the next one.
            let tries = 1 + usize::from(who == "account" && sent == 1);
            assert_eq!(told.len(), tries, "{what}");
            assert_eq!(login.http_requests().len(), sent, "{what}");
            let behind = if who == "trade" {
                &mut server
            } else {
                &mut other
            };
            assert!(behind.try_accept().is_none(), "{what}");
            let counters = session.counters();
            assert_eq!(counters.failed_attempts, tries as u64, "{what}");
            assert_eq!(counters.failed_logins, tries as u64, "{what}");
            for secret in secrets() {
                assert!(!format!("{why} {why:?}").contains(&secret));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_429_or_418_to_a_login_is_counted_under_the_scopes_it_was_charged_to() {
    // Both requests of a round are charged, and each answer counted.
    for (status, shape, asked) in [(429, "", 1), (418, "", 1), (429, "two_requests", 2)] {
        let server = ScriptedWs::start().await;
        let login = stub(move |_| refuses(status)).await;
        let mut values = vec![(TRADE, server.url()), (LOGIN, login.http_url("/login"))];
        if !shape.is_empty() {
            values.push((SHAPE, shape.to_owned()));
        }
        values.push((LIMIT, "rest:3".to_owned()));
        let values: Vec<_> = values.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let config = setup(Door::leak(), venue_config(&values), direct());
        let limiter = config.limiter.clone();
        let seen = Seen::default();
        let (mut session, control) = ExecSession::new(config, seen.clone()).unwrap();
        let script = async {
            settle("the refusal", || !seen.logins().is_empty()).await;
            let used = limiter.used(Instant::now(), 0, BucketKey::Shared);
            drop(control);
            used
        };
        let (ran, used) = run(&mut session, script).await;
        ran.unwrap();
        assert_eq!(used, asked, "{status} {shape}");
        assert_eq!(limiter.counts().rejected.ip, asked, "{status} {shape}");
    }
}

// ---------------------------------------------------------------------------------------------
// The done line: no cleartext to another machine, and 0116's rules for names.
// ---------------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_login_in_the_clear_off_this_machine_or_through_a_proxy_is_refused_unsent() {
    let local = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let proxy = Socks5Stub::start(&[("trade.invalid", local)], Answer::Relay).await;
    let stub = stub(answers).await;
    let socks = Connector::new(ProxyConfig::Socks5 {
        host: proxy.addr.ip().to_string(),
        port: proxy.addr.port(),
    });
    for (url, connector) in [
        ("http://10.0.0.1:9/login".to_owned(), direct()),
        ("http://door.invalid/login".to_owned(), direct()),
        ("ws://127.0.0.1:9/login".to_owned(), direct()),
        // This machine's own loopback, which a proxy would reach over the network.
        (stub.http_url("/login"), socks),
    ] {
        let cfg = venue_config(&[(TRADE, "wss://trade.invalid:9/ws"), (LOGIN, &url)]);
        let seen = Seen::default();
        let (mut session, control) =
            ExecSession::new(setup(Door::leak(), cfg, connector), seen.clone()).unwrap();
        let script = async {
            settle(&url, || !seen.logins().is_empty()).await;
            churn().await;
            drop(control);
        };
        let (ran, ()) = run(&mut session, script).await;
        ran.unwrap();
        let clear = failed(LoginStep::Cleartext, None, LoginRefusal::Other);
        assert_eq!(seen.logins(), [(trade(0), clear)], "{url}");
    }
    assert_eq!(proxy.connections(), 0);
    assert!(stub.http_requests().is_empty());
}

#[tokio::test]
async fn a_name_or_a_socket_url_0116_refuses_is_refused_as_the_session_is_built() {
    let bad = |name| ExecSessionError::HandshakeHeader {
        stream: EXEC_STREAM,
        name,
    };
    let clear = ExecSessionError::CleartextHandshake {
        stream: EXEC_STREAM,
    };
    let socks = Connector::new(ProxyConfig::Socks5 {
        host: "127.0.0.1".to_owned(),
        port: 9,
    });
    for (named, url, connector, expected) in [
        ("reserved", "ws://127.0.0.1:9/ws", direct(), bad("Host")),
        ("twice", "ws://127.0.0.1:9/ws", direct(), bad("cookie")),
        ("", "ws://trade.invalid:9/ws", direct(), clear.clone()),
        // This machine's own loopback, which a proxy would reach over the network.
        ("", "ws://127.0.0.1:9/ws", socks, clear),
    ] {
        let venue = Door::leak();
        let cfg = venue_config(&[
            (TRADE, url),
            (LOGIN, "http://127.0.0.1:9/login"),
            (NAMED, named),
        ]);
        let built = ExecSession::new(setup(venue, cfg, connector), Seen::default());
        assert_eq!(built.err().unwrap(), expected);
        assert_eq!(venue.planned.load(Ordering::SeqCst), 0);
    }
}

// ---------------------------------------------------------------------------------------------
// The done line: nothing of a login in the journal, a log line, an error or a count, and replay
// unchanged.
// ---------------------------------------------------------------------------------------------

/// Every log record any test in this binary emitted, at every level the build keeps.
static LOGGED: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Capture;

impl Log for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        let line = format!("{} {} {}", record.level(), record.target(), record.args());
        LOGGED.lock().unwrap_or_else(|e| e.into_inner()).push(line);
    }

    fn flush(&self) {}
}

/// Installs [`Capture`] once for this binary, at the most verbose level the facade allows.
fn capture_logs() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        log::set_logger(&Capture).expect("the only logger in this test binary");
        log::set_max_level(LevelFilter::Trace);
    });
}

const SHARD: u16 = 3;

fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[7; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// A journal written at `root`.
fn journal(root: &Path) -> (Journal, WriterThread) {
    let sink = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = JournalWriter::create(root, SHARD, redaction_key()).unwrap();
    let writer = drain.spawn(writer).unwrap();
    (Journal::new(Rc::new(RefCell::new(queue))), writer)
}

/// Every byte under `dir`, compressed segments decompressed.
fn written_bytes(dir: &Path) -> Vec<u8> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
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

/// What no output may hold: the key, the account id and every cookie, by what they share.
fn secrets() -> [String; 3] {
    [synthetic_key(), account(), "SYNTHcookie".to_owned()]
}

/// A session of two epochs, its first login refused with an answer that quotes the key, its
/// second unreadable for its account header, journaled at `root`: what its handler heard and its
/// counters.
async fn journaled(
    venue: &'static Door,
    cfg: &VenueConfig,
    server: &mut ScriptedWs,
    root: &Path,
) -> (Vec<Heard>, ExecCounters) {
    let seen = Seen::default();
    let (mut session, control) =
        ExecSession::new(setup(venue, cfg.clone(), direct()), seen.clone()).unwrap();
    let (journal, writer) = journal(root);
    session.set_journal(journal);
    let script = async {
        for failures in 1..=2 {
            settle("a failed login", || seen.logins().len() == failures).await;
            advance(FLOOR).await;
        }
        for epoch in 0..2 {
            let mut peer = accepted(server).await;
            assert_carries(&peer.upgrade().await, 2 + epoch);
            assert!(peer.recv().await.starts_with("auth|ts="));
            peer.send("auth|ok=1|token=toy-session-token|ts=500|seq=1");
            let arm = peer.recv().await;
            let rpc = arm
                .strip_prefix("cod|rpc=")
                .unwrap()
                .split('|')
                .next()
                .unwrap();
            peer.send(&format!("item|rpc={rpc}|i=0|res=ok|ts=600|seq=2"));
            // A frame that answers nothing: a decode error, heard live and in replay.
            peer.send("item|rpc=99|i=0|res=ok");
            let key = trade(epoch as u32);
            settle("the frames", || {
                seen.all().contains(&Heard::DecodeError(key))
            })
            .await;
            if epoch == 0 {
                peer.drop_conn();
                settle("the epoch's end", || {
                    seen.all().contains(&Heard::Ended(key))
                })
                .await;
                advance(FLOOR).await;
            }
        }
        drop(control);
    };
    let (ran, ()) = run(&mut session, script).await;
    ran.unwrap();
    let counters = session.counters();
    drop(session);
    writer.close().unwrap();
    (seen.all(), counters)
}

#[tokio::test(start_paused = true)]
async fn nothing_of_a_login_is_journaled_logged_or_told_and_replay_is_unchanged() {
    capture_logs();
    log::debug!("the logger is live");
    let root = fresh_dir("exec_login_journal");
    let venue = Door::leak();
    let mut server = ScriptedWs::start().await;
    let login = stub(|n| match n {
        0 => refuses(403),
        1 => StubLogin::Answers(vec![("Set-Cookie".into(), cookie(1))]),
        n => answers(n),
    })
    .await;
    let cfg = venue_config(&[(TRADE, &server.url()), (LOGIN, &login.http_url("/login"))]);
    let (live, counters) = journaled(venue, &cfg, &mut server, &root).await;
    assert_eq!((counters.failed_logins, counters.failed_attempts), (2, 2));

    // The journal holds the session, and no byte, request or answer of a login.
    let bytes = written_bytes(&root);
    let holds = |needle: &str| bytes.windows(needle.len()).any(|w| w == needle.as_bytes());
    assert!(holds("auth|ts="));
    for record in JournalReader::open(&root, SHARD).unwrap() {
        let record = record.unwrap();
        assert!(
            !matches!(
                record,
                Journaled::HttpRequest { .. } | Journaled::HttpResult { .. }
            ),
            "{record:?}"
        );
    }
    let told: Vec<_> = live
        .iter()
        .filter_map(|h| match h {
            Heard::Login(key, failure) => Some(format!("{key:?} {failure:?} {failure}")),
            _ => None,
        })
        .collect();
    assert_eq!(told.len(), 2);
    let told = told.join("\n");
    let logged = LOGGED.lock().unwrap_or_else(|e| e.into_inner()).join("\n");
    assert!(logged.contains("the logger is live"), "{logged}");
    let counted = format!("{counters:?}");
    let handed = venue.handed.lock().unwrap().join("\n");
    assert!(handed.contains("item|rpc=99"), "{handed}");
    for secret in secrets() {
        assert!(!holds(&secret), "journaled");
        for shown in [&told, &logged, &counted, &handed] {
            assert!(!shown.contains(&secret), "{shown}");
        }
    }

    // Decoder and exact replay: what the session heard but its logins, twice, no login planned.
    let planned = venue.planned.load(Ordering::SeqCst);
    assert_eq!(planned, 4);
    let expected: Vec<Heard> = live
        .into_iter()
        .filter(|h| !matches!(h, Heard::Login(..)))
        .collect();
    for _ in 0..2 {
        let seen = Seen::default();
        let config = ExecReplayConfig {
            venue,
            cfg: cfg.clone(),
            creds: creds(),
            ns: OWN_NS,
            specs: exec_toy::specs(),
            conn: CONN,
            compare_outbound: true,
            dead_man: None,
            dead_man_authority: None,
        };
        let (mut replay, _control) = ExecReplay::new(config, seen.clone()).unwrap();
        replay
            .run(JournalReader::open(&root, SHARD).unwrap())
            .unwrap();
        let exact = replay.exact().unwrap();
        assert!(exact.is_exact() && exact.matched > 0, "{exact:?}");
        drop(replay);
        assert_eq!(seen.all(), expected);
    }
    assert_eq!(venue.planned.load(Ordering::SeqCst), planned);
    fs::remove_dir_all(&root).unwrap();
}
