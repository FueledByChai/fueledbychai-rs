//! FBC-pid9's done line: the conformance toy in its dead-man forms (decisions 0182, 0196),
//! writing its orders and its refreshes in frames on one connection, passes every order-entry
//! check of the named suite, a timer for each instrument or one for the account, its resync in
//! frames or over REST (decision 0199).
//!
//! Around it, what fails such a setup: a first refresh refused or withheld, or a protection run
//! out, naming the epoch, while a later refresh lost with one accepted after it in time fails
//! nothing; a refresh's answer that fails, or a telling of refreshes that panics; a setup
//! stating two ways to refresh; a command its reply cannot answer; and toys twisted to write a
//! placement or an amend again, or to make up a resync, each failing the check that reads it.
//!
//! And that when a refresh comes changes no verdict: extra ones written before, between and after
//! the check's commands, each answered; refreshes, and their answers, held back by a proxy; the
//! codec's own reads, written on a timer of its own and told as neither command nor refresh, so
//! late or not; and a placement's answer, a REST resync's or the stub's close held back while the
//! check moves the clock. One held past the watchdog fails the check naming what is on its way,
//! without hanging.
//!
//! And, with no timer too, that a login over HTTP before each opening (decision 0195) does not
//! hide a made-up resync, nor a setup's telling a placement written again, and that a setup
//! stating two ways its session carries its requests is refused.

mod proxies;
mod toy_setup;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fbc_conformance::suite::{
    self, Answer, Carried, Failure, HttpAnswer, OrderEntryStub, Replier, Setup, Subject, Verdict,
};
use fbc_conformance::toy::{self, ToyExec, ToyFactory, ToySigner};
use fbc_conformance::{
    Frame, HttpReply, HttpRequest, HttpRouter, PathPattern, StubLogin, StubServer,
};
use fbc_core::{
    AccountSummary, AssetKey, ConfigError, CtxCall, DeadManScope, DecodeError, DecodeScope, Effect,
    Effects, EncodeCtx, EncodeReceipt, EndpointPlan, ExecCodec, ExecEndpoint, ExecEvent, ExecSink,
    FieldSpec, Handshake, HttpFailure, HttpMethod, HttpPlan, HttpResponse, HttpTag, Inbound,
    InboundSpans, InstrumentSpecDraft, LoginPlan, MdCodec, NotSentReason, OpKind, PathStamps,
    PlanError, RateCharge, RawFrame, RpcId, Secret, Secrets, SpecTable, StreamId, Subscription,
    SymbolError, TimerTag, TrafficClass, VenueCaps, VenueCommand, VenueConfig, VenueError,
    VenueFactory, VenueMeta, WallNs, WireSlice, WireUrl,
};
use fbc_runtime::DeadManSettings;
use fbc_runtime::http::Method;
use proxies::{
    CLOSE, Held, contains, http_through_proxy, socket_through_proxy, socket_through_proxy_both,
};
use toy_setup::FIXTURES;

/// An order-entry check.
type Check = fn(&Subject<'static>) -> Result<Verdict, Failure>;

/// The six order-entry checks, by name.
const CHECKS: [(&str, Check); 6] = [
    ("amend_ack", suite::amend_ack),
    ("mixed_batch", suite::mixed_batch),
    ("unknown_on_timeout", suite::unknown_on_timeout),
    ("resync_after_reconnect", suite::resync_after_reconnect),
    ("two_phase_ack", suite::two_phase_ack),
    ("reject_coverage", suite::reject_coverage),
];

/// The consumer's dead-man settings the checks run under: a 60 s timer, refreshed every 20 s,
/// places held 10 s before it ends, longer than any of the toy's request deadlines.
const SETTINGS: DeadManSettings = DeadManSettings {
    length: Duration::from_secs(60),
    interval: Duration::from_secs(20),
    margin: Duration::from_secs(10),
};

/// How long, by the wall clock, a proxy holds back what it delays.
const LATE: Duration = Duration::from_millis(300);

/// How long a proxy holds back what must reach its reader only after a check that did not wait
/// for it had moved its clock on to its end.
const LATER: Duration = Duration::from_secs(1);

/// The most a check failing by an event, not at its watchdog, may take by the wall clock.
const FAST: Duration = Duration::from_secs(10);

/// The most a check whose waits end at a [`SHORT_WATCHDOG`] may take by the wall clock.
const UNHUNG: Duration = Duration::from_secs(30);

/// The watchdog of the check a proxy holds a refresh's answer back from past it.
const SHORT_WATCHDOG: Duration = Duration::from_secs(2);

/// How long, by the wall clock, a proxy holds back a refresh's answer past [`SHORT_WATCHDOG`].
const PAST_WATCHDOG: Duration = Duration::from_secs(5);

/// The configuration key of the URL a toy that logs in asks, this test's own.
const LOGIN_URL_KEY: &str = "toy_dead_man_frames.login_url";

/// The deadline [`FramesToy::slow`] gives each refresh: past what `resync_after_reconnect` moves
/// its clock by once its stub has played, and within the refresh interval.
const SLOW: Duration = Duration::from_secs(8);

/// How a toy variant's codec departs from the dead-man toy's.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Twist {
    /// The dead-man toy's codec as it is.
    None,
    /// On every connection after the first, once its resync has ended, the last placement it
    /// wrote is written again, its bytes changed as a request signed again would be.
    ReplacesOnReconnect,
    /// The first frame read after an amend is written writes the amend again, its bytes changed.
    ResendsAmend,
    /// On every connection after the first, the authentication's answer is followed by a stray
    /// resync begin and end, and every resync frame is ignored.
    StrayResyncPairOnReconnect,
    /// As [`Twist::StrayResyncPairOnReconnect`], and on every connection after the first its
    /// opening writes a resync request beside its authentication, before that is answered.
    ResyncsBesideAuthOnReconnect,
    /// Each command it encodes goes between two refreshes of its own, written under request ids
    /// no check uses, whose answers it counts in [`AROUND`] and reads no further.
    RefreshesAround,
    /// Every [`LOOKS`] from a connection's opening on, it reads the account in a frame of its
    /// own, a request of no command, and asks for a reconnect when the answer has not come
    /// [`LOOK_WAIT`] later, counting that in [`UNREAD_LOOKS`].
    Looks,
}

/// How often [`Twist::Looks`] reads the account, how long it waits for an answer, and the timers
/// it does both on.
const LOOKS: Duration = Duration::from_secs(10);
const LOOK_WAIT: Duration = Duration::from_secs(1);
const LOOK_TIMER: TimerTag = TimerTag(0xf0);
const LOOK_DUE: TimerTag = TimerTag(0xf1);

/// How many looks [`Twist::Looks`] read the answer to, and how many it gave up on, over every
/// run.
static LOOKED: AtomicUsize = AtomicUsize::new(0);
static UNREAD_LOOKS: AtomicUsize = AtomicUsize::new(0);

/// Where the request ids of [`Twist::RefreshesAround`]'s refreshes start.
const OWN: u64 = 1 << 62;

/// How many answers to its own refreshes [`Twist::RefreshesAround`] read, over every run.
static AROUND: AtomicUsize = AtomicUsize::new(0);

/// The conformance toy in one of its dead-man forms, its orders and refreshes in frames on the
/// configured socket, resyncing over REST where the toy's REST base is configured; its codec
/// twisted by `twist`.
#[derive(Copy, Clone, Debug)]
struct FramesToy {
    twist: Twist,
    /// What its timer covers (decision 0196 item 1).
    scope: DeadManScope,
    /// How many requests and pongs its one limit admits a minute, in place of the toy's own.
    a_minute: Option<u32>,
    /// Whether it declares no amend and no batch.
    bare: bool,
    /// Whether it logs in over HTTP before each opening ([`LOGIN_URL_KEY`]; decision 0195).
    logs_in: bool,
    /// Whether it has no dead-man timer: the toy's own protection, its opening arming it.
    timerless: bool,
    /// Whether its refreshes' deadline is [`SLOW`], in place of the toy's.
    slow: bool,
    /// Whether it spells each command's frame so that no client id is in it as text ([`hidden`]).
    hides: bool,
}

/// The toy with a timer for each instrument.
const TOY_AS_IT_IS: FramesToy = twisted(Twist::None);

/// As [`TOY_AS_IT_IS`].
static TOY: FramesToy = TOY_AS_IT_IS;

/// The toy with one timer for the account.
static ACCOUNT: FramesToy = FramesToy {
    scope: DeadManScope::Account,
    ..TOY_AS_IT_IS
};

/// The toy with a timer for each instrument, twisted by `twist`.
const fn twisted(twist: Twist) -> FramesToy {
    FramesToy {
        twist,
        scope: DeadManScope::Instrument,
        a_minute: None,
        bare: false,
        logs_in: false,
        timerless: false,
        slow: false,
        hides: false,
    }
}

impl VenueFactory for FramesToy {
    fn id(&self) -> &'static str {
        "TOY-CONFORMANCE-DEAD-MAN-FRAMES"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        ToyFactory.config_schema()
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = match self.scope {
            _ if self.timerless => return ToyFactory.caps(cfg),
            DeadManScope::Instrument => toy::dead_man_caps(),
            DeadManScope::Account => toy::account_dead_man_caps(),
        };
        if let Some(units) = self.a_minute {
            caps.limits[0].units = units;
            caps.limits[0].per = Duration::from_secs(60);
        }
        if self.bare {
            let order = &mut caps.exec.as_mut().unwrap().order;
            (order.amend, order.batch_place) = (None, None);
        }
        Ok(caps)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        ToyFactory.parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        ToyFactory.discover(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        ToyFactory.plan_md(cfg, specs, subs)
    }

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        ToyFactory.md_codec(cfg, ep)
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        let mut planned = ToyFactory.plan_exec(cfg)?;
        if self.logs_in {
            planned[0].handshake = Handshake::Login(vec!["Cookie"]);
        }
        Ok(planned)
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let codec = match self.scope {
            _ if self.timerless => ToyExec::new(Box::new(ToySigner)),
            DeadManScope::Instrument => ToyExec::dead_man(Box::new(ToySigner)),
            DeadManScope::Account => ToyExec::account_dead_man(Box::new(ToySigner)),
        };
        let codec = codec.pinging();
        let codec = match cfg.get(toy::EXEC_URL_KEY) {
            Some(socket) => codec.socket_url(&WireUrl::plain(socket)),
            None => codec,
        };
        let codec = match cfg.get(toy::REST_URL_KEY) {
            Some(base) => codec.rest_resync(WireUrl::plain(base)),
            None => codec,
        };
        Some(Ok(Box::new(Twisted {
            inner: Box::new(codec),
            twist: self.twist,
            login: cfg.get(LOGIN_URL_KEY).map(str::to_owned),
            slow: self.slow,
            hides: self.hides,
            opens: 0,
            place: None,
            amend: None,
            around: OWN,
            looking: false,
        })))
    }

    fn test_connection(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}

/// The dead-man toy's codec with a twist.
struct Twisted {
    inner: Box<dyn ExecCodec>,
    twist: Twist,
    /// The URL it asks its login at.
    login: Option<String>,
    /// Whether its refreshes' deadline is [`SLOW`].
    slow: bool,
    /// Whether it writes each command's frame [`hidden`].
    hides: bool,
    /// The connections it opened.
    opens: usize,
    /// The last placement it wrote, for [`Twist::ReplacesOnReconnect`].
    place: Option<Vec<u8>>,
    /// The amend it wrote and has not written again, for [`Twist::ResendsAmend`].
    amend: Option<Vec<u8>>,
    /// The request id of its next refresh of its own, for [`Twist::RefreshesAround`].
    around: u64,
    /// Whether it waits for a look's answer, for [`Twist::Looks`].
    looking: bool,
}

/// A frame of the twist's own, no request of the session's.
fn own(bytes: Vec<u8>) -> Effect {
    Effect::Send {
        stream: toy::EXEC_STREAM,
        frame: WireSlice::plain(bytes),
        rpc: None,
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Control, None),
    }
}

/// `written` written again, its bytes changed as a request signed again would be: the same
/// orders (Codex r4222138042).
fn again(written: Option<Vec<u8>>, fx: &mut Effects) {
    if let Some(bytes) = written {
        fx.push(own([&bytes[..], b"|again"].concat()));
    }
}

/// `frame` spelled so that nothing of it is there as text: "~", then its bytes in hexadecimal.
fn hidden(frame: &[u8]) -> Vec<u8> {
    let hex: String = frame.iter().map(|b| format!("{b:02x}")).collect();
    format!("~{hex}").into_bytes()
}

/// The frame `text` spells [`hidden`], if it does.
fn shown(text: &str) -> Option<Frame> {
    let hex = text.strip_prefix('~')?;
    let byte = |at| u8::from_str_radix(&hex[at..at + 2], 16).ok();
    let bytes: Option<Vec<u8>> = (0..hex.len()).step_by(2).map(byte).collect();
    Some(Frame::Text(String::from_utf8(bytes?).ok()?))
}

impl Twisted {
    /// Whether the stray resync twists apply: on a connection after the first.
    fn strays(&self) -> bool {
        let stray = matches!(
            self.twist,
            Twist::StrayResyncPairOnReconnect | Twist::ResyncsBesideAuthOnReconnect
        );
        stray && self.opens > 1
    }

    /// A refresh of its own to write beside `command`, a command's frame, where the twist writes
    /// some: sent as part of that request, as a session takes an encode's frames, and charged as
    /// an operation the toy limits nowhere, since a check makes room for its command alone.
    fn refresh_around(&mut self, command: &Effect) -> Option<Effect> {
        let mut beside = command.clone();
        let Effect::Send { frame, charge, .. } = &mut beside else {
            return None;
        };
        if self.twist != Twist::RefreshesAround {
            return None;
        }
        let refresh = format!("deadman|rpc={}|own=1|ttl=60000", self.around);
        self.around += 1;
        *frame = WireSlice::plain(refresh.into_bytes());
        *charge = RateCharge::one(OpKind::Connect, None);
        Some(beside)
    }
}

impl ExecCodec for Twisted {
    /// One request, answered with the cookie the handshake carries.
    fn login(&self, _stream: StreamId, _ctx: &EncodeCtx) -> Result<LoginPlan, PlanError> {
        let url = self.login.as_deref().ok_or(PlanError::NoLogin)?;
        let mut ask = Effects::new();
        ask.push(Effect::Http {
            tag: HttpTag(0xf0),
            req: fbc_core::HttpRequest {
                method: HttpMethod::Post,
                url: WireUrl::plain(url),
                headers: Vec::new(),
                body: WireSlice::plain(Vec::new()),
            },
            rpc: None,
            timeout: Duration::from_secs(2),
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Rest, None),
        });
        HttpPlan::new(ask, |answers, _| {
            let given = answers[0].headers.iter();
            let cookies = given.filter(|(name, _)| name.eq_ignore_ascii_case("set-cookie"));
            let cookies = cookies.map(|(_, value)| ("Cookie", Secret::new((*value).to_owned())));
            Ok(Ok(cookies.collect()))
        })
    }

    fn nonces_for(&self, call: CtxCall) -> u16 {
        self.inner.nonces_for(call)
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.opens += 1;
        self.inner.on_open(stream, ctx, fx);
        self.looking = false;
        if self.twist == Twist::Looks {
            fx.push(Effect::Timer {
                tag: LOOK_TIMER,
                after: LOOKS,
            });
        }
        if self.opens > 1 && self.twist == Twist::ResyncsBesideAuthOnReconnect {
            self.inner.resync(ctx, fx);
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
        let mut mine = Effects::new();
        let receipt = self.inner.encode(cmd, rpc, specs, ctx, t, &mut mine)?;
        let refresh = matches!(cmd, VenueCommand::RefreshDeadMan { .. });
        for mut effect in mine.take() {
            if refresh {
                if let (
                    true,
                    Effect::Send {
                        rpc: Some(call), ..
                    },
                ) = (self.slow, &mut effect)
                {
                    call.timeout = SLOW;
                }
                fx.push(effect);
                continue;
            }
            if let (true, Effect::Send { frame, .. }) = (self.hides, &mut effect) {
                *frame = WireSlice::plain(hidden(frame.bytes()));
            }
            if let Effect::Send { frame, .. } = &effect {
                let bytes = Some(frame.bytes().to_vec());
                match cmd {
                    VenueCommand::Place(_) => self.place = bytes,
                    VenueCommand::Amend(_) => self.amend = bytes,
                    _ => {}
                }
            }
            let (before, after) = (self.refresh_around(&effect), self.refresh_around(&effect));
            [before, Some(effect), after]
                .into_iter()
                .flatten()
                .for_each(|e| fx.push(e));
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
        let bytes = f.bytes();
        if self.strays() && bytes.starts_with(b"rs") {
            return Ok(());
        }
        if bytes == b"look|done" {
            self.looking = false;
            LOOKED.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }
        let answered = std::str::from_utf8(bytes).ok();
        let answered = answered.and_then(|text| field(text, "rpc").ok()?.parse::<u64>().ok());
        if answered.is_some_and(|rpc| rpc >= OWN) {
            AROUND.fetch_add(1, Ordering::SeqCst);
            return Ok(());
        }
        let authenticated = bytes.starts_with(b"auth|");
        let resynced = bytes.starts_with(b"rsend");
        let decoded = self.inner.on_frame(stream, f, scope, specs, sink, fx);
        if self.strays() && authenticated {
            let watermark = WallNs(1_000);
            sink.push(VenueMeta::NONE, ExecEvent::ResyncBegin { watermark });
            sink.push(VenueMeta::NONE, ExecEvent::ResyncEnd);
        }
        if self.twist == Twist::ResendsAmend {
            again(self.amend.take(), fx);
        }
        if self.twist == Twist::ReplacesOnReconnect && resynced && self.opens > 1 {
            match self.place.take() {
                // Its bytes unchanged: nothing in a hidden frame tells it but being the same.
                Some(place) if self.hides => fx.push(own(place)),
                place => again(place, fx),
            }
        }
        decoded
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
        match tag {
            LOOK_TIMER => {
                self.looking = true;
                fx.push(own(b"look|".to_vec()));
                for (tag, after) in [(LOOK_DUE, LOOK_WAIT), (LOOK_TIMER, LOOKS)] {
                    fx.push(Effect::Timer { tag, after });
                }
            }
            LOOK_DUE if self.looking => {
                UNREAD_LOOKS.fetch_add(1, Ordering::SeqCst);
                fx.push(Effect::Reconnect {
                    stream: toy::EXEC_STREAM,
                    reason: "a look unanswered",
                });
            }
            LOOK_DUE => {}
            _ => self.inner.on_timer(tag, ctx, fx),
        }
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

/// The value of `key` in a `kind|key=value|...` record.
fn field<'a>(record: &'a str, key: &str) -> Result<&'a str, String> {
    let mut kv = record
        .split('|')
        .skip(1)
        .filter_map(|kv| kv.split_once('='));
    let value = kv.find_map(|(k, v)| (k == key).then_some(v));
    value.ok_or_else(|| format!("no {key} in the record"))
}

/// Whether `text` is a dead-man refresh the toy writes.
fn refresh(text: &[u8]) -> bool {
    text.starts_with(b"deadman|")
}

/// Whether `text` answers a refresh: an item accepted with no venue id, which no placement's is.
fn refresh_answer(text: &[u8]) -> bool {
    text.starts_with(b"item|") && text.ends_with(b"|res=ok")
}

/// Whether `text` accepts a placement.
fn placement_answer(text: &[u8]) -> bool {
    text.starts_with(b"item|") && contains(text, b"|vid=")
}

/// Whether `text` is a look of [`Twist::Looks`]'s, or the answer to one.
fn look(text: &[u8]) -> bool {
    text.starts_with(b"look|")
}

/// What `frame` carries, as the toy's setup tells it: the opening's frames, the codec's
/// keepalives and its looks are reads of its own.
fn carries(frame: &Frame) -> Option<Carried> {
    let Frame::Text(text) = frame else {
        return Some(Carried::Command);
    };
    match text.split('|').next() {
        Some("deadman") => Some(Carried::Refresh),
        Some("auth" | "resync" | "ping" | "look") => None,
        _ => Some(Carried::Command),
    }
}

/// How the venue answers a dead-man refresh.
#[derive(Copy, Clone, Debug)]
enum Refresh {
    /// As the stub asks: accepted.
    Accept,
    /// Refused, its one item rejected.
    Refuse,
    /// With no frame.
    Withhold,
    /// Not at all: the reply fails, saying why.
    Fail(&'static str),
}

/// How the venue answers each refresh, by how many it answered before.
type Refreshes = fn(usize) -> Refresh;

/// What answers the toy's frames, with no dead-man settings and no telling of its refreshes:
/// each refresh as `refreshes` says, and a command as the toy's replier does.
fn untold(refreshes: Refreshes) -> Replier {
    let commands = toy_setup::replier(true);
    let before = AtomicUsize::new(0);
    Replier::new(move |frame, answers| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame".into());
        };
        match carries(frame) {
            Some(Carried::Refresh) => {}
            Some(Carried::Command) => return commands.reply(frame, answers),
            None if !answers.is_empty() => return Err(format!("{text} asked {answers:?}")),
            None if look(text.as_bytes()) => return Ok(vec![Frame::text("look|done")]),
            // A keepalive, and a second resync of a connection's, which its twist reads no
            // answer to.
            None => return Ok(Vec::new()),
        }
        if answers != [Answer::Accept] {
            return Err(format!("a refresh asked {answers:?}"));
        }
        let rpc = field(text, "rpc")?;
        let item = match refreshes(before.fetch_add(1, Ordering::SeqCst)) {
            Refresh::Accept => format!("item|rpc={rpc}|i=0|res=ok"),
            Refresh::Refuse => format!("item|rpc={rpc}|i=0|res=rej|code=1002|msg=refused"),
            Refresh::Withhold => return Ok(Vec::new()),
            Refresh::Fail(why) => return Err(why.into()),
        };
        Ok(vec![Frame::Text(item)])
    })
}

/// The toy's replier behind its timer, telling its refreshes and answering each as `refreshes`
/// says.
fn replier(refreshes: Refreshes) -> Replier {
    let reply = untold(refreshes).in_frames(carries);
    reply.dead_man(SETTINGS)
}

/// The toy's setup with its order entry answered by `reply`: the toy's own, its opening without
/// the arm, which a dead-man venue takes none of.
fn setup_with(reply: Replier) -> Setup {
    let mut stub = toy_setup::order_entry();
    stub.opening.remove(1);
    stub.reply = reply;
    Setup {
        order_entry: Some(stub),
        ..toy_setup::assumed()
    }
}

/// The setup of [`setup_with`], each refresh answered as `refreshes` says.
fn answered(refreshes: Refreshes) -> Setup {
    setup_with(replier(refreshes))
}

/// The dead-man toy as it should be answered.
fn dead_man() -> Setup {
    answered(|_| Refresh::Accept)
}

/// `setup` with its order entry changed by `edit`.
fn edited(mut setup: Setup, edit: impl FnOnce(&mut OrderEntryStub)) -> Setup {
    edit(setup.order_entry.as_mut().unwrap());
    setup
}

/// The dead-man toy as it should be answered, through `point` instead of straight to the stub.
fn through(point: fn(&mut VenueConfig, &StubServer)) -> Setup {
    edited(dead_man(), |stub| stub.point = point)
}

/// The dead-man toy resyncing over REST: its opening the authentication alone, the resync
/// answered by the router.
fn dead_man_rest() -> Setup {
    edited(dead_man(), |stub| {
        stub.point = |cfg, stub| {
            toy_setup::point_at(cfg, stub);
            cfg.insert(toy::REST_URL_KEY, &stub.http_url(""));
        };
        stub.opening.truncate(1);
        let resync = |request: &HttpRequest| {
            let query = request.query.as_deref().unwrap_or_default();
            let wm = query.strip_prefix("ts=").unwrap_or_default();
            HttpReply {
                status: 200,
                body: format!("rsbegin|wm={wm}\nrsend").into_bytes(),
            }
        };
        let resyncs = PathPattern::exact("/resync");
        stub.http = HttpRouter::new().route_fn(Method::GET, resyncs, resync);
    })
}

/// `stub`'s order entry with a login before each opening ([`LOGIN_URL_KEY`]), answered with a
/// cookie.
fn logging_in(stub: &mut OrderEntryStub) {
    stub.point = |cfg, stub| {
        toy_setup::point_at(cfg, stub);
        cfg.insert(LOGIN_URL_KEY, &stub.http_url("/login"));
    };
    let cookie = |_: &HttpRequest| StubLogin::Answers(vec![("Set-Cookie".into(), "s=1".into())]);
    stub.http = HttpRouter::new().login(Method::POST, PathPattern::exact("/login"), cookie);
}

/// The toy with no timer, logging in before each opening.
fn timerless_logging_in() -> Setup {
    edited(toy_setup::assumed(), logging_in)
}

/// How many times [`rest_resyncs_late`]'s proxy held a resync's answer back, over every run.
static RESYNCS_HELD: AtomicUsize = AtomicUsize::new(0);

/// As [`dead_man_rest`], through a proxy holding back each resync's answer by [`LATE`].
fn rest_resyncs_late() -> Setup {
    edited(dead_man_rest(), |stub| {
        stub.point = |cfg, stub| {
            toy_setup::point_at(cfg, stub);
            http_through_proxy(cfg, stub, toy::REST_URL_KEY, |_| {
                RESYNCS_HELD.fetch_add(1, Ordering::SeqCst);
                Held {
                    answering: LATE,
                    ..Held::default()
                }
            });
        };
    })
}

/// The first refresh as `then` says, the others accepted.
fn first(before: usize, then: Refresh) -> Refresh {
    nth(0, before, then)
}

/// The second refresh, the reconnect's first in `resync_after_reconnect`, as `then` says, the
/// others accepted.
fn second(before: usize, then: Refresh) -> Refresh {
    nth(1, before, then)
}

/// The `n`th refresh as `then` says, the others accepted.
fn nth(n: usize, before: usize, then: Refresh) -> Refresh {
    if before == n { then } else { Refresh::Accept }
}

/// Every refresh but the first as `then` says.
fn later(before: usize, then: Refresh) -> Refresh {
    if before == 0 { Refresh::Accept } else { then }
}

/// A setup through a proxy, and how many it held back.
type Late = (fn() -> Setup, &'static AtomicUsize);

/// What a proxy counted and held back of what `told` tells: those from `from` to `to`, counted
/// from 0 over every connection, by `late` each, the count of those held kept in `held`.
fn holding(
    told: fn(&[u8]) -> bool,
    (from, to): (usize, usize),
    late: Duration,
    held: &'static AtomicUsize,
) -> impl Fn(usize, &[u8]) -> Option<Duration> + Send + Sync + 'static {
    let seen = AtomicUsize::new(0);
    move |_, text| {
        if !told(text) || !(from..=to).contains(&seen.fetch_add(1, Ordering::SeqCst)) {
            return None;
        }
        held.fetch_add(1, Ordering::SeqCst);
        Some(late)
    }
}

/// How many answers to refreshes [`refresh_answers_late`]'s proxy held back, over every run.
static ANSWERS_HELD: AtomicUsize = AtomicUsize::new(0);

/// Through a proxy holding back the answers to the second, third and fourth refreshes: three in
/// a row unanswered by their deadlines leave the first one's protection to run out.
fn refresh_answers_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let late = holding(refresh_answer, (1, 3), LATE, &ANSWERS_HELD);
        socket_through_proxy(cfg, stub, late);
    })
}

/// How many refreshes [`refreshes_late`]'s proxy held back, over every run.
static REFRESHES_HELD: AtomicUsize = AtomicUsize::new(0);

/// Through a proxy holding back the second, third and fourth refreshes on their way to the stub.
fn refreshes_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let late = holding(refresh, (1, 3), LATE, &REFRESHES_HELD);
        socket_through_proxy_both(cfg, stub, late, |_, _| None);
    })
}

/// How many looks, and how many answers to them, the proxies of [`looks_late`] and
/// [`look_answers_late`] held back, over every run.
static LOOKS_HELD: AtomicUsize = AtomicUsize::new(0);
static LOOK_ANSWERS_HELD: AtomicUsize = AtomicUsize::new(0);

/// Through a proxy holding back the first three looks on their way to the stub.
fn looks_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let late = holding(look, (0, 2), LATE, &LOOKS_HELD);
        socket_through_proxy_both(cfg, stub, late, |_, _| None);
    })
}

/// Through a proxy holding back the answers to the first three looks.
fn look_answers_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let late = holding(look, (0, 2), LATE, &LOOK_ANSWERS_HELD);
        socket_through_proxy(cfg, stub, late);
    })
}

/// Through a proxy holding back the answer to the second refresh by [`PAST_WATCHDOG`].
fn refresh_answer_past_the_watchdog() -> Setup {
    through(|cfg, stub| {
        static HELD: AtomicUsize = AtomicUsize::new(0);
        toy_setup::point_at(cfg, stub);
        let late = holding(refresh_answer, (1, 1), PAST_WATCHDOG, &HELD);
        socket_through_proxy(cfg, stub, late);
    })
}

/// How many placement answers [`placement_answers_later`]'s proxy held back, over every run.
static PLACEMENTS_HELD: AtomicUsize = AtomicUsize::new(0);

/// Through a proxy holding back each placement's answer by [`LATER`].
fn placement_answers_later() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let late = holding(placement_answer, (0, usize::MAX), LATER, &PLACEMENTS_HELD);
        socket_through_proxy(cfg, stub, late);
    })
}

/// How long, by the wall clock, [`close_late`]'s proxy holds back the stub's close.
const CLOSE_LATE: Duration = Duration::from_secs(2);

/// How many closes [`close_late`]'s proxy held back, over every run.
static CLOSES_HELD: AtomicUsize = AtomicUsize::new(0);

/// Through a proxy holding back the stub's close of each connection by [`CLOSE_LATE`].
fn close_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let close = |frame: &[u8]| frame == CLOSE;
        let late = holding(close, (0, usize::MAX), CLOSE_LATE, &CLOSES_HELD);
        socket_through_proxy(cfg, stub, late);
    })
}

/// Whether `frame` is a request a twist wrote again ([`again`]).
fn rewritten(frame: &Frame) -> bool {
    matches!(frame, Frame::Text(text) if text.ends_with("|again"))
}

/// The dead-man toy as it should be answered, but each request written again told as `told`
/// says, and answered with a frame its codec reads nothing from.
fn telling_rewritten(told: Option<Carried>) -> Setup {
    let reply = untold(|_| Refresh::Accept);
    let reply = Replier::new(move |frame, answers| match rewritten(frame) {
        true => Ok(vec![Frame::text("look|done")]),
        false => reply.reply(frame, answers),
    });
    let tell = move |frame: &Frame| match rewritten(frame) {
        true => told,
        false => carries(frame),
    };
    setup_with(reply.in_frames(tell).dead_man(SETTINGS))
}

/// Through a proxy holding back the reconnect's authentication answer by [`LATE`].
fn reconnect_auth_late() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        let auth = |conn, text: &[u8]| (conn == 1 && text.starts_with(b"auth|")).then_some(LATE);
        socket_through_proxy(cfg, stub, auth);
    })
}

/// How many answers to refreshes [`counting_answers`]'s proxy forwarded on each connection, the
/// last counting every later one.
static ANSWERS_ON: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];

/// Through a proxy counting the answers to refreshes by connection, holding nothing back.
fn counting_answers() -> Setup {
    through(|cfg, stub| {
        toy_setup::point_at(cfg, stub);
        socket_through_proxy(cfg, stub, |conn: usize, text: &[u8]| {
            if refresh_answer(text) {
                ANSWERS_ON[conn.min(2)].fetch_add(1, Ordering::SeqCst);
            }
            None
        });
    })
}

/// `check` run on `toy` under `setup`.
fn run(toy: &'static FramesToy, check: Check, setup: fn() -> Setup) -> Result<Verdict, Failure> {
    let subject = Subject::new(toy, FIXTURES, setup).unwrap();
    check(&subject)
}

/// What `check` probed on `toy` under `setup`, which must pass.
fn probed(toy: &'static FramesToy, check: Check, setup: fn() -> Setup) -> Vec<String> {
    match run(toy, check, setup) {
        Ok(Verdict::Passed { probed, .. }) => probed,
        other => panic!("{other:?}"),
    }
}

/// How `check` failed on `toy` under `setup`: each breach's subject and text.
fn failed(toy: &'static FramesToy, check: Check, setup: fn() -> Setup) -> Vec<(String, String)> {
    match run(toy, check, setup) {
        Err(failure) => {
            let breaches = failure.breaches.into_iter();
            breaches.map(|b| (b.capability, b.what)).collect()
        }
        other => panic!("{other:?}"),
    }
}

/// The one breach of `check` on `toy` under `setup`, on `on`: its text.
fn one_breach(toy: &'static FramesToy, check: Check, setup: fn() -> Setup, on: &str) -> String {
    let mut breaches = failed(toy, check, setup);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (found, what) = breaches.remove(0);
    assert_eq!(found, on, "{what}");
    what
}

/// `check` fails on the toy under `setup` for its refreshes alone, naming epoch `epoch` ended
/// with `cause`.
fn epoch_ended(check: Check, setup: fn() -> Setup, epoch: u32, cause: &str) {
    let what = one_breach(&TOY, check, setup, "VenueCommand::RefreshDeadMan");
    let ended = format!("connection 0's epoch {epoch} ended with {cause}");
    assert!(what.contains(&ended), "{what}");
}

/// Every check passes on `toy` under `setup`, probing what it does on the toy with no timer.
fn passes_every_check(toy: &'static FramesToy, setup: fn() -> Setup) {
    for (name, check) in CHECKS {
        let plain = Subject::new(&ToyFactory, FIXTURES, toy_setup::assumed).unwrap();
        let Ok(Verdict::Passed { probed: plain, .. }) = check(&plain) else {
            panic!("{name}: the toy with no timer does not pass");
        };
        assert_eq!(probed(toy, check, setup), plain, "{name}");
    }
}

/// Runs `check` on the toy under `setup`, which must pass, and says how many `count` counted.
fn passes_counting(check: Check, setup: fn() -> Setup, count: &AtomicUsize) -> usize {
    let before = count.load(Ordering::SeqCst);
    probed(&TOY, check, setup);
    count.load(Ordering::SeqCst) - before
}

#[test]
fn the_dead_man_toy_in_frames_passes_every_order_entry_check() {
    passes_every_check(&TOY, dead_man);
    passes_every_check(&TOY, dead_man_rest);
}

#[test]
fn the_account_wide_dead_man_toy_in_frames_passes_every_order_entry_check() {
    passes_every_check(&ACCOUNT, dead_man);
    passes_every_check(&ACCOUNT, dead_man_rest);
}

#[test]
fn refreshes_before_between_and_after_the_commands_change_no_verdict_and_are_each_answered() {
    static AMID: FramesToy = twisted(Twist::RefreshesAround);
    passes_every_check(&AMID, dead_man);
    // Two around each of the placement and the amend: the last one's answer may come after the
    // check ended.
    let before = AROUND.load(Ordering::SeqCst);
    probed(&AMID, suite::amend_ack, dead_man);
    let answered = AROUND.load(Ordering::SeqCst) - before;
    assert!((3..=4).contains(&answered), "{answered}");
}

#[test]
fn waiting_for_what_is_on_its_way_leaves_the_session_its_frame_budget() {
    // Each pong the session answers a barrier with counts against its own limit: one barrier a
    // step of the clock would spend this one in six seconds, and hold every refresh after.
    static TIGHT: FramesToy = FramesToy {
        a_minute: Some(60),
        ..TOY_AS_IT_IS
    };
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        probed(&TIGHT, check, dead_man);
    }
}

#[test]
fn the_codecs_own_reads_are_answered_as_they_come_and_hold_the_clock() {
    static LOOKING: FramesToy = twisted(Twist::Looks);
    // One look read as a command would take a planned answer, or be counted unasked; one the
    // clock did not wait for, delivered late, would have the codec ask for a reconnect.
    passes_every_check(&LOOKING, dead_man);
    let late: [Late; 2] = [
        (looks_late, &LOOKS_HELD),
        (look_answers_late, &LOOK_ANSWERS_HELD),
    ];
    for (setup, held) in late {
        for check in [suite::mixed_batch as Check, suite::unknown_on_timeout] {
            let before = held.load(Ordering::SeqCst);
            probed(&LOOKING, check, setup);
            assert_eq!(held.load(Ordering::SeqCst) - before, 3);
        }
    }
    assert!(LOOKED.load(Ordering::SeqCst) > 12);
    assert_eq!(UNREAD_LOOKS.load(Ordering::SeqCst), 0);
}

#[test]
fn a_check_the_caps_leave_nothing_to_is_skipped_behind_the_timer_too() {
    static BARE: FramesToy = FramesToy {
        bare: true,
        ..TOY_AS_IT_IS
    };
    for check in [suite::amend_ack as Check, suite::mixed_batch] {
        let verdict = run(&BARE, check, dead_man);
        assert!(
            matches!(verdict, Ok(Verdict::Skipped { .. })),
            "{verdict:?}"
        );
    }
}

#[test]
fn a_refresh_is_answered_on_the_connection_it_came_on() {
    probed(&TOY, suite::resync_after_reconnect, counting_answers);
    let counted: Vec<usize> = ANSWERS_ON
        .iter()
        .map(|n| n.load(Ordering::SeqCst))
        .collect();
    // The first epoch's one refresh and the reconnect's.
    assert_eq!(counted, [1, 1, 0]);
}

#[test]
fn a_first_refresh_refused_fails_every_order_entry_check_at_once_naming_its_epoch() {
    for (name, check) in CHECKS {
        let started = Instant::now();
        let refused = || answered(|n| first(n, Refresh::Refuse));
        epoch_ended(check, refused, 0, "EndCause::ArmFailed");
        let took = started.elapsed();
        assert!(took < FAST, "{name}: {took:?}, not at once");
    }
}

#[test]
fn a_first_refresh_withheld_fails_every_order_entry_check_at_once_naming_it() {
    for (name, check) in CHECKS {
        let started = Instant::now();
        let withheld = || answered(|n| first(n, Refresh::Withhold));
        let what = one_breach(&TOY, check, withheld, "OrderEntryStub.reply");
        let took = started.elapsed();
        assert!(took < FAST, "{name}: {took:?}, not at once");
        assert!(
            what.contains("withheld its answer to a dead-man refresh")
                && what.contains("on connection 0"),
            "{name}: {what}"
        );
    }
}

#[test]
fn the_reconnects_first_refresh_refused_or_withheld_fails_naming_the_reconnects_epoch() {
    let check = suite::resync_after_reconnect;
    let refused = || answered(|n| second(n, Refresh::Refuse));
    epoch_ended(check, refused, 1, "EndCause::ArmFailed");
    let withheld = || answered(|n| second(n, Refresh::Withhold));
    epoch_ended(check, withheld, 1, "EndCause::ArmFailed");
}

#[test]
fn the_reconnects_first_refresh_withheld_past_the_checks_end_fails_naming_the_reconnect() {
    // Its deadline comes after the check has ended, so no epoch ends by it.
    static PATIENT: FramesToy = FramesToy {
        slow: true,
        ..TOY_AS_IT_IS
    };
    let check = suite::resync_after_reconnect;
    probed(&PATIENT, check, dead_man);
    let withheld = || answered(|n| second(n, Refresh::Withhold));
    let what = one_breach(&PATIENT, check, withheld, "OrderEntryStub.reply");
    assert!(what.contains("on connection 1"), "{what}");
}

#[test]
fn a_protection_run_out_fails_each_check_whose_epoch_it_ends() {
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        let refused = || answered(|n| later(n, Refresh::Refuse));
        epoch_ended(check, refused, 0, "EndCause::DeadManLapsed");
        let withheld = || answered(|n| later(n, Refresh::Withhold));
        epoch_ended(check, withheld, 0, "EndCause::DeadManLapsed");
    }
}

#[test]
fn a_later_refresh_lost_with_one_accepted_after_it_in_time_fails_nothing() {
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        probed(&TOY, check, || answered(|n| second(n, Refresh::Refuse)));
        probed(&TOY, check, || answered(|n| second(n, Refresh::Withhold)));
    }
}

#[test]
fn a_refresh_answer_that_fails_stops_the_stub_saying_so() {
    // The first refresh's, and one that fails once the plan has played.
    for setup in [
        || answered(|n| first(n, Refresh::Fail("no answer"))),
        || answered(|n| second(n, Refresh::Fail("no answer"))),
    ] {
        let breaches =
            suite::with_watchdog(SHORT_WATCHDOG, || failed(&TOY, suite::mixed_batch, setup));
        assert!(
            breaches.iter().any(|(on, what)| on == "OrderEntryStub"
                && what.contains("the answer to a refresh failed: no answer")),
            "{breaches:#?}"
        );
    }
}

#[test]
fn an_answer_to_a_read_that_fails_stops_the_stub_saying_so() {
    let refuses = || {
        let reply = untold(|_| Refresh::Accept);
        let reply = Replier::new(move |frame, answers| match frame {
            Frame::Text(text) if text.starts_with("ping|") => Err("no pong".into()),
            _ => reply.reply(frame, answers),
        });
        setup_with(reply.in_frames(carries).dead_man(SETTINGS))
    };
    let breaches = suite::with_watchdog(SHORT_WATCHDOG, || {
        failed(&TOY, suite::unknown_on_timeout, refuses)
    });
    let why = "the answer to a frame carrying neither command nor refresh failed: no pong";
    assert!(
        breaches
            .iter()
            .any(|(on, what)| on == "OrderEntryStub" && what.contains(why)),
        "{breaches:#?}"
    );
}

#[test]
fn a_telling_of_refreshes_that_panics_stops_the_stub_saying_so() {
    let panics = || {
        let reply = untold(|_| Refresh::Accept).in_frames(|_| panic!("cannot tell"));
        setup_with(reply.dead_man(SETTINGS))
    };
    let breaches = failed(&TOY, suite::two_phase_ack, panics);
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("telling what a frame carries panicked: cannot tell")),
        "{breaches:#?}"
    );
}

#[test]
fn a_reply_that_cannot_answer_a_command_stops_the_stub_saying_so() {
    let refuses = || {
        let refreshes = untold(|_| Refresh::Accept);
        let reply = Replier::new(move |frame, answers| match carries(frame) {
            Some(Carried::Command) => Err("no command".into()),
            _ => refreshes.reply(frame, answers),
        });
        setup_with(reply.in_frames(carries).dead_man(SETTINGS))
    };
    let breaches = failed(&TOY, suite::two_phase_ack, refuses);
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("connection 0, the answer to a command failed: no command")),
        "{breaches:#?}"
    );
}

#[test]
fn a_setup_stating_two_ways_fails_each_order_entry_check_saying_so_timer_or_not() {
    fn both(reply: Replier) -> Replier {
        let nothing = |_: &HttpRequest, _: &[Answer]| -> Result<HttpAnswer, String> {
            Err("nothing over HTTP".into())
        };
        reply.in_frames(carries).over_http(|_| None, nothing)
    }
    static TIMERLESS: FramesToy = FramesToy {
        timerless: true,
        ..TOY_AS_IT_IS
    };
    let timed = || setup_with(both(replier(|_| Refresh::Accept)));
    let timerless = || {
        edited(toy_setup::assumed(), |stub| {
            stub.reply = both(toy_setup::replier(true));
        })
    };
    for (name, check) in CHECKS {
        for (toy, setup) in [(&TOY, timed as fn() -> Setup), (&TIMERLESS, timerless)] {
            let what = one_breach(toy, check, setup, "OrderEntryStub.reply");
            assert!(what.contains("states two ways"), "{name}: {what}");
        }
    }
}

#[test]
fn a_placement_written_again_on_a_reconnect_is_counted_written_twice() {
    static REPLACES: FramesToy = twisted(Twist::ReplacesOnReconnect);
    let (check, on) = (
        suite::resync_after_reconnect,
        "ExecCodec: nothing re-placed",
    );
    // Whatever the setup tells the second one to carry.
    for setup in [
        dead_man as fn() -> Setup,
        || telling_rewritten(None),
        || telling_rewritten(Some(Carried::Refresh)),
    ] {
        let what = one_breach(&REPLACES, check, setup, on);
        assert!(what.contains("written 2 times"), "{what}");
    }
}

#[test]
fn a_placement_whose_client_id_is_no_text_is_counted_written_by_its_whole_frame() {
    const HIDES: FramesToy = FramesToy {
        hides: true,
        ..TOY_AS_IT_IS
    };
    static HIDDEN: FramesToy = HIDES;
    static REPLACES: FramesToy = FramesToy {
        twist: Twist::ReplacesOnReconnect,
        ..HIDES
    };
    let setup = || {
        let reply = untold(|_| Refresh::Accept);
        let reply = Replier::new(move |frame, answers| match frame {
            Frame::Text(text) => reply.reply(shown(text).as_ref().unwrap_or(frame), answers),
            Frame::Binary(_) => reply.reply(frame, answers),
        });
        setup_with(reply.in_frames(carries).dead_man(SETTINGS))
    };
    let check = suite::resync_after_reconnect;
    probed(&HIDDEN, check, setup);
    let what = one_breach(&REPLACES, check, setup, "ExecCodec: nothing re-placed");
    assert!(what.contains("written 2 times"), "{what}");
}

#[test]
fn an_amend_written_again_is_counted_unasked_and_no_refresh_is() {
    static RESENDS: FramesToy = twisted(Twist::ResendsAmend);
    let on = "ExecCodec: never resent";
    let what = one_breach(&RESENDS, suite::amend_ack, dead_man, on);
    let unasked = "1 frame(s) the check never asked for";
    assert!(what.starts_with(unasked), "{what}");
}

#[test]
fn a_resync_made_up_on_a_reconnect_is_not_taken_for_one() {
    static STRAYS: FramesToy = twisted(Twist::StrayResyncPairOnReconnect);
    // Its last opening answer waits until the session has read the one before, however late.
    static BESIDE: FramesToy = twisted(Twist::ResyncsBesideAuthOnReconnect);
    let (check, on) = (suite::resync_after_reconnect, "ExecCodec::resync");
    for (toy, setup) in [
        (&STRAYS, dead_man as fn() -> Setup),
        (&BESIDE, reconnect_auth_late),
    ] {
        let what = one_breach(toy, check, setup, on);
        assert!(what.contains("no resync ended"), "{what}");
    }
}

#[test]
fn a_login_over_http_before_each_opening_hides_no_resync_made_up() {
    // With a timer, its frames told, and without one, answered by the step script.
    const LOGS_IN: FramesToy = FramesToy {
        logs_in: true,
        ..TOY_AS_IT_IS
    };
    static TIMED: FramesToy = LOGS_IN;
    static TIMED_STRAYS: FramesToy = FramesToy {
        twist: Twist::StrayResyncPairOnReconnect,
        ..LOGS_IN
    };
    static TIMERLESS: FramesToy = FramesToy {
        timerless: true,
        ..LOGS_IN
    };
    static TIMERLESS_STRAYS: FramesToy = FramesToy {
        timerless: true,
        ..TIMED_STRAYS
    };
    let timed = || edited(dead_man(), logging_in);
    let (check, on) = (suite::resync_after_reconnect, "ExecCodec::resync");
    for (toy, strays, setup) in [
        (&TIMED, &TIMED_STRAYS, timed as fn() -> Setup),
        (&TIMERLESS, &TIMERLESS_STRAYS, timerless_logging_in),
    ] {
        probed(toy, check, setup);
        let what = one_breach(strays, check, setup, on);
        assert!(what.contains("no resync ended"), "{what}");
    }
}

#[test]
fn the_stubs_close_late_by_the_wall_clock_is_read_before_the_clock_moves_on() {
    // Without the wait, the refreshes due meanwhile go to a connection the stub has closed, and
    // the first epoch's protection runs out.
    let check = suite::resync_after_reconnect;
    assert_eq!(passes_counting(check, close_late, &CLOSES_HELD), 1);
}

#[test]
fn refreshes_and_their_answers_late_by_the_wall_clock_are_read_before_the_clock_moves_on() {
    // Without the wait, the three refreshes after the first go unanswered by their deadlines and
    // the first one's protection runs out (EndCause::DeadManLapsed); in resync_after_reconnect,
    // where the second is the reconnect's first, that epoch ends EndCause::ArmFailed.
    let late: [Late; 2] = [
        (refresh_answers_late, &ANSWERS_HELD),
        (refreshes_late, &REFRESHES_HELD),
    ];
    for (setup, held) in late {
        for (check, expected) in [
            (suite::mixed_batch as Check, 3),
            (suite::unknown_on_timeout, 3),
            (suite::resync_after_reconnect, 1),
        ] {
            assert_eq!(passes_counting(check, setup, held), expected);
        }
    }
}

#[test]
fn a_placements_answer_late_is_read_before_the_clock_moves_on_to_bring_the_reconnect() {
    let (check, late) = (suite::resync_after_reconnect, placement_answers_later);
    assert_eq!(passes_counting(check, late, &PLACEMENTS_HELD), 1);
}

#[test]
fn resync_answers_over_rest_late_are_read_before_the_clock_moves_on() {
    let (check, late) = (suite::resync_after_reconnect, rest_resyncs_late);
    // One a connection: a resync unanswered by its deadline would be asked again.
    assert_eq!(passes_counting(check, late, &RESYNCS_HELD), 2);
}

#[test]
fn a_refresh_answer_unread_past_the_watchdog_fails_the_check_naming_it_without_hanging() {
    let started = Instant::now();
    let breaches = suite::with_watchdog(SHORT_WATCHDOG, || {
        let late = refresh_answer_past_the_watchdog;
        failed(&TOY, suite::unknown_on_timeout, late)
    });
    let took = started.elapsed();
    assert!(took < UNHUNG, "{took:?}");
    let named = |(on, what): &(String, String)| {
        on == "OrderEntryStub"
            && what.contains("the session held 1 request(s) in flight")
            && what.contains("owed 0 an answer")
    };
    assert!(breaches.iter().any(named), "{breaches:#?}");
}

#[test]
fn the_dead_man_toy_in_frames_passes_the_checks_that_read_its_codec_alone() {
    for toy in [&TOY, &ACCOUNT] {
        probed(toy, suite::caps_truthful, dead_man);
        probed(toy, suite::commands_selfcontained, dead_man);
    }
}
