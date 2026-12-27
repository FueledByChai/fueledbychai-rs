//! FBC-7z00's done line: the conformance toy, declaring a dead-man timer (decision 0182) and
//! taking its orders and refreshes over HTTP (decision 0181), passes every order-entry check of
//! the named suite (`amend_ack`, `mixed_batch`, `unknown_on_timeout`, `resync_after_reconnect`,
//! `two_phase_ack`, `reject_coverage`), its opening answered in frames and again with its resync
//! over REST, each accepted placement's `Open` event sent on its socket before the answer, as
//! Monaco's will be (decision 0188).
//!
//! Around it, what fails such a setup: an epoch the session ends `ArmFailed` (its first refresh
//! refused, unanswered or not sent) or `DeadManLapsed`, on any epoch (the first refresh refused,
//! at once and not at the watchdog, the reconnect's refused, every later one refused or
//! withheld), while a later refresh refused or withheld with one accepted after it in time fails
//! nothing; a first refresh withheld, at once and not at the watchdog; a refresh's answer failing
//! once the plan has played, its first failure kept; the first command's answer withheld,
//! breaching each check that needs it; a command written in a frame, which the stub never takes,
//! failing the check naming it without hanging; no timer's settings, no answer over HTTP, an
//! opening answer it refuses, a reply that cannot answer a refresh or a command, and a reading of
//! what a request carries that panics.
//!
//! And that a check moves the clock only once every HTTP exchange the stub accepted is over and
//! the session holds no request of its current epoch in flight but those whose answer the stub
//! withholds in that epoch: a proxy holding back, by the wall clock, the answers to refreshes,
//! their requests before or after the stub accepts their connections, the answers to resyncs
//! over REST, or a placement's answer while the check moves the clock to bring a reconnect,
//! fails no check; one holding a refresh's answer past the watchdog fails the check naming it,
//! and a request the toy writes in a frame, which the session holds in flight and the stub never
//! answers, fails the check naming what the session holds, each without hanging; that request,
//! still in flight as its epoch ends, holds the clock no longer; and the reconnect's first
//! refresh, held before the stub sees it, is waited for once such a request has been given back,
//! and beside an answer withheld across the epoch's end. A refresh's answer pushing a frame sends
//! it on the connection the stub took the refresh on.
//!
//! And what pins the stub's answering over HTTP (decision 0188): toys twisted to post a placement
//! again on a reconnect, to post an amend again, or to make up a resync on a reconnect, each
//! failing the check that reads it; the stub taking the check's commands in the order sent
//! however late the first reaches it; and each barrier `carried.rs` waits on (a command's pushed
//! frames, an epoch's end, a reconnect's last opening answer) held to by a proxy that delivers
//! the frames it waits for late.
//!
//! And the toy keeping one timer for the whole account in place of one for each instrument
//! (decision 0196) passes the same checks, and the ones that read its codec alone, on either
//! scope.
//!
//! The checks are run through their public functions rather than `suite!`; the toy's HTTP form is
//! held to its goldens in `tests/suite_golden.rs` (decision 0189).
//!
//! And, beside them, settings for a timer stated for the WebSocket toy, which has none, are
//! refused as its session is built.

mod toy_setup;

use std::collections::BTreeSet;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fbc_conformance::suite::{
    self, Answer, BatchFailures, Carried, Failure, HttpAnswer, OrderEntryStub, RefusedItem,
    Replier, Setup, Subject, UnansweredItem, Verdict,
};
use fbc_conformance::toy::{self, TOY_TOKEN, ToyExec, ToyFactory, ToySigner};
use fbc_conformance::{
    Frame, HttpReply, HttpRequest, HttpRouter, PathPattern, Responder, StubServer,
};
use fbc_core::{
    AccountSummary, AssetKey, ConfigError, CtxCall, DeadManScope, DecodeError, DecodeScope, Effect,
    Effects, EncodeCtx, EncodeReceipt, EndpointPlan, ExecCodec, ExecEndpoint, ExecEvent, ExecSink,
    FieldSpec, HttpFailure, HttpPlan, HttpResponse, HttpTag, Inbound, InboundSpans,
    InstrumentSpecDraft, MdCodec, NotSentReason, OpKind, PathStamps, RateCharge, RawFrame, RpcCall,
    RpcId, Secrets, SpecTable, StreamId, Subscription, SymbolError, TimerTag, TrafficClass,
    VenueCaps, VenueCommand, VenueConfig, VenueError, VenueFactory, VenueMeta, WallNs, WireSlice,
    WireUrl,
};
use fbc_runtime::DeadManSettings;
use fbc_runtime::http::Method;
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

/// The capability a failed or lapsed refresh's breach names.
const REFRESH: &str = "VenueCommand::RefreshDeadMan";

/// The configuration key of the base the toy posts its orders and refreshes under, this test's
/// own.
const ORDERS_URL_KEY: &str = "toy_dead_man.orders_url";

/// The base the toy posts under where none is configured: a check that never connects.
const UNCONNECTED: &str = "http://conformance.invalid";

/// The consumer's dead-man settings the checks run under: a 60 s timer, refreshed every 20 s,
/// places held 10 s before it ends, longer than any of the toy's request deadlines.
const SETTINGS: DeadManSettings = DeadManSettings {
    length: Duration::from_secs(60),
    interval: Duration::from_secs(20),
    margin: Duration::from_secs(10),
};

/// How long, by the wall clock, a proxy holds back what it delays.
const LATE: Duration = Duration::from_millis(300);

/// How long, by the wall clock, the epoch-end proxy holds back the reconnect's resync: longer
/// than `resync_after_reconnect` takes, once its stub has played, to move its clock on and count
/// what was written.
const LATER: Duration = Duration::from_secs(1);

/// The most a check failing by an event, not at its watchdog, may take by the wall clock.
const FAST: Duration = Duration::from_secs(10);

/// The most a check whose waits end at a [`SHORT_WATCHDOG`] may take by the wall clock: about
/// 6 s alone, and 14 s with three copies of these tests running at once, while one moving the
/// clock only as each of its waits ran out took over 100 s.
const UNHUNG: Duration = Duration::from_secs(30);

/// The watchdog of the check a proxy holds a refresh's answer back from past it.
const SHORT_WATCHDOG: Duration = Duration::from_secs(2);

/// How long, by the wall clock, a proxy holds back a refresh's answer past [`SHORT_WATCHDOG`].
const PAST_WATCHDOG: Duration = Duration::from_secs(5);

/// How a toy variant's codec departs from the dead-man toy's.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Twist {
    /// The dead-man toy's codec as it is.
    None,
    /// On every connection after the first, its opening posts the last placement it posted
    /// again, its body changed as a request signed again would be: an order re-placed over HTTP
    /// after a reconnect.
    ReplacesOnReconnect,
    /// The first frame read after an amend is posted posts the amend again, its body changed.
    ResendsAmend,
    /// On every connection after the first, the authentication's answer is followed by a stray
    /// resync begin and end, and every resync frame is ignored.
    StrayResyncPairOnReconnect,
    /// As [`Twist::StrayResyncPairOnReconnect`], and on every connection after the first its
    /// opening writes a resync request beside its authentication, before that is answered.
    ResyncsBesideAuthOnReconnect,
    /// With the first answer it reads over HTTP (the first refresh's, once the opening is
    /// answered), it writes a request of its own in a frame, under a request id no check uses:
    /// the stub records it and never answers it, so the session holds it in flight until its
    /// deadline.
    FramesARequest,
    /// It writes each placement, single or batched, in a frame, its body the one it would post,
    /// in place of the request: the stub records it and never takes it as a command.
    PlacesInFrames,
    /// On each connection, once it has read the answer to the connection's first dead-man
    /// refresh, it writes [`TOLD`] in a frame, which the opening of [`telling`]'s setup answers
    /// with nothing, so the stub ends no epoch before that refresh is answered; on its first
    /// connection, right after that frame, it also makes the extra request named.
    TellsRefreshes(Extra),
}

/// The request a toy telling its refreshes ([`Twist::TellsRefreshes`]) makes of its own on its
/// first connection.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Extra {
    /// One written in a frame under a request id no check uses and a deadline of [`SOON`]: the
    /// stub never answers it, so the session holds it in flight until that deadline, which only
    /// the clock brings.
    Framed,
    /// The refresh posted again under a request id no check uses and a deadline of [`HELD_ON`],
    /// its body changed as [`again`] changes one: a request of the session's own, which the
    /// stub reads as a refresh.
    RefreshAgain,
}

/// What a toy telling its refreshes writes once it has read a connection's first refresh's
/// answer.
const TOLD: &str = "refreshed";

/// The deadline of the request [`Extra::Framed`] writes: past at the clock's first step.
const SOON: Duration = Duration::from_millis(1);

/// The deadline of the refresh [`Extra::RefreshAgain`] posts again: longer than any check moves
/// its clock after its first epoch ends.
const HELD_ON: Duration = Duration::from_secs(30);

/// The conformance toy in its dead-man form, its orders and refreshes carried over HTTP
/// (`ToyExec::dead_man`, `ToyExec::orders_over_http`), and in every other way the toy's
/// factory: its order entry on the configured socket, posting under [`ORDERS_URL_KEY`], and
/// resyncing over REST where the toy's REST base is configured; its codec twisted by `twist`.
#[derive(Copy, Clone, Debug)]
struct DeadManToy {
    twist: Twist,
    /// What its timer covers (decision 0196 item 1).
    scope: DeadManScope,
}

/// The dead-man toy as it is.
static TOY: DeadManToy = DeadManToy {
    twist: Twist::None,
    scope: DeadManScope::Instrument,
};

/// The dead-man toy keeping one timer for the whole account.
static ACCOUNT: DeadManToy = DeadManToy {
    twist: Twist::None,
    scope: DeadManScope::Account,
};

impl VenueFactory for DeadManToy {
    fn id(&self) -> &'static str {
        "TOY-CONFORMANCE-DEAD-MAN-HTTP"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        ToyFactory.config_schema()
    }

    /// The toy's dead-man caps, its orders declared as its HTTP form declares them.
    fn caps(&self, _cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = match self.scope {
            DeadManScope::Instrument => toy::dead_man_caps(),
            DeadManScope::Account => toy::account_dead_man_caps(),
        };
        if let Some(exec) = caps.exec.as_mut() {
            exec.order = toy::http_order_caps(exec.order.clone());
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
        ToyFactory.plan_exec(cfg)
    }

    /// The dead-man codec on the configured socket, posting under the configured base, or, for
    /// a check that never connects, a base that names no host; twisted as the variant says.
    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let orders = cfg.get(ORDERS_URL_KEY).unwrap_or(UNCONNECTED);
        let codec = match self.scope {
            DeadManScope::Instrument => ToyExec::dead_man(Box::new(ToySigner)),
            DeadManScope::Account => ToyExec::account_dead_man(Box::new(ToySigner)),
        };
        let codec = codec.pinging();
        let codec = match cfg.get(toy::EXEC_URL_KEY) {
            Some(socket) => codec.socket_url(&WireUrl::plain(socket)),
            None => codec,
        };
        let codec = codec.orders_over_http(WireUrl::plain(orders));
        let codec = match cfg.get(toy::REST_URL_KEY) {
            Some(base) => codec.rest_resync(WireUrl::plain(base)),
            None => codec,
        };
        let codec: Box<dyn ExecCodec> = Box::new(codec);
        Some(Ok(match self.twist {
            Twist::None => codec,
            twist => Box::new(Twisted {
                inner: codec,
                twist,
                opens: 0,
                place: None,
                amend: None,
                framed: false,
                refreshes: Vec::new(),
                told: false,
            }),
        }))
    }

    fn test_connection(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}

/// Where the tags of a twisted toy's requests posted again sit: above the order tag of every
/// request id a check uses, so the toy reads none of their answers as its request's.
const AGAIN: u64 = 1 << 62;

/// The dead-man toy's codec with a twist.
struct Twisted {
    inner: Box<dyn ExecCodec>,
    twist: Twist,
    /// The connections it opened.
    opens: usize,
    /// The last placement it posted, for [`Twist::ReplacesOnReconnect`].
    place: Option<Effect>,
    /// The amend it posted and has not posted again, for [`Twist::ResendsAmend`].
    amend: Option<Effect>,
    /// Whether it wrote its request in a frame, for [`Twist::FramesARequest`].
    framed: bool,
    /// Each dead-man refresh it posted, for [`Twist::TellsRefreshes`].
    refreshes: Vec<Effect>,
    /// Whether it has written [`TOLD`] on its current connection, for [`Twist::TellsRefreshes`].
    told: bool,
}

/// `posted` posted again under a tag of its own, no request of a check's, its body changed as a
/// request signed again would be: other bytes, the same orders (Codex r4222138042).
fn again(posted: &Effect) -> Option<Effect> {
    let Effect::Http {
        tag,
        req,
        timeout,
        class,
        charge,
        ..
    } = posted
    else {
        return None;
    };
    let mut req = req.clone();
    req.body = WireSlice::plain([req.body.bytes(), b"|again"].concat());
    Some(Effect::Http {
        tag: HttpTag(tag.0 | AGAIN),
        req,
        rpc: None,
        timeout: *timeout,
        class: *class,
        charge: *charge,
    })
}

/// `posted`, a request posted again ([`again`]), held in flight under a request id no check uses
/// until its deadline, [`HELD_ON`], when unanswered.
fn in_flight(posted: Effect) -> Effect {
    match posted {
        Effect::Http {
            tag,
            req,
            class,
            charge,
            ..
        } => Effect::Http {
            tag,
            req,
            rpc: Some(RpcId(AGAIN)),
            timeout: HELD_ON,
            class,
            charge,
        },
        other => other,
    }
}

/// A frame of the toy's own under a request id no check uses, with `timeout` its deadline: the
/// stub records it and never answers it, so the session holds it in flight until its deadline.
fn framed(timeout: Duration) -> Effect {
    Effect::Send {
        stream: toy::EXEC_STREAM,
        frame: WireSlice::plain(b"framed|rpc=1".to_vec()),
        rpc: Some(RpcCall {
            id: RpcId(AGAIN),
            timeout,
        }),
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Control, None),
    }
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
}

impl ExecCodec for Twisted {
    fn nonces_for(&self, call: CtxCall) -> u16 {
        self.inner.nonces_for(call)
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.opens += 1;
        self.told = false;
        self.inner.on_open(stream, ctx, fx);
        let later = self.opens > 1;
        if later && self.twist == Twist::ReplacesOnReconnect {
            self.place
                .as_ref()
                .and_then(again)
                .into_iter()
                .for_each(|e| fx.push(e));
        }
        if later && self.twist == Twist::ResyncsBesideAuthOnReconnect {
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
        for effect in mine.take() {
            let place = matches!(cmd, VenueCommand::Place(_) | VenueCommand::PlaceBatch(_));
            if let (
                Twist::PlacesInFrames,
                true,
                Effect::Http {
                    req,
                    rpc,
                    timeout,
                    class,
                    charge,
                    ..
                },
            ) = (self.twist, place, &effect)
            {
                fx.push(Effect::Send {
                    stream: toy::EXEC_STREAM,
                    frame: req.body.clone(),
                    rpc: rpc.map(|id| RpcCall {
                        id,
                        timeout: *timeout,
                    }),
                    class: *class,
                    charge: *charge,
                });
                continue;
            }
            if matches!(effect, Effect::Http { .. }) {
                match cmd {
                    VenueCommand::Place(_) => self.place = Some(effect.clone()),
                    VenueCommand::Amend(_) => self.amend = Some(effect.clone()),
                    VenueCommand::RefreshDeadMan { .. } => self.refreshes.push(effect.clone()),
                    _ => {}
                }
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
        if self.strays() && f.bytes().starts_with(b"rs") {
            return Ok(());
        }
        let authenticated = f.bytes().starts_with(b"auth|");
        let decoded = self.inner.on_frame(stream, f, scope, specs, sink, fx);
        if self.strays() && authenticated {
            let watermark = WallNs(1_000);
            sink.push(VenueMeta::NONE, ExecEvent::ResyncBegin { watermark });
            sink.push(VenueMeta::NONE, ExecEvent::ResyncEnd);
        }
        if self.twist == Twist::ResendsAmend {
            let amend = self.amend.take();
            amend
                .as_ref()
                .and_then(again)
                .into_iter()
                .for_each(|e| fx.push(e));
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
        let decoded = self.inner.on_http(tag, resp, scope, specs, sink, fx);
        if self.twist == Twist::FramesARequest && !self.framed {
            self.framed = true;
            fx.push(framed(Duration::from_secs(5)));
        }
        let refreshed = self
            .refreshes
            .iter()
            .find(|e| matches!(e, Effect::Http { tag: t, .. } if *t == tag));
        if let (Twist::TellsRefreshes(extra), false, Some(refresh)) =
            (self.twist, self.told, refreshed)
        {
            self.told = true;
            fx.push(Effect::Send {
                stream: toy::EXEC_STREAM,
                frame: WireSlice::plain(TOLD.as_bytes().to_vec()),
                rpc: None,
                class: TrafficClass::Normal,
                charge: RateCharge::one(OpKind::Control, None),
            });
            if self.opens == 1 {
                let extra = match extra {
                    Extra::Framed => Some(framed(SOON)),
                    Extra::RefreshAgain => again(refresh).map(in_flight),
                };
                extra.into_iter().for_each(|e| fx.push(e));
            }
        }
        decoded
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

/// The toy's order entry pointed at the stub: its socket, and the base it posts under.
fn point(cfg: &mut VenueConfig, stub: &StubServer) {
    cfg.insert(toy::EXEC_URL_KEY, &stub.ws_url("/exec"));
    cfg.insert(ORDERS_URL_KEY, &stub.http_url(""));
}

/// The toy's order entry with its resync over REST too, under the stub's base.
fn point_rest(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    cfg.insert(toy::REST_URL_KEY, &stub.http_url(""));
}

/// The toy's setup ([`toy_setup::assumed`]) with `stub` its order entry.
fn setup_with(stub: OrderEntryStub) -> Setup {
    Setup {
        order_entry: Some(stub),
        ..toy_setup::assumed()
    }
}

/// How the dead-man toy's order entry answers over the stub: its opening (the authentication
/// acknowledged, the resync begun and ended with nothing resting; no arm, which a dead-man
/// venue takes none of), and `reply`; a batch's refused item `Rejected`, and its unanswered one
/// `Unknown` in the reply, as the toy's HTTP form reads an item its answer leaves out.
fn order_entry(reply: Replier) -> OrderEntryStub {
    OrderEntryStub {
        point,
        http: HttpRouter::new(),
        opening: vec![authenticated(), record("resync", resynced)],
        reply,
        batch: BatchFailures {
            refused: RefusedItem::Rejected,
            unanswered: UnansweredItem::InReply,
        },
    }
}

/// The authentication acknowledged with the toy's token.
fn authenticated() -> Responder {
    record("auth", |_| Ok(vec![format!("auth|ok=1|token={TOY_TOKEN}")]))
}

/// A resync begun at its own instant and ended with nothing resting.
fn resynced(record: &str) -> Result<Vec<String>, String> {
    let wm = field(record, "ts")?;
    Ok(vec![format!("rsbegin|wm={wm}"), "rsend".into()])
}

/// A responder answering a text frame of `kind` with the records `with` computes from it.
fn record(kind: &'static str, with: fn(&str) -> Result<Vec<String>, String>) -> Responder {
    Responder::new(move |frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame".into());
        };
        let read = text.split('|').next().unwrap_or_default();
        if read != kind {
            return Err(format!("expected {kind}, read {read}"));
        }
        Ok(with(text)?.into_iter().map(Frame::Text).collect())
    })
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

/// What a request the toy's HTTP form makes of the stub carries: a `POST` to its order path a
/// refresh when it writes one, otherwise a command; anything else is the router's.
fn carries(request: &HttpRequest) -> Option<Carried> {
    if request.method != Method::POST || request.path != toy::ORDER_PATH {
        return None;
    }
    let refresh = request.body.starts_with(b"deadman|");
    Some(if refresh {
        Carried::Refresh
    } else {
        Carried::Command
    })
}

/// How the venue answers a dead-man refresh.
#[derive(Copy, Clone, Debug)]
enum Refresh {
    /// As the stub asks: accepted.
    Accept,
    /// Accepted, with [`PUSHED`] sent on the session's socket before the response.
    Push,
    /// Refused, its one item rejected.
    Refuse,
    /// With no response.
    Withhold,
    /// Not at all: the reply fails, saying why.
    Fail(&'static str),
}

/// How the venue answers each refresh, by how many it answered before.
type Refreshes = fn(usize) -> Refresh;

/// Which of its commands the venue treats apart, by how many it answered before.
type Which = fn(usize) -> bool;

/// What the toy's HTTP form answers, with no dead-man settings: each refresh as `refreshes`
/// says; a command as the toy's frame replier answers its frame ([`toy_setup::replier`]), the
/// order events among its records and an `Open` event of each placement it accepts sent on the
/// session's socket and the rest in a response's body, but withheld where `withhold` says, or
/// where every item is left unanswered, so that the session reports it at its deadline, as a
/// frame unanswered.
fn http_side(refreshes: Refreshes, withhold: Which) -> Replier {
    let frames = toy_setup::replier(true);
    let reply = frames.clone();
    let (refreshed_before, commands) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let answer = move |request: &HttpRequest, answers: &[Answer]| {
        let body = String::from_utf8(request.body.clone()).map_err(|e| e.to_string())?;
        if body.starts_with("deadman|") {
            let n = refreshed_before.fetch_add(1, Ordering::SeqCst);
            return match (refreshes(n), answers) {
                (Refresh::Refuse, _) => refreshed(&body, Answer::Reject),
                (Refresh::Withhold, _) => Ok(withheld()),
                (Refresh::Fail(why), _) => Err(why.into()),
                (Refresh::Push, _) => refreshed(&body, Answer::Accept).map(|answer| HttpAnswer {
                    push: vec![Frame::Text(PUSHED.into())],
                    ..answer
                }),
                (Refresh::Accept, [answer]) => refreshed(&body, answer.clone()),
                (Refresh::Accept, _) => Err(format!("{} answers to a refresh", answers.len())),
            };
        }
        let held = withhold(commands.fetch_add(1, Ordering::SeqCst));
        if held || answers.iter().all(|a| *a == Answer::Silent) {
            return Ok(withheld());
        }
        let records = reply.reply(&Frame::Text(body.clone()), answers)?;
        let text = |f: Frame| match f {
            Frame::Text(t) => t,
            Frame::Binary(_) => unreachable!("the toy answers in text"),
        };
        let records: Vec<String> = records.into_iter().map(text).collect();
        let (events, lines): (Vec<String>, Vec<String>) =
            records.into_iter().partition(|r| r.starts_with("order|"));
        let mut push: Vec<Frame> = opened(&body, &lines)?
            .into_iter()
            .map(Frame::Text)
            .collect();
        push.extend(events.into_iter().map(Frame::Text));
        Ok(HttpAnswer {
            reply: Some(ok(lines.join("\n"))),
            push,
        })
    };
    frames.over_http(carries, answer)
}

/// The `Open` event of each placement of `request` its answer `lines` accepts under a venue id,
/// in item order.
fn opened(request: &str, lines: &[String]) -> Result<Vec<String>, String> {
    let mut items = request.lines();
    let head = items.next().unwrap_or_default();
    let placed: Vec<&str> = match head.split('|').next() {
        Some("place") => vec![head],
        Some("batch") => items.collect(),
        _ => Vec::new(),
    };
    let mut events = Vec::new();
    for line in lines.iter().filter(|l| l.contains("|res=ok|")) {
        let Ok(vid) = field(line, "vid") else {
            continue;
        };
        let i: usize = field(line, "i")?.parse().map_err(|_| "an item's index")?;
        let item = placed.get(i).ok_or("an item the request does not hold")?;
        let f = |key| field(item, key);
        events.push(format!(
            "order|cid={}|vid={vid}|sym={}|side={}|st=open|cum=0|px={}|qty={}|po={}|ro={}|seq=0",
            f("cid")?,
            f("sym")?,
            f("side")?,
            f("px")?,
            f("qty")?,
            f("po")?,
            f("ro")?,
        ));
    }
    Ok(events)
}

/// The answer to refresh `body`, its one item as `answer` says.
fn refreshed(body: &str, answer: Answer) -> Result<HttpAnswer, String> {
    let rpc = field(body, "rpc")?;
    let item = match answer {
        Answer::Accept => format!("item|rpc={rpc}|i=0|res=ok"),
        _ => format!("item|rpc={rpc}|i=0|res=rej|code=1002|msg=refused"),
    };
    Ok(HttpAnswer {
        reply: Some(ok(item)),
        push: Vec::new(),
    })
}

/// A 200 response with `body`.
fn ok(body: String) -> HttpReply {
    HttpReply {
        status: 200,
        body: body.into_bytes(),
    }
}

/// No response: the stub holds the connection until the session gives up on it.
fn withheld() -> HttpAnswer {
    HttpAnswer {
        reply: None,
        push: Vec::new(),
    }
}

/// Every refresh accepted.
fn accepted(_before: usize) -> Refresh {
    Refresh::Accept
}

/// None of them.
fn never(_before: usize) -> bool {
    false
}

/// The first of them.
fn first(before: usize) -> bool {
    before == 0
}

/// The dead-man toy's setup answered by `reply`, behind its timer.
fn answered_by(reply: Replier) -> Setup {
    setup_with(order_entry(reply.dead_man(SETTINGS)))
}

/// The dead-man toy as it should be answered.
fn dead_man() -> Setup {
    answered_by(http_side(accepted, never))
}

/// The dead-man toy resyncing over REST: its opening the authentication alone, the resync
/// answered by the router.
fn dead_man_rest() -> Setup {
    setup_with(rest_stub(http_side(accepted, never)))
}

/// The dead-man toy's order entry resyncing over REST, answered by `reply` behind its timer: its
/// opening the authentication alone, the resync answered by the router.
fn rest_stub(reply: Replier) -> OrderEntryStub {
    let mut stub = order_entry(reply.dead_man(SETTINGS));
    stub.point = point_rest;
    stub.opening = vec![authenticated()];
    let resync = |request: &HttpRequest| {
        let query = request.query.as_deref().unwrap_or_default();
        let wm = query.strip_prefix("ts=").unwrap_or_default();
        ok(format!("rsbegin|wm={wm}\nrsend"))
    };
    let resyncs = PathPattern::exact("/resync");
    stub.http = HttpRouter::new().route_fn(Method::GET, resyncs, resync);
    stub
}

/// The dead-man toy resyncing over REST, telling each connection's first refresh answered
/// ([`Twist::TellsRefreshes`]): its opening the authentication and [`TOLD`], which it answers
/// with nothing, so that it ends no epoch before the epoch's first refresh is answered; each
/// refresh answered as `refreshes` says; pointed at the stub by `point`.
fn telling(refreshes: Refreshes, point: fn(&mut VenueConfig, &StubServer)) -> Setup {
    let mut stub = rest_stub(http_side(refreshes, never));
    stub.opening.push(record(TOLD, |_| Ok(Vec::new())));
    stub.point = point;
    setup_with(stub)
}

/// What a refresh's answer pushing a frame sends: the account's mode, normal, which the toy
/// decodes and nothing judges.
const PUSHED: &str = "mode|m=normal";

/// The dead-man toy whose every refresh the venue accepts with [`PUSHED`] sent before its
/// response, its socket through a proxy counting each [`PUSHED`] by the connection it goes on.
fn refreshes_pushing() -> Setup {
    let mut setup = answered_by(http_side(|_| Refresh::Push, never));
    if let Some(stub) = setup.order_entry.as_mut() {
        stub.point = point_counting_pushed;
    }
    setup
}

/// The dead-man toy whose first refresh the venue refuses.
fn refresh_refused() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 0 {
                Refresh::Refuse
            } else {
                Refresh::Accept
            }
        },
        never,
    ))
}

/// The dead-man toy whose second refresh, the reconnect's first in `resync_after_reconnect`,
/// the venue refuses.
fn second_refresh_refused() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 1 {
                Refresh::Refuse
            } else {
                Refresh::Accept
            }
        },
        never,
    ))
}

/// The dead-man toy whose second refresh, the reconnect's first in `resync_after_reconnect`,
/// the venue withholds.
fn second_refresh_withheld() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 1 {
                Refresh::Withhold
            } else {
                Refresh::Accept
            }
        },
        never,
    ))
}

/// The dead-man toy whose every refresh after the first the venue refuses.
fn later_refreshes_refused() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 0 {
                Refresh::Accept
            } else {
                Refresh::Refuse
            }
        },
        never,
    ))
}

/// The dead-man toy whose every refresh after the first the venue withholds.
fn later_refreshes_withheld() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 0 {
                Refresh::Accept
            } else {
                Refresh::Withhold
            }
        },
        never,
    ))
}

/// The dead-man toy whose first refresh the venue withholds.
fn first_refresh_withheld() -> Setup {
    answered_by(http_side(
        |n| {
            if n == 0 {
                Refresh::Withhold
            } else {
                Refresh::Accept
            }
        },
        never,
    ))
}

/// The dead-man toy whose reply fails to answer its second and fourth refreshes, each saying
/// which, and accepts the others: no protection lapses.
fn later_refresh_answers_fail() -> Setup {
    answered_by(http_side(
        |n| match n {
            1 => Refresh::Fail("the second refresh"),
            3 => Refresh::Fail("the fourth refresh"),
            _ => Refresh::Accept,
        },
        never,
    ))
}

/// The dead-man toy whose first command's answer the venue withholds.
fn first_withheld() -> Setup {
    answered_by(http_side(accepted, first))
}

/// The dead-man toy whose reading of what a request carries takes no command for one, leaving
/// each to the setup's router, which has no route for it.
fn commands_not_carried() -> Setup {
    let reply = toy_setup::replier(true).over_http(
        |request| carries(request).filter(|c| *c == Carried::Refresh),
        |request, _| refreshed(&String::from_utf8_lossy(&request.body), Answer::Accept),
    );
    answered_by(reply)
}

/// The dead-man toy with no settings for its timer.
fn no_settings() -> Setup {
    setup_with(order_entry(http_side(accepted, never)))
}

/// The dead-man toy with its settings, answering nothing over HTTP.
fn no_http() -> Setup {
    answered_by(toy_setup::replier(true))
}

/// The dead-man toy, its opening the WebSocket toy's, which answers an arm the dead-man toy
/// never sends.
fn opening_refused() -> Setup {
    let mut stub = order_entry(http_side(accepted, never).dead_man(SETTINGS));
    stub.opening = toy_setup::order_entry().opening;
    setup_with(stub)
}

/// The dead-man toy whose reply cannot answer a refresh.
fn refresh_unanswerable() -> Setup {
    let reply = toy_setup::replier(true).over_http(carries, |request, _| {
        let refresh = request.body.starts_with(b"deadman|");
        Err(if refresh { "no refresh" } else { "no command" }.into())
    });
    answered_by(reply)
}

/// The dead-man toy whose reply cannot answer a command.
fn command_unanswerable() -> Setup {
    let reply = toy_setup::replier(true).over_http(carries, |request, _| {
        if request.body.starts_with(b"deadman|") {
            return refreshed(&String::from_utf8_lossy(&request.body), Answer::Accept);
        }
        panic!("a reply that cannot answer a command")
    });
    answered_by(reply)
}

/// The dead-man toy whose reading of what a request carries panics on a command.
fn carries_panics() -> Setup {
    let reply = toy_setup::replier(true).over_http(
        |request| match carries(request) {
            Some(Carried::Command) => panic!("cannot tell a command"),
            other => other,
        },
        |request, _| refreshed(&String::from_utf8_lossy(&request.body), Answer::Accept),
    );
    answered_by(reply)
}

/// The WebSocket toy, which has no dead-man timer, with settings for one.
fn settings_without_a_timer() -> Setup {
    let mut stub = toy_setup::order_entry();
    stub.reply = stub.reply.dead_man(SETTINGS);
    setup_with(stub)
}

/// The dead-man toy as it should be answered, through `point` instead of straight to the stub.
fn through(point: fn(&mut VenueConfig, &StubServer)) -> Setup {
    let mut setup = dead_man();
    if let Some(stub) = setup.order_entry.as_mut() {
        stub.point = point;
    }
    setup
}

/// Through a proxy holding back each placement's `Open` event by [`LATE`].
fn opens_late() -> Setup {
    through(point_holding_opens)
}

/// Through a proxy holding back the reconnect's resync by [`LATER`].
fn reconnect_resync_late() -> Setup {
    through(point_holding_reconnect_resync)
}

/// Through a proxy holding back the reconnect's authentication answer by [`LATE`].
fn reconnect_auth_late() -> Setup {
    through(point_holding_reconnect_auth)
}

/// Through a proxy holding back the first placement's request by [`LATE`].
fn first_place_late() -> Setup {
    through(point_holding_first_place)
}

/// Through a proxy holding back the answers to the second, third and fourth refreshes by
/// [`LATE`].
fn refresh_answers_late() -> Setup {
    through(point_answering_refreshes_late)
}

/// Through a proxy holding back the requests of the second, third and fourth refreshes by
/// [`LATE`], once the stub has accepted their connections.
fn refresh_requests_late() -> Setup {
    through(point_forwarding_refreshes_late)
}

/// Through a proxy holding back the requests of the second, third and fourth refreshes by
/// [`LATE`] before it connects them to the stub.
fn refresh_requests_before_the_stub_late() -> Setup {
    through(point_connecting_refreshes_late)
}

/// Through a proxy holding back the answer to the second refresh by [`PAST_WATCHDOG`].
fn refresh_answer_past_the_watchdog() -> Setup {
    through(point_answering_a_refresh_past_the_watchdog)
}

/// The dead-man toy resyncing over REST, through a proxy holding back each resync's answer by
/// [`LATE`].
fn rest_resyncs_late() -> Setup {
    let mut setup = dead_man_rest();
    if let Some(stub) = setup.order_entry.as_mut() {
        stub.point = point_rest_answering_late;
    }
    setup
}

/// Through a proxy holding back each placement's answer by [`LATER`].
fn placement_answers_later() -> Setup {
    through(point_answering_placements_later)
}

/// Telling its refreshes, through proxies holding back each resync's answer by [`LATE`] and the
/// reconnect's first refresh by [`LATER`] before it connects it to the stub.
fn ended_request_given_back() -> Setup {
    telling(accepted, point_ended_request_given_back)
}

/// Telling its refreshes, the one the toy posts again withheld, through a proxy holding back
/// the placement until the stub has withheld it and the reconnect's first refresh by [`LATER`]
/// before it connects it to the stub.
fn withheld_across_the_end() -> Setup {
    telling(again_withheld, point_withheld_across_the_end)
}

/// How many refreshes posted again the venue of [`withheld_across_the_end`] withheld, over every
/// run, each counted as the stub takes it.
static AGAIN_WITHHELD: AtomicUsize = AtomicUsize::new(0);

/// The second refresh the stub takes, the one the toy posts again, withheld and counted in
/// [`AGAIN_WITHHELD`]; every other accepted.
fn again_withheld(before: usize) -> Refresh {
    if before != 1 {
        return Refresh::Accept;
    }
    AGAIN_WITHHELD.fetch_add(1, Ordering::SeqCst);
    Refresh::Withhold
}

/// Points the toy at the stub with its socket through a proxy holding back each `Open` event.
fn point_holding_opens(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let open = |_conn: usize, text: &[u8]| {
        let held = text.starts_with(b"order|") && contains(text, b"|st=open|");
        held.then_some(LATE)
    };
    socket_through_proxy(cfg, stub, open);
}

/// Points the toy at the stub with its socket through a proxy holding back the resync the stub
/// answers on the second connection.
fn point_holding_reconnect_resync(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let resync =
        |conn: usize, text: &[u8]| (conn == 1 && text.starts_with(b"rsbegin|")).then_some(LATER);
    socket_through_proxy(cfg, stub, resync);
}

/// Points the toy at the stub with its socket through a proxy holding back the authentication
/// answer the stub gives on the second connection.
fn point_holding_reconnect_auth(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let auth = |conn: usize, text: &[u8]| (conn == 1 && text.starts_with(b"auth|")).then_some(LATE);
    socket_through_proxy(cfg, stub, auth);
}

/// How many [`PUSHED`] frames the proxy of [`refreshes_pushing`] forwarded on each connection,
/// from 0, the last counting every later one.
static PUSHED_ON: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];

/// Points the toy at the stub with its socket through a proxy counting each [`PUSHED`] frame by
/// the connection it goes on, holding nothing back.
fn point_counting_pushed(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let count = |conn: usize, text: &[u8]| {
        if text == PUSHED.as_bytes() {
            PUSHED_ON[conn.min(2)].fetch_add(1, Ordering::SeqCst);
        }
        None
    };
    socket_through_proxy(cfg, stub, count);
}

/// What a socket proxy holds back, and by how long: by the connection (from 0) and the text
/// frame the stub sends on it.
type Hold = fn(usize, &[u8]) -> Option<Duration>;

/// Points the toy's socket at a proxy in front of the stub's that forwards every byte at once,
/// but for each text frame `hold` holds back, which it forwards that long after it read it, in
/// order: what follows that frame waits behind it.
fn socket_through_proxy(cfg: &mut VenueConfig, stub: &StubServer, hold: Hold) {
    let url = stub.ws_url("");
    let upstream: SocketAddr = url.trim_start_matches("ws://").parse().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    thread::spawn(move || {
        for (conn, client) in listener.incoming().enumerate() {
            let Ok(client) = client else { return };
            let Ok(server) = TcpStream::connect(upstream) else {
                return;
            };
            socket_proxy(conn, client, server, hold);
        }
    });
    cfg.insert(toy::EXEC_URL_KEY, &format!("ws://{at}/exec"));
}

/// Forwards `client`'s bytes to `server` as they come, and `server`'s to `client` frame by
/// frame, holding back what `hold` says.
fn socket_proxy(conn: usize, client: TcpStream, server: TcpStream, hold: Hold) {
    let (mut up_from, mut up_to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    thread::spawn(move || {
        let _ = io::copy(&mut up_from, &mut up_to);
        let _ = up_to.shutdown(Shutdown::Write);
    });
    thread::spawn(move || {
        let mut down_to = client;
        let mut from = BufReader::new(server);
        let _ = forward_down(conn, &mut from, &mut down_to, hold);
        let _ = down_to.shutdown(Shutdown::Both);
    });
}

/// Forwards the stub's side of socket connection `conn` from `from` to `to`: the upgrade's
/// response as it is, then each frame whole, holding back what `hold` says.
fn forward_down(
    conn: usize,
    from: &mut BufReader<TcpStream>,
    to: &mut TcpStream,
    hold: Hold,
) -> io::Result<()> {
    // The upgrade's response head, as it is.
    let mut line = Vec::new();
    loop {
        line.clear();
        if from.read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        to.write_all(&line)?;
        if line == b"\r\n" {
            break;
        }
    }
    // Then each frame whole: the stub's are unmasked.
    loop {
        let mut head = [0u8; 2];
        from.read_exact(&mut head)?;
        let mut raw = head.to_vec();
        let len = match head[1] & 0x7f {
            126 => {
                let mut ext = [0u8; 2];
                from.read_exact(&mut ext)?;
                raw.extend_from_slice(&ext);
                u64::from(u16::from_be_bytes(ext))
            }
            127 => {
                let mut ext = [0u8; 8];
                from.read_exact(&mut ext)?;
                raw.extend_from_slice(&ext);
                u64::from_be_bytes(ext)
            }
            n => u64::from(n),
        };
        let mut payload = vec![0u8; usize::try_from(len).unwrap()];
        from.read_exact(&mut payload)?;
        let text = head[0] & 0x0f == 1;
        if let Some(late) = hold(conn, &payload).filter(|_| text) {
            thread::sleep(late);
        }
        raw.extend_from_slice(&payload);
        to.write_all(&raw)?;
    }
}

/// Whether `bytes` holds `needle`.
fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|w| w == needle)
}

/// Points the toy at the stub with the base it posts under through a proxy that forwards each
/// request at once, but for the first placement's, which it connects to the stub only [`LATE`]
/// after it read it: every request after it reaches the stub first unless the check waits for
/// it.
fn point_holding_first_place(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let held = AtomicBool::new(false);
    let hold = move |read: &[u8]| {
        let mut late = Held::default();
        if contains(read, b"\r\n\r\nplace|") && !held.swap(true, Ordering::SeqCst) {
            late.connecting = LATE;
        }
        late
    };
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// How many refresh answers the proxy of [`refresh_answers_late`] held back, over every run.
static REFRESH_ANSWERS_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many refresh requests the proxy of [`refresh_requests_late`] held back, over every run.
static REFRESH_REQUESTS_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many resync answers the proxy of [`rest_resyncs_late`] held back, over every run.
static RESYNC_ANSWERS_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many refresh requests the proxy of [`refresh_requests_before_the_stub_late`] held back,
/// over every run.
static REFRESH_CONNECTS_HELD: AtomicUsize = AtomicUsize::new(0);

/// Points the toy at the stub with the base it posts under through a proxy holding back the
/// answers to the second, third and fourth refreshes by [`LATE`] once it forwarded them.
fn point_answering_refreshes_late(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let late = Held {
        answering: LATE,
        ..Held::default()
    };
    let hold = later_refreshes(late, &REFRESH_ANSWERS_HELD);
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// Points the toy at the stub with the base it posts under through a proxy holding back the
/// requests of the second, third and fourth refreshes by [`LATE`] once it connected them to the
/// stub.
fn point_forwarding_refreshes_late(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let late = Held {
        forwarding: LATE,
        ..Held::default()
    };
    let hold = later_refreshes(late, &REFRESH_REQUESTS_HELD);
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// Points the toy at the stub with the base it posts under through a proxy holding back the
/// requests of the second, third and fourth refreshes by [`LATE`] before it connects them to the
/// stub, which sees nothing of them meanwhile.
fn point_connecting_refreshes_late(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let late = Held {
        connecting: LATE,
        ..Held::default()
    };
    let hold = later_refreshes(late, &REFRESH_CONNECTS_HELD);
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// Points the toy at the stub with the base it posts under through a proxy holding back the
/// answer to the second refresh by [`PAST_WATCHDOG`] once it forwarded it.
fn point_answering_a_refresh_past_the_watchdog(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let refreshes = AtomicUsize::new(0);
    let hold = move |read: &[u8]| {
        let mut held = Held::default();
        if refresh(read) && refreshes.fetch_add(1, Ordering::SeqCst) == 1 {
            held.answering = PAST_WATCHDOG;
        }
        held
    };
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// Points the toy at the stub, its resync over REST, with its REST base through a proxy holding
/// back each resync's answer by [`LATE`] once it forwarded it.
fn point_rest_answering_late(cfg: &mut VenueConfig, stub: &StubServer) {
    point_rest(cfg, stub);
    let hold = |read: &[u8]| {
        let mut held = Held::default();
        if read.starts_with(b"GET /resync") {
            RESYNC_ANSWERS_HELD.fetch_add(1, Ordering::SeqCst);
            held.answering = LATE;
        }
        held
    };
    http_through_proxy(cfg, stub, toy::REST_URL_KEY, hold);
}

/// How many placement answers the proxy of [`placement_answers_later`] held back, over every run.
static PLACEMENT_ANSWERS_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many reconnect refreshes the proxy of [`ended_request_given_back`] held back, over every
/// run.
static GIVEN_BACK_REFRESHES_HELD: AtomicUsize = AtomicUsize::new(0);

/// How many reconnect refreshes the proxy of [`withheld_across_the_end`] held back, over every
/// run.
static ACROSS_THE_END_REFRESHES_HELD: AtomicUsize = AtomicUsize::new(0);

/// Points the toy at the stub with the base it posts under through a proxy holding back the
/// answer to each placement by [`LATER`] once it forwarded it.
fn point_answering_placements_later(cfg: &mut VenueConfig, stub: &StubServer) {
    point(cfg, stub);
    let hold = |read: &[u8]| {
        let mut held = Held::default();
        if contains(read, b"\r\n\r\nplace|") {
            PLACEMENT_ANSWERS_HELD.fetch_add(1, Ordering::SeqCst);
            held.answering = LATER;
        }
        held
    };
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// Points the toy at the stub, its resync over REST, through two proxies: one holding back each
/// resync's answer by [`LATE`] once it forwarded it, so the reconnect's first refresh comes only
/// once the check has looked at the session's places after the clock's first step, and one
/// holding back that refresh, the second, by [`LATER`] before it connects it to the stub.
fn point_ended_request_given_back(cfg: &mut VenueConfig, stub: &StubServer) {
    point_rest(cfg, stub);
    let resyncs = |read: &[u8]| {
        let mut held = Held::default();
        if read.starts_with(b"GET /resync") {
            held.answering = LATE;
        }
        held
    };
    http_through_proxy(cfg, stub, toy::REST_URL_KEY, resyncs);
    let late = nth_refresh_later(1, &GIVEN_BACK_REFRESHES_HELD);
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, late);
}

/// Points the toy at the stub, its resync over REST, through a proxy that connects the placement
/// to the stub only once the stub has taken the refresh the toy posts again and withheld its
/// answer, so the first epoch ends with it withheld, and holds back the reconnect's first
/// refresh, the third request it reads as a refresh, by [`LATER`] before it connects it.
fn point_withheld_across_the_end(cfg: &mut VenueConfig, stub: &StubServer) {
    point_rest(cfg, stub);
    let before = AGAIN_WITHHELD.load(Ordering::SeqCst);
    let late = nth_refresh_later(2, &ACROSS_THE_END_REFRESHES_HELD);
    let hold = move |read: &[u8]| {
        if contains(read, b"\r\n\r\nplace|") {
            // Bounded, so a toy that never posts it fails the test rather than hanging it.
            let give_up = Instant::now() + Duration::from_secs(10);
            while AGAIN_WITHHELD.load(Ordering::SeqCst) == before && Instant::now() < give_up {
                thread::sleep(Duration::from_millis(1));
            }
        }
        late(read)
    };
    http_through_proxy(cfg, stub, ORDERS_URL_KEY, hold);
}

/// [`LATER`] before connecting for the refresh a proxy reads `n`th, from 0, counted in `count`,
/// and nothing held for any other request.
fn nth_refresh_later(
    n: usize,
    count: &'static AtomicUsize,
) -> impl Fn(&[u8]) -> Held + Send + Sync + 'static {
    let refreshes = AtomicUsize::new(0);
    move |read| {
        if !refresh(read) || refreshes.fetch_add(1, Ordering::SeqCst) != n {
            return Held::default();
        }
        count.fetch_add(1, Ordering::SeqCst);
        Held {
            connecting: LATER,
            ..Held::default()
        }
    }
}

/// Whether the request read so far is a dead-man refresh.
fn refresh(read: &[u8]) -> bool {
    contains(read, b"\r\n\r\ndeadman|")
}

/// `held` for the second, third and fourth refreshes a proxy reads, each counted in `count`, and
/// nothing held for any other request: three refreshes in a row unanswered by their deadlines
/// leave the first one's protection to lapse.
fn later_refreshes(
    held: Held,
    count: &'static AtomicUsize,
) -> impl Fn(&[u8]) -> Held + Send + Sync + 'static {
    let refreshes = AtomicUsize::new(0);
    move |read| {
        if !refresh(read) || !(1..=3).contains(&refreshes.fetch_add(1, Ordering::SeqCst)) {
            return Held::default();
        }
        count.fetch_add(1, Ordering::SeqCst);
        held
    }
}

/// What a request proxy holds back of one request, by the wall clock.
#[derive(Copy, Clone, Default)]
struct Held {
    /// Before it connects to the stub, which sees nothing of the request meanwhile.
    connecting: Duration,
    /// Once connected, before it forwards the request: the stub has accepted the connection and
    /// read nothing of it.
    forwarding: Duration,
    /// Once it forwarded the request, before it forwards the response back: the stub has
    /// answered, and the session read nothing of the answer.
    answering: Duration,
}

/// Points the configuration's `key` at a proxy in front of the stub's HTTP endpoint that
/// forwards each request and its response, holding back of each what `hold` says by what it read
/// of the request: its head and the start of its body.
fn http_through_proxy(
    cfg: &mut VenueConfig,
    stub: &StubServer,
    key: &str,
    hold: impl Fn(&[u8]) -> Held + Send + Sync + 'static,
) {
    let url = stub.http_url("");
    let upstream: SocketAddr = url.trim_start_matches("http://").parse().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let hold = Arc::new(hold);
    thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(client) = client else { return };
            let hold = hold.clone();
            thread::spawn(move || request_proxy(client, upstream, &*hold));
        }
    });
    cfg.insert(key, &format!("http://{at}"));
}

/// Whether `read` holds a request's head and enough of its body to tell what it is: its first
/// eight bytes, or all of it where it is shorter.
fn told(read: &[u8]) -> bool {
    let Some(at) = read.windows(4).position(|w| w == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&read[..at]).to_ascii_lowercase();
    let length = head.lines().find_map(|l| l.strip_prefix("content-length:"));
    let length: usize = length.and_then(|l| l.trim().parse().ok()).unwrap_or(0);
    read.len() >= at + 4 + length.min(b"deadman|".len())
}

/// Forwards one request from `client` to `upstream`, and its response back, holding back what
/// `hold` says of it once read.
fn request_proxy(mut client: TcpStream, upstream: SocketAddr, hold: &dyn Fn(&[u8]) -> Held) {
    let mut read = Vec::new();
    let mut chunk = [0u8; 4096];
    while !told(&read) {
        match client.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => read.extend_from_slice(&chunk[..n]),
        }
    }
    let held = hold(&read);
    thread::sleep(held.connecting);
    let Ok(mut server) = TcpStream::connect(upstream) else {
        return;
    };
    thread::sleep(held.forwarding);
    if server.write_all(&read).is_err() {
        return;
    }
    let (mut up_from, mut up_to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    thread::spawn(move || {
        let _ = io::copy(&mut up_from, &mut up_to);
        let _ = up_to.shutdown(Shutdown::Write);
    });
    thread::sleep(held.answering);
    let _ = io::copy(&mut server, &mut client);
    let _ = client.shutdown(Shutdown::Both);
}

/// `check` run on `toy` under `setup`.
fn run_on(
    toy: &'static DeadManToy,
    check: Check,
    setup: fn() -> Setup,
) -> Result<Verdict, Failure> {
    let subject = Subject::new(toy, FIXTURES, setup).unwrap();
    check(&subject)
}

/// `check` run on the dead-man toy under `setup`.
fn run(check: Check, setup: fn() -> Setup) -> Result<Verdict, Failure> {
    run_on(&TOY, check, setup)
}

/// What `check` probed on `toy` under `setup`, which must pass.
fn probed_on(toy: &'static DeadManToy, check: Check, setup: fn() -> Setup) -> Vec<String> {
    match run_on(toy, check, setup) {
        Ok(Verdict::Passed { probed, .. }) => probed,
        other => panic!("{other:?}"),
    }
}

/// How `check` failed on `toy` under `setup`: each breach's subject and text.
fn failed_on(
    toy: &'static DeadManToy,
    check: Check,
    setup: fn() -> Setup,
) -> Vec<(String, String)> {
    match run_on(toy, check, setup) {
        Err(failure) => failure
            .breaches
            .iter()
            .map(|b| (b.capability.clone(), b.what.clone()))
            .collect(),
        other => panic!("{other:?}"),
    }
}

/// How `check` failed on the dead-man toy under `setup`.
fn failed(check: Check, setup: fn() -> Setup) -> Vec<(String, String)> {
    failed_on(&TOY, check, setup)
}

/// The lines every check probes on the dead-man toy.
fn passes_every_check(setup: fn() -> Setup) {
    passes_every_check_on(&TOY, setup);
}

/// The lines every check probes on `toy`, whatever its timer covers.
fn passes_every_check_on(toy: &'static DeadManToy, setup: fn() -> Setup) {
    let probed = |check, setup| probed_on(toy, check, setup);
    assert_eq!(
        probed(suite::amend_ack, setup),
        [
            "AmendCaps.ack is ReplacedEvent: an accepted amend surfaced as OrderUpdate Amended",
            "AmendCaps.keeps_venue_id is false: the update named the new venue id",
        ]
    );
    assert_eq!(
        probed(suite::mixed_batch, setup),
        [
            "Batch: an item accepted is Accepted",
            "Batch: an item rejected is Rejected",
            "Batch: an item unanswered is Unknown in the reply, once",
        ]
    );
    assert_eq!(
        probed(suite::unknown_on_timeout, setup),
        ["a request unanswered is Unknown at its deadline, once, and never written again"]
    );
    assert_eq!(
        probed(suite::resync_after_reconnect, setup),
        ["a reconnect after an accepted placement led to a resync, and nothing was re-placed"]
    );
    assert_eq!(
        probed(suite::two_phase_ack, setup),
        ["AckModel is SinglePhase: no provisional acceptance appeared"]
    );
    let coverage = probed(suite::reject_coverage, setup);
    assert_eq!(coverage.len(), 13, "{coverage:#?}");
}

/// The one breach `breaches` holds: a failed or lapsed refresh's, ended with `cause` on `epoch`.
fn one_refresh_breach(name: &str, breaches: &[(String, String)], epoch: u32, cause: &str) {
    assert_eq!(breaches.len(), 1, "{name}: {breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, REFRESH, "{name}");
    let ended = format!("connection 0's epoch {epoch} ended with {cause}");
    assert!(what.contains(&ended), "{name}: {what}");
    // What the session reported, the reply one cause among others.
    assert!(what.contains("one possible cause"), "{name}: {what}");
}

#[test]
fn the_dead_man_toy_over_http_passes_every_order_entry_check() {
    passes_every_check(dead_man);
}

#[test]
fn the_dead_man_toy_over_http_resyncing_over_rest_passes_every_order_entry_check() {
    passes_every_check(dead_man_rest);
}

/// Decision 0196: the account's one timer kept by one refresh, under a lease of the check's own.
#[test]
fn the_account_wide_dead_man_toy_passes_every_order_entry_check() {
    passes_every_check_on(&ACCOUNT, dead_man);
    passes_every_check_on(&ACCOUNT, dead_man_rest);
}

/// Decision 0196 item 2: the checks that read the codec alone pass on either scope, each refusing
/// a refresh of the timer its venue lacks.
#[test]
fn the_dead_man_toy_of_either_scope_passes_the_checks_that_read_its_codec_alone() {
    for (toy, lacks) in [
        (&TOY, "has no dead-man timer of the account (refresh)"),
        (&ACCOUNT, "has no dead-man timer of an instrument (refresh)"),
    ] {
        let probed = probed_on(toy, suite::caps_truthful, dead_man);
        for name in [
            &format!("OrderCaps.cancel_on_disconnect {lacks}"),
            "control: dead-man timer (refresh at min_ttl)",
            "control: dead-man timer (refresh at max_ttl)",
        ] {
            assert!(probed.iter().any(|p| p == name), "{name}: {probed:?}");
        }
        let contained = run_on(toy, suite::commands_selfcontained, dead_man);
        assert!(
            matches!(contained, Ok(Verdict::Passed { .. })),
            "{contained:?}"
        );
    }
}

#[test]
fn a_first_refresh_refused_fails_every_order_entry_check_naming_the_epoch_it_ended() {
    for (name, check) in CHECKS {
        let started = Instant::now();
        let breaches = failed(check, refresh_refused);
        // As the session ends the epoch, not at the watchdog.
        let took = started.elapsed();
        assert!(took < FAST, "{name}: {took:?}, not at once");
        one_refresh_breach(name, &breaches, 0, "EndCause::ArmFailed");
        let what = &breaches[0].1;
        assert!(
            what.contains("refused, went unanswered by its deadline, or was not sent"),
            "{name}: {what}"
        );
    }
}

#[test]
fn the_reconnects_first_refresh_refused_or_withheld_fails_resync_after_reconnect() {
    for setup in [second_refresh_refused, second_refresh_withheld] {
        let breaches = failed(suite::resync_after_reconnect, setup);
        one_refresh_breach(
            "resync_after_reconnect",
            &breaches,
            1,
            "EndCause::ArmFailed",
        );
    }
}

#[test]
fn refreshes_refused_after_the_first_fail_each_check_whose_epoch_they_end() {
    // The checks that move the clock past the protection the first refresh gave, and the one
    // whose reconnect's first refresh is the second.
    for (name, check) in CHECKS {
        let ended = match name {
            "mixed_batch" | "unknown_on_timeout" => Some((0, "EndCause::DeadManLapsed")),
            "resync_after_reconnect" => Some((1, "EndCause::ArmFailed")),
            _ => None,
        };
        match (run(check, later_refreshes_refused), ended) {
            (Err(failure), Some((epoch, cause))) => {
                let breaches: Vec<(String, String)> = failure
                    .breaches
                    .into_iter()
                    .map(|b| (b.capability, b.what))
                    .collect();
                one_refresh_breach(name, &breaches, epoch, cause);
            }
            (Ok(Verdict::Passed { .. }), None) => {}
            (other, _) => panic!("{name}: {other:?}"),
        }
    }
}

#[test]
fn a_later_refresh_refused_or_withheld_with_one_accepted_after_it_in_time_fails_nothing() {
    // The second refresh, 20 s in, refused or left unanswered by its deadline; the third, 40 s
    // in, accepted before the protection the first gave runs out, 60 s in.
    for setup in [second_refresh_refused, second_refresh_withheld] {
        for check in [suite::mixed_batch, suite::unknown_on_timeout] {
            let passed = run(check, setup);
            assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
        }
    }
}

#[test]
fn refreshes_withheld_after_the_first_fail_each_check_whose_epoch_they_end() {
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        let breaches = failed(check, later_refreshes_withheld);
        one_refresh_breach("withheld", &breaches, 0, "EndCause::DeadManLapsed");
    }
}

#[test]
fn a_first_refresh_withheld_fails_every_order_entry_check_at_once_naming_it() {
    for (name, check) in CHECKS {
        let started = Instant::now();
        let breaches = failed(check, first_refresh_withheld);
        let took = started.elapsed();
        assert!(took < FAST, "{name}: {took:?}, not at once");
        assert_eq!(breaches.len(), 1, "{name}: {breaches:#?}");
        let (on, what) = &breaches[0];
        assert_eq!(on, "OrderEntryStub.reply", "{name}");
        assert!(
            what.contains("withheld its answer to a dead-man refresh")
                && what.contains("on connection 0"),
            "{name}: {what}"
        );
    }
}

#[test]
fn a_refresh_answer_failing_once_the_plan_has_played_fails_the_check_with_the_first_failure() {
    let breaches = failed(suite::mixed_batch, later_refresh_answers_fail);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "OrderEntryStub");
    assert!(
        what.contains("the stub's script stopped: the answer to a refresh failed: the second"),
        "{what}"
    );
    assert!(!what.contains("fourth"), "{what}");
}

#[test]
fn a_first_command_withheld_breaches_each_check_that_needs_its_answer() {
    let mut breached = Vec::new();
    for (name, check) in CHECKS {
        match run(check, first_withheld) {
            Err(failure) => breached.push((name, failure.breaches)),
            Ok(Verdict::Passed { .. }) => {}
            other => panic!("{name}: {other:?}"),
        }
    }
    let names: Vec<&str> = breached.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names,
        [
            "amend_ack",
            "mixed_batch",
            "resync_after_reconnect",
            "two_phase_ack",
            "reject_coverage",
        ],
        "{breached:#?}"
    );
    // Each names the withheld answer's request, reported with no outcome, or only Unknown at
    // its deadline where its answer was due, under the capability that reports it;
    // reject_coverage names the code of the placement whose answer was withheld, the table's
    // first.
    let named = [
        (
            "ExecCodec::on_frame",
            "the placement the stub accepted was reported []",
        ),
        (
            "OrderCaps.batch_place",
            "item 0, which the stub accepted, was reported []",
        ),
        (
            "ExecCodec::on_frame",
            "the placement the stub accepted was reported [(None, Unknown)]",
        ),
        (
            "OrderCaps.ack",
            "the placement the stub accepted was reported []",
        ),
        (
            "ExecCodec::on_frame",
            "the placement the stub refused under code 1001 was reported []",
        ),
    ];
    for ((name, breaches), (on, what)) in breached.iter().zip(named) {
        let found = breaches
            .iter()
            .any(|b| b.capability == on && b.what.starts_with(what));
        assert!(found, "{name}: {breaches:#?}");
    }
}

#[test]
fn a_dead_man_setup_without_the_timers_settings_fails_each_order_entry_check_saying_so() {
    for (name, check) in CHECKS {
        let breaches = failed(check, no_settings);
        assert_eq!(breaches.len(), 1, "{name}: {breaches:#?}");
        let (on, what) = &breaches[0];
        assert_eq!(on, "OrderEntryStub.reply", "{name}");
        assert!(
            what.contains("states no dead-man settings") && what.contains("Replier::dead_man"),
            "{name}: {what}"
        );
    }
}

#[test]
fn a_dead_man_setup_answering_nothing_over_http_fails_saying_it_is_the_kits_limit() {
    let breaches = failed(suite::two_phase_ack, no_http);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "OrderEntryStub.reply");
    assert!(what.contains("answers nothing over HTTP"), "{what}");
    assert!(what.contains("a limit of the kit"), "{what}");
    assert!(!what.contains("0181"), "{what}");
}

#[test]
fn an_opening_answer_refused_over_http_stops_the_stub() {
    let breaches = failed(suite::two_phase_ack, opening_refused);
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("the stub's script stopped")
            && what.contains("expected cod, read resync")),
        "{breaches:#?}"
    );
}

#[test]
fn a_reply_that_cannot_answer_a_refresh_stops_the_stub_and_no_place_is_taken() {
    let breaches = failed(suite::two_phase_ack, refresh_unanswerable);
    assert!(
        breaches
            .iter()
            .any(|(on, what)| on == "OrderEntryStub.opening"
                && what.contains("first dead-man refresh was never answered")),
        "{breaches:#?}"
    );
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("the answer to a refresh failed: no refresh")),
        "{breaches:#?}"
    );
}

#[test]
fn a_reply_that_cannot_answer_a_command_stops_the_stub() {
    let breaches = failed(suite::two_phase_ack, command_unanswerable);
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("the answer to command 1 failed: panicked")),
        "{breaches:#?}"
    );
}

#[test]
fn a_reading_of_what_a_request_carries_that_panics_stops_the_stub() {
    let breaches = failed(suite::two_phase_ack, carries_panics);
    assert!(
        breaches.iter().any(|(on, what)| on == "OrderEntryStub"
            && what.contains("telling what an HTTP request carries panicked")),
        "{breaches:#?}"
    );
}

#[test]
fn a_placement_posted_again_on_a_reconnect_is_counted_written_twice() {
    static REPLACES: DeadManToy = DeadManToy {
        twist: Twist::ReplacesOnReconnect,
        scope: DeadManScope::Instrument,
    };
    let breaches = failed_on(&REPLACES, suite::resync_after_reconnect, dead_man);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "ExecCodec: nothing re-placed");
    assert!(what.contains("written 2 times"), "{what}");
}

#[test]
fn an_amend_posted_again_is_counted_unasked() {
    static RESENDS: DeadManToy = DeadManToy {
        twist: Twist::ResendsAmend,
        scope: DeadManScope::Instrument,
    };
    let breaches = failed_on(&RESENDS, suite::amend_ack, dead_man);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "ExecCodec: never resent");
    assert!(
        what.starts_with("1 frame(s) the check never asked for"),
        "{what}"
    );
}

#[test]
fn a_resync_made_up_on_a_reconnect_is_not_taken_for_one() {
    static STRAYS: DeadManToy = DeadManToy {
        twist: Twist::StrayResyncPairOnReconnect,
        scope: DeadManScope::Instrument,
    };
    let breaches = failed_on(&STRAYS, suite::resync_after_reconnect, dead_man);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "ExecCodec::resync");
    assert!(what.contains("no resync ended"), "{what}");
}

#[test]
fn the_stub_takes_the_checks_commands_in_the_order_sent_however_late_the_first_reaches_it() {
    let passed = run(suite::reject_coverage, first_place_late);
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
}

/// Runs `check` under `setup`, which must pass, and says how many requests its proxy held back,
/// as `count` counts them.
fn passes_holding(check: Check, setup: fn() -> Setup, count: &AtomicUsize) -> usize {
    passes_holding_on(&TOY, check, setup, count)
}

/// Runs `check` on `toy` under `setup`, which must pass, and says how many requests its proxy
/// held back, as `count` counts them.
fn passes_holding_on(
    toy: &'static DeadManToy,
    check: Check,
    setup: fn() -> Setup,
    count: &AtomicUsize,
) -> usize {
    let before = count.load(Ordering::SeqCst);
    let passed = run_on(toy, check, setup);
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
    count.load(Ordering::SeqCst) - before
}

#[test]
fn refresh_answers_late_by_the_wall_clock_are_read_before_the_clock_moves_on() {
    // Without the wait, the three refreshes after the first go unanswered by their deadlines, and
    // the protection the first gave lapses (EndCause::DeadManLapsed).
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        let held = passes_holding(check, refresh_answers_late, &REFRESH_ANSWERS_HELD);
        assert_eq!(held, 3);
    }
}

#[test]
fn refresh_requests_late_once_accepted_are_waited_for_before_the_clock_moves_on() {
    // The stub has accepted each connection, and not read the request on it yet.
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        let held = passes_holding(check, refresh_requests_late, &REFRESH_REQUESTS_HELD);
        assert_eq!(held, 3);
    }
}

#[test]
fn refresh_requests_late_before_the_stub_accepts_them_are_waited_for_before_the_clock_moves_on() {
    // The stub sees nothing of each meanwhile, while the session holds it in flight. Without the
    // wait for what the session holds, the three refreshes after the first go unanswered by their
    // deadlines and the protection the first gave lapses (EndCause::DeadManLapsed); and in
    // resync_after_reconnect, where the second is the reconnect's first, the reconnect's epoch
    // ends EndCause::ArmFailed.
    let late = refresh_requests_before_the_stub_late;
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        assert_eq!(passes_holding(check, late, &REFRESH_CONNECTS_HELD), 3);
    }
    let reconnect = suite::resync_after_reconnect;
    assert_eq!(passes_holding(reconnect, late, &REFRESH_CONNECTS_HELD), 1);
}

#[test]
fn resync_answers_over_rest_late_are_read_before_the_clock_moves_on() {
    // Without the wait, the reconnect's resync goes unanswered by its deadline, again and again,
    // as the check moves the clock on before it counts what the reconnect brought.
    let held = passes_holding(
        suite::resync_after_reconnect,
        rest_resyncs_late,
        &RESYNC_ANSWERS_HELD,
    );
    assert!(held >= 2, "{held}");
}

#[test]
fn a_refresh_answer_unread_past_the_watchdog_fails_the_check_naming_it_without_hanging() {
    let started = Instant::now();
    let outcome = suite::with_watchdog(SHORT_WATCHDOG, || {
        run(suite::unknown_on_timeout, refresh_answer_past_the_watchdog)
    });
    let took = started.elapsed();
    assert!(took < UNHUNG, "{took:?}");
    let Err(failure) = outcome else {
        panic!("{outcome:?}");
    };
    // Named by what it is and the connection the stub took it on, beside what the session held.
    let named = "the session still held 1 beside any of an ended connection epoch, the stub \
                 withholding its answer to 0 of this epoch and having this on its way: a dead-man \
                 refresh the stub took on connection 0.";
    let stalled = failure
        .breaches
        .iter()
        .any(|b| b.capability == "OrderEntryStub" && b.what.contains(named));
    assert!(stalled, "{:#?}", failure.breaches);
}

/// The dead-man toy writing a request of its own in a frame once the opening is answered.
static FRAMING: DeadManToy = DeadManToy {
    twist: Twist::FramesARequest,
    scope: DeadManScope::Instrument,
};

#[test]
fn a_request_written_in_a_frame_after_the_opening_fails_the_check_naming_it_without_hanging() {
    let started = Instant::now();
    let outcome = suite::with_watchdog(SHORT_WATCHDOG, || {
        run_on(&FRAMING, suite::mixed_batch, dead_man)
    });
    let took = started.elapsed();
    assert!(took < UNHUNG, "{took:?}");
    let Err(failure) = outcome else {
        panic!("{outcome:?}");
    };
    let breaches = &failure.breaches;
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    assert_eq!(breaches[0].capability, "OrderEntryStub");
    // The session holds it in flight, and the stub has nothing on its way.
    let what = &breaches[0].what;
    let held = "the session still held 1 beside any of an ended connection epoch, the stub \
                withholding its answer to 0 of this epoch and having this on its way: nothing.";
    assert!(what.contains(held), "{what}");
    assert!(
        what.contains("written in a frame after the opening"),
        "{what}"
    );
}

#[test]
fn a_request_in_flight_as_its_epoch_ends_holds_the_clock_no_longer() {
    // The request written in a frame is still in flight as the stub closes the first connection,
    // and its place is given back only at its deadline, which only the clock brings: counted as
    // the ended epoch's, it holds none of the clock's steps after that.
    let started = Instant::now();
    let passed = suite::with_watchdog(SHORT_WATCHDOG, || {
        run_on(&FRAMING, suite::resync_after_reconnect, dead_man)
    });
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
    let took = started.elapsed();
    assert!(took < FAST, "{took:?}");
}

#[test]
fn a_placements_answer_late_is_read_before_the_clock_moves_on_to_bring_the_reconnect() {
    // The check moves the clock on until the stub has played its script, so the session
    // reconnects as its pacing says. Without the wait before each of those steps, the
    // placement's deadline passes before its answer is read, and it is reported Unknown.
    let late = placement_answers_later;
    let held = passes_holding(suite::resync_after_reconnect, late, &PLACEMENT_ANSWERS_HELD);
    assert_eq!(held, 1);
}

#[test]
fn once_an_ended_epochs_request_is_given_back_a_later_epochs_refresh_holds_the_clock() {
    // The request the toy writes in a frame is still in flight as the stub ends the first
    // epoch, and its deadline passes at the clock's first step after, so the ended epoch then
    // holds no place. Counted as still holding one, the reconnect's first refresh, held before
    // the stub sees it, would not be waited for, and the clock, moved on until the stub reads
    // the toy's word that refresh was answered, would pass its deadline: the reconnect's epoch
    // would end EndCause::ArmFailed.
    static FRAMING_SOON: DeadManToy = DeadManToy {
        twist: Twist::TellsRefreshes(Extra::Framed),
        scope: DeadManScope::Instrument,
    };
    let (check, late) = (suite::resync_after_reconnect, ended_request_given_back);
    let held = passes_holding_on(&FRAMING_SOON, check, late, &GIVEN_BACK_REFRESHES_HELD);
    assert_eq!(held, 1);
}

#[test]
fn an_answer_withheld_across_an_epochs_end_lets_no_later_epochs_request_pass_unseen() {
    // The refresh the toy posts again is withheld, its exchange still held, as the stub ends
    // the first epoch. Counted withheld in the reconnect's epoch too, it would let the
    // reconnect's first refresh, held before the stub sees it, go unwaited for, and the clock,
    // moved on until the stub reads the toy's word that refresh was answered, would pass its
    // deadline: the reconnect's epoch would end EndCause::ArmFailed.
    static POSTING_AGAIN: DeadManToy = DeadManToy {
        twist: Twist::TellsRefreshes(Extra::RefreshAgain),
        scope: DeadManScope::Instrument,
    };
    let withheld = AGAIN_WITHHELD.load(Ordering::SeqCst);
    let (check, late) = (suite::resync_after_reconnect, withheld_across_the_end);
    let held = passes_holding_on(&POSTING_AGAIN, check, late, &ACROSS_THE_END_REFRESHES_HELD);
    assert_eq!(held, 1);
    assert_eq!(AGAIN_WITHHELD.load(Ordering::SeqCst) - withheld, 1);
}

#[test]
fn a_refresh_answers_frames_go_on_the_connection_the_stub_took_it_on() {
    let passed = run(suite::resync_after_reconnect, refreshes_pushing);
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
    // The first epoch's one refresh taken on connection 0, the reconnect's on connection 1, each
    // frame counted as the proxy reads it from the stub, which may come after the check ended.
    let counted = || {
        let counts = PUSHED_ON.iter().map(|n| n.load(Ordering::SeqCst));
        counts.collect::<Vec<usize>>()
    };
    let give_up = Instant::now() + FAST;
    while counted() != [1, 1, 0] && Instant::now() < give_up {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(counted(), [1, 1, 0]);
}

#[test]
fn a_command_the_stub_never_takes_fails_the_check_naming_it() {
    let watchdog = Duration::from_secs(2);
    let outcome =
        suite::with_watchdog(watchdog, || run(suite::two_phase_ack, commands_not_carried));
    let Err(failure) = outcome else {
        panic!("{outcome:?}");
    };
    let breaches = &failure.breaches;
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    assert_eq!(breaches[0].capability, "OrderEntryStub");
    let what = &breaches[0].what;
    assert!(what.contains("reported request RpcId("), "{what}");
    assert!(
        what.contains("sent, yet the stub never took it over HTTP"),
        "{what}"
    );
}

#[test]
fn a_command_written_in_a_frame_fails_the_check_naming_it_without_hanging() {
    static FRAMED: DeadManToy = DeadManToy {
        twist: Twist::PlacesInFrames,
        scope: DeadManScope::Instrument,
    };
    for check in [suite::mixed_batch, suite::unknown_on_timeout] {
        let started = Instant::now();
        let outcome = suite::with_watchdog(SHORT_WATCHDOG, || run_on(&FRAMED, check, dead_man));
        let took = started.elapsed();
        assert!(took < FAST, "{took:?}");
        let Err(failure) = outcome else {
            panic!("{outcome:?}");
        };
        let breaches = &failure.breaches;
        assert_eq!(breaches.len(), 1, "{breaches:#?}");
        assert_eq!(breaches[0].capability, "OrderEntryStub");
        let what = &breaches[0].what;
        assert!(
            what.contains("sent, yet the stub never took it over HTTP"),
            "{what}"
        );
        assert!(what.contains("written in a frame"), "{what}");
    }
}

#[test]
fn a_commands_pushed_frames_are_read_before_its_response() {
    let passed = run(suite::amend_ack, opens_late);
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
}

#[test]
fn an_epochs_frames_are_read_before_the_stub_ends_it() {
    let passed = run(suite::resync_after_reconnect, reconnect_resync_late);
    assert!(matches!(passed, Ok(Verdict::Passed { .. })), "{passed:?}");
}

#[test]
fn a_reconnects_last_opening_answer_waits_until_the_session_read_the_one_before() {
    static BESIDE: DeadManToy = DeadManToy {
        twist: Twist::ResyncsBesideAuthOnReconnect,
        scope: DeadManScope::Instrument,
    };
    let breaches = failed_on(&BESIDE, suite::resync_after_reconnect, reconnect_auth_late);
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    let (on, what) = &breaches[0];
    assert_eq!(on, "ExecCodec::resync");
    assert!(what.contains("no resync ended"), "{what}");
}

#[test]
fn dead_man_settings_for_a_venue_with_no_timer_are_refused_as_the_session_is_built() {
    let subject = Subject::new(&ToyFactory, FIXTURES, settings_without_a_timer).unwrap();
    let Err(failure) = suite::two_phase_ack(&subject) else {
        panic!("the WebSocket toy ran with dead-man settings");
    };
    let breaches = &failure.breaches;
    assert_eq!(breaches.len(), 1, "{breaches:#?}");
    assert_eq!(breaches[0].capability, "ExecSession::new");
    assert!(breaches[0].what.contains("NotDeadMan"), "{breaches:#?}");
}
