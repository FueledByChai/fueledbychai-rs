//! The session core (FBC-e73): what a session does for each connection epoch whatever its
//! codec, shared rather than copied by every session the runtime drives (decisions 0002, 0023,
//! 0027). The market-data session ([`crate::MdSession`]) calls it; its module docs say what
//! each part does as a session sees it.
//!
//! [`Core`] holds a session's epochs, ingest clock, journal, rate limiter, reconnect pacing,
//! pending timers and HTTP requests in flight, and does with them what no codec decides: it
//! waits for each connection attempt the pacing allows and the buckets admit ([`Core::connect`]);
//! executes a codec's effects in order ([`Core::execute`]), writing frames within the write-stall
//! window while timers and HTTP results keep arriving ([`Core::write`]), setting timers and
//! starting HTTP requests that come back only to the epoch that asked; sends keepalives
//! ([`Core::keep_alive`]); and stamps and journals every input, with the spans the epoch's codec
//! names in it.
//!
//! What a session's codec and handler do with an input is the session's: the core hands a
//! current epoch's timer firings and HTTP results to an [`EpochInputs`], and waits on the
//! session's own control through a [`Control`].

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fbc_core::{
    ConnKey, Effect, Effects, HeaderMark, HttpFailure, HttpResponse, HttpTag, Inbound,
    InboundSpans, Keepalive, KeepaliveKind, KernelRxNs, MonoNs, OpKind, RateCharge, RawFrame,
    RpcCall, RpcId, Stamp, StreamId, TimerTag, TrafficClass, Via, WallNs,
};
use fbc_journal::{CloseRec, ControlEvent, Opaque, Opcode, Record, RecordRef, ResponseRef};
use fbc_journal::{WriteRes, WsControl};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};

use crate::auth::{LoginFailed, LoginFailure, Planned};
use crate::connector::Connector;
use crate::drain_bound::DrainBound;
use crate::end_cause::{EndCause, VenueClose, ws_cause};
use crate::epoch::{Admit, Epochs, Input};
use crate::error::Cause;
use crate::exec_gate::{At, after};
use crate::http::{self, Bytes, Over, Response, StatusCode};
use crate::http_keep::{Conn, HttpKeep, Keeper};
use crate::journal::Journal;
use crate::last_check::LastCheck;
use crate::nonce::WallClock;
use crate::pacing::{Pacer, ReconnectPacing};
use crate::ratelimit::{Prepaid, RateLimiter, Refused, Request};
use crate::session::SessionError;
use crate::ws::{Message, WebSocket};

/// A WebSocket error.
pub(crate) type WsError = tokio_tungstenite::tungstenite::Error;

/// The tick-to-wire of one Safety-class write (design §5.3, decision 0031): from the kernel
/// receive time of the frame it is attributed to until the write completed, both on the
/// realtime clock.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct TickToWire {
    /// The stream written to.
    pub stream: StreamId,
    /// The stamp of the frame being handled when the write was issued; its `kernel_rx` is set.
    pub frame: Stamp,
    /// Write done minus the frame's kernel receive time, in nanoseconds; negative only if the
    /// wall clock stepped back between them.
    pub nanos: i64,
}

/// The tick-to-wire of a write of `class` on `stream` that completed at `written`, attributed
/// to the input stamped `origin`: only Safety traffic attributed to a frame with a kernel
/// receive time has one.
fn tick_to_wire(
    stream: StreamId,
    class: TrafficClass,
    origin: Option<Stamp>,
    written: WallNs,
) -> Option<TickToWire> {
    let frame = origin.filter(|_| class == TrafficClass::Safety)?;
    let KernelRxNs(rx) = frame.kernel_rx?;
    Some(TickToWire {
        stream,
        frame,
        nanos: written.0.saturating_sub(rx),
    })
}

/// The stamp source the sessions of one shard thread share: one ingest sequence, so ingest
/// order is shard-global, and one monotonic origin. Cloning it shares it.
///
/// It also names the input being handled while a session hands that input's events to its
/// handler ([`IngestClock::attributing`]), so a command the handler submits then, on whichever
/// session of the shard, is attributed to that input (decision 0100).
///
/// A closed-loop replay's clock ([`IngestClock::replayed`], FBC-066n) reads no wall clock: its
/// monotonic time is the runtime's, which the replay runs paused, so it moves only to the next
/// timer due, and its wall time is the last replayed record's recorded wall time plus the
/// monotonic time since that record's.
#[derive(Clone, Debug)]
pub struct IngestClock {
    next: Rc<Cell<u64>>,
    origin: Instant,
    handling: Rc<Cell<Option<Stamp>>>,
    /// The next ingest sequence as the shard host's last decide pass began, set once that
    /// pass's ladder was taken: every input before it has been decided on (FBC-066n).
    decided: Rc<Cell<u64>>,
    /// A closed-loop replay's clock reads no wall clock ([`IngestClock::replayed`]).
    replayed: Option<Rc<Cell<Replayed>>>,
    /// The consumer's wall clock, read in place of the system's ([`IngestClock::with_wall`]).
    wall: Option<Wall>,
}

/// The consumer's wall clock an [`IngestClock`] reads ([`IngestClock::with_wall`]).
#[derive(Clone)]
struct Wall(Rc<dyn WallClock>);

impl fmt::Debug for Wall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Wall")
    }
}

/// What a closed-loop replay's clock reads its wall time from (FBC-066n): the instant of the
/// last record replayed, on both clocks (at first, the origin and the consumer's wall time
/// there), and the latest monotonic time an input was stamped with, which no later stamp goes
/// behind.
#[derive(Copy, Clone, Debug)]
struct Replayed {
    mono: MonoNs,
    wall: WallNs,
    last: MonoNs,
}

impl Replayed {
    /// The wall time at `mono`: the anchor's, moved on by as much as `mono` lies past it.
    fn wall_at(&self, mono: MonoNs) -> WallNs {
        let since = i128::from(mono.0) - i128::from(self.mono.0);
        let wall = i128::from(self.wall.0).saturating_add(since);
        WallNs(i64::try_from(wall).unwrap_or(if since < 0 { i64::MIN } else { i64::MAX }))
    }
}

impl Default for IngestClock {
    fn default() -> Self {
        IngestClock::new()
    }
}

impl IngestClock {
    /// A clock whose sequence starts at 0 and whose monotonic origin is now.
    pub fn new() -> IngestClock {
        IngestClock {
            next: Rc::new(Cell::new(0)),
            origin: Instant::now(),
            handling: Rc::new(Cell::new(None)),
            decided: Rc::new(Cell::new(0)),
            replayed: None,
            wall: None,
        }
    }

    /// A clock as [`IngestClock::new`] builds it whose wall time is read from `wall` in place
    /// of the system's clock: what every stamp and context on it holds as its wall time, and
    /// what a dead-man timer's protection is judged by beside the monotonic time (decision
    /// 0182 item 5), so a test can move the wall time alone.
    pub fn with_wall(wall: impl WallClock + 'static) -> IngestClock {
        IngestClock {
            wall: Some(Wall(Rc::new(wall))),
            ..IngestClock::new()
        }
    }

    /// A closed-loop replay's clock (FBC-066n): its sequence starts at 0 and its monotonic
    /// origin is now, on the runtime's clock, which a closed-loop replay pauses; `wall` is the
    /// wall time at that origin.
    pub fn replayed(wall: WallNs) -> IngestClock {
        let anchor = Replayed {
            mono: MonoNs(0),
            wall,
            last: MonoNs(0),
        };
        IngestClock {
            replayed: Some(Rc::new(Cell::new(anchor))),
            ..IngestClock::new()
        }
    }

    /// Whether this is a closed-loop replay's clock ([`IngestClock::replayed`]).
    pub fn is_replayed(&self) -> bool {
        self.replayed.is_some()
    }

    /// Whether `other` is this clock or a clone of it, sharing its ingest sequence (decision
    /// 0155 item 3).
    pub(crate) fn same(&self, other: &IngestClock) -> bool {
        Rc::ptr_eq(&self.next, &other.next)
    }

    /// Stamps a replayed record's input, recorded as `recorded`, with the next ingest sequence
    /// (FBC-066n): its kernel receive time, connection and recorded instant on both clocks,
    /// which become the clock's wall-time anchor, moved on to the latest instant stamped when
    /// it lies behind it, so ingest order never goes back in time. A live clock's stamp keeps
    /// its recorded times too, anchoring nothing.
    pub(crate) fn restamp(&self, recorded: Stamp) -> Stamp {
        let ingest_seq = self.take_seq();
        let (recv_mono, recv_wall) = match &self.replayed {
            Some(replayed) => {
                let mono = recorded.recv_mono.max(replayed.get().last);
                let recorded_at = Replayed {
                    mono: recorded.recv_mono,
                    wall: recorded.recv_wall,
                    last: mono,
                };
                let wall = recorded_at.wall_at(mono);
                replayed.set(Replayed {
                    mono,
                    wall,
                    last: mono,
                });
                (mono, wall)
            }
            None => (recorded.recv_mono, recorded.recv_wall),
        };
        Stamp {
            ingest_seq,
            recv_mono,
            recv_wall,
            ..recorded
        }
    }

    /// Takes the next ingest sequence for a replayed consumer input recorded at `at`
    /// (FBC-066n), with its instant: `at`, or the latest instant stamped when `at` lies behind
    /// it.
    pub(crate) fn retick(&self, at: MonoNs) -> (u64, MonoNs) {
        let ingest_seq = self.take_seq();
        let at = match &self.replayed {
            Some(replayed) => {
                let mut anchor = replayed.get();
                anchor.last = anchor.last.max(at);
                replayed.set(anchor);
                anchor.last
            }
            None => at,
        };
        (ingest_seq, at)
    }

    fn take_seq(&self) -> u64 {
        let ingest_seq = self.next.get();
        self.next.set(ingest_seq.wrapping_add(1));
        ingest_seq
    }

    /// Stamps an input of `conn` arriving now, whose last packet the kernel received at
    /// `kernel_rx` when it knows.
    pub(crate) fn stamp(&self, conn: ConnKey, kernel_rx: Option<KernelRxNs>) -> Stamp {
        let (ingest_seq, recv_mono, recv_wall) = self.tick();
        Stamp {
            ingest_seq,
            kernel_rx,
            recv_mono,
            recv_wall,
            conn,
        }
    }

    /// Takes the next ingest sequence for an input of no connection (a consumer input, FBC-hvqi),
    /// with now on both clocks.
    pub(crate) fn tick(&self) -> (u64, MonoNs, WallNs) {
        let ingest_seq = self.take_seq();
        let (mono, wall) = self.now();
        if let Some(replayed) = &self.replayed {
            let mut anchor = replayed.get();
            anchor.last = anchor.last.max(mono);
            replayed.set(anchor);
        }
        (ingest_seq, mono, wall)
    }

    /// The ingest sequence the next input will be stamped with.
    pub(crate) fn next_seq(&self) -> u64 {
        self.next.get()
    }

    /// The shard host decided on every input before `next`: its pass began with `next` the
    /// next ingest sequence, and that pass's ladder has been taken.
    pub(crate) fn decided(&self, next: u64) {
        self.decided.set(next);
    }

    /// Whether an input has been stamped that no decide pass has covered yet.
    pub(crate) fn undecided(&self) -> bool {
        self.decided.get() != self.next.get()
    }

    /// The stamp of the input whose events a handler is being handed, if one is: a command
    /// submitted now is attributed to it (decision 0100).
    pub(crate) fn handling(&self) -> Option<Stamp> {
        self.handling.get()
    }

    /// Calls `f` with the input stamped `stamp` named as the one being handled, then names the
    /// one named before again, even when `f` panics.
    pub(crate) fn attributing<R>(&self, stamp: Stamp, f: impl FnOnce() -> R) -> R {
        struct Restore<'a>(&'a Cell<Option<Stamp>>, Option<Stamp>);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0.set(self.1);
            }
        }
        let _restore = Restore(&self.handling, self.handling.replace(Some(stamp)));
        f()
    }

    /// The instant `mono` names on the monotonic clock from the origin; `None` past the end of
    /// the clock.
    pub(crate) fn instant(&self, mono: MonoNs) -> Option<Instant> {
        self.origin.checked_add(Duration::from_nanos(mono.0))
    }

    /// Now, on the monotonic clock from the origin and on the wall clock; a replayed clock
    /// reads its wall time from its anchor, and never reads earlier than the latest instant it
    /// stamped.
    pub(crate) fn now(&self) -> (MonoNs, WallNs) {
        let mono = Instant::now().duration_since(self.origin).as_nanos();
        let mono = MonoNs(u64::try_from(mono).unwrap_or(u64::MAX));
        if let Some(replayed) = &self.replayed {
            let anchor = replayed.get();
            let mono = mono.max(anchor.last);
            return (mono, anchor.wall_at(mono));
        }
        if let Some(Wall(clock)) = &self.wall {
            return (mono, clock.now());
        }
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        (mono, WallNs(i64::try_from(wall).unwrap_or(i64::MAX)))
    }
}

/// What names the credentials in an input of an epoch: its codec's `redact_inbound`
/// (decision 0028).
pub(crate) type Redact<'a> = &'a dyn Fn(Inbound<'_>) -> InboundSpans;

/// What an epoch writes and reads on: a [`WebSocket`], or an order-entry session's in-process
/// stream (FBC-6mf, decision 0104).
pub(crate) trait Wire {
    /// Writes `message`; done once it has been taken.
    async fn send(&mut self, message: Message) -> Result<(), WsError>;
    /// The next message read; `None` once the connection has closed.
    async fn next(&mut self) -> Option<Result<Message, WsError>>;
    /// Closes the connection now, without waiting on a peer that stopped reading.
    fn close_now(&mut self);
    /// The kernel receive time of the last packet read beneath the last message, if any.
    fn kernel_rx(&self) -> Option<KernelRxNs>;
}

impl Wire for WebSocket {
    async fn send(&mut self, message: Message) -> Result<(), WsError> {
        SinkExt::send(self, message).await
    }

    async fn next(&mut self) -> Option<Result<Message, WsError>> {
        StreamExt::next(self).await
    }

    fn close_now(&mut self) {
        let _ = self.close(None).now_or_never();
    }

    fn kernel_rx(&self) -> Option<KernelRxNs> {
        self.get_ref().kernel_rx()
    }
}

/// How a session opens its connection, as [`Core::connect`] asks it to: the WebSocket at a URL
/// through the consumer's connector, or an order-entry session's in-process stream (decision
/// 0104). `Err` when the attempt failed, holding why when it was its login that did (decision
/// 0195).
pub(crate) trait Dial {
    type Wire: Wire;
    async fn dial(
        &mut self,
        connector: &Connector,
        attempt: Attempt,
    ) -> Result<Self::Wire, Option<LoginFailed>>;
}

/// One connection attempt, as what opens it is handed it.
pub(crate) struct Attempt {
    /// The login the codec planned for it, when its endpoint names one (decision 0195).
    pub(crate) login: Planned,
    /// The epoch it would open.
    pub(crate) key: ConnKey,
    /// When it is given up; `None` past the end of the clock.
    pub(crate) deadline: Option<Instant>,
    /// What was charged for its login ahead of its requests ([`Core::charge_opening`]): given
    /// back as the attempt ends, whatever ends it.
    pub(crate) prepaid: Prepaid,
}

/// The WebSocket at a URL.
pub(crate) struct WsDial<'a>(pub(crate) &'a str);

impl Dial for WsDial<'_> {
    type Wire = WebSocket;

    async fn dial(
        &mut self,
        connector: &Connector,
        _: Attempt,
    ) -> Result<WebSocket, Option<LoginFailed>> {
        connector.websocket(self.0).await.map_err(|_| None)
    }
}

/// Where the core hands what a current epoch's codec and handler take while the core runs:
/// the session's codec, inside the venue's decode scope, and its handler.
pub(crate) trait EpochInputs {
    /// The credentials the epoch's codec names in `input`.
    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans;
    /// Hands a current epoch's timer firing to its codec, under `stamp`, events admitted by
    /// `epochs`; the handler's writes follow the codec's effects in `fx`.
    fn ring(&mut self, epochs: &mut Epochs, stamp: Stamp, tag: TimerTag, fx: &mut Effects);
    /// Hands a current epoch's HTTP result to the codec that asked for it, under `stamp`,
    /// events admitted by `epochs`; the handler's writes follow the codec's effects in `fx`.
    fn answer(&mut self, epochs: &mut Epochs, stamp: Stamp, done: Answered, fx: &mut Effects);
    /// A Safety-class write attributed to a frame with a kernel receive time completed.
    fn on_tick_to_wire(&mut self, sample: TickToWire);
    /// A frame of request `call` is about to be written, so the request's deadline runs from
    /// now (FBC-0ga). Nothing, by default: no market-data request awaits an answer.
    fn sent_rpc(&mut self, call: RpcCall) {
        let _ = call;
    }
    /// An HTTP request of order-entry request `call` for the codec of epoch `key` is about to
    /// start, so the request's deadline runs from now, standing once that epoch has ended
    /// (FBC-m8vm, decision 0081). Nothing, by default: no market-data request awaits an answer.
    fn asked_rpc(&mut self, call: RpcCall, key: ConnKey) {
        let _ = (call, key);
    }
    /// Whether an input handed on while a write waited ended the session, so the core executes
    /// none of the rest of the batch. Never, by default.
    fn halted(&self) -> bool {
        false
    }
    /// A read was just offered to the journal (journaled, dropped by a full sink, or with no
    /// journal set): a frame of the session's own stream or an HTTP request, either carrying no
    /// order-entry request, before the frame's write is awaited or the request starts. An
    /// order-entry session tells its handler an on-demand resync asked at its first read
    /// (decision 0171 items 3 and 8). Nothing, by default.
    fn journaled_read(&mut self) {}
}

/// The consumer's control of a session, as the core waits on it between epochs.
pub(crate) trait Control {
    /// Waits until the control changes: true, or false once it dropped.
    async fn changed(&mut self) -> bool;
    /// Takes the control's latest state in.
    async fn apply(&mut self);
    /// The login the codec plans for the attempt starting now (decision 0195). None, by default:
    /// no market-data endpoint names one.
    fn login(&self) -> Planned {
        None
    }
    /// The attempt's login failed, and the attempt with it. Nothing, by default.
    fn login_failed(&mut self, failed: NotLoggedIn) {
        let _ = failed;
    }
}

/// A login that failed, and its attempt with it, as the session is told.
pub(crate) struct NotLoggedIn {
    /// What the handler is told.
    pub(crate) failure: LoginFailure,
    /// Whether the rate limits never admit an opening and this login together, which ends the
    /// session (decision 0195 item 7).
    pub(crate) never_fits: bool,
}

/// What a session counted in its core.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub(crate) struct Counters {
    /// Connection attempts started.
    pub(crate) attempts: u64,
    /// Attempts that did not open, by their deadline or at all.
    pub(crate) failed_attempts: u64,
    /// Those of them whose login failed (decision 0195 item 6).
    pub(crate) failed_logins: u64,
    /// Effects refused as codec defects.
    pub(crate) refused_effects: u64,
    /// Keepalives due; one the buckets refused was not sent.
    pub(crate) keepalives: u64,
    /// Epochs ended because a write did not complete within the write-stall window.
    pub(crate) write_stalls: u64,
    /// Epochs ended because their connection heard nothing within the consumer's silence window
    /// (an order-entry session's; decision 0160).
    pub(crate) silences: u64,
    /// Epochs ended to rotate their connection before the venue's order-entry lifetime.
    pub(crate) rotations: u64,
}

/// What a session needs for each epoch whatever its codec; see the module docs.
pub(crate) struct Core {
    /// The session's own stream.
    pub(crate) own: StreamId,
    pub(crate) connector: Connector,
    pub(crate) clock: IngestClock,
    pub(crate) pacer: Pacer,
    /// What each round of the last attempt's login asks of the rate limits, up to the one they
    /// refused: the next attempt waits until they fit behind its opening. Empty otherwise.
    login_waits: Vec<Vec<Request>>,
    /// The consumer's write-stall window.
    write_stall: Duration,
    pub(crate) epochs: Epochs,
    /// Dropped with the consumer's control: the stop signal a pending write observes.
    pub(crate) stop: watch::Receiver<()>,
    /// An order-entry session's drain, as the consumer asks it (decision 0169): once asked, a
    /// write waiting takes no timer firing or HTTP result, and only the effects of a command
    /// reported sent are executed. None on a market-data session.
    pub(crate) drain: Option<watch::Receiver<Option<DrainBound>>>,
    /// Pending timers: deadline, order set, epoch, tag.
    timers: BinaryHeap<Reverse<(Instant, u64, u32, TimerTag)>>,
    timer_seq: u64,
    /// HTTP requests in flight, each with the epoch that asked.
    pub(crate) http: FuturesUnordered<Pending>,
    http_max_body: usize,
    /// The idle HTTP connections kept for the next request (decision 0191).
    kept: Keeper,
    pub(crate) counters: Counters,
    /// Inputs whose codec's spans did not fit them.
    refused_redactions: Cell<u64>,
    pub(crate) rates: RateLimiter,
    pub(crate) journal: Option<Journal>,
    /// The class an inbound data frame and an HTTP result, and an epoch's opening and closing,
    /// are journaled under: Normal on a market-data session; Safety on an order-entry session,
    /// whose inputs carry the acks and fills 0006 reserves room for and cannot be told apart
    /// before they are decoded, and whose epochs replay places them in (decision 0078).
    pub(crate) inbound: TrafficClass,
    /// The streams of the other connections the session drives beside this one (an order-entry
    /// session's other planned endpoints, FBC-tnsf): a frame or reconnect naming one of them is
    /// not refused but handed back in [`Core::spilled`], with the input it is attributed to, for
    /// the session to execute on that stream's own connection. None on a market-data session.
    pub(crate) siblings: Vec<StreamId>,
    /// The frames and reconnects for a sibling stream the core took, in order, waiting for the
    /// session to execute them on their own connection.
    pub(crate) spilled: VecDeque<(Effect, Option<Stamp>)>,
    /// The streams whose reconnect, asked for before the session read its drain call, was not
    /// executed because the session drains, nothing reconnecting (decision 0169 item 2), each
    /// with the reason the codec gave first: the order connection's epoch then ends before the
    /// drain begins, and the drain reads nothing on another endpoint's stream, as on one a
    /// drained input asks to reconnect.
    pub(crate) reconnects_dropped: Vec<(StreamId, &'static str)>,
    /// What ended the epoch, or will: the first thing that did ([`Core::note_end`], FBC-dmlw).
    /// Read by an order-entry session alone.
    cause: Option<EndCause>,
}

/// An HTTP request in flight.
pub(crate) type Pending = Pin<Box<dyn Future<Output = Answered>>>;

/// An HTTP request's result, with the epoch and tag of the codec call that asked for it, the
/// order-entry request it carries, if any, and the request's traffic class.
pub(crate) struct Answered {
    pub(crate) epoch: u32,
    pub(crate) tag: HttpTag,
    pub(crate) rpc: Option<RpcId>,
    pub(crate) class: TrafficClass,
    pub(crate) result: Result<Response<Bytes>, HttpFailure>,
}

/// What woke a disconnected session: the pacer, a timer, an ended epoch's HTTP result (already
/// dropped and counted), or the control (false: dropped).
enum Idle {
    Attempt,
    Timer,
    Http,
    Control(bool),
}

/// The parts of a [`Core`], all from the consumer but the stop signal.
pub(crate) struct CoreConfig {
    pub(crate) own: StreamId,
    pub(crate) connector: Connector,
    pub(crate) clock: IngestClock,
    pub(crate) pacing: ReconnectPacing,
    pub(crate) write_stall: Duration,
    pub(crate) conn: u16,
    pub(crate) stop: watch::Receiver<()>,
    pub(crate) http_max_body: usize,
    pub(crate) http_keep: HttpKeep,
    pub(crate) rates: RateLimiter,
}

impl Core {
    /// A core at epoch 0 of connection `conn`, with no journal.
    pub(crate) fn new(config: CoreConfig) -> Core {
        Core {
            own: config.own,
            connector: config.connector,
            clock: config.clock,
            pacer: Pacer::new(config.pacing),
            login_waits: Vec::new(),
            write_stall: config.write_stall,
            epochs: Epochs::new(config.conn),
            stop: config.stop,
            drain: None,
            timers: BinaryHeap::new(),
            timer_seq: 0,
            http: FuturesUnordered::new(),
            http_max_body: config.http_max_body,
            kept: Keeper::new(config.http_keep),
            counters: Counters::default(),
            refused_redactions: Cell::new(0),
            rates: config.rates,
            journal: None,
            inbound: TrafficClass::Normal,
            siblings: Vec::new(),
            spilled: VecDeque::new(),
            reconnects_dropped: Vec::new(),
            cause: None,
        }
    }

    /// The current connection epoch.
    pub(crate) fn current(&self) -> ConnKey {
        self.epochs.current()
    }

    /// Begins epoch `key`, connected, with nothing yet that ends it, and records it opened. No HTTP
    /// connection of an earlier epoch is used on it (decision 0191).
    pub(crate) fn opened(&mut self, key: ConnKey) {
        self.cause = None;
        self.kept.empty();
        self.control(|| ControlEvent::Opened(key));
    }

    /// Notes `cause` as what ends the epoch, unless something noted before it does: a close frame
    /// heard, then a silence, is the venue's close (FBC-dmlw).
    pub(crate) fn note_end(&mut self, cause: EndCause) {
        self.cause.get_or_insert(cause);
    }

    /// What ended the epoch, as it was noted ([`Self::note_end`]). Every end but a stop, a drain,
    /// an error or a dropped run notes its own.
    pub(crate) fn end_cause(&mut self) -> EndCause {
        debug_assert!(self.cause.is_some(), "an epoch ended with no cause noted");
        let unsaid = || EndCause::Lost(Cause::Protocol("no cause recorded"));
        self.cause.take().unwrap_or_else(unsaid)
    }

    /// Whether the session's drain has been asked (decision 0169).
    pub(crate) fn draining(&self) -> bool {
        self.drain
            .as_ref()
            .is_some_and(|asked| asked.borrow().is_some())
    }

    /// Notes `effects`, a batch in order that the core does not execute because the session
    /// drains: each reconnect it asks for, up to the first of the core's own stream, which would
    /// end the epoch before anything behind it is reached ([`Self::reconnects_dropped`],
    /// decision 0169 items 2 and 3).
    pub(crate) fn not_executed<'a>(&mut self, effects: impl IntoIterator<Item = &'a Effect>) {
        for effect in effects {
            if let Effect::Reconnect { stream, reason } = effect
                && self.reconnect_dropped(*stream).is_none()
            {
                self.reconnects_dropped.push((*stream, reason));
            }
            if ends_epoch(effect, self.own) {
                break;
            }
        }
    }

    /// The reason the codec gave for a reconnect of `stream` the core did not make because the
    /// session drains ([`Self::reconnects_dropped`]).
    pub(crate) fn reconnect_dropped(&self, stream: StreamId) -> Option<&'static str> {
        let mut dropped = self.reconnects_dropped.iter();
        dropped.find_map(|(of, reason)| (*of == stream).then_some(*reason))
    }

    /// Drops what waits to be executed on another stream's connection ([`Self::spilled`]), once
    /// the session has stopped or reads its drain call, noted as not executed
    /// ([`Self::not_executed`]).
    pub(crate) fn drop_spilled(&mut self) {
        let spilled = std::mem::take(&mut self.spilled);
        self.not_executed(spilled.iter().map(|(effect, _)| effect));
    }

    /// Inputs whose codec's spans did not fit them.
    pub(crate) fn refused_redactions(&self) -> u64 {
        self.refused_redactions.get()
    }

    /// Offers the record `make` builds, if the session has a journal, under `class`.
    pub(crate) fn journal(&self, class: TrafficClass, now: WallNs, make: impl FnOnce() -> Record) {
        if let Some(journal) = &self.journal {
            journal.record(class, now, &make());
        }
    }

    /// The credentials `redact` names in `input`, checked: [`inbound_spans`], counting a
    /// defect.
    fn spans(&self, redact: Option<Redact<'_>>, input: Inbound<'_>) -> InboundSpans {
        let (spans, refused) = inbound_spans(redact, input);
        let n = self.refused_redactions.get();
        self.refused_redactions.set(n + u64::from(refused));
        spans
    }

    /// Records connection `key`'s close as a panic unwinds, if the sink is not borrowed then
    /// ([`Journal::try_record`]), under [`Core::inbound`].
    pub(crate) fn closed_unwinding(&self, key: ConnKey) {
        if let Some(journal) = &self.journal {
            let (at, now) = self.clock.now();
            let ev = ControlEvent::Closed(key);
            journal.try_record(self.inbound, now, &Record::Control { at, ev });
        }
    }

    /// Records a connection's opening or closing under [`Core::inbound`], so an epoch whose
    /// inputs are journaled is journaled opened and closed too (Reviewer B RB-2pr-8 on PR #115).
    pub(crate) fn control(&self, ev: impl FnOnce() -> ControlEvent) {
        let (at, now) = self.clock.now();
        self.journal(self.inbound, now, || Record::Control { at, ev: ev() });
    }

    /// Waits for each connection attempt the pacing allows and the buckets admit, and opens
    /// `url` within the attempt deadline, until one opens: its socket, or `None` once `ctl`
    /// dropped. Meanwhile `ctl`'s changes are taken in, and an ended epoch's timers fire and its
    /// HTTP results come back, each into nothing.
    pub(crate) async fn connect(
        &mut self,
        url: &str,
        ctl: &mut impl Control,
    ) -> Result<Option<WebSocket>, SessionError> {
        self.connect_with(&mut WsDial(url), ctl).await
    }

    /// [`Self::connect`], each attempt opening what `dial` opens.
    pub(crate) async fn connect_with<D: Dial>(
        &mut self,
        dial: &mut D,
        ctl: &mut impl Control,
    ) -> Result<Option<D::Wire>, SessionError> {
        loop {
            let mut at = self.pacer.next_attempt(Instant::now());
            let prepaid = loop {
                // The control first: once it has dropped, no attempt starts, even one that fell
                // due at the same time.
                let timer = self.next_deadline();
                let idle = tokio::select! {
                    biased;
                    r = ctl.changed() => Idle::Control(r),
                    _ = sleep_or_never(at) => Idle::Attempt,
                    _ = sleep_or_never(timer) => Idle::Timer,
                    Some(done) = self.http.next() => {
                        let done = self.stamp_http(None, done);
                        let _ = self.admit_http(done)?;
                        Idle::Http
                    }
                };
                match idle {
                    // A connection the buckets refuse waits for them (decision 0030).
                    Idle::Attempt => match self.charge_opening(Instant::now()) {
                        Ok(prepaid) => break prepaid,
                        Err(refused) => at = refused.ready_at,
                    },
                    // Only an ended epoch's timers and requests wait while disconnected: each
                    // comes back into nothing.
                    Idle::Timer => {
                        let _ = self.take_timer()?;
                    }
                    Idle::Http => {}
                    Idle::Control(false) => return Ok(None),
                    Idle::Control(true) => ctl.apply().await,
                }
            };
            self.pacer.attempted(Instant::now());
            self.counters.attempts += 1;
            // A connect fails at its deadline, is stopped by the control's drop, keeps the
            // control's state current and fires an ended epoch's timers as they fall due. The
            // control first: a drop wins over a handshake that completed at the same time.
            let deadline = Instant::now().checked_add(self.pacer.deadline());
            let attempt = Attempt {
                login: ctl.login(),
                key: self.current(),
                deadline,
                prepaid,
            };
            let opened = {
                let connector = self.connector.clone();
                let connect = dial.dial(&connector, attempt);
                tokio::pin!(connect);
                loop {
                    let timer = self.next_deadline();
                    tokio::select! {
                        biased;
                        r = ctl.changed() => {
                            if !r {
                                return Ok(None);
                            }
                            ctl.apply().await;
                        }
                        opened = &mut connect => break opened,
                        _ = sleep_or_never(deadline) => break Err(None),
                        _ = sleep_or_never(timer) => {
                            let _ = self.take_timer()?;
                        }
                        Some(done) = self.http.next() => {
                            let done = self.stamp_http(None, done);
                            let _ = self.admit_http(done)?;
                        }
                    }
                }
            };
            match opened {
                Ok(ws) => {
                    self.pacer.opened();
                    return Ok(Some(ws));
                }
                Err(why) => {
                    if let Some(failed) = self.not_opened(why) {
                        ctl.login_failed(failed);
                    }
                }
            }
        }
    }

    /// An attempt that did not open, by its deadline or at all, counted once and the pacing told;
    /// `why` when its login failed, counted too and given back for the session. One the buckets
    /// refused holds the next attempt ([`Self::charge_opening`]).
    pub(crate) fn not_opened(&mut self, why: Option<LoginFailed>) -> Option<NotLoggedIn> {
        let now = Instant::now();
        self.counters.failed_attempts += 1;
        self.pacer.failed(now);
        let LoginFailed { failure, no_room } = why?;
        self.counters.failed_logins += 1;
        self.login_waits = no_room.unwrap_or_default();
        let room = self.room_for_login(now);
        let never_fits = room.is_err_and(|refused| refused.ready_at.is_none());
        Some(NotLoggedIn {
            failure,
            never_fits,
        })
    }

    /// Charges the opening of an attempt that starts now (decision 0030). After a login the
    /// buckets refused, only once they have room for the opening and every round of that login up
    /// to the one refused together, and then all of it in one step, the rounds ahead of their
    /// requests, for the attempt to carry: were the opening to take the first room there is, or
    /// another attempt what a later round needs, the login could be left without for ever
    /// (decision 0195 item 7). That wait counts no refusal.
    pub(crate) fn charge_opening(&mut self, now: Instant) -> Result<Prepaid, Refused> {
        if self.login_waits.is_empty() {
            self.rates.connect(now)?;
            return Ok(self.rates.nothing_prepaid());
        }
        let key = self.current();
        let prepaid = self.rates.prepay(now, key, &self.login_waits)?;
        self.login_waits.clear();
        Ok(prepaid)
    }

    /// Whether the login that waits, if one does, fits now behind its opening.
    fn room_for_login(&self, now: Instant) -> Result<(), Refused> {
        if self.login_waits.is_empty() {
            return Ok(());
        }
        let key = self.current();
        self.rates.room_for_login(now, key, &self.login_waits)
    }

    /// Sends `keepalive` on the epoch's socket, charged its own rate charge as Safety traffic
    /// and attributed to no input; false when the epoch ended.
    pub(crate) async fn keep_alive(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
        keepalive: &Keepalive,
    ) -> Result<bool, SessionError> {
        self.counters.keepalives += 1;
        match &keepalive.kind {
            KeepaliveKind::Frame(frame) => {
                let mut fx = Effects::new();
                fx.push(Effect::Send {
                    stream: self.own,
                    frame: frame.clone(),
                    rpc: None,
                    class: TrafficClass::Safety,
                    charge: keepalive.charge,
                });
                self.execute(ws, inputs, fx, false, None).await
            }
            KeepaliveKind::WsPing => {
                // Only a socket has a keepalive; the effects of a result answered while the
                // ping is written follow it.
                let ping = Request {
                    charge: keepalive.charge,
                    via: Via::Frame,
                    class: TrafficClass::Safety,
                };
                let key = self.current();
                let (mut open, mut effects) = (true, VecDeque::new());
                if let Some(socket) = ws.as_mut()
                    && self.rates.charge(Instant::now(), key, &[ping]).is_ok()
                {
                    let ping = Message::Ping(Default::default());
                    open = self.write(socket, inputs, ping, &mut effects).await?;
                }
                Ok(open && self.run_effects(ws, inputs, effects).await?)
            }
        }
    }

    /// Stamps one message of epoch `key`, whose last packet the kernel received at `rx` when it
    /// knows, and journals it with the credentials `redact`, the epoch's codec's, names in it;
    /// its stamp and data frame, when it carries data. Pings, pongs and close frames take their
    /// place in ingest order and are journaled there, but carry no data
    /// ([`Self::take_control`]).
    pub(crate) fn take_in<'m>(
        &mut self,
        redact: Redact<'_>,
        key: ConnKey,
        rx: Option<KernelRxNs>,
        message: &'m Message,
    ) -> Option<(Stamp, RawFrame<'m>)> {
        let raw = match message {
            Message::Text(text) => RawFrame::Text(text.as_str()),
            Message::Binary(bytes) => RawFrame::Binary(bytes.as_ref()),
            control => {
                if let Some(frame) = ws_control(control) {
                    self.take_control(key, rx, frame);
                }
                return None;
            }
        };
        let stamp = self.clock.stamp(key, rx);
        // Offered borrowed, so a full journal refuses it before it is copied (Codex
        // r4178252055).
        if let Some(journal) = &self.journal {
            let spans = self.spans(Some(redact), Inbound::Frame(raw));
            let frame = RecordRef::Inbound {
                stamp,
                frame: raw,
                redact: spans.body(),
            };
            journal.record_ref(self.inbound, stamp.recv_wall, frame);
        }
        Some((stamp, raw))
    }

    /// Stamps a ping, pong or close frame of epoch `key` and journals it at that stamp, under
    /// Normal (FBC-drf): every ingest sequence the session takes is journaled, or lies in a gap
    /// the journal marks. The journal writes its payload or reason only as a keyed hash
    /// (decision 0041). A ping or a close is charged for the answer the WebSocket layer sends
    /// to it: a pong of its own, and a close (decision 0030, Codex r4179720976). A close is noted
    /// as what ends the epoch, which the connection's end then does (FBC-dmlw).
    fn take_control(&mut self, key: ConnKey, rx: Option<KernelRxNs>, frame: WsControl) {
        if let WsControl::Close(close) = &frame {
            let close = close.as_ref();
            let close = close.map(|close| VenueClose::new(close.code, close.reason.clone()));
            self.note_end(EndCause::VenueClosed(close));
        }
        let stamp = self.clock.stamp(key, rx);
        if !matches!(frame, WsControl::Pong(_)) {
            self.rates.record(Instant::now(), key, CONTROL);
        }
        self.journal(TrafficClass::Normal, stamp.recv_wall, || {
            Record::InboundControl { stamp, frame }
        });
    }

    /// Fires the earliest timer, which is due: an ended epoch's into nothing, the current
    /// epoch's into `inputs`. The next due timer wakes the session again at once.
    pub(crate) async fn fire(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
    ) -> Result<bool, SessionError> {
        let mut open = true;
        if let Some((stamp, tag)) = self.take_timer()? {
            let mut fx = Effects::new();
            inputs.ring(&mut self.epochs, stamp, tag, &mut fx);
            open = self.execute(ws, inputs, fx, false, Some(stamp)).await?;
        }
        Ok(open)
    }

    /// Takes an HTTP result as it comes back while an epoch runs: stamped and journaled
    /// ([`Self::stamp_http`]), handed to the codec that asked when its epoch is current, and
    /// its effects executed; false when the epoch ended.
    pub(crate) async fn take_http(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
        done: Answered,
    ) -> Result<bool, SessionError> {
        let redact = |input: Inbound<'_>| inputs.redact_inbound(input);
        Ok(
            match self.admit_http(self.stamp_http(Some(&redact), done))? {
                Some((stamp, done)) => {
                    let mut fx = Effects::new();
                    inputs.answer(&mut self.epochs, stamp, done, &mut fx);
                    self.execute(ws, inputs, fx, false, Some(stamp)).await?
                }
                None => true,
            },
        )
    }

    /// Executes `fx` of the epoch `inputs` serves in order; false when the socket failed or a
    /// reconnect was asked for, which ends the epoch and leaves the rest unexecuted. A poll
    /// endpoint (`ws` is `None`) refuses every frame and reconnect. Each frame is charged as its
    /// turn comes, unless `charged` says `fx`'s were already, and one the buckets refuse is not
    /// written; effects asked for meanwhile are charged as theirs come. `fx` is attributed to
    /// the input stamped `origin`, and effects asked for meanwhile to the input that asked: a
    /// Safety frame's completion is reported as its tick-to-wire when that input has a kernel
    /// receive time.
    pub(crate) async fn execute(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
        mut fx: Effects,
        charged: bool,
        origin: Option<Stamp>,
    ) -> Result<bool, SessionError> {
        // `charged` speaks for the frames alone: each HTTP request is charged as it starts.
        let effects = fx.take().into_iter();
        let effects = effects
            .map(|effect| Due {
                paid: (charged && !is_http(&effect)).then(Paid::default),
                effect,
                origin,
                reported: false,
                last: None,
            })
            .collect();
        self.run_effects(ws, inputs, effects).await
    }

    /// Charges `effects`, which the current epoch's codec asked for, together, or none of them:
    /// each frame on the core's own stream and each HTTP request, the request with the connection
    /// it opens unless one is kept for it (decisions 0181 item 3 and 0191), which it then holds.
    /// `class`, if given, is charged in place of their own.
    pub(crate) fn charge_all(
        &self,
        effects: Vec<Effect>,
        class: Option<TrafficClass>,
    ) -> Result<Charged, Refused> {
        let mut requests = Vec::with_capacity(effects.len());
        let mut paid = Vec::with_capacity(effects.len());
        for effect in &effects {
            let mut kept = None;
            if let Effect::Http { req, .. } = effect {
                kept = self.kept.take(req);
                let charge = http_of(effect).into_iter().flatten();
                requests.extend(charge.take(if kept.is_some() { 1 } else { 2 }));
            } else {
                requests.extend(frame_of(effect, self.own, true));
            }
            paid.push(Paid { kept, class });
        }
        if let Some(class) = class {
            requests.iter_mut().for_each(|r| r.class = class);
        }
        let charged = self.rates.charge(Instant::now(), self.current(), &requests);
        if let Err(refused) = charged {
            let back = paid.into_iter().rev().filter_map(|paid| paid.kept);
            back.for_each(|conn| self.kept.untake(conn));
            return Err(refused);
        }
        Ok(Charged(effects.into_iter().zip(paid).collect()))
    }

    /// Executes `charged` as [`Self::execute`] does its effects, attributed to the input stamped
    /// `origin`, none charged again (PR #90 Reviewer B B7). `reported` when they are
    /// a command's the handler was told was sent, or an on-demand resync's reads asked before
    /// the session read a drain (decision 0171 item 7), which a drain asked since still executes
    /// (decision 0169 item 2). `last` is the last check of the one HTTP request among them, asked
    /// right before its first byte (decision 0181 item 2) and dropped with it, whether it starts
    /// or not.
    pub(crate) async fn execute_all_charged(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
        charged: Charged,
        origin: Option<Stamp>,
        reported: bool,
        mut last: Option<LastCheck>,
    ) -> Result<bool, SessionError> {
        let effects = charged
            .0
            .into_iter()
            .map(|(effect, paid)| Due {
                last: last.take_if(|_| is_http(&effect)),
                effect,
                paid: Some(paid),
                origin,
                reported,
            })
            .collect();
        self.run_effects(ws, inputs, effects).await
    }

    /// Executes `effects` in order, each with whether it was charged already and the input it
    /// is attributed to ([`Self::execute`]); a frame of the own stream that carries no
    /// order-entry request tells `inputs` once journaled, before its write
    /// ([`EpochInputs::journaled_read`]). Once the control has dropped, or `inputs` halted,
    /// none is executed and the epoch has ended, so what a timer firing or an HTTP result asked
    /// for while a write waited is not executed after a stop that came as the write completed
    /// (FBC-bnl). Once the drain has been asked, only a command's reported sent, or an on-demand
    /// resync's reads asked before the session read the drain, is executed; every other is
    /// dropped uncharged with the rest of its batch, and the epoch stays open for
    /// the session to end, the reconnects among them noted for it ([`Core::not_executed`],
    /// decision 0169 item 2).
    async fn run_effects(
        &mut self,
        ws: &mut Option<impl Wire>,
        inputs: &mut dyn EpochInputs,
        mut effects: VecDeque<Due>,
    ) -> Result<bool, SessionError> {
        let key = self.current();
        let epoch = key.epoch;
        let own = self.own;
        let mut open = self.stop.has_changed().is_ok() && !inputs.halted();
        while open
            && let Some(Due {
                effect,
                paid,
                origin,
                last,
                ..
            }) = next_admitted(&mut effects, self, key, ws.is_some())
        {
            match (effect, ws.as_mut()) {
                (
                    Effect::Send {
                        stream,
                        frame,
                        rpc,
                        class,
                        ..
                    },
                    Some(ws),
                ) if stream == own => {
                    let bytes = frame.bytes();
                    let text = std::str::from_utf8(bytes).map(Message::text);
                    // The kind it is sent as is journaled with it (FBC-q7b): its bytes once
                    // blanked may not say.
                    let opcode = match text {
                        Ok(_) => Opcode::Text,
                        Err(_) => Opcode::Binary,
                    };
                    let message = text.unwrap_or_else(|_| Message::binary(bytes.to_vec()));
                    // Its deadline runs from before the write, so a write that fails after bytes
                    // may have left still reaches it (FBC-0ga).
                    rpc.into_iter().for_each(|call| inputs.sent_rpc(call));
                    let (conn, rpc) = (self.current(), rpc.map(|call| call.id));
                    let (at, now) = self.clock.now();
                    self.journal(class, now, || Record::Outbound {
                        at,
                        conn,
                        rpc,
                        opcode,
                        frame,
                    });
                    // Told before the write is awaited, so ahead of any input it lets in, as a
                    // replay reads the journal (decision 0171 item 8).
                    if rpc.is_none() {
                        inputs.journaled_read();
                    }
                    open = self.write(ws, inputs, message, &mut effects).await?;
                    if open {
                        let (at, now) = self.clock.now();
                        self.journal(class, now, || Record::WriteResult {
                            at,
                            conn,
                            rpc,
                            result: WriteRes::Written,
                        });
                        let tick = tick_to_wire(own, class, origin, now);
                        tick.into_iter().for_each(|t| inputs.on_tick_to_wire(t));
                    }
                }
                (Effect::Timer { tag, after }, _) => {
                    // A timer past the end of the clock never fires.
                    if let Some(at) = Instant::now().checked_add(after) {
                        self.timer_seq += 1;
                        self.timers.push(Reverse((at, self.timer_seq, epoch, tag)));
                    }
                }
                (Effect::Reconnect { stream, reason }, Some(ws)) if stream == own => {
                    self.note_end(EndCause::Reconnect { reason });
                    close(ws, &self.rates, key);
                    open = false;
                }
                (
                    Effect::RateLimited {
                        stream,
                        charge,
                        retry_after,
                    },
                    _,
                ) if stream == own => {
                    self.rates
                        .provider_rejected(Instant::now(), key, charge, retry_after);
                }
                (ask @ Effect::Http { .. }, _) => {
                    self.ask(inputs, epoch, ask, paid, last);
                }
                // Another connection's, which the session executes there (FBC-tnsf).
                (
                    other @ (Effect::Send { .. }
                    | Effect::Reconnect { .. }
                    | Effect::RateLimited { .. }),
                    _,
                ) if stream_of(&other).is_some_and(|s| self.siblings.contains(&s)) => {
                    self.spilled.push_back((other, origin));
                }
                (
                    Effect::Send { .. } | Effect::Reconnect { .. } | Effect::RateLimited { .. },
                    _,
                ) => {
                    self.counters.refused_effects += 1;
                }
            }
            open &= self.stop.has_changed().is_ok() && !inputs.halted();
        }
        Ok(open)
    }

    /// Writes `message` on `ws`; false when the write failed, did not complete within the
    /// write-stall window (counted), each noted as what ends the epoch ([`Self::note_end`]), or
    /// the control's drop interrupted it. Requests in flight
    /// keep going while the write waits, and timers due no later than the window fire as they
    /// fall due (FBC-ha3), before the window ends it. A result that comes back, or a current
    /// epoch's timer that fires, meanwhile reaches `inputs` at once, so the handler gets its
    /// events in the shard's ingest order (Codex r4177698441). A request the codec asks for then
    /// starts at once, its timeout running from now (Codex r4177887264); its other effects join
    /// `effects`, behind the rest of the batch, uncharged and attributed to the result or
    /// firing. A request behind a reconnect of this stream, still queued in `effects` or asked
    /// for first, waits too: that reconnect ends the epoch before its turn, so it is never sent
    /// (Codex r4177934308); so does one asked for once the control has dropped or the inputs
    /// halted, which no effect follows (Reviewer B, B6). Once the inputs halted, no further
    /// result or firing is taken while the write waits. Nor once the drain has been asked, which
    /// takes the results itself once the write ends, and which the write reads as it waits; what
    /// an input taken before asks for then waits with the batch, never started (decision 0169
    /// item 2).
    async fn write(
        &mut self,
        ws: &mut impl Wire,
        inputs: &mut dyn EpochInputs,
        message: Message,
        effects: &mut VecDeque<Due>,
    ) -> Result<bool, SessionError> {
        let (epoch, own) = (self.current().epoch, self.own);
        // A window past the end of the clock never runs out.
        let stalled = Instant::now().checked_add(self.write_stall);
        let send = ws.send(message);
        tokio::pin!(send);
        loop {
            // Only a timer due no later than the window: one due after it waits for the epoch's
            // end, even when the session first runs again past both (Codex r4180583622).
            let timer = self.next_deadline();
            let timer = timer.filter(|at| stalled.is_none_or(|stalled| *at <= stalled));
            // Inputs that halted take no more: each input taken is journaled in the open epoch,
            // so it must reach the codec (Codex P1 r4215753453 on PR #115).
            let halted = inputs.halted();
            // The drain, once asked, wakes the wait once, ahead of a timer falling due with it.
            let draining = self.draining();
            let taking = !halted && !draining;
            let woke = tokio::select! {
                biased;
                sent = &mut send => {
                    if let Err(error) = &sent {
                        self.note_end(EndCause::WriteFailed(ws_cause(error)));
                    }
                    return Ok(sent.is_ok());
                }
                _ = self.stop.changed() => return Ok(false),
                () = asked(&mut self.drain), if !draining => continue,
                _ = sleep_or_never(timer), if taking => None,
                _ = sleep_or_never(stalled) => {
                    self.counters.write_stalls += 1;
                    self.note_end(EndCause::WriteStalled);
                    return Ok(false);
                }
                Some(done) = self.http.next(), if taking => Some(done),
            };
            let mut more = Effects::new();
            let stamp = match woke {
                None => self.take_timer()?.map(|(stamp, tag)| {
                    inputs.ring(&mut self.epochs, stamp, tag, &mut more);
                    stamp
                }),
                Some(done) => {
                    let redact = |input: Inbound<'_>| inputs.redact_inbound(input);
                    let done = self.stamp_http(Some(&redact), done);
                    self.admit_http(done)?.map(|(stamp, done)| {
                        inputs.answer(&mut self.epochs, stamp, done, &mut more);
                        stamp
                    })
                }
            };
            if let Some(stamp) = stamp {
                // A stop the input brought, its handler dropping the control or the inputs
                // halting, starts no request either: it would be charged and journaled after
                // the stop, never sent (Reviewer B, B6); nor does a drain it brought (decision
                // 0169 item 2).
                let stopped = self.stop.has_changed().is_err() || inputs.halted();
                let ends_any = |due: &Due| ends_epoch(&due.effect, own);
                let mut ends = stopped || self.draining() || effects.iter().any(ends_any);
                for effect in more.take() {
                    ends |= ends_epoch(&effect, own);
                    match effect {
                        ask @ Effect::Http { .. } if !ends => {
                            self.ask(inputs, epoch, ask, None, None);
                        }
                        effect => effects.push_back(Due {
                            effect,
                            paid: None,
                            origin: Some(stamp),
                            reported: false,
                            last: None,
                        }),
                    }
                }
            }
        }
    }

    /// Starts the HTTP request `ask` for the codec of `epoch` ([`Core::start_http`]), journaled as
    /// it starts, under its class and the epoch that asked; `paid` when it was charged already, with
    /// the connection it opens, or holding the kept one it takes ([`Self::charge_all`]). One that carries an order-entry request tells `inputs`, so
    /// the request's deadline runs from now ([`EpochInputs::asked_rpc`]); one that carries none
    /// tells `inputs` it was journaled ([`EpochInputs::journaled_read`]). `last`, its last check,
    /// is asked right before its first byte, with its deadline on both clocks counted from now
    /// (decision 0181 item 2).
    fn ask(
        &mut self,
        inputs: &mut dyn EpochInputs,
        epoch: u32,
        ask: Effect,
        paid: Option<Paid>,
        last: Option<LastCheck>,
    ) {
        // The timeout runs from the ask, so journaling the request counts against it (Codex
        // r4178197281).
        let now = Instant::now();
        let (at, wall) = self.clock.now();
        let key = ConnKey {
            epoch,
            ..self.current()
        };
        if let Effect::Http {
            rpc: Some(id),
            timeout,
            ..
        } = &ask
        {
            let call = RpcCall {
                id: *id,
                timeout: *timeout,
            };
            inputs.asked_rpc(call, key);
        }
        if let Effect::Http {
            tag,
            req,
            rpc,
            class,
            ..
        } = &ask
        {
            // Offered borrowed, so a full journal refuses it before it is cloned (Codex
            // r4178287660).
            if let Some(journal) = &self.journal {
                let record = RecordRef::HttpRequest {
                    at,
                    conn: key,
                    tag: *tag,
                    rpc: *rpc,
                    req,
                };
                journal.record_ref(*class, wall, record);
            }
            // Told before the request starts, as a replay reads the journal (decision 0171 item
            // 8).
            if rpc.is_none() {
                inputs.journaled_read();
            }
        }
        let last = last.map(|last| (last, (at, wall)));
        self.http.extend(self.start_http(ask, key, now, paid, last));
    }

    /// The request of the HTTP effect `ask`, for the codec of epoch `key`, as it runs beside the
    /// session until it is answered, fails or times out. Its timeout runs from `now`, when the
    /// codec asked; one past the end of the clock bounds nothing, so the request is not sent, nor
    /// is one the runtime cannot make, both before anything is charged (Codex r4179682244), nor
    /// one the buckets refuse (decision 0030): each comes back as [`HttpFailure::NotSent`]; one
    /// `paid` already is not charged again. One that is not takes a kept connection as it is
    /// charged, if there is one, and is charged for the connection it opens otherwise; one whose
    /// kept connection turns out closed is charged for its new one as it opens it, in the class it was
    /// charged as,
    /// and is not sent when the buckets refuse that (decision 0191). A 429
    /// or 418 to it is counted under the scopes it was charged to. `last`, its last check and the
    /// instant it was asked on both of the session's clocks, is asked right before its first
    /// byte, and dropped with a request that does not get that far (decision 0181 item 2). `None`
    /// for any other effect.
    fn start_http(
        &self,
        ask: Effect,
        key: ConnKey,
        now: Instant,
        paid: Option<Paid>,
        last: Option<(LastCheck, At)>,
    ) -> Option<Pending> {
        let charges = http_of(&ask);
        let Effect::Http {
            tag,
            req,
            rpc,
            timeout,
            class,
            ..
        } = ask
        else {
            return None;
        };
        let epoch = key.epoch;
        let deadline = now.checked_add(timeout);
        let last = last.map(|(last, asked)| last.by(after(asked, timeout)));
        // A 429 or 418 answers the request, so it is counted under the request's scopes alone, not
        // its connection's (Codex r4179558360).
        let ready = deadline.zip(http::ready(&req));
        let (rates, connector) = (self.rates.clone(), self.connector.clone());
        let go = ready.zip(charges).and_then(|(ready, [r, c])| {
            // A connection opened in place of the kept one is charged as the request was.
            let class = paid.as_ref().and_then(|paid| paid.class);
            let connect = Request {
                class: class.unwrap_or(c.class),
                ..c
            };
            let kept = match paid {
                Some(paid) => paid.kept,
                None => {
                    let kept = self.kept.take(&req);
                    let charge: &[Request] = if kept.is_some() { &[r] } else { &[r, c] };
                    if rates.charge(now, key, charge).is_err() {
                        kept.into_iter().for_each(|conn| self.kept.untake(conn));
                        return None;
                    }
                    kept
                }
            };
            Some((ready, kept, connect, rates.scopes(key, &r)))
        });
        let back = self.kept.back();
        let max_body = self.http_max_body;
        Some(Box::pin(async move {
            let result = match go {
                Some(((deadline, ready), kept, connect, charged)) => {
                    // Counted as the status arrives, before a body that may fail is read.
                    let mut on_status = |status: StatusCode| {
                        if let 429 | 418 = status.as_u16() {
                            rates.rejected(charged);
                        }
                    };
                    let admit = || rates.charge(Instant::now(), key, &[connect]).is_ok();
                    let over = Over {
                        kept,
                        back,
                        admit: &admit,
                    };
                    connector
                        .http_by(ready, deadline, max_body, &mut on_status, last, over)
                        .await
                }
                None => Err(HttpFailure::NotSent),
            };
            Answered {
                epoch,
                tag,
                rpc,
                class,
                result,
            }
        }))
    }

    /// Stamps an HTTP result as it comes back, under the epoch that asked for it, so it takes
    /// its place in the shard's ingest order even when it is dropped, and journals it there
    /// with the credentials the codec of that epoch names in it: `redact`, the current epoch's
    /// codec's when one is running. A result of an ended epoch has no codec left to ask: all
    /// of it is hashed ([`inbound_spans`]). That holds where one codec serves every epoch (an
    /// order-entry session's, 0053) too, since any call it took after the request was sent may
    /// have changed what its redaction reads, and it is never handed that result (Codex P1
    /// r4215070431 on PR #115).
    pub(crate) fn stamp_http(
        &self,
        redact: Option<Redact<'_>>,
        done: Answered,
    ) -> (Stamp, Answered) {
        let key = ConnKey {
            epoch: done.epoch,
            ..self.current()
        };
        let stamp = self.clock.stamp(key, None);
        // Offered borrowed, its header values raw, so a full journal refuses it before its body
        // is copied (Codex r4178252055, r4179379938); the journal reads them as the codec is
        // handed them, and so does the codec, asked for its spans first. A failure holds no byte
        // of a response and has nothing to name.
        if let Some(journal) = &self.journal {
            let redact = redact.filter(|_| done.epoch == self.current().epoch);
            let spans = with_response(&done.result, |resp| {
                resp.map(|r| self.spans(redact, Inbound::Http(done.tag, r)))
            })
            .unwrap_or_default();
            let headers: Vec<(&str, &[u8])> = match &done.result {
                Ok(r) => r
                    .headers()
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_bytes()))
                    .collect(),
                Err(_) => Vec::new(),
            };
            let result = done.result.as_ref().map_err(|e| *e).map(|r| ResponseRef {
                status: r.status().as_u16(),
                headers: &headers,
                body: r.body(),
                marks: spans.headers(),
                body_redact: spans.body(),
            });
            let answer = RecordRef::HttpResult {
                stamp,
                tag: done.tag,
                result,
            };
            // Under its request's class, or Safety on an order-entry session (decision 0078).
            let class = match self.inbound {
                TrafficClass::Safety => TrafficClass::Safety,
                TrafficClass::Normal => done.class,
            };
            journal.record_ref(class, stamp.recv_wall, answer);
        }
        (stamp, done)
    }

    /// A stamped HTTP result, when the epoch that asked is current; `None` when it ended
    /// (dropped and counted).
    pub(crate) fn admit_http(
        &mut self,
        (stamp, done): (Stamp, Answered),
    ) -> Result<Option<(Stamp, Answered)>, SessionError> {
        let current = self.epochs.admit(Input::Http, stamp.conn)? == Admit::Current;
        Ok(current.then_some((stamp, done)))
    }

    /// Takes the earliest timer and stamps its firing under the epoch that set it, so it takes
    /// its place in ingest order even when dropped; its stamp and tag when that epoch is
    /// current, `None` when it ended (dropped and counted).
    pub(crate) fn take_timer(&mut self) -> Result<Option<(Stamp, TimerTag)>, SessionError> {
        let mut current = None;
        if let Some(Reverse((_, _, epoch, tag))) = self.timers.pop() {
            let key = ConnKey {
                epoch,
                ..self.current()
            };
            let stamp = self.clock.stamp(key, None);
            self.journal(TrafficClass::Normal, stamp.recv_wall, || Record::Timer {
                stamp,
                tag,
            });
            if self.epochs.admit(Input::Timer, key)? == Admit::Current {
                current = Some((stamp, tag));
            }
        }
        Ok(current)
    }

    /// When the earliest pending timer falls due.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.timers.peek().map(|Reverse((at, ..))| *at)
    }
}

/// Calls `f` with `result` as a codec is handed it: the response's status, its headers in
/// order (a value that is not UTF-8 read lossily, as the journal reads it) and its body, or why
/// none came.
pub(crate) fn with_response<R>(
    result: &Result<Response<Bytes>, HttpFailure>,
    f: impl FnOnce(Result<HttpResponse<'_>, HttpFailure>) -> R,
) -> R {
    match result {
        Ok(response) => {
            let values: Vec<_> = response
                .headers()
                .iter()
                .map(|(name, value)| (name.as_str(), String::from_utf8_lossy(value.as_bytes())))
                .collect();
            let headers: Vec<(&str, &str)> = values.iter().map(|(n, v)| (*n, v.as_ref())).collect();
            f(Ok(HttpResponse {
                status: response.status().as_u16(),
                headers: &headers,
                body: response.body(),
            }))
        }
        Err(failure) => f(Err(*failure)),
    }
}

/// The credentials `redact` names in `input` (a codec's `redact_inbound`), and whether they
/// were refused. Spans that do not fit `input` ([`InboundSpans::check`]) are a codec defect and
/// are refused; then, as when there is no codec to ask, all of `input` is marked: the whole
/// body and every header by name and value, so nothing no codec vouched for is journaled
/// verbatim.
fn inbound_spans(redact: Option<Redact<'_>>, input: Inbound<'_>) -> (InboundSpans, bool) {
    let named = redact.map(|redact| redact(input));
    if let Some(spans) = named.as_ref().filter(|s| s.check(input).is_ok()) {
        return (spans.clone(), false);
    }
    let (bytes, headers) = match input {
        Inbound::Frame(frame) => (frame.bytes(), 0),
        Inbound::Http(_, resp) => (resp.body, resp.headers.len()),
    };
    // A body past u32 cannot be journaled at all: the journal refuses it for its size.
    let end = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    let body = (end > 0).then_some(0..end).into_iter().collect();
    let marks = (0..headers as u32).map(|at| (at, HeaderMark::NameAndValue));
    (
        InboundSpans::response(marks.collect(), body),
        named.is_some(),
    )
}

/// The stream a frame or a reconnect names; `None` for a timer or an HTTP request.
pub(crate) fn stream_of(effect: &Effect) -> Option<StreamId> {
    match effect {
        Effect::Send { stream, .. }
        | Effect::Reconnect { stream, .. }
        | Effect::RateLimited { stream, .. } => Some(*stream),
        Effect::Timer { .. } | Effect::Http { .. } => None,
    }
}

/// Whether `effect` asks a socket endpoint of stream `own` to reconnect, which ends its epoch.
fn ends_epoch(effect: &Effect, own: StreamId) -> bool {
    matches!(effect, Effect::Reconnect { stream, .. } if *stream == own)
}

/// What a pong or a close frame is charged: a control frame, which safety traffic may send
/// from the reserve (decision 0030).
const CONTROL: Request = Request {
    charge: RateCharge::one(OpKind::Control, None),
    via: Via::Frame,
    class: TrafficClass::Safety,
};

/// The request of `effect` when it is a frame on stream `own` of a socket endpoint, which the
/// buckets charge; `None` for any other effect.
pub(crate) fn frame_of(effect: &Effect, own: StreamId, socket: bool) -> Option<Request> {
    let frame = socket && matches!(effect, Effect::Send { stream, .. } if *stream == own);
    Request::of(effect).filter(|_| frame)
}

/// Whether `effect` is an HTTP request.
pub(crate) fn is_http(effect: &Effect) -> bool {
    matches!(effect, Effect::Http { .. })
}

/// What the HTTP effect `effect` is charged: the request and, unless it goes over a kept one, the
/// connection it opens, which a limit on new connections counts too (Codex r4179474175), both or
/// neither. `None` for any other effect.
pub(crate) fn http_of(effect: &Effect) -> Option<[Request; 2]> {
    let request = Request::of(effect).filter(|_| is_http(effect))?;
    let connect = Request {
        charge: RateCharge::one(OpKind::Connect, None),
        ..request
    };
    Some([request, connect])
}

/// An effect of a batch waiting its turn ([`Core::run_effects`]).
pub(crate) struct Due {
    effect: Effect,
    /// What was charged for it already, if it was.
    paid: Option<Paid>,
    /// The input it is attributed to.
    origin: Option<Stamp>,
    /// Whether it is of a command the handler was told was sent, or of an on-demand resync
    /// asked before the session read a drain (decision 0171 item 7), which a drain asked since
    /// still executes (decision 0169 item 2).
    reported: bool,
    /// The last check of an order-entry session's HTTP request (decision 0181 item 2).
    last: Option<LastCheck>,
}

/// What an effect charged already was charged as.
#[derive(Default)]
struct Paid {
    /// The kept connection an HTTP request goes over, or `None` for the new one it was charged for
    /// (decision 0191).
    kept: Option<Conn>,
    /// The class it was charged as, where that is not its own.
    class: Option<TrafficClass>,
}

/// Effects charged together, each with what was charged for it ([`Core::charge_all`]).
pub(crate) struct Charged(Vec<(Effect, Paid)>);

impl Charged {
    /// Whether an HTTP request is among them.
    pub(crate) fn has_http(&self) -> bool {
        self.0.iter().any(|(effect, _)| is_http(effect))
    }
}

/// The next of `effects` for `core` to execute: a frame on `core`'s own stream of a socket
/// endpoint is charged on connection `key` as its turn comes, unless it was already, and one the
/// buckets refuse is dropped unwritten (decision 0030); an HTTP request is charged as it starts
/// ([`Core::start_http`]). Once the drain has been asked, the first not of a command reported
/// sent is dropped unexecuted and uncharged with the rest of the batch behind it, which holds only
/// what a write took meanwhile, never a command's reported sent; the reconnects among them are noted
/// for the drain ([`Core::not_executed`], decision 0169 item 2).
fn next_admitted(
    effects: &mut VecDeque<Due>,
    core: &mut Core,
    key: ConnKey,
    socket: bool,
) -> Option<Due> {
    while let Some(due) = effects.pop_front() {
        if core.draining() && !due.reported {
            let rest = std::mem::take(effects);
            let dropped = std::iter::once(&due).chain(&rest);
            core.not_executed(dropped.map(|due| &due.effect));
            return None;
        }
        let request = frame_of(&due.effect, core.own, socket).filter(|_| due.paid.is_none());
        if request.is_none_or(|r| core.rates.charge(Instant::now(), key, &[r]).is_ok()) {
            return Some(due);
        }
    }
    None
}

/// Resolves once the drain `asked` has been asked; never on a session that has no drain, nor
/// once the control has dropped, which the stop's own channel says.
pub(crate) async fn asked(asked: &mut Option<watch::Receiver<Option<DrainBound>>>) {
    let dropped = match asked {
        Some(asked) => asked.wait_for(Option::is_some).await.is_err(),
        None => true,
    };
    if dropped {
        std::future::pending::<()>().await;
    }
}

/// Sends a close frame on connection `key` if the buckets admit it, charged as a control
/// frame (Codex r4179720976), and the socket takes it now, without waiting on a peer that
/// stopped reading; the socket closes when it is dropped either way.
pub(crate) fn close(ws: &mut impl Wire, rates: &RateLimiter, key: ConnKey) {
    if rates.charge(Instant::now(), key, &[CONTROL]).is_ok() {
        ws.close_now();
    }
}

/// The record of a WebSocket control message a session received: a ping's or pong's payload,
/// or a close frame's code and reason. `None` for a data frame, and for a raw frame, which
/// only a sender builds: the WebSocket layer reads none, so it takes no place in ingest order.
fn ws_control(message: &Message) -> Option<WsControl> {
    Some(match message {
        Message::Ping(payload) => WsControl::Ping(Opaque(payload.to_vec())),
        Message::Pong(payload) => WsControl::Pong(Opaque(payload.to_vec())),
        Message::Close(close) => WsControl::Close(close.as_ref().map(|c| CloseRec {
            code: c.code.into(),
            reason: c.reason.as_str().to_owned(),
        })),
        Message::Text(_) | Message::Binary(_) | Message::Frame(_) => return None,
    })
}

/// The next message on the socket; a poll endpoint has none, ever.
pub(crate) async fn next_frame(
    ws: &mut Option<impl Wire>,
) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
    match ws {
        Some(ws) => ws.next().await,
        None => std::future::pending().await,
    }
}

/// Sleeps until `at`, or forever when there is no deadline.
pub(crate) async fn sleep_or_never(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_safety_write_attributed_to_a_frame_with_a_kernel_receive_time_has_a_tick_to_wire() {
        let conn = ConnKey { conn: 1, epoch: 0 };
        let clock = IngestClock::new();
        let frame = clock.stamp(conn, Some(KernelRxNs(1_000)));
        let (own, safety) = (StreamId(4), TrafficClass::Safety);
        let tick = tick_to_wire(own, safety, Some(frame), WallNs(1_250));
        assert_eq!(
            tick,
            Some(TickToWire {
                stream: own,
                frame,
                nanos: 250
            })
        );
        // A wall clock stepped back between the two reads as negative.
        let back = tick_to_wire(own, safety, Some(frame), WallNs(900));
        assert_eq!(back.map(|t| t.nanos), Some(-100));
        let normal = tick_to_wire(own, TrafficClass::Normal, Some(frame), WallNs(1_250));
        let timer = tick_to_wire(own, safety, Some(clock.stamp(conn, None)), WallNs(1_250));
        let unattributed = tick_to_wire(own, safety, None, WallNs(1_250));
        assert_eq!((normal, timer, unattributed), (None, None, None));
    }

    /// A clock's `Debug` names the consumer's wall clock it reads and shows nothing of it.
    #[test]
    fn a_consumers_wall_clock_is_shown_by_name_alone() {
        struct Fixed;
        impl WallClock for Fixed {
            fn now(&self) -> WallNs {
                WallNs(7)
            }
        }
        let clock = IngestClock::with_wall(Fixed);
        assert_eq!(clock.now().1, WallNs(7));
        assert_eq!(format!("{:?}", Wall(Rc::new(Fixed))), "Wall");
        let shown = format!("{clock:?}");
        assert!(shown.contains("wall: Some(Wall)"), "{shown}");
        assert!(!format!("{:?}", IngestClock::new()).contains("Wall)"));
    }

    #[test]
    /// Decision 0100, Codex P2 r4309119905 on PR #164: the clock names an input as handled only
    /// while a handler is called with its events, whichever clone the call goes through; a
    /// stamp alone, or a session waiting between an input's events and its effects, names none.
    fn a_clock_names_the_input_being_handled_only_while_its_events_are_handed_on() {
        let clock = IngestClock::new();
        let shared = clock.clone();
        let conn = ConnKey { conn: 1, epoch: 0 };
        assert_eq!((clock.handling(), clock.next_seq()), (None, 0));
        let first = clock.stamp(conn, None);
        assert_eq!((shared.handling(), shared.next_seq()), (None, 1));
        let second = shared.stamp(conn, Some(KernelRxNs(5)));
        let seen = clock.attributing(first, || {
            let inner = shared.attributing(second, || clock.handling());
            (inner, shared.handling())
        });
        assert_eq!(seen, (Some(second), Some(first)));
        assert_eq!((clock.handling(), clock.next_seq()), (None, 2));
    }

    /// FBC-066n: a replayed clock reads no wall clock. Its wall time is the origin's, then the
    /// last replayed record's, moved on by the monotonic time since; a replayed input keeps its
    /// recorded instant unless an input was stamped later, when it takes that one, so ingest
    /// order never goes back in time.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_replayed_clock_reads_its_wall_time_from_the_last_replayed_record() {
        const MS: u64 = 1_000_000;
        let clock = IngestClock::replayed(WallNs(7_000 * MS as i64));
        assert!(clock.is_replayed() && !IngestClock::new().is_replayed());
        assert_eq!(clock.now(), (MonoNs(0), WallNs(7_000 * MS as i64)));
        tokio::time::advance(Duration::from_millis(2)).await;
        assert_eq!(clock.now(), (MonoNs(2 * MS), WallNs(7_002 * MS as i64)));
        let conn = ConnKey { conn: 1, epoch: 3 };
        let recorded = |mono: u64, wall: i64| Stamp {
            ingest_seq: 99,
            kernel_rx: Some(KernelRxNs(5)),
            recv_mono: MonoNs(mono),
            recv_wall: WallNs(wall),
            conn,
        };
        // A record's own instant, on both clocks: the anchor from now on.
        let first = clock.restamp(recorded(MS, 9_000));
        assert_eq!(
            first,
            Stamp {
                ingest_seq: 0,
                ..recorded(MS, 9_000)
            }
        );
        assert_eq!(clock.now(), (MonoNs(2 * MS), WallNs(9_000 + MS as i64)));
        // An input stamped now, at 2 ms: a record of 1.5 ms after it takes 2 ms.
        let live = clock.stamp(conn, None);
        assert_eq!((live.ingest_seq, live.recv_mono), (1, MonoNs(2 * MS)));
        let late = clock.restamp(recorded(3 * MS / 2, 20_000));
        assert_eq!(late.ingest_seq, 2);
        assert_eq!(
            (late.recv_mono, late.recv_wall),
            (MonoNs(2 * MS), WallNs(20_000 + MS as i64 / 2))
        );
        // A consumer input keeps its instant, or takes the latest one stamped.
        assert_eq!(clock.retick(MonoNs(MS)), (3, MonoNs(2 * MS)));
        assert_eq!(clock.retick(MonoNs(5 * MS)), (4, MonoNs(5 * MS)));
        // Nothing reads earlier than the latest instant stamped.
        assert_eq!(clock.now().0, MonoNs(5 * MS));
        assert_eq!(clock.tick().1, MonoNs(5 * MS));
    }

    /// A live clock's replayed input keeps its recorded times, anchoring nothing.
    #[test]
    fn a_live_clock_restamps_a_replayed_input_with_its_recorded_times() {
        let clock = IngestClock::new();
        let recorded = Stamp {
            ingest_seq: 99,
            kernel_rx: None,
            recv_mono: MonoNs(3),
            recv_wall: WallNs(4),
            conn: ConnKey { conn: 1, epoch: 0 },
        };
        let stamped = clock.restamp(recorded);
        assert_eq!(
            stamped,
            Stamp {
                ingest_seq: 0,
                ..recorded
            }
        );
        assert_eq!(clock.retick(MonoNs(2)), (1, MonoNs(2)));
    }

    #[test]
    fn a_replayed_wall_time_saturates_at_the_ends_of_the_clock() {
        let anchor = |mono: u64, wall: i64| Replayed {
            mono: MonoNs(mono),
            wall: WallNs(wall),
            last: MonoNs(mono),
        };
        assert_eq!(
            anchor(u64::MAX, i64::MIN + 5).wall_at(MonoNs(0)),
            WallNs(i64::MIN)
        );
        assert_eq!(
            anchor(0, i64::MAX - 5).wall_at(MonoNs(u64::MAX)),
            WallNs(i64::MAX)
        );
        assert_eq!(anchor(10, 100).wall_at(MonoNs(4)), WallNs(94));
    }

    #[test]
    fn clones_of_a_clock_share_one_ingest_sequence() {
        let clock = IngestClock::default();
        let other = clock.clone();
        let conn = ConnKey { conn: 1, epoch: 2 };
        let seqs = [
            clock.stamp(conn, None),
            other.stamp(conn, None),
            clock.stamp(conn, None),
        ];
        assert_eq!(seqs.map(|s| s.ingest_seq), [0, 1, 2]);
        assert!(seqs.iter().all(|s| s.conn == conn && s.kernel_rx.is_none()));
        assert!(seqs[0].recv_mono <= seqs[2].recv_mono);
    }

    /// Codex r4178725031, r4178988952: a response is offered to the journal as the codec is
    /// handed it, each header value that is not UTF-8 read lossily and a secret one as it came
    /// (the journal writes its digest), so what is journaled is what the codec saw and its size
    /// is the journal's own encoding of it.
    #[test]
    fn a_response_is_offered_as_the_codec_is_handed_it() {
        let response = Response::builder()
            .status(201)
            .header(
                "x-raw",
                hyper::header::HeaderValue::from_bytes(&[b'a', 0xFF, 0xFE, b'b']).unwrap(),
            )
            .header("set-cookie", "sid=a-long-session-credential")
            .body(Bytes::from_static(b"body"))
            .unwrap();
        let handed = with_response(&Ok(response), |r| {
            let r = r.unwrap();
            let headers: Vec<(String, String)> = r
                .headers
                .iter()
                .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
                .collect();
            (r.status, headers, r.body.to_vec())
        });
        assert_eq!(
            handed,
            (
                201,
                vec![
                    ("x-raw".into(), "a\u{FFFD}\u{FFFD}b".into()),
                    ("set-cookie".into(), "sid=a-long-session-credential".into()),
                ],
                b"body".to_vec()
            )
        );
        let failed = with_response(&Err(HttpFailure::TimedOut), |r| r.map(|_| ()));
        assert_eq!(failed, Err(HttpFailure::TimedOut));
    }

    /// FBC-drf: a control message is journaled with its payload, or its close code and reason;
    /// a data frame is none, nor is a raw frame, which the WebSocket layer never reads.
    /// FBC-tnsf: only a frame or a reconnect names a stream another connection may take.
    #[test]
    fn a_frame_or_reconnect_names_its_stream_and_a_timer_or_request_none() {
        let stream = StreamId(2);
        let reconnect = Effect::Reconnect {
            stream,
            reason: "test",
        };
        let timer = Effect::Timer {
            tag: TimerTag(1),
            after: Duration::ZERO,
        };
        assert_eq!(stream_of(&reconnect), Some(stream));
        assert_eq!(stream_of(&timer), None);
    }

    #[tokio::test]
    async fn provider_rate_effect_updates_the_shared_budget_without_writing_or_answering() {
        use crate::ratelimit::{RateUserKey, SafetyReserve};
        use fbc_core::{LimitScope, RateLimit, TagSet};

        let limits = [
            RateLimit {
                scope: LimitScope::User,
                ops: TagSet::of(&[OpKind::Place]),
                per: Duration::from_secs(60),
                units: 10,
            },
            RateLimit {
                scope: LimitScope::User,
                ops: TagSet::of(&[OpKind::Cancel]),
                per: Duration::from_secs(60),
                units: 10,
            },
        ];
        let rates = RateLimiter::for_user(
            RateUserKey::new(0x7a00_2001),
            &limits,
            SafetyReserve::percent(50).unwrap(),
        )
        .unwrap();
        let (tx, stop) = watch::channel(());
        let pacing = ReconnectPacing::new(
            Duration::from_millis(10),
            Duration::from_millis(100),
            10,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut core = Core::new(CoreConfig {
            own: StreamId(1),
            connector: Connector::new(crate::ProxyConfig::Direct),
            clock: IngestClock::new(),
            pacing,
            write_stall: Duration::from_secs(1),
            conn: 1,
            stop,
            http_max_body: 0,
            http_keep: HttpKeep::none(),
            rates: rates.clone(),
        });
        let mut fx = Effects::new();
        let effect = Effect::RateLimited {
            stream: StreamId(1),
            charge: Some(RateCharge::one(OpKind::Place, None)),
            retry_after: Some(Duration::from_secs(5)),
        };
        assert_eq!(stream_of(&effect), Some(StreamId(1)));
        assert_eq!(Request::of(&effect), None);
        fx.push(effect);
        assert!(
            core.execute(&mut None::<WebSocket>, &mut Nothing(false), fx, false, None)
                .await
                .unwrap()
        );
        let now = Instant::now();
        let conn = core.current();
        let request = |op| Request {
            charge: RateCharge::one(op, None),
            via: fbc_core::Via::Frame,
            class: TrafficClass::Safety,
        };
        assert!(rates.charge(now, conn, &[request(OpKind::Place)]).is_err());
        assert!(rates.charge(now, conn, &[request(OpKind::Cancel)]).is_ok());
        assert_eq!(rates.counts().rejected.user, 1);
        drop(tx);
    }

    #[test]
    fn a_control_message_is_recorded_with_what_it_carries() {
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;
        use tokio_tungstenite::tungstenite::protocol::frame::Frame;
        let close = CloseFrame {
            code: 4000.into(),
            reason: "bye".into(),
        };
        let cases = [
            (
                Message::Ping(b"p".to_vec().into()),
                Some(WsControl::Ping(Opaque(b"p".to_vec()))),
            ),
            (
                Message::Pong(Vec::new().into()),
                Some(WsControl::Pong(Opaque(Vec::new()))),
            ),
            (Message::Close(None), Some(WsControl::Close(None))),
            (
                Message::Close(Some(close)),
                Some(WsControl::Close(Some(CloseRec {
                    code: 4000,
                    reason: "bye".into(),
                }))),
            ),
            (Message::text("t"), None),
            (Message::binary(vec![1]), None),
            (Message::Frame(Frame::ping(vec![2])), None),
        ];
        for (message, want) in cases {
            assert_eq!(ws_control(&message), want, "{message:?}");
        }
    }

    /// Inputs that take what they are handed and ask for nothing; halted when `.0` says so.
    struct Nothing(bool);

    impl EpochInputs for Nothing {
        fn redact_inbound(&self, _: Inbound<'_>) -> InboundSpans {
            InboundSpans::NONE
        }
        fn ring(&mut self, _: &mut Epochs, _: Stamp, _: TimerTag, _: &mut Effects) {}
        fn answer(&mut self, _: &mut Epochs, _: Stamp, _: Answered, _: &mut Effects) {}
        fn on_tick_to_wire(&mut self, _: TickToWire) {}
        fn halted(&self) -> bool {
            self.0
        }
    }

    /// A connection whose every write fails, its error's text holding what was written.
    struct Refuses;

    impl Wire for Refuses {
        async fn send(&mut self, message: Message) -> Result<(), WsError> {
            let error = std::io::Error::new(std::io::ErrorKind::BrokenPipe, message.to_string());
            Err(WsError::Io(error))
        }
        async fn next(&mut self) -> Option<Result<Message, WsError>> {
            None
        }
        fn close_now(&mut self) {}
        fn kernel_rx(&self) -> Option<KernelRxNs> {
            None
        }
    }

    /// FBC-dmlw: a write that fails is noted as what ended the epoch, by the error's kind and not
    /// its text; what comes after it ended is not what ended it, and the next epoch begins with
    /// nothing noted.
    #[tokio::test]
    async fn a_failed_write_is_noted_as_what_ended_the_epoch_and_nothing_after_it() {
        let reserve = crate::ratelimit::SafetyReserve::percent(0).unwrap();
        let (_control, stop) = watch::channel(());
        let ms = Duration::from_millis;
        let pacing = ReconnectPacing::new(ms(10), ms(100), 10, ms(1_000), ms(1_000)).unwrap();
        let mut core = Core::new(CoreConfig {
            own: StreamId(1),
            connector: Connector::new(crate::ProxyConfig::Direct),
            clock: IngestClock::new(),
            pacing,
            write_stall: ms(1_000),
            conn: 1,
            stop,
            http_max_body: 0,
            http_keep: HttpKeep::none(),
            rates: RateLimiter::new(&[], reserve).unwrap(),
        });
        core.opened(core.current());
        let mut fx = Effects::new();
        fx.push(Effect::Send {
            stream: StreamId(1),
            frame: fbc_core::WireSlice::plain(b"token".to_vec()),
            rpc: None,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Control, None),
        });
        let open = core
            .execute(&mut Some(Refuses), &mut Nothing(false), fx, false, None)
            .await;
        assert_eq!(open, Ok(false));
        core.note_end(EndCause::Silence);
        let failed = EndCause::WriteFailed(Cause::Io(std::io::ErrorKind::BrokenPipe));
        assert_eq!(core.end_cause(), failed);
        core.note_end(EndCause::Silence);
        core.opened(core.current());
        assert_eq!(core.cause, None);
    }

    /// FBC-bnl: once the control has dropped, or the inputs halted, the core executes no
    /// effect, so what was asked for while a write waited is not executed after a stop that
    /// came as it completed, nor after a timer firing that ended the session (Reviewer B, B1).
    #[tokio::test]
    async fn once_the_control_dropped_or_the_inputs_halted_no_effect_is_executed() {
        let reserve = crate::ratelimit::SafetyReserve::percent(0).unwrap();
        let (tx, stop) = watch::channel(());
        let ms = Duration::from_millis;
        let pacing = ReconnectPacing::new(ms(10), ms(100), 10, ms(1_000), ms(1_000)).unwrap();
        let mut core = Core::new(CoreConfig {
            own: StreamId(1),
            connector: Connector::new(crate::ProxyConfig::Direct),
            clock: IngestClock::new(),
            pacing,
            write_stall: ms(1_000),
            conn: 1,
            stop,
            http_max_body: 0,
            http_keep: HttpKeep::none(),
            rates: RateLimiter::new(&[], reserve).unwrap(),
        });
        let timer = || Effect::Timer {
            tag: TimerTag(1),
            after: Duration::ZERO,
        };
        let mut fx = Effects::new();
        fx.push(timer());
        let open = core
            .execute(&mut None::<WebSocket>, &mut Nothing(false), fx, false, None)
            .await;
        assert_eq!((open, core.next_deadline().is_some()), (Ok(true), true));
        // No market-data request awaits an answer: a frame of one is nothing to the inputs.
        let call = fbc_core::RpcCall {
            id: fbc_core::RpcId(1),
            timeout: Duration::ZERO,
        };
        Nothing(false).sent_rpc(call);
        // Nor is one asked as an HTTP request.
        Nothing(false).asked_rpc(call, ConnKey { conn: 1, epoch: 0 });
        let fired = core.fire(&mut None::<WebSocket>, &mut Nothing(false)).await;
        assert_eq!((fired, core.next_deadline()), (Ok(true), None));
        let mut fx = Effects::new();
        fx.push(timer());
        let open = core
            .execute(&mut None::<WebSocket>, &mut Nothing(true), fx, false, None)
            .await;
        assert_eq!((open, core.next_deadline()), (Ok(false), None));
        drop(tx);
        let mut fx = Effects::new();
        fx.push(timer());
        let open = core
            .execute(&mut None::<WebSocket>, &mut Nothing(false), fx, false, None)
            .await;
        assert_eq!((open, core.next_deadline()), (Ok(false), None));
    }

    /// FBC-yfc7, decision 0191 items 3, 7 and 8: a connection opened in place of a kept one that
    /// had closed is charged as the request was, not as its codec labelled it, so one charged as
    /// Normal stops at the reserve; and a batch the buckets refuse leaves its kept connections as
    /// they were.
    #[tokio::test]
    async fn a_replacement_connection_is_charged_as_its_request_was() {
        use crate::http_keep::tests::Told;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", server.local_addr().unwrap());
        let ms = Duration::from_millis;
        let limit = |op, units| fbc_core::RateLimit {
            scope: fbc_core::LimitScope::Ip,
            ops: fbc_core::TagSet::of(&[op]),
            per: Duration::from_secs(3_600),
            units,
        };
        // Four connections, two of them for safety traffic; six queries, three of them.
        let limits = [limit(OpKind::Connect, 4), limit(OpKind::Query, 6)];
        let reserve = crate::ratelimit::SafetyReserve::percent(50).unwrap();
        let rates = RateLimiter::new(&limits, reserve).unwrap();
        let (_control, stop) = watch::channel(());
        let core = Core::new(CoreConfig {
            own: StreamId(1),
            connector: Connector::new(crate::ProxyConfig::Direct),
            clock: IngestClock::new(),
            pacing: ReconnectPacing::new(ms(10), ms(100), 10, ms(1_000), ms(1_000)).unwrap(),
            write_stall: ms(1_000),
            conn: 1,
            stop,
            http_max_body: 64,
            http_keep: HttpKeep::new(2, Duration::from_secs(3_600)).unwrap(),
            rates: rates.clone(),
        });
        let ask = || Effect::Http {
            tag: fbc_core::HttpTag(1),
            req: fbc_core::HttpRequest {
                method: fbc_core::HttpMethod::Get,
                url: fbc_core::WireUrl::plain(url.clone()),
                headers: Vec::new(),
                body: fbc_core::WireSlice::plain(Vec::new()),
            },
            rpc: None,
            timeout: Duration::from_secs(30),
            class: TrafficClass::Safety,
            charge: RateCharge::one(OpKind::Query, None),
        };
        let start = |paid| {
            let started = core.start_http(ask(), core.current(), Instant::now(), paid, None);
            started.expect("an HTTP effect")
        };
        let answers = async || {
            let accept = tokio::time::timeout(Duration::from_secs(10), server.accept());
            let (mut stream, _) = accept.await.expect("a connection").unwrap();
            assert!(stream.read(&mut [0; 1024]).await.unwrap() > 0);
            let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(answer).await.unwrap();
            stream
        };
        let used = |limit| rates.used(Instant::now(), limit, crate::BucketKey::Shared);
        let status = |done: Answered| done.result.map(|r| r.status().as_u16());

        // Two at once open two connections.
        let two = async { tokio::join!(start(None), start(None)) };
        let (_, (first, second)) = tokio::join!(two, async { (answers().await, answers().await) });
        assert_eq!((used(0), used(1)), (2, 2));

        // No room for two more as Normal: both stay kept, in the order they were.
        let newest = |core: &Core| {
            let conn = core.kept.take(match &ask() {
                Effect::Http { req, .. } => req,
                _ => unreachable!(),
            });
            let conn = conn.expect("kept");
            let since = conn.idle_since();
            core.kept.untake(conn);
            since
        };
        let before = newest(&core);
        let normal = Some(TrafficClass::Normal);
        assert!(core.charge_all(vec![ask(), ask()], normal).is_err());
        assert_eq!((used(0), used(1), newest(&core)), (2, 2, before));

        // Charged as Normal, its kept connection closed: another would draw on the reserve.
        let taken = core.charge_all(vec![ask()], normal).ok().unwrap();
        let (_, mut paid) = taken.0.into_iter().next().unwrap();
        // Charged as labelled, Safety: another may.
        let taken = core.charge_all(vec![ask()], None).ok().unwrap();
        let (_, mut safety) = taken.0.into_iter().next().unwrap();
        // Until each connection's own socket shows the server's close.
        let told = [
            Told::by(paid.kept.as_mut().expect("kept")).await,
            Told::by(safety.kept.as_mut().expect("kept")).await,
        ];
        drop((first, second));
        for told in told {
            told.has_come().await;
        }
        assert_eq!((used(0), used(1)), (2, 4));
        assert_eq!(status(start(Some(paid)).await), Err(HttpFailure::NotSent));
        assert_eq!(used(0), 2);
        let (done, _stream) = tokio::join!(start(Some(safety)), answers());
        assert_eq!((status(done), used(0), used(1)), (Ok(200), 3, 4));

        // One charged as it starts and refused leaves the connection it would have taken.
        let [query, _] = http_of(&ask()).unwrap();
        rates
            .charge(Instant::now(), core.current(), &[query, query])
            .unwrap();
        assert_eq!(status(start(None).await), Err(HttpFailure::NotSent));
        assert_eq!((used(0), used(1)), (3, 6));
        newest(&core);
    }
}
