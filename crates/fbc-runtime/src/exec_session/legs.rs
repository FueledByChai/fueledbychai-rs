//! The order-entry session's other endpoints (FBC-tnsf, decision 0115): every connection
//! [`VenueFactory::plan_exec`](fbc_core::VenueFactory::plan_exec) plans after the first, which
//! carries the orders. Each is a [`Leg`]: its own connection number, epochs, pacing, timers and
//! HTTP requests on a [`Core`] of its own, connected, read and reconnected beside the order
//! connection by the one thread that drives the session, with the session's one codec and
//! handler. What a codec asks for on one connection for another's stream is handed back by the
//! core that took it ([`Core::spilled`]) and executed on that stream's own connection
//! ([`route`]).

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use fbc_core::{ConnKey, CtxCall, Effects, ExecCodec, Inbound, KernelRxNs, Stamp, StreamId};
use fbc_journal::ControlEvent;
use futures_util::{FutureExt, StreamExt};
use tokio::time::Instant;

use super::{
    Decoding, DrainRun, Drained, ExecHandler, ExecSessionError, Feed, Sink, context, poll_drained,
    read_drained, tell_end, together,
};
use crate::auth::{LoginFailed, Opening};
use crate::end_cause::{EndCause, read_end};
use crate::in_process::Link;
use crate::journal::Journal;
use crate::liveness::Alive;
use crate::session_core::{
    Answered, Attempt, Core, EpochInputs, NotLoggedIn, Wire, WsError, close, next_frame,
    sleep_or_never, stream_of,
};
use crate::ws::Message;

/// What a connection attempt resolves to: the open link, or `Err` when it failed, holding why when
/// it was its login that did (decision 0195).
type Dialed = Result<Link, Option<LoginFailed>>;

/// A leg's attempt under way, shared with the run that drives it ([`Legs::let_go_with`]), so it
/// ends with that run, its login's values and its socket let go, and not only with the session.
type Dialing = Rc<RefCell<Option<Pin<Box<dyn Future<Output = Dialed>>>>>>;

/// How many ways a leg's wait can wake: its connection (an attempt due, a dial done or a
/// frame), a timer, an HTTP result.
const LEG_WAKES: u8 = 3;

/// Where one of the session's other endpoints is.
enum State {
    /// Waiting for the pacing's next attempt, once the buckets admit it; `None` when no attempt
    /// will come (the pacing allows none, or the session has run).
    Waiting(Option<Instant>),
    /// An attempt under way, on [`Leg::dialing`], until its deadline.
    Dialing(Option<Instant>),
    /// Connected in epoch `key`, on [`Leg::ws`].
    Open(ConnKey),
}

/// One of the session's other endpoints: a connection of its own, on its own core.
pub(super) struct Leg {
    pub(super) core: Core,
    stream: StreamId,
    url: String,
    /// Where each attempt's credential headers come from (decisions 0116, 0195), shared with the
    /// attempt under way.
    opening: Rc<Opening>,
    state: State,
    /// The attempt under way, while the leg is [`State::Dialing`].
    dialing: Dialing,
    /// The open connection, while the leg is [`State::Open`].
    ws: Option<Link>,
    /// Which way the leg's next wait polls first, of [`LEG_WAKES`].
    turn: u8,
    /// The epoch journaled closed as the control dropped, so it is not journaled closed again.
    closed_early: Option<ConnKey>,
    /// The consumer's silence window (decision 0160).
    silence: Duration,
    /// How long after its open each epoch rotates: `None` where the venue declares no
    /// order-entry lifetime (decision 0160).
    rotate_after: Option<Duration>,
    /// The open epoch's window and rotation, while the leg is [`State::Open`].
    alive: Option<Alive>,
}

/// What woke a leg.
pub(super) enum LegWake {
    /// The pacing's next attempt fell due.
    Attempt,
    /// An attempt ended: its link, or why there is none ([`Dialed`]).
    Dialed(Dialed),
    /// A frame read off epoch `key`, the kernel's receive time of its last packet when known,
    /// or the connection's end.
    Frame(
        Option<Result<Message, WsError>>,
        ConnKey,
        Option<KernelRxNs>,
    ),
    /// The leg's earliest timer fell due.
    Timer,
    /// An HTTP request the leg's codec calls asked for came back.
    Http(Answered),
    /// The open epoch's silence window ran out with no frame waiting (decision 0160 item 3).
    Silent,
    /// Epoch `key`'s rotation fell due (decision 0160 item 6).
    Rotate(ConnKey),
}

/// What follows a leg's end: nothing (a stop or a session error), the pacing told of a drop,
/// or a rotation's next epoch, opened without the floor (decision 0160 item 6).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Then {
    Stop,
    Drop,
    Rotate,
}

/// The session's other endpoints, in plan order.
#[derive(Default)]
pub(super) struct Legs {
    legs: Vec<Leg>,
    /// Which leg the next wait polls first.
    turn: usize,
}

/// The order connection as a leg's input sees it: its core, its socket, and whether its epoch
/// is still open.
pub(super) struct Primary<'a> {
    pub(super) core: &'a mut Core,
    pub(super) ws: &'a mut Option<Link>,
    pub(super) open: bool,
}

impl Leg {
    pub(super) fn new(
        core: Core,
        stream: StreamId,
        url: String,
        opening: Opening,
        silence: Duration,
        rotate_after: Option<Duration>,
    ) -> Leg {
        Leg {
            core,
            stream,
            url,
            opening: Rc::new(opening),
            state: State::Waiting(None),
            dialing: Dialing::default(),
            ws: None,
            turn: 0,
            closed_early: None,
            silence,
            rotate_after,
            alive: None,
        }
    }

    /// The epoch the leg is connected in, if it is.
    fn open_key(&self) -> Option<ConnKey> {
        match &self.state {
            State::Open(key) => Some(*key),
            State::Waiting(_) | State::Dialing(..) => None,
        }
    }

    /// Waits for what wakes the leg next: polled fairly from the way after the last wait's
    /// first, so frames that keep arriving starve no timer or result (as the order connection
    /// does). Cancel-safe: an attempt under way is kept across waits.
    async fn next(&mut self) -> LegWake {
        let first = self.turn;
        self.turn = (first + 1) % LEG_WAKES;
        let mut timer = pin!(sleep_or_never(self.core.next_deadline()));
        let http = &mut self.core.http;
        // No result waits: none can be added while the leg waits.
        let mut no_http = false;
        let alive = self.alive.as_ref();
        let deadlines = alive.map(|a| (a.silent_at, a.rotate_at));
        let mut conn = pin!(connection(
            &mut self.state,
            &self.dialing,
            &mut self.ws,
            deadlines
        ));
        poll_fn(|cx| {
            for n in 0..LEG_WAKES {
                let wake = match (first + n) % LEG_WAKES {
                    0 => conn.as_mut().poll(cx),
                    // No codec timer fires once the window has run out (decision 0160 item 3).
                    1 if alive.is_some_and(|a| a.silent_by(Instant::now())) => Poll::Pending,
                    1 => timer.as_mut().poll(cx).map(|()| LegWake::Timer),
                    _ if no_http => Poll::Pending,
                    _ => match http.poll_next_unpin(cx) {
                        Poll::Ready(Some(done)) => Poll::Ready(LegWake::Http(done)),
                        Poll::Ready(None) => {
                            no_http = true;
                            Poll::Pending
                        }
                        Poll::Pending => Poll::Pending,
                    },
                };
                if wake.is_ready() {
                    return wake;
                }
            }
            Poll::Pending
        })
        .await
    }

    /// The attempt the pacing allows fell due: started when the buckets admit a connection,
    /// otherwise held until they would (decision 0030), as [`Core::connect`] does. `codec` plans
    /// its login, when the endpoint names one (decision 0195).
    fn attempt(&mut self, codec: &dyn ExecCodec) {
        let now = Instant::now();
        let prepaid = match self.core.charge_opening(now) {
            Ok(prepaid) => prepaid,
            Err(refused) => {
                self.state = State::Waiting(refused.ready_at);
                return;
            }
        };
        self.core.pacer.attempted(now);
        self.core.counters.attempts += 1;
        let deadline = now.checked_add(self.core.pacer.deadline());
        let (connector, url) = (self.core.connector.clone(), self.url.clone());
        let opening = Rc::clone(&self.opening);
        let attempt = Attempt {
            login: opening.plan(codec),
            key: self.core.current(),
            deadline,
            prepaid,
        };
        let dial = async move {
            let ws = opening.open(&connector, &url, attempt).await;
            ws.map(Link::Socket)
        };
        *self.dialing.borrow_mut() = Some(Box::pin(dial));
        self.state = State::Dialing(deadline);
    }

    /// Whether the open epoch's rotation has fallen due by now with its window not run out
    /// (decision 0160 item 6): a window run out is left to the next wait, which hears a frame
    /// already waiting before it finds the silence (item 3).
    fn rotation_due(&self) -> bool {
        let now = Instant::now();
        let due = |alive: &Alive| alive.rotates_by(now) && !alive.silent_by(now);
        self.alive.as_ref().is_some_and(due)
    }

    /// Rotates epoch `key`: counted, and ended with no floor to wait (decision 0160 item 6).
    fn rotate(&mut self, feed: &mut Feed<'_>, key: ConnKey) -> Result<(), ExecSessionError> {
        self.core.counters.rotations += 1;
        self.core.note_end(EndCause::Rotation);
        self.end(feed, key, Then::Rotate)
    }

    /// An attempt that did not open ([`Core::not_opened`]): the next waits on the pacing. Why, when
    /// its login failed.
    fn failed(&mut self, why: Option<LoginFailed>) -> Option<NotLoggedIn> {
        let failed = self.core.not_opened(why);
        self.state = State::Waiting(self.core.pacer.next_attempt(Instant::now()));
        failed
    }

    /// Stamps one message of epoch `key` and decodes it inside the venue's decode scope, as
    /// the order connection's are; the codec's effects go in `fx`. The stamp of a data frame.
    fn decode(
        &mut self,
        feed: &mut Feed<'_>,
        key: ConnKey,
        rx: Option<KernelRxNs>,
        message: &Message,
        fx: &mut Effects,
    ) -> Option<Stamp> {
        let codec = &*feed.codec;
        let redact = |input: Inbound<'_>| codec.redact_inbound(input);
        let (stamp, raw) = self.core.take_in(&redact, key, rx, message)?;
        let mut sink = Sink {
            handler: &mut *feed.handler,
            epochs: &mut self.core.epochs,
            stop: &self.core.stop,
            stamp,
            rpcs: &mut *feed.rpcs,
            orders: feed.orders,
            own: feed.own,
            conn: feed.conn,
        };
        let decoding = Decoding {
            caps: feed.caps,
            ns: feed.ns,
            specs: feed.specs,
        };
        let decoded = decoding.frame(&mut *feed.codec, self.stream, raw, &mut sink, fx);
        if decoded.is_err() {
            *feed.decode_errors += 1;
            feed.handler.on_decode_error(stamp.conn);
        }
        Some(stamp)
    }

    /// Ends epoch `key` for what was noted as its cause ([`Core::note_end`]), as
    /// [`Self::end_for`] does.
    fn end(
        &mut self,
        feed: &mut Feed<'_>,
        key: ConnKey,
        then: Then,
    ) -> Result<(), ExecSessionError> {
        let cause = self.core.end_cause();
        self.end_for(feed, key, then, &cause)
    }

    /// Ends epoch `key`: its buckets forgotten, its HTTP requests' deadlines standing, its close
    /// journaled (unless it was as the control dropped) and the handler told, with `cause`. A
    /// drop also tells the pacing and opens the next epoch, to be connected as the pacing allows;
    /// a rotation opens the next with no floor to wait, within the budget (decision 0160); a stop
    /// or a session error leaves no attempt to come.
    fn end_for(
        &mut self,
        feed: &mut Feed<'_>,
        key: ConnKey,
        then: Then,
        cause: &EndCause,
    ) -> Result<(), ExecSessionError> {
        self.state = State::Waiting(None);
        self.ws = None;
        self.alive = None;
        feed.rpcs.ended(key);
        self.core.rates.closed(key);
        if self.closed_early.take() != Some(key) {
            self.core.control(|| ControlEvent::Closed(key));
        }
        tell_end(&mut *feed.handler, key, cause);
        if then != Then::Stop {
            let now = Instant::now();
            if then == Then::Drop {
                self.core.pacer.dropped(now);
            }
            self.core.epochs.advance()?;
            self.state = State::Waiting(self.core.pacer.next_attempt(now));
        }
        Ok(())
    }
}

/// What the leg's connection has next: its attempt due, its dial done or out of time, or, while
/// open, a frame read off `ws`, its silence window run out or its rotation due, by `deadlines`,
/// in that order, so a frame already waiting is heard and a window run out beats a rotation
/// (decisions 0033, 0160). A rotation due while frames keep arriving is taken after the input
/// instead ([`take`]), so they starve none (Codex P2 r4734784268 on PR #310).
async fn connection(
    state: &mut State,
    dialing: &Dialing,
    ws: &mut Option<Link>,
    deadlines: Option<(Option<Instant>, Option<Instant>)>,
) -> LegWake {
    match state {
        State::Waiting(at) => {
            sleep_or_never(*at).await;
            LegWake::Attempt
        }
        State::Dialing(deadline) => {
            let mut out = pin!(sleep_or_never(*deadline));
            let dialed = poll_fn(|cx: &mut Context<'_>| {
                if let Some(dial) = dialing.borrow_mut().as_mut()
                    && let Poll::Ready(dialed) = dial.as_mut().poll(cx)
                {
                    return Poll::Ready(dialed);
                }
                out.as_mut().poll(cx).map(|()| Err(None))
            })
            .await;
            // The attempt ends here, whatever its leg does next.
            dialing.take();
            LegWake::Dialed(dialed)
        }
        State::Open(key) => {
            let key = *key;
            let (silent_at, rotate_at) = deadlines.unwrap_or((None, None));
            let wake = {
                let mut frame = pin!(next_frame(ws));
                let mut silent = pin!(sleep_or_never(silent_at));
                let mut rotate = pin!(sleep_or_never(rotate_at));
                poll_fn(|cx: &mut Context<'_>| {
                    if let Poll::Ready(frame) = frame.as_mut().poll(cx) {
                        return Poll::Ready(LegWake::Frame(frame, key, None));
                    }
                    if silent.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(LegWake::Silent);
                    }
                    rotate.as_mut().poll(cx).map(|()| LegWake::Rotate(key))
                })
                .await
            };
            // The kernel receive time of the frame read, once its read no longer borrows `ws`.
            match wake {
                LegWake::Frame(frame, key, _) => {
                    LegWake::Frame(frame, key, ws.as_ref().and_then(Wire::kernel_rx))
                }
                wake => wake,
            }
        }
    }
}

impl Legs {
    pub(super) fn new(legs: Vec<Leg>) -> Legs {
        Legs { legs, turn: 0 }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.legs.is_empty()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Leg> {
        self.legs.iter()
    }

    /// The streams whose reconnect a leg's core did not execute because the session drains
    /// ([`Core::reconnects_dropped`]), taken from every leg.
    pub(super) fn take_reconnects_dropped(&mut self) -> Vec<(StreamId, &'static str)> {
        let legs = self.legs.iter_mut();
        let dropped = legs.map(|leg| std::mem::take(&mut leg.core.reconnects_dropped));
        dropped.flatten().collect()
    }

    /// The reason the codec gave for a reconnect of `stream` a leg's core did not execute because
    /// the session drains ([`Core::reconnect_dropped`]).
    pub(super) fn reconnect_dropped(&self, stream: StreamId) -> Option<&'static str> {
        let mut legs = self.legs.iter();
        legs.find_map(|leg| leg.core.reconnect_dropped(stream))
    }

    /// Every leg journals into `journal` from now on.
    pub(super) fn set_journal(&mut self, journal: &Journal) {
        for leg in &mut self.legs {
            leg.core.journal = Some(journal.clone());
        }
    }

    /// The epoch stream `stream`'s leg is in or waits to open, when one carries it.
    pub(super) fn current_on(&self, stream: StreamId) -> Option<ConnKey> {
        let leg = self.legs.iter().find(|leg| leg.stream == stream)?;
        Some(leg.core.current())
    }

    /// What ends every leg's attempt under way as it is dropped: held by the run, so a run dropped
    /// lets them go at once.
    pub(super) fn let_go_with(&self) -> impl Drop + use<> {
        struct LetGo(Vec<Dialing>);
        impl Drop for LetGo {
            fn drop(&mut self) {
                self.0.iter().for_each(|dialing| drop(dialing.take()));
            }
        }
        LetGo(
            self.legs
                .iter()
                .map(|leg| Rc::clone(&leg.dialing))
                .collect(),
        )
    }

    /// Lets every leg's attempt under way go now, as the drain begins: its login's values and its
    /// socket with it, nothing told or counted (decision 0169 item 2).
    pub(super) fn let_go(&mut self) {
        for leg in &mut self.legs {
            if let State::Dialing(_) = leg.state {
                leg.dialing.take();
                leg.state = State::Waiting(None);
            }
        }
    }

    /// Every leg waits for its first attempt, as the pacing allows from now.
    pub(super) fn start(&mut self) {
        let now = Instant::now();
        for leg in &mut self.legs {
            leg.state = State::Waiting(leg.core.pacer.next_attempt(now));
        }
    }

    /// Waits for what wakes a leg next, polling the legs from the one after the last wait's
    /// first: the leg and what woke it. Pending forever when there is none.
    pub(super) async fn next(&mut self) -> (usize, LegWake) {
        let n = self.legs.len();
        let first = self.turn;
        self.turn = (first + 1) % n.max(1);
        let mut waits: Vec<_> = self
            .legs
            .iter_mut()
            .map(|leg| Box::pin(leg.next()))
            .collect();
        poll_fn(|cx| {
            for k in 0..n {
                let i = (first + k) % n;
                if let Poll::Ready(wake) = waits[i].as_mut().poll(cx) {
                    return Poll::Ready((i, wake));
                }
            }
            Poll::Pending
        })
        .await
    }

    /// As the control dropped: each open leg's epoch journaled closed, then a frame already
    /// waiting on it stamped and journaled in that closed epoch, so it keeps its place in ingest
    /// order and reaches no codec (as the order connection's, Codex P1 on PR #115).
    fn stop(&mut self, codec: &dyn ExecCodec) {
        let redact = |input: Inbound<'_>| codec.redact_inbound(input);
        for leg in &mut self.legs {
            if let Some(key) = leg.open_key() {
                leg.core.control(|| ControlEvent::Closed(key));
                leg.closed_early = Some(key);
                let frame = next_frame(&mut leg.ws).now_or_never();
                let rx = leg.ws.as_ref().and_then(Wire::kernel_rx);
                if let Some(Some(Ok(message))) = frame {
                    let _ = leg.core.take_in(&redact, key, rx, &message);
                }
            }
        }
    }

    /// The run ended, in an error when `failed`: each open leg's epoch ends, journaled closed with
    /// a frame waiting on it stamped behind the close ([`Self::stop`]) and its socket closed (a
    /// close frame, if the buckets admit one) when the session stopped, closed so once drained
    /// after every input the drain took (decision 0169 item 6), retired as a drop when it failed,
    /// as the order connection's (0053), the handler told which of the three ended it, whatever the
    /// leg noted (FBC-dmlw); no leg connects again, and the requests still in flight are dropped.
    pub(super) fn finish(
        &mut self,
        feed: &mut Feed<'_>,
        failed: bool,
    ) -> Result<(), ExecSessionError> {
        let stopped = stopped(feed);
        if stopped {
            self.stop(&*feed.codec);
        }
        // A run that ended in no error was stopped or drained.
        let closing = stopped || !failed;
        let cause = match (failed, stopped) {
            (true, _) => EndCause::Failed,
            (false, true) => EndCause::Stopped,
            (false, false) => EndCause::Drained,
        };
        for leg in &mut self.legs {
            leg.core.http.clear();
            if let Some(key) = leg.open_key() {
                if let Some(socket) = leg.ws.as_mut().filter(|_| closing) {
                    close(socket, &leg.core.rates, key);
                }
                let then = if closing { Then::Stop } else { Then::Drop };
                leg.end_for(feed, key, then, &cause)?;
            }
            leg.state = State::Waiting(None);
        }
        Ok(())
    }

    /// The epochs a dropped run left open, ended: buckets forgotten, closes journaled (unless
    /// [`Self::stop`] journaled one already, as the run's end panicked stamping a frame behind
    /// it: Codex P2 r4323792811 on PR #188) and `handler` told; with none, as a panic unwinds,
    /// the close is journaled only if the journal is free (as the order connection's, Reviewer
    /// B B2).
    pub(super) fn left(&mut self, mut handler: Option<&mut dyn ExecHandler>) {
        let unwinding = handler.is_none();
        for leg in &mut self.legs {
            if let Some(key) = leg.open_key() {
                (leg.state, leg.ws, leg.alive) = (State::Waiting(None), None, None);
                leg.core.rates.closed(key);
                let journaled = leg.closed_early.take() == Some(key);
                if !journaled && unwinding {
                    leg.core.closed_unwinding(key);
                } else if !journaled {
                    leg.core.control(|| ControlEvent::Closed(key));
                }
                if let Some(handler) = handler.as_deref_mut() {
                    tell_end(handler, key, &EndCause::RunDropped);
                }
            }
        }
    }
}

/// Takes what woke leg `i`, `wake`, with the session's codec and handler in `feed`: an attempt
/// started, an epoch opened (`on_open` called with exactly the nonces it asks for, its frames
/// charged together as the order connection's are) or an attempt failed; a frame decoded, a
/// timer fired or an HTTP result answered, of the leg's current epoch, its effects executed
/// (those of an ended epoch dropped and counted). A leg whose epoch ended by a drop, a reconnect
/// it asked for, a failed write or its silence reconnects through its own pacing, and one that
/// rotated with no floor to wait (decision 0160), while every other connection's epoch stays
/// open. A leg still open whose rotation has fallen due, its window not run out, rotates on the
/// turn that finds it due, whatever input that turn took, as the order connection does, so
/// frames that keep arriving starve no rotation (decision 0160 item 6; Codex P2 r4734784268 on
/// PR #310). What the codec asked for on another stream is then executed there ([`route`]).
/// Whether the order connection's epoch is still open, when it is given.
pub(super) async fn take(
    feed: &mut Feed<'_>,
    primary: Option<Primary<'_>>,
    legs: &mut Legs,
    i: usize,
    wake: LegWake,
) -> Result<bool, ExecSessionError> {
    // What woke a leg as the control dropped from another thread reaches no codec, and is not
    // stamped: the run's end stamps only what still waits (decision 0115).
    if stopped(feed) {
        return Ok(false);
    }
    // Once the drain is asked, no attempt is made, a connection that opens is let go with the
    // wake that brought it, not journaled opened and its codec never told, no codec timer
    // fires, no silence is judged and no rotation taken; a frame or a result is taken as ever,
    // its effects not executed (decision 0169 item 2). No leg is polled again: the drain reads
    // only the open epochs, and the run's end leaves every leg waiting for nothing.
    if draining(feed) && !matches!(wake, LegWake::Frame(..) | LegWake::Http(_)) {
        return route(feed, primary, legs).await;
    }
    let leg = &mut legs.legs[i];
    let open = match wake {
        LegWake::Attempt => {
            leg.attempt(&*feed.codec);
            true
        }
        LegWake::Dialed(Err(why)) => {
            if let Some(failed) = leg.failed(why) {
                let key = leg.core.current();
                feed.handler.on_login_failed(key, &failed.failure);
                if failed.never_fits {
                    return Err(ExecSessionError::LoginNeverFits);
                }
            }
            true
        }
        LegWake::Dialed(Ok(link)) => {
            leg.core.pacer.opened();
            let key = leg.core.current();
            leg.core.opened(key);
            (leg.state, leg.ws) = (State::Open(key), Some(link));
            // The window and the rotation run from the open, before `on_open` (decision 0160).
            leg.alive = Some(Alive::open(true, None, leg.silence, leg.rotate_after).0);
            // A control that dropped as the connection opened stops the session before the
            // codec is told of it, so nothing is reserved or sent.
            !stopped(feed) && {
                let call = CtxCall::Open(leg.stream);
                let (rec, clock) = (feed.rec, feed.clock);
                let ctx = context(&*feed.codec, &mut *feed.nonces, rec, clock, call, None)?;
                let mut fx = Effects::new();
                feed.codec.on_open(leg.stream, &ctx, &mut fx);
                let never = ExecSessionError::OpenNeverFits;
                together(&mut leg.core, feed, &mut leg.ws, fx, never).await?
            }
        }
        LegWake::Frame(Some(Ok(message)), key, rx) => {
            // A message heard starts the window again (decision 0160 item 2).
            if leg.open_key() == Some(key)
                && let Some(alive) = leg.alive.as_mut()
            {
                alive.heard();
            }
            let mut fx = Effects::new();
            let origin = leg.decode(feed, key, rx, &message, &mut fx);
            execute(leg, feed, fx, origin).await?
        }
        LegWake::Frame(end, ..) => {
            let why = read_end(end.and_then(Result::err).as_ref());
            leg.core.note_end(EndCause::Lost(why));
            false
        }
        // A silence ends the epoch as a drop below, the socket let go with no close frame
        // (decision 0160 item 3).
        LegWake::Silent => {
            leg.core.counters.silences += 1;
            leg.core.note_end(EndCause::Silence);
            false
        }
        // A rotation takes no command, since a leg carries none (decision 0115 item 1), and lets
        // the socket go with no close frame, as a silence (decision 0160 item 6).
        LegWake::Rotate(key) => {
            leg.rotate(feed, key)?;
            return route(feed, primary, legs).await;
        }
        LegWake::Timer => match leg.core.take_timer()? {
            Some((stamp, tag)) => {
                let mut fx = Effects::new();
                feed.ring(&mut leg.core.epochs, stamp, tag, &mut fx);
                faulted(feed)?;
                execute(leg, feed, fx, Some(stamp)).await?
            }
            None => true,
        },
        LegWake::Http(done) => {
            let codec = &*feed.codec;
            let redact = |input: Inbound<'_>| codec.redact_inbound(input);
            let stamped = leg.core.stamp_http(Some(&redact), done);
            match leg.core.admit_http(stamped)? {
                Some((stamp, done)) => {
                    let mut fx = Effects::new();
                    feed.answer(&mut leg.core.epochs, stamp, done, &mut fx);
                    execute(leg, feed, fx, Some(stamp)).await?
                }
                None => true,
            }
        }
    };
    // Once the control has dropped, nothing here ends or rotates the epoch: the run's end
    // closes it (`Legs::finish`), as the order connection rotates nothing once stopped.
    if let Some(key) = leg.open_key().filter(|_| !stopped(feed)) {
        if !open {
            leg.end(feed, key, Then::Drop)?;
        } else if leg.rotation_due() && !draining(feed) {
            // Found due after the input, whatever it was: `connection` hears a frame waiting
            // before the rotation, so a leg whose frames never stop would otherwise never rotate
            // (Codex P2 r4734784268 on PR #310).
            leg.rotate(feed, key)?;
        }
    }
    route(feed, primary, legs).await
}

/// Executes `fx` on leg `leg`'s epoch, attributed to the input stamped `origin`; false when the
/// epoch ended.
async fn execute(
    leg: &mut Leg,
    feed: &mut Feed<'_>,
    fx: Effects,
    origin: Option<Stamp>,
) -> Result<bool, ExecSessionError> {
    let open = leg
        .core
        .execute(&mut leg.ws, feed, fx, false, origin)
        .await?;
    faulted(feed)?;
    Ok(open)
}

/// Whether the control has dropped.
fn stopped(feed: &Feed<'_>) -> bool {
    feed.stop.has_changed().is_err()
}

/// Whether the drain has been asked (decision 0169).
fn draining(feed: &Feed<'_>) -> bool {
    feed.draining()
}

/// The drain of every other endpoint with an open epoch, in plan order, once the order
/// connection's is done (decision 0169 item 3): on each, every message a read gives without
/// waiting, until one would wait, the connection ends or a drained input, here or on a
/// connection drained before, asked to reconnect its stream, none when an input taken before
/// the call did (decision 0169 item 2); then every result that has come back of the HTTP
/// requests its calls asked for. Each is stamped, journaled in its open epoch and handed to the
/// codec, its events to the handler, and counted; nothing the codec asks for is executed.
/// Nothing more is read once the bound has passed (item 4) or the control has dropped (item 7).
/// Each epoch stays open, for [`Legs::finish`] to end.
pub(super) async fn drain(
    feed: &mut Feed<'_>,
    legs: &mut Legs,
    run: &mut DrainRun,
) -> Result<(), ExecSessionError> {
    for leg in &mut legs.legs {
        let Some(key) = leg.open_key() else {
            continue;
        };
        while !stopped(feed) && !run.ended.contains(&leg.stream) {
            let Drained::Took(Some(Ok(message))) = read_drained(&mut leg.ws, run, feed.stop).await
            else {
                break;
            };
            run.taken += 1;
            let rx = leg.ws.as_ref().and_then(Wire::kernel_rx);
            let mut fx = Effects::new();
            leg.decode(feed, key, rx, &message, &mut fx);
            run.asked(&fx, leg.stream);
        }
        while !stopped(feed) {
            let Drained::Took(done) = poll_drained(&mut leg.core.http, run, feed.stop).await else {
                break;
            };
            run.taken += 1;
            let codec = &*feed.codec;
            let redact = |input: Inbound<'_>| codec.redact_inbound(input);
            let stamped = leg.core.stamp_http(Some(&redact), done);
            if let Some((stamp, done)) = leg.core.admit_http(stamped)? {
                let mut fx = Effects::new();
                feed.answer(&mut leg.core.epochs, stamp, done, &mut fx);
                run.asked(&fx, leg.stream);
            }
        }
    }
    Ok(())
}

/// The session's error when a timer firing's nonces were mis-reserved.
fn faulted(feed: &mut Feed<'_>) -> Result<(), ExecSessionError> {
    feed.fault.take().map_or(Ok(()), Err)
}

/// Executes, in order, every frame and reconnect a connection's core handed back for another
/// connection's stream ([`Core::spilled`]), the order connection's first: each on the
/// connection its stream names, while that connection's epoch is open, charged there as its
/// turn comes and attributed to the input that asked for it; one for a connection not open
/// (the order connection while it waits to connect, `primary` `None`, or a leg between
/// epochs) is refused and counted where it was asked for. A leg whose epoch it ends reconnects
/// through its own pacing. Once the session has stopped or reads its drain call, nothing more
/// is executed, a reconnect so dropped noted for the drain (decision 0169 item 2). Whether the
/// order connection's epoch is still open (false when it is not given). Once that epoch has
/// ended, in the batch that handed these back or as one of them ends it, the session takes no
/// place before anything more is awaited, so no input taken meanwhile finds it placing on a
/// closed connection (Codex P2 r4323792819 on PR #188).
pub(super) async fn route(
    feed: &mut Feed<'_>,
    mut primary: Option<Primary<'_>>,
    legs: &mut Legs,
) -> Result<bool, ExecSessionError> {
    loop {
        if primary.as_ref().is_some_and(|p| !p.open) {
            feed.orders.set_ready(None);
        }
        // Nothing is routed once the drain is asked, and a reconnect so dropped ends the drain's
        // reads on the stream it names (decision 0169 item 2).
        if stopped(feed) || draining(feed) {
            primary.iter_mut().for_each(|p| p.core.drop_spilled());
            legs.legs.iter_mut().for_each(|leg| leg.core.drop_spilled());
            break;
        }
        let spilled = primary.as_mut().and_then(|p| p.core.spilled.pop_front());
        let next = spilled.map(|e| (None, e)).or_else(|| {
            let mut legs = legs.legs.iter_mut().enumerate();
            legs.find_map(|(j, leg)| leg.core.spilled.pop_front().map(|e| (Some(j), e)))
        });
        let Some((from, (effect, origin))) = next else {
            break;
        };
        let stream = stream_of(&effect);
        let mut fx = Effects::new();
        fx.push(effect);
        let to_leg = legs.legs.iter().position(|leg| Some(leg.stream) == stream);
        let to_leg = to_leg.filter(|&j| legs.legs[j].open_key().is_some());
        let refused = match (
            primary.as_mut().filter(|p| Some(p.core.own) == stream),
            to_leg,
        ) {
            (Some(p), _) if p.open => {
                p.open = p.core.execute(p.ws, feed, fx, false, origin).await?;
                faulted(feed)?;
                false
            }
            (None, Some(j)) => {
                let leg = &mut legs.legs[j];
                let open = execute(leg, feed, fx, origin).await?;
                if let Some(key) = leg.open_key().filter(|_| !open && !stopped(feed)) {
                    leg.end(feed, key, Then::Drop)?;
                }
                false
            }
            _ => true,
        };
        // The connection it names is not open: refused, counted where it was asked for.
        if refused {
            let core = match from {
                Some(j) => &mut legs.legs[j].core,
                None => &mut *primary.as_mut().expect("spilled from it").core,
            };
            core.counters.refused_effects += 1;
        }
    }
    Ok(primary.is_some_and(|p| p.open))
}
