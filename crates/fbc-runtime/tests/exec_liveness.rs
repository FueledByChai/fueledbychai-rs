//! FBC-ai32's done line (decision 0160): an order-entry session whose connection hears nothing,
//! pings included, within the consumer's silence window ends that epoch as a drop, with no close
//! frame, and reconnects through the consumer's pacing, nothing written before it written again;
//! and one whose venue declares an order-entry connection lifetime rotates the consumer's margin
//! before it, its last turn sending the cancels waiting and no place, with no close frame, and
//! the next epoch opening without the pacing's floor.
//!
//! Also: what the window hears and what does not start it again; a command waiting as the window
//! runs out, alone or as the rotation or the arm's deadline falls due with it, is not written and
//! is reported `NotSent(Disconnected)`; a window past the end of the clock never runs out; a
//! margin not below the declared lifetime is refused when the session is built; and an
//! in-process stream has neither a window nor a rotation.
//!
//! The venue is the conformance toy's order entry (`armed_oms::Held`), declaring
//! cancel-on-disconnect per connection, re-armed on reconnect, and, built `Held::living`, an
//! order-entry lifetime. Every order command is one fbc-oms built and authorized (`armed_oms`).
//! 0013's rule that an epoch's end changes no armed or market state holds by construction: the
//! session holds no registry, and fbc-oms's `tests/states.rs` holds what changes a market's
//! state.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use armed_oms::{
    HELD, Held, Oms, Reserved, churn, reconnected, session_config_for, settle, watermark,
};
use common::causes::HeardLog;
use common::{PONG, Peer, ScriptedWs};
use exec_toy::{INST_A, RPC_TIMEOUT, ToyExec, ToySigner};
use fbc_core::{
    ConnKey, Envelope, ExecEvent, MdEvent, MonoNs, NotSentReason, OrderRef, QueryOrder, RpcId,
    SubmitHandle, SubmitOutcome, WallNs,
};
use fbc_oms::{Authorization, ControlCommand};
use fbc_runtime::{
    EndCause, ExecControl, ExecHandler, ExecOrders, ExecSession, ExecSessionConfig,
    ExecSessionError, InProcessStream, Liveness, LivenessError, OrderEntryPeer, ResyncDeadline,
    SafetyReserve, SessionError,
};
use tokio::time::{Instant, advance};

/// The connection number `armed_oms`'s configuration stamps.
const CONN: u16 = 6;
/// The silence window of most tests here.
const WINDOW: Duration = Duration::from_secs(5);
/// `armed_oms`'s pacing floor.
const FLOOR: Duration = Duration::from_millis(10);
const AUTH_ACK: &str = "auth|ok=1|token=toy-session-token";

fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn s(n: u64) -> Duration {
    Duration::from_secs(n)
}

// ---------------------------------------------------------------------------------------------
// The session.
// ---------------------------------------------------------------------------------------------

/// What the handler heard: an event, a submission's handle, or an epoch's end.
#[derive(Debug)]
enum Heard {
    Event(Box<Envelope<ExecEvent>>),
    Submitted(SubmitHandle),
    End(ConnKey),
}

type Log = Rc<HeardLog<Heard>>;
type Orders = Rc<RefCell<Option<ExecOrders>>>;

/// Why the order connection's epochs ended, in order (FBC-dmlw).
fn why(log: &Log) -> Vec<EndCause> {
    log.causes.of(CONN)
}

/// A handler that keeps what it hears; told an epoch ended, it submits the command it holds, if
/// any, once, through the session's orders, and notes its request id.
struct Keep {
    log: Log,
    orders: Orders,
    on_end: Rc<RefCell<Option<Authorization>>>,
    submitted_on_end: Rc<Cell<Option<RpcId>>>,
}

impl ExecHandler for Keep {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.log.causes.other();
        self.log.borrow_mut().push(Heard::Event(Box::new(env)));
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.log.causes.other();
        self.log.borrow_mut().push(Heard::Submitted(handle));
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.log.causes.cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.log.causes.end(key);
        self.log.borrow_mut().push(Heard::End(key));
        if let Some(auth) = self.on_end.borrow_mut().take() {
            let orders = self.orders.borrow();
            let rpc = orders.as_ref().unwrap().submit(auth).unwrap();
            self.submitted_on_end.set(Some(rpc));
        }
    }
}

/// What a test reads of its session: what its handler heard, the registry that authorizes its
/// orders, the command its handler submits as it is told an epoch ended, and that command's
/// request id once submitted.
struct Seen {
    log: Log,
    oms: Rc<RefCell<Oms>>,
    on_end: Rc<RefCell<Option<Authorization>>>,
    submitted_on_end: Rc<Cell<Option<RpcId>>>,
}

/// The configuration of a session of `venue` at `url` under `liveness`.
fn config(url: &str, venue: &'static Held, liveness: Liveness) -> ExecSessionConfig {
    let reserve = SafetyReserve::percent(0).unwrap();
    let mut config = session_config_for(venue, reserve, url, &Reserved::default());
    config.liveness = liveness;
    config
}

/// A session of `venue` at `url` under `liveness`, its orders also its handler's.
fn session(
    url: &str,
    venue: &'static Held,
    liveness: Liveness,
) -> (ExecSession<Keep>, ExecControl, ExecOrders, Seen) {
    configured(config(url, venue, liveness))
}

/// A session of `config`, its orders also its handler's.
fn configured(config: ExecSessionConfig) -> (ExecSession<Keep>, ExecControl, ExecOrders, Seen) {
    let seen = Seen {
        log: Log::default(),
        oms: Rc::new(RefCell::new(Oms::armed())),
        on_end: Rc::default(),
        submitted_on_end: Rc::default(),
    };
    let slot = Orders::default();
    let keep = Keep {
        log: Rc::clone(&seen.log),
        orders: Rc::clone(&slot),
        on_end: Rc::clone(&seen.on_end),
        submitted_on_end: Rc::clone(&seen.submitted_on_end),
    };
    let (session, control) = ExecSession::new(config, keep).unwrap();
    let orders = session.orders();
    *slot.borrow_mut() = Some(orders.clone());
    (session, control, orders, seen)
}

/// Stops tokio's paused clock from jumping while socket I/O is under way: it moves only by
/// `advance`, until the returned sender drops.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Moves the clock on to `at`.
async fn advance_to(at: Instant) {
    advance(at - Instant::now()).await;
}

/// The epochs the handler was told ended, in order.
fn ends(log: &Log) -> Vec<ConnKey> {
    let end = |heard: &Heard| match heard {
        Heard::End(key) => Some(*key),
        _ => None,
    };
    log.borrow().iter().filter_map(end).collect()
}

/// How many resyncs the handler heard end.
fn resync_ends(log: &Log) -> usize {
    let ended = |h: &&Heard| matches!(h, Heard::Event(env) if env.body == ExecEvent::ResyncEnd);
    log.borrow().iter().filter(ended).count()
}

/// The receipt the handler was handed for request `rpc`, if any.
fn receipt(log: &Log, rpc: RpcId) -> Option<Result<(), NotSentReason>> {
    let of = |h: &Heard| match h {
        Heard::Submitted(handle) if handle.rpc == rpc => {
            Some(handle.receipt.as_ref().map(|_| ()).map_err(|why| *why))
        }
        _ => None,
    };
    log.borrow().iter().find_map(of)
}

/// The first outcome of request `rpc` the handler heard, with the epoch it was stamped under.
fn outcome(log: &Log, rpc: RpcId) -> Option<(SubmitOutcome, ConnKey)> {
    let of = |h: &Heard| match h {
        Heard::Event(env) => match &env.body {
            ExecEvent::Outcome {
                rpc: r, outcome, ..
            } if *r == rpc => Some((outcome.clone(), env.stamp.conn)),
            _ => None,
        },
        _ => None,
    };
    log.borrow().iter().find_map(of)
}

/// The venue authenticates the connection, accepts its arm and answers its resync with no order
/// and no position, its `rsend` the last frame the session hears; once the handler has heard the
/// resync end. The arm's request id.
async fn ready(peer: &mut Peer, log: &Log) -> u64 {
    let before = resync_ends(log);
    assert!(peer.recv().await.starts_with("auth|ts="));
    peer.send(AUTH_ACK);
    let arm = peer.recv().await;
    let rpc = arm
        .strip_prefix("cod|rpc=")
        .and_then(|rest| rest.strip_suffix("|on=1"))
        .unwrap_or_else(|| panic!("an arm: {arm}"));
    let wm = watermark(&peer.recv().await);
    peer.send(&format!("item|rpc={rpc}|i=0|res=ok"));
    peer.send(&format!("rsbegin|wm={wm}"));
    peer.send("rsend");
    settle(|| resync_ends(log) == before + 1).await;
    rpc.parse().unwrap()
}

/// The connection the server has accepted, the clock held still.
async fn accepted(server: &mut ScriptedWs) -> Peer {
    for _ in 0..100_000 {
        if let Some(peer) = server.try_accept() {
            return peer;
        }
        tokio::task::yield_now().await;
    }
    panic!("not accepted");
}

/// The next connection the session opens, not before the pacing's floor and as soon as it.
async fn after_the_floor(server: &mut ScriptedWs) -> Peer {
    advance(FLOOR - ms(1)).await;
    churn().await;
    assert!(
        server.try_accept().is_none(),
        "reconnected before the floor"
    );
    advance(ms(1)).await;
    accepted(server).await
}

/// An order query for venue order `V-1`: a control command, which no gate holds.
fn query() -> ControlCommand {
    let vid = exec_toy::with_scope(|scope| scope.venue_order_id("V-1")).unwrap();
    ControlCommand::Query(QueryOrder {
        target: OrderRef::Venue(vid),
        inst: INST_A,
        placement_nonce: None,
    })
}

// ---------------------------------------------------------------------------------------------
// The done line.
// ---------------------------------------------------------------------------------------------

/// The first half of the done line: a connection that hears nothing within the window ends its
/// epoch as a drop at the window, with no close frame, places held from then on; the next opens
/// after the pacing's floor, arms and resyncs again and writes nothing written before; and a
/// place written and unanswered keeps its deadline, reached on the next epoch as `Unknown`.
#[tokio::test(start_paused = true)]
async fn a_silent_order_connection_ends_as_a_drop_and_reconnects_through_the_pacing() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(WINDOW, ms(1)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), &HELD, liveness);
    let (log, oms) = (Rc::clone(&seen.log), Rc::clone(&seen.oms));
    let script = async move {
        let mut peer = server.accept().await;
        assert_eq!(ready(&mut peer, &log).await, 1);
        let heard = Instant::now();
        // A place written a second later and left unanswered: its deadline falls after the
        // window's end.
        advance(s(1)).await;
        let place = orders.submit(oms.borrow_mut().place()).unwrap();
        let written = peer.recv().await;
        assert!(written.starts_with("place|rpc=2|"), "{written}");
        assert_eq!(place, RpcId(2));

        advance_to(heard + WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        assert!(orders.may_place());
        assert!(peer.quiet());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        // Let go with no close frame, and nothing written first.
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        assert!(!orders.may_place());

        // The pacing's floor, then the next epoch arms and resyncs again and writes nothing else.
        let mut next = after_the_floor(&mut server).await;
        assert_eq!(ready(&mut next, &log).await, 3);
        assert!(orders.may_place());
        churn().await;
        assert!(next.quiet());
        // The place's deadline, a second after the window's end, is reached on the next epoch.
        advance_to(heard + s(1) + RPC_TIMEOUT).await;
        settle(|| outcome(&log, place).is_some()).await;
        assert_eq!(outcome(&log, place), Some((SubmitOutcome::Unknown, key(1))));
        churn().await;
        assert!(next.quiet());
        assert_eq!(ends(&log), [key(0)]);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.silences, counters.rotations), (1, 0));
    assert_eq!(why(&seen.log), [EndCause::Silence, EndCause::Stopped]);
    assert_eq!(counters.attempts, 2);
    assert_eq!((counters.arm_failures, counters.resync_timeouts), (0, 0));
}

/// The second half of the done line: a venue that declares a 10 s order-entry lifetime, under a
/// 2 s margin, has each connection rotate 8 s after it opened. That turn writes the cancel
/// waiting and not the place submitted with it, which is `NotSent(Disconnected)`; the epoch ends
/// with no close frame; a cancel the handler submits as it is told is `NotSent(Disconnected)`,
/// reported before the next epoch opens, at once, with no floor; and the next epoch arms and
/// resyncs again, writes nothing written before, and rotates 8 s after its own open.
#[tokio::test(start_paused = true)]
async fn a_connection_whose_venue_declares_an_order_entry_lifetime_rotates_its_margin_before_it() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let venue = Held::living(s(10));
    let liveness = Liveness::new(s(3_600), s(2)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), venue, liveness);
    let (log, oms) = (Rc::clone(&seen.log), Rc::clone(&seen.oms));
    let watch = Rc::clone(&seen.submitted_on_end);
    let on_end = Rc::clone(&seen.on_end);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        assert_eq!(ready(&mut peer, &log).await, 1);
        let first = orders.submit(oms.borrow_mut().place()).unwrap();
        assert!(
            peer.recv()
                .await
                .starts_with(&format!("place|rpc={}|", first.0))
        );
        peer.send(&format!("item|rpc={}|i=0|res=ok|vid=V-3", first.0));
        settle(|| outcome(&log, first).is_some()).await;
        *on_end.borrow_mut() = Some(oms.borrow_mut().cancel_amendable());

        advance_to(opened + s(8) - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        assert!(peer.quiet());
        // A cancel and a place waiting as the rotation falls due.
        let (cancel, place) = {
            let mut oms = oms.borrow_mut();
            (oms.cancel(), oms.place())
        };
        let cancel = orders.submit(cancel).unwrap();
        let place = orders.submit(place).unwrap();
        advance(ms(1)).await;
        let written = peer.recv().await;
        assert!(
            written.starts_with(&format!("cancel|rpc={}|", cancel.0)),
            "{written}"
        );
        assert!(written.contains("vid=V-1"), "{written}");
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        assert_eq!(receipt(&log, place), Some(Err(NotSentReason::Disconnected)));
        assert_eq!(receipt(&log, cancel), Some(Ok(())));

        // The next epoch opens with the clock still: no floor was waited. The cancel the handler
        // submitted as it was told was reported before it opened.
        let mut next = accepted(&mut server).await;
        let refused = watch.get().expect("submitted as the epoch ended");
        assert_eq!(
            receipt(&log, refused),
            Some(Err(NotSentReason::Disconnected))
        );
        let reopened = Instant::now();
        assert_eq!(reopened, opened + s(8));
        assert_eq!(ready(&mut next, &log).await, refused.0 + 1);
        churn().await;
        assert!(next.quiet());
        // It rotates 8 s after its own open too.
        advance_to(reopened + s(8) - ms(1)).await;
        churn().await;
        assert_eq!(ends(&log), [key(0)]);
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0), key(1)]).await;
        assert_eq!(next.next().await, None);
        assert!(!next.client_closed());
        let _third = accepted(&mut server).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.rotations, counters.silences), (2, 0));
    assert_eq!(
        why(&seen.log)[..2],
        [EndCause::Rotation, EndCause::Rotation]
    );
    assert_eq!(counters.attempts, 3);
    assert_eq!(counters.unready_refusals, 1);
    assert_eq!((counters.arm_failures, counters.resync_timeouts), (0, 0));
}

// ---------------------------------------------------------------------------------------------
// What the window hears.
// ---------------------------------------------------------------------------------------------

/// A quiet account hears only the venue's pings: each starts the window again, so the epoch
/// stays open through five of them 4 s apart, and ends one window after the last.
#[tokio::test(start_paused = true)]
async fn server_pings_keep_a_quiet_order_connection_heard_and_the_window_runs_from_the_last() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(WINDOW, ms(1)).unwrap();
    let (mut session, control, _orders, seen) = session(&server.url(), &HELD, liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        for _ in 0..5 {
            advance(s(4)).await;
            churn().await;
            assert!(ends(&log).is_empty());
            peer.ping();
            assert_eq!(peer.recv().await, PONG);
        }
        let last = Instant::now();
        advance_to(last + WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let _next = after_the_floor(&mut server).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, 1);
}

/// Neither a command the session writes nor one submitted starts the window again: a query
/// written 2 s after the last frame heard and a cancel 4 s after it leave the window ending 5 s
/// after that frame.
#[tokio::test(start_paused = true)]
async fn the_sessions_own_writes_and_submissions_do_not_start_its_window_again() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(WINDOW, ms(1)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), &HELD, liveness);
    let (log, oms) = (Rc::clone(&seen.log), Rc::clone(&seen.oms));
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        let heard = Instant::now();
        advance(s(2)).await;
        let queried = orders.submit_control(query()).unwrap();
        assert!(
            peer.recv()
                .await
                .starts_with(&format!("query|rpc={}|", queried.0))
        );
        advance(s(2)).await;
        let cancel = orders.submit(oms.borrow_mut().cancel()).unwrap();
        assert!(
            peer.recv()
                .await
                .starts_with(&format!("cancel|rpc={}|", cancel.0))
        );
        advance_to(heard + WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let _next = after_the_floor(&mut server).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, 1);
}

// ---------------------------------------------------------------------------------------------
// What a silence writes.
// ---------------------------------------------------------------------------------------------

/// A cancel submitted in the tick the window runs out is not written on the silent connection:
/// it is reported `NotSent(Disconnected)`, and the next epoch, readied, writes it no more.
#[tokio::test(start_paused = true)]
async fn a_command_waiting_as_the_window_runs_out_is_not_written_and_is_reported_not_sent() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(WINDOW, ms(1)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), &HELD, liveness);
    let (log, oms) = (Rc::clone(&seen.log), Rc::clone(&seen.oms));
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        advance(WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        let cancel = orders.submit(oms.borrow_mut().cancel()).unwrap();
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let mut next = after_the_floor(&mut server).await;
        ready(&mut next, &log).await;
        churn().await;
        assert!(next.quiet());
        drop(control);
        cancel
    };
    let (run, cancel) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(
        receipt(&seen.log, cancel),
        Some(Err(NotSentReason::Disconnected))
    );
    assert_eq!(session.counters().silences, 1);
}

/// A window that runs out as the connection's rotation falls due is a silence: the cancel
/// waiting is not written, the next epoch waits the pacing's floor, and it is counted as a
/// silence alone.
#[tokio::test(start_paused = true)]
async fn a_window_that_runs_out_as_the_connection_rotates_is_a_silence() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    // Both fall due 5 s after the open, which is when the last frame is heard.
    let venue = Held::living(s(10));
    let liveness = Liveness::new(WINDOW, s(5)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), venue, liveness);
    let (log, oms) = (Rc::clone(&seen.log), Rc::clone(&seen.oms));
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        ready(&mut peer, &log).await;
        assert_eq!(Instant::now(), opened);
        advance(WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        let cancel = orders.submit(oms.borrow_mut().cancel()).unwrap();
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        let _next = after_the_floor(&mut server).await;
        drop(control);
        cancel
    };
    let (run, cancel) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(
        receipt(&seen.log, cancel),
        Some(Err(NotSentReason::Disconnected))
    );
    let counters = session.counters();
    assert_eq!((counters.silences, counters.rotations), (1, 0));
    assert_eq!(why(&seen.log)[0], EndCause::Silence);
}

/// An arm unanswered as the window runs out with its deadline ends the epoch as a silence,
/// counted there and not as an arm failure, and the query waiting then is not written (decision
/// 0160's amendment of 0058).
#[tokio::test(start_paused = true)]
async fn an_arm_unanswered_as_the_window_runs_out_ends_the_epoch_as_a_silence() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    // The window equals the arm's deadline, and both run from the authentication's
    // acknowledgement, the last frame the session hears.
    let liveness = Liveness::new(RPC_TIMEOUT, ms(1)).unwrap();
    let (mut session, control, orders, seen) = session(&server.url(), &HELD, liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send(AUTH_ACK);
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        assert!(peer.recv().await.starts_with("resync|ts="));
        advance(RPC_TIMEOUT - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        let queried = orders.submit_control(query()).unwrap();
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let _next = after_the_floor(&mut server).await;
        drop(control);
        queried
    };
    let (run, queried) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(
        receipt(&seen.log, queried),
        Some(Err(NotSentReason::Disconnected))
    );
    let counters = session.counters();
    assert_eq!((counters.silences, counters.arm_failures), (1, 0));
    assert_eq!(why(&seen.log)[0], EndCause::Silence);
}

/// A resync deadline that falls due as the window runs out ends the epoch as a silence, counted
/// there and not as a resync timeout, and the query waiting then is not written (decision 0160's
/// amendment of 0058).
#[tokio::test(start_paused = true)]
async fn a_resync_deadline_due_as_the_window_runs_out_ends_the_epoch_as_a_silence() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    // The window and the resync's deadline both run from the open, where the clock stays until
    // the resync has begun, its last frame heard then.
    let mut config = config(&server.url(), &HELD, Liveness::new(WINDOW, ms(1)).unwrap());
    config.resync_deadline = ResyncDeadline::new(WINDOW).unwrap();
    let (mut session, control, orders, seen) = configured(config);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        begun(&mut peer, &log).await;
        assert_eq!(Instant::now(), opened);
        advance(WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        let queried = orders.submit_control(query()).unwrap();
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        let _next = after_the_floor(&mut server).await;
        drop(control);
        queried
    };
    let (run, queried) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(
        receipt(&seen.log, queried),
        Some(Err(NotSentReason::Disconnected))
    );
    let counters = session.counters();
    assert_eq!((counters.silences, counters.resync_timeouts), (1, 0));
    assert_eq!((counters.arm_failures, counters.rotations), (0, 0));
    assert_eq!(why(&seen.log)[0], EndCause::Silence);
}

/// The venue authenticates the connection, accepts its arm and begins its resync, which it never
/// ends; once the handler has heard the arm's answer.
async fn begun(peer: &mut Peer, log: &Log) {
    assert!(peer.recv().await.starts_with("auth|ts="));
    peer.send(AUTH_ACK);
    assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
    let wm = watermark(&peer.recv().await);
    peer.send("item|rpc=1|i=0|res=ok");
    peer.send(&format!("rsbegin|wm={wm}"));
    settle(|| outcome(log, RpcId(1)).is_some()).await;
    churn().await;
}

// ---------------------------------------------------------------------------------------------
// A rotation that falls due with an end of another kind.
// ---------------------------------------------------------------------------------------------

/// A rotation that falls due as the arm's deadline passes unanswered ends the epoch as a drop,
/// counted as an arm failure and not as a rotation, and the next epoch waits the pacing's floor
/// (decision 0160 item 6).
#[tokio::test(start_paused = true)]
async fn a_rotation_due_as_the_arm_fails_ends_the_epoch_as_a_drop() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    // The connection rotates 5 s after it opened, as the arm written then times out.
    let liveness = Liveness::new(s(3_600), RPC_TIMEOUT).unwrap();
    let (mut session, control, _orders, seen) =
        session(&server.url(), Held::living(s(10)), liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send(AUTH_ACK);
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let wm = watermark(&peer.recv().await);
        peer.send(&format!("rsbegin|wm={wm}"));
        peer.send("rsend");
        settle(|| resync_ends(&log) == 1).await;
        assert_eq!(Instant::now(), opened);
        advance(RPC_TIMEOUT - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        let mut next = after_the_floor(&mut server).await;
        assert_eq!(ready(&mut next, &log).await, 2);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.arm_failures, counters.rotations), (1, 0));
    assert_eq!((counters.silences, counters.resync_timeouts), (0, 0));
    assert_eq!(counters.attempts, 2);
    assert_eq!(why(&seen.log), [EndCause::ArmFailed, EndCause::Stopped]);
}

/// A rotation that falls due as the resync's deadline passes ends the epoch as a drop, counted
/// as a resync timeout and not as a rotation, and the next epoch waits the pacing's floor
/// (decision 0160 item 6).
#[tokio::test(start_paused = true)]
async fn a_rotation_due_as_the_resync_deadline_passes_ends_the_epoch_as_a_drop() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    // The connection rotates 5 s after it opened, as the resync asked then falls due.
    let liveness = Liveness::new(s(3_600), s(5)).unwrap();
    let mut config = config(&server.url(), Held::living(s(10)), liveness);
    config.resync_deadline = ResyncDeadline::new(s(5)).unwrap();
    let (mut session, control, _orders, seen) = configured(config);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        let opened = Instant::now();
        begun(&mut peer, &log).await;
        assert_eq!(Instant::now(), opened);
        advance(s(5) - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        assert!(!peer.client_closed());
        let mut next = after_the_floor(&mut server).await;
        assert_eq!(ready(&mut next, &log).await, 2);
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.resync_timeouts, counters.rotations), (1, 0));
    assert_eq!((counters.silences, counters.arm_failures), (0, 0));
    assert_eq!(counters.attempts, 2);
    let late = EndCause::ResyncDeadline { on_demand: false };
    assert_eq!(why(&seen.log), [late, EndCause::Stopped]);
}

// ---------------------------------------------------------------------------------------------
// What the window hears, again.
// ---------------------------------------------------------------------------------------------

/// A pong that answers no ping and a data frame the codec cannot decode each start the window
/// again (decision 0160 item 2): the epoch stays open through a pong 4 s after the last frame
/// and an undecodable frame 4 s after that, and ends one window after the latter. A close frame
/// from the venue is heard too, but the connection's end follows it, which ends the epoch as a
/// drop whether it was heard or not, so no test here holds it.
#[tokio::test(start_paused = true)]
async fn a_pong_and_a_frame_the_codec_cannot_decode_each_start_the_window_again() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(WINDOW, ms(1)).unwrap();
    let (mut session, control, _orders, seen) = session(&server.url(), &HELD, liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        advance(s(4)).await;
        peer.pong(b"unasked");
        churn().await;
        advance(s(4)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        peer.send("noise");
        churn().await;
        let last = Instant::now();
        advance_to(last + WINDOW - ms(1)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        advance(ms(1)).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let _next = after_the_floor(&mut server).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    assert_eq!((counters.silences, counters.decode_errors), (1, 1));
}

// ---------------------------------------------------------------------------------------------
// The ingest order.
// ---------------------------------------------------------------------------------------------

/// The ingest sequences of the events the handler heard, in order.
fn ingest_seqs(log: &Log) -> Vec<u64> {
    let seq = |heard: &Heard| match heard {
        Heard::Event(env) => Some(env.stamp.ingest_seq),
        _ => None,
    };
    log.borrow().iter().filter_map(seq).collect()
}

/// A session of `venue` under `liveness` readied twice, its first epoch left `quiet` long to
/// fall silent or rotate: the ingest sequences of the events its handler heard, and its
/// silences and rotations.
async fn readied_twice(
    venue: &'static Held,
    liveness: Liveness,
    quiet: Duration,
) -> (Vec<u64>, (u64, u64)) {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let (mut session, control, _orders, seen) = session(&server.url(), venue, liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        advance(quiet).await;
        settle(|| ends(&log) == [key(0)]).await;
        assert_eq!(peer.next().await, None);
        let mut next = reconnected(&mut server).await;
        ready(&mut next, &log).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    let counters = session.counters();
    (
        ingest_seqs(&seen.log),
        (counters.silences, counters.rotations),
    )
}

/// Neither a silence nor a rotation takes an ingest sequence (decision 0160 item 3). Each epoch
/// takes four inputs, the authentication's acknowledgement, the arm's answer and the resync's
/// two frames, whose events the toy hands on at the resync's end, so each epoch's events carry
/// sequences 0, 1, 3 and 3 from its first input; the second epoch's run on from the first's
/// with no gap between them.
#[tokio::test(start_paused = true)]
async fn a_silence_or_a_rotation_takes_no_ingest_sequence() {
    let unbroken = [0, 1, 3, 3, 4, 5, 7, 7];
    let silent = Liveness::new(WINDOW, ms(1)).unwrap();
    let (seqs, ends) = readied_twice(&HELD, silent, WINDOW).await;
    assert_eq!(ends, (1, 0));
    assert_eq!(seqs, unbroken);
    let rotating = Liveness::new(s(3_600), s(2)).unwrap();
    let (seqs, ends) = readied_twice(Held::living(s(10)), rotating, s(8)).await;
    assert_eq!(ends, (0, 1));
    assert_eq!(seqs, unbroken);
}

// ---------------------------------------------------------------------------------------------
// The configuration.
// ---------------------------------------------------------------------------------------------

/// A guard, which no revert of this change fails: a window past the end of the clock never runs
/// out, and nothing in it overflows, through a year with nothing heard.
#[tokio::test(start_paused = true)]
async fn a_window_past_the_end_of_the_clock_never_runs_out() {
    let thaw = freeze();
    let mut server = ScriptedWs::start().await;
    let liveness = Liveness::new(Duration::MAX, ms(1)).unwrap();
    let (mut session, control, _orders, seen) = session(&server.url(), &HELD, liveness);
    let log = Rc::clone(&seen.log);
    let script = async move {
        let mut peer = server.accept().await;
        ready(&mut peer, &log).await;
        advance(s(365 * 24 * 3_600)).await;
        churn().await;
        assert!(ends(&log).is_empty());
        assert!(peer.quiet());
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(thaw);
    assert_eq!(session.counters().silences, 0);
}

/// A socket session refuses a rotation margin not below the venue's order-entry lifetime when it
/// is built; one below it, or a venue declaring no lifetime, takes it.
#[test]
fn a_margin_not_below_the_order_entry_lifetime_is_refused_when_the_session_is_built() {
    let url = "ws://127.0.0.1:1/held";
    let tight = Liveness::new(s(1), s(10)).unwrap();
    let err = ExecSession::new(config(url, Held::living(s(10)), tight), |_| {})
        .err()
        .unwrap();
    assert_eq!(
        err,
        ExecSessionError::Session(SessionError::Liveness(
            LivenessError::MarginNotBelowLifetime
        ))
    );
    assert_eq!(
        err.to_string(),
        "the rotation margin is not below the venue's connection lifetime"
    );
    let venue = Held::living(s(10) + ms(1));
    assert!(ExecSession::new(config(url, venue, tight), |_| {}).is_ok());
    let wide = Liveness::new(s(1), s(3_600)).unwrap();
    assert!(ExecSession::new(config(url, &HELD, wide), |_| {}).is_ok());
}

/// An in-process venue end that answers nothing.
struct Quiet;

impl OrderEntryPeer for Quiet {
    fn open(&mut self, _: MonoNs, _: WallNs) {}
    fn close(&mut self, _: MonoNs, _: WallNs) {}
    fn on_frame(&mut self, _: &[u8]) {}
    fn on_market(&mut self, _: &Envelope<MdEvent>) {}
    fn on_market_epoch_end(&mut self, _: ConnKey) {}
    fn next_due(&self) -> Option<MonoNs> {
        None
    }
    fn take_due(&mut self, _: MonoNs) -> Vec<Vec<u8>> {
        Vec::new()
    }
}

/// An in-process stream has no silence window and no rotation (decision 0160 item 9): a margin
/// a socket session refuses is taken, and an hour of nothing ends no epoch.
#[tokio::test(start_paused = true)]
async fn an_in_process_session_has_no_silence_window_or_rotation() {
    let liveness = Liveness::new(ms(1), ms(10)).unwrap();
    let config = config("ws://127.0.0.1:1/held", Held::living(ms(10)), liveness);
    let codec = Box::new(ToyExec::new(Box::new(ToySigner)));
    let stream = InProcessStream::new(Rc::new(RefCell::new(Quiet)));
    let log = Log::default();
    let keep = Keep {
        log: Rc::clone(&log),
        orders: Orders::default(),
        on_end: Rc::default(),
        submitted_on_end: Rc::default(),
    };
    let (mut session, control) = ExecSession::in_process(config, codec, stream, keep).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        for _ in 0..60 {
            advance(s(60)).await;
            churn().await;
            assert!(ends(&watch).is_empty());
        }
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let counters = session.counters();
    assert_eq!((counters.silences, counters.rotations), (0, 0));
    assert_eq!(counters.attempts, 1);
    assert_eq!(ends(&log), [key(0)]);
    assert_eq!(why(&log), [EndCause::Stopped]);
}

/// An in-process venue end that authenticates the stream as it opens, accepts each arm and
/// answers each resync with no order and no position, at once, then says nothing more.
#[derive(Default)]
struct Answering {
    due: Vec<Vec<u8>>,
}

impl OrderEntryPeer for Answering {
    fn open(&mut self, _: MonoNs, _: WallNs) {
        self.due.push(AUTH_ACK.into());
    }
    fn close(&mut self, _: MonoNs, _: WallNs) {}
    fn on_frame(&mut self, frame: &[u8]) {
        let text = String::from_utf8_lossy(frame);
        if let Some(rpc) = text
            .strip_prefix("cod|rpc=")
            .and_then(|rest| rest.strip_suffix("|on=1"))
        {
            self.due
                .push(format!("item|rpc={rpc}|i=0|res=ok").into_bytes());
        } else if text.starts_with("resync|ts=") {
            let wm = watermark(&text);
            self.due.push(format!("rsbegin|wm={wm}").into_bytes());
            self.due.push(b"rsend".to_vec());
        }
    }
    fn on_market(&mut self, _: &Envelope<MdEvent>) {}
    fn on_market_epoch_end(&mut self, _: ConnKey) {}
    fn next_due(&self) -> Option<MonoNs> {
        (!self.due.is_empty()).then_some(MonoNs(0))
    }
    fn take_due(&mut self, _: MonoNs) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.due)
    }
}

/// An in-process stream whose peer has answered still has no silence window (decision 0160 item
/// 9): what it hears starts none, so an hour of quiet after the peer's last answer ends no epoch.
#[tokio::test(start_paused = true)]
async fn an_in_process_stream_that_has_heard_its_peer_still_has_no_silence_window() {
    let liveness = Liveness::new(ms(1), ms(10)).unwrap();
    let config = config("ws://127.0.0.1:1/held", Held::living(ms(10)), liveness);
    let codec = Box::new(ToyExec::new(Box::new(ToySigner)));
    let stream = InProcessStream::new(Rc::new(RefCell::new(Answering::default())));
    let log = Log::default();
    let keep = Keep {
        log: Rc::clone(&log),
        orders: Orders::default(),
        on_end: Rc::default(),
        submitted_on_end: Rc::default(),
    };
    let (mut session, control) = ExecSession::in_process(config, codec, stream, keep).unwrap();
    let watch = Rc::clone(&log);
    let script = async move {
        settle(|| resync_ends(&watch) == 1).await;
        for _ in 0..60 {
            advance(s(60)).await;
            churn().await;
            assert!(ends(&watch).is_empty());
        }
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let counters = session.counters();
    assert_eq!((counters.silences, counters.rotations), (0, 0));
    assert_eq!(counters.attempts, 1);
    assert_eq!(resync_ends(&log), 1);
    assert_eq!(ends(&log), [key(0)]);
}
