//! The stub venue server: a WebSocket endpoint that plays a [`WsScript`] (a timeline of steps,
//! or a serving script, decision 0150) and an HTTP/1.1 endpoint that answers by an
//! [`HttpRouter`]'s rules, each on its own 127.0.0.1 ephemeral port. Nothing here reaches beyond
//! the loopback interface. Every socket either endpoint accepts has TCP_NODELAY set (FBC-4ptk),
//! so a small frame written right after another is not held for the client's acknowledgement
//! of the first; no order rests on it (a barrier or a recorded close orders, decision 0150).

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

use fbc_runtime::http::Method;

use crate::routes::{Exchange, HttpReply, HttpRequest, HttpRouter, Later};
use crate::script::{Frame, Responder, Step, WsScript};
use crate::serving::{self, Link, Records};

/// The most bytes the stub reads of one request's head, and of its body.
const MAX_REQUEST: usize = 64 * 1024;

/// One connection the WebSocket endpoint accepted, numbered by its place in
/// [`StubServer::connections`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnRecord {
    /// When the TCP connection was accepted, on tokio's clock (paused in tests).
    pub accepted_at: Instant,
    /// Whether its WebSocket upgrade completed.
    pub upgraded: bool,
    /// Every data frame the client sent on it, in order.
    pub received: Vec<Frame>,
    /// False once either side closed it or its upgrade failed.
    pub open: bool,
    /// Whether the client sent a WebSocket close frame on it: a graceful close, which a client
    /// that dropped its socket (a process that died, a dropped connection) never sends.
    pub client_closed: bool,
}

/// A handle on the connections a running [`StubServer`] accepted
/// ([`StubServer::connections_view`]), for a computed HTTP answer or a responder that answers
/// as a venue would once a connection ended (FBC-xji8: a venue's cancel-on-disconnect). It can
/// be cloned and sent between threads, and outlives no state: the records are the stub's.
#[derive(Clone)]
pub struct ConnectionsView {
    conns: Shared<Vec<ConnRecord>>,
}

impl ConnectionsView {
    /// Every connection the WebSocket endpoint accepted so far, in accept order, as
    /// [`StubServer::connections`] gives them.
    pub fn connections(&self) -> Vec<ConnRecord> {
        lock(&self.conns).clone()
    }
}

/// Why a script stopped before its end. `step` numbers the failing step from 0.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScriptError {
    /// The step names a connection the script has not accepted.
    NoConnection { step: usize, conn: usize },
    /// The next connection did not complete a WebSocket upgrade.
    Accept { step: usize, conn: usize },
    /// The connection closed before the step could read from or write to it.
    Closed { step: usize, conn: usize },
    /// The step's responder refused the frame it read, or panicked; `reason` says which.
    Respond {
        step: usize,
        conn: usize,
        reason: String,
    },
    /// A serving script's responder refused data frame `frame` of connection `conn` (numbered
    /// from 0, its place in the connection's `received`), or panicked on it, or making the
    /// connection's responder panicked, which fails each of that connection's answers so;
    /// `reason` says which. The stub goes on serving every connection (decision 0150).
    Answer {
        conn: usize,
        frame: usize,
        reason: String,
    },
    /// A serving script's WebSocket listener failed to accept a connection; `reason` is the
    /// error. The stub accepts no further connection and goes on serving those it accepted
    /// (decision 0150). A step script reports no such failure: its next `Step::Accept` fails.
    Listen { reason: String },
}

impl fmt::Display for ScriptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScriptError::NoConnection { step, conn } => {
                write!(f, "step {step} names connection {conn}, not yet accepted")
            }
            ScriptError::Accept { step, conn } => {
                write!(f, "step {step}: connection {conn} was not upgraded")
            }
            ScriptError::Closed { step, conn } => {
                write!(f, "step {step}: connection {conn} is closed")
            }
            ScriptError::Respond { step, conn, reason } => {
                write!(
                    f,
                    "step {step}: the responder on connection {conn} failed: {reason}"
                )
            }
            ScriptError::Answer {
                conn,
                frame,
                reason,
            } => write!(
                f,
                "connection {conn}, frame {frame}: the responder failed: {reason}"
            ),
            ScriptError::Listen { reason } => {
                write!(f, "the WebSocket listener failed to accept: {reason}")
            }
        }
    }
}

impl std::error::Error for ScriptError {}

pub(crate) type Shared<T> = Arc<Mutex<T>>;

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock still holds a usable record: nothing here panics while holding one.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A running stub. Dropping it stops every task it started and closes its connections.
pub struct StubServer {
    ws: SocketAddr,
    http: SocketAddr,
    conns: Shared<Vec<ConnRecord>>,
    /// One slot per HTTP connection in accept order, filled once its request is read.
    requests: Shared<Vec<Option<String>>>,
    result: watch::Receiver<Option<Result<(), ScriptError>>>,
    /// Held, so a serving script, which sends a result only when it fails, never reads as
    /// finished while the stub runs.
    _result: Arc<watch::Sender<Option<Result<(), ScriptError>>>>,
    /// Every way the script failed, in the order reported.
    failures: Shared<Vec<ScriptError>>,
    /// How many of the script's steps have played to their end, or of a serving script's
    /// frames have been answered.
    played: watch::Receiver<usize>,
    _stop: watch::Sender<()>,
}

impl StubServer {
    /// Binds both endpoints and starts playing `script`; HTTP requests are answered by `router`,
    /// an [`HttpRouter`] or 0025's fixed [`HttpRoutes`](crate::HttpRoutes). A serving script
    /// ([`WsScript::serving`]) is refused, as `InvalidInput`, when it was given steps or was
    /// already started on a stub; it counts as started once both endpoints are bound, so a
    /// failed bind leaves it free to start. A step script is refused, as `InvalidInput`, when a
    /// [`Step::Respond`] in it holds its first answer ([`Responder::hold_first`]), which only a
    /// serving script does.
    pub async fn start(script: WsScript, router: impl Into<HttpRouter>) -> io::Result<StubServer> {
        let holds = |step: &Step| matches!(step, Step::Respond { with, .. } if with.holds());
        if script.steps.iter().any(holds) {
            let why = "a responder that holds its first answer plays only in a serving script";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, why));
        }
        let ws_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let http_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let (ws, http) = (ws_listener.local_addr()?, http_listener.local_addr()?);
        let link = script.served().map(|s| s.bind(&script.steps)).transpose()?;
        let (stop_tx, stop) = watch::channel(());
        let conns = Shared::default();
        let requests = Shared::default();
        let (accepted_tx, accepted) = mpsc::unbounded_channel();
        let (result_tx, result) = watch::channel(None);
        let (played_tx, played) = watch::channel(0);
        let failures: Shared<Vec<ScriptError>> = Shared::default();
        let report = Report {
            failures: failures.clone(),
            result: Arc::new(result_tx),
            played: Arc::new(played_tx),
        };
        let held = report.result.clone();
        // Word of each change to the records; its sender ends with the stub's tasks.
        let (changed_tx, changed) = watch::channel(());
        let records = Records {
            conns: conns.clone(),
            changed,
            stop: stop.clone(),
        };
        // A serving script's listener reports its own failure; a step script's Accept step does.
        let served = link.map(|link| (link, report.clone()));
        let listened = Listened {
            conns: conns.clone(),
            changed: Arc::new(changed_tx),
        };
        tokio::spawn(accept_ws(
            ws_listener,
            listened,
            accepted_tx,
            served,
            stop.clone(),
        ));
        tokio::spawn(accept_http(
            http_listener,
            Arc::new(router.into()),
            requests.clone(),
            stop.clone(),
        ));
        match script.served().cloned() {
            None => tokio::spawn(async move {
                let mut stop = stop;
                tokio::select! {
                    done = play(script.steps, accepted, &report.played) => report.end(done),
                    _ = stop.changed() => {}
                }
            }),
            // It serves until the stub's drop stops the listener, which ends `accepted`.
            Some(serving) => tokio::spawn(serving::serve(serving, accepted, report, records)),
        };
        Ok(StubServer {
            ws,
            http,
            conns,
            requests,
            result,
            _result: held,
            failures,
            played,
            _stop: stop_tx,
        })
    }

    /// `ws://127.0.0.1:<port><path>`; the endpoint answers any path.
    pub fn ws_url(&self, path: &str) -> String {
        format!("ws://{}{path}", self.ws)
    }

    /// `http://127.0.0.1:<port><path>`.
    pub fn http_url(&self, path: &str) -> String {
        format!("http://{}{path}", self.http)
    }

    /// Waits until the script has played to its end or failed. A serving script has no end: it
    /// waits for its first failure.
    pub async fn finished(&self) -> Result<(), ScriptError> {
        let mut result = self.result.clone();
        // The stub holds a sender; only its drop, which `&self` prevents, ends the wait without
        // a result.
        let done = result.wait_for(Option::is_some).await;
        done.ok().and_then(|r| r.clone()).unwrap_or(Ok(()))
    }

    /// How many of the script's steps have played to their end: a [`Step::Respond`] once every
    /// frame it computed was written, a [`Step::Barrier`] once the client's pong arrived. The
    /// script's position, which a test waits on instead of a time (FBC-pn85).
    ///
    /// A serving script's position is how many data frames it has answered, on every
    /// connection: each once its answer was attempted (every frame computed for it written, or
    /// not sent because the connection was closing or gone) or refused.
    pub fn played(&self) -> usize {
        *self.played.borrow()
    }

    /// How many connections the WebSocket endpoint accepted, and how many data frames it has read
    /// over all of them: what [`StubServer::connections`] would count, without copying a frame.
    pub(crate) fn received(&self) -> (usize, usize) {
        let conns = lock(&self.conns);
        (conns.len(), conns.iter().map(|c| c.received.len()).sum())
    }

    /// Every way the script failed so far, in the order reported, without waiting: a step
    /// script's one failure once it failed, and each answer a serving script failed.
    pub fn failures(&self) -> Vec<ScriptError> {
        lock(&self.failures).clone()
    }

    /// Every connection the WebSocket endpoint accepted, in accept order.
    pub fn connections(&self) -> Vec<ConnRecord> {
        lock(&self.conns).clone()
    }

    /// A handle on the connections, for answers computed while the stub runs
    /// ([`ConnectionsView`]).
    pub fn connections_view(&self) -> ConnectionsView {
        ConnectionsView {
            conns: self.conns.clone(),
        }
    }

    /// Whether a connection's upgrade or close is on its way between the stub and the client: one
    /// open that is not upgraded yet, or one of the first `closed`, which the stub has closed or
    /// is closing, still open: it ends once the client has answered the close.
    pub(crate) fn changing(&self, closed: usize) -> bool {
        let conns = lock(&self.conns);
        let mut conns = conns.iter().enumerate();
        conns.any(|(i, c)| c.open && (!c.upgraded || i < closed))
    }

    /// The upgraded connections still open.
    pub fn live(&self) -> usize {
        let conns = lock(&self.conns);
        conns.iter().filter(|c| c.upgraded && c.open).count()
    }

    /// Every HTTP request's method and target, e.g. `GET /markets?x=1`, in the order their
    /// connections arrived (one request per connection), however long each took to read.
    pub fn http_requests(&self) -> Vec<String> {
        lock(&self.requests).iter().flatten().cloned().collect()
    }
}

/// Where a script's position is counted and its failures reported: the stub's list of failures,
/// its result (a step script's end, or a serving script's first failure), and its position.
#[derive(Clone)]
pub(crate) struct Report {
    pub(crate) failures: Shared<Vec<ScriptError>>,
    pub(crate) result: Arc<watch::Sender<Option<Result<(), ScriptError>>>>,
    pub(crate) played: Arc<watch::Sender<usize>>,
}

impl Report {
    /// A step script's end: its failure listed, if it failed, and its result sent.
    fn end(&self, done: Result<(), ScriptError>) {
        if let Err(failure) = &done {
            lock(&self.failures).push(failure.clone());
        }
        self.result.send_replace(Some(done));
    }

    /// Lists a serving script's `failure`, and makes it the script's result when it is the
    /// first.
    pub(crate) fn fail(&self, failure: ScriptError) {
        lock(&self.failures).push(failure.clone());
        self.result.send_if_modified(|result| {
            let first = result.is_none();
            if first {
                *result = Some(Err(failure));
            }
            first
        });
    }
}

/// What the player, or a serving script's [`Pusher`](crate::Pusher), asks a connection's task
/// to do.
pub(crate) enum Cmd {
    Push(Frame, oneshot::Sender<bool>),
    /// Close, with the frame's code and reason when it has them.
    Close(Option<CloseFrame>, oneshot::Sender<bool>),
    Silent(oneshot::Sender<bool>),
    /// Ping the client; answered true once its pong to that ping arrives.
    Ping(oneshot::Sender<bool>),
}

/// The player's handle on an upgraded connection.
pub(crate) struct Conn {
    pub(crate) frames: mpsc::UnboundedReceiver<Frame>,
    pub(crate) cmds: mpsc::UnboundedSender<Cmd>,
}

pub(crate) type Ready = oneshot::Receiver<Option<Conn>>;

/// Where the WebSocket endpoint's connections come from: its listener, or in a unit test one
/// whose accept fails, which no socket fails on every platform.
trait Accept: Send + 'static {
    fn accept(&self) -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>> + Send;
}

/// Every socket the stub accepts, WebSocket and HTTP, is accepted here, and has TCP_NODELAY set
/// (FBC-4ptk). A socket that refuses it is served all the same: no order rests on it.
impl Accept for TcpListener {
    async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, addr) = TcpListener::accept(self).await?;
        let _ = stream.set_nodelay(true);
        Ok((stream, addr))
    }
}

/// The WebSocket endpoint's records, and the sender that tells a serving script's held answers
/// of each change to them ([`Records`]).
#[derive(Clone)]
struct Listened {
    conns: Shared<Vec<ConnRecord>>,
    changed: Arc<watch::Sender<()>>,
}

/// Accepts every TCP connection, records it at once and upgrades it in a task of its own; hands
/// the player each upgrade's outcome in accept order. For a serving script, `served` carries its
/// link, in which each upgraded connection is entered, and its report, which an accept error
/// fails.
async fn accept_ws(
    listener: impl Accept,
    listened: Listened,
    accepted: mpsc::UnboundedSender<Ready>,
    served: Option<(Arc<Link>, Report)>,
    mut stop: watch::Receiver<()>,
) {
    let (link, report) = served.unzip();
    loop {
        let stream = tokio::select! {
            r = listener.accept() => r,
            _ = stop.changed() => return,
        };
        // An accept error drops the listener. A step script's next Accept then fails; a serving
        // script has no Accept step, so the error is reported as its failure (0150).
        let stream = match stream {
            Ok((stream, _)) => stream,
            Err(err) => {
                if let Some(report) = &report {
                    report.fail(ScriptError::Listen {
                        reason: err.to_string(),
                    });
                }
                return;
            }
        };
        let index = {
            let mut conns = lock(&listened.conns);
            conns.push(ConnRecord {
                accepted_at: Instant::now(),
                upgraded: false,
                received: Vec::new(),
                open: true,
                client_closed: false,
            });
            conns.len() - 1
        };
        let (ready_tx, ready) = oneshot::channel();
        let _ = accepted.send(ready);
        tokio::spawn(serve_ws(
            stream,
            index,
            listened.clone(),
            link.clone(),
            ready_tx,
            stop.clone(),
        ));
    }
}

async fn serve_ws(
    stream: TcpStream,
    index: usize,
    listened: Listened,
    link: Option<Arc<Link>>,
    ready: oneshot::Sender<Option<Conn>>,
    mut stop: watch::Receiver<()>,
) {
    // Each change is told once made, so a held answer released by it reads it.
    let record = |f: &dyn Fn(&mut ConnRecord)| {
        f(&mut lock(&listened.conns)[index]);
        listened.changed.send_replace(());
    };
    let upgraded = tokio::select! {
        ws = tokio_tungstenite::accept_async(stream) => ws.ok(),
        _ = stop.changed() => None,
    };
    let Some(mut ws) = upgraded else {
        record(&|c| c.open = false);
        let _ = ready.send(None);
        return;
    };
    let (heard, frames) = mpsc::unbounded_channel();
    let (cmds, mut cmd_rx) = mpsc::unbounded_channel();
    // A pusher reaches the connection from the moment its record says it is upgraded.
    if let Some(link) = &link {
        link.enter(index, cmds.clone());
    }
    record(&|c| c.upgraded = true);
    let _ = ready.send(Some(Conn { frames, cmds }));
    let mut player = true;
    // The barriers waiting, in the order asked, each with its ping's payload, or none when its
    // ping could not be written, and its answer.
    let mut pinged: VecDeque<(Option<Vec<u8>>, oneshot::Sender<bool>)> = VecDeque::new();
    let mut pings: u64 = 0;
    loop {
        tokio::select! {
            msg = ws.next() => {
                let frame = match msg {
                    Some(Ok(Message::Text(text))) => Frame::Text(text.as_str().to_owned()),
                    Some(Ok(Message::Binary(bytes))) => Frame::Binary(bytes.to_vec()),
                    // The pong to a barrier's ping: the client has read past every frame sent
                    // before it, and so past every earlier ping, whose barriers resolve first.
                    // A barrier whose ping was not written resolves false once every barrier
                    // asked before it has resolved.
                    Some(Ok(Message::Pong(payload))) => {
                        let mine = |p: &Option<Vec<u8>>| p.as_deref() == Some(&payload[..]);
                        let ours = pinged.iter().position(|(p, _)| mine(p));
                        let through = ours.map_or(0, |at| at + 1);
                        let after = pinged.iter().skip(through);
                        let unsent = after.take_while(|(p, _)| p.is_none()).count();
                        for (p, sent) in pinged.drain(..through + unsent) {
                            let _ = sent.send(p.is_some());
                        }
                        continue;
                    }
                    Some(Ok(Message::Close(_))) => {
                        record(&|c| c.client_closed = true);
                        continue;
                    }
                    Some(Ok(_)) => continue,
                    _ => break,
                };
                record(&|c| c.received.push(frame.clone()));
                let _ = heard.send(frame);
            }
            cmd = cmd_rx.recv(), if player => match cmd {
                Some(Cmd::Push(frame, sent)) => {
                    let message = match frame {
                        Frame::Text(text) => Message::text(text),
                        Frame::Binary(bytes) => Message::binary(bytes),
                    };
                    // A write waiting on a client that is not reading still ends when the
                    // stub is dropped (Codex r4177657008).
                    let ok = tokio::select! {
                        r = ws.send(message) => r.is_ok(),
                        _ = stop.changed() => break,
                    };
                    let _ = sent.send(ok);
                }
                Some(Cmd::Close(frame, sent)) => {
                    let ok = tokio::select! {
                        r = ws.close(frame) => r.is_ok(),
                        _ = stop.changed() => break,
                    };
                    let _ = sent.send(ok);
                }
                Some(Cmd::Ping(sent)) => {
                    pings += 1;
                    let payload = format!("barrier-{pings}").into_bytes();
                    let ok = tokio::select! {
                        r = ws.send(Message::Ping(payload.clone().into())) => r.is_ok(),
                        _ = stop.changed() => break,
                    };
                    // A ping that went is answered when its pong, or a later one, arrives, or
                    // false (the sender dropped) when the connection ends first. One that did
                    // not go is answered false at once when no barrier waits before it, and
                    // otherwise once they have resolved, so barriers resolve in the order asked.
                    if ok {
                        pinged.push_back((Some(payload), sent));
                    } else if pinged.is_empty() {
                        let _ = sent.send(false);
                    } else {
                        pinged.push_back((None, sent));
                    }
                }
                Some(Cmd::Silent(sent)) => {
                    let _ = sent.send(true);
                    let _ = stop.changed().await;
                    break;
                }
                // The script ended: the connection goes on recording until it closes. A serving
                // script's link keeps a sender, so it never ends.
                None => player = false,
            },
            _ = stop.changed() => break,
        }
    }
    record(&|c| c.open = false);
}

/// Plays `steps` in order against the connections `accepted` yields, counting each step played
/// to its end in `played`.
async fn play(
    steps: Vec<Step>,
    mut accepted: mpsc::UnboundedReceiver<Ready>,
    played: &watch::Sender<usize>,
) -> Result<(), ScriptError> {
    let mut conns: Vec<Conn> = Vec::new();
    let all = steps.len();
    for (step, action) in steps.into_iter().enumerate() {
        // Every step before this one played to its end.
        played.send_replace(step);
        match action {
            Step::Accept => {
                let opened = next_conn(&mut accepted).await;
                let conn = conns.len();
                conns.push(opened.ok_or(ScriptError::Accept { step, conn })?);
            }
            Step::Read { conn } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                handle.frames.recv().await.ok_or(closed)?;
            }
            Step::Respond { conn, with } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                let frame = handle.frames.recv().await.ok_or(closed.clone())?;
                let refused = |reason| ScriptError::Respond { step, conn, reason };
                for frame in respond(&with, &frame).map_err(refused)? {
                    if !done(&handle.cmds, |sent| Cmd::Push(frame, sent)).await {
                        return Err(closed);
                    }
                }
            }
            Step::Push { conn, frame } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                if !done(&handle.cmds, |sent| Cmd::Push(frame, sent)).await {
                    return Err(closed);
                }
            }
            // A close the socket did not take was not forced by the stub (Codex r4177464414).
            Step::Close { conn } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                if !done(&handle.cmds, |sent| Cmd::Close(None, sent)).await {
                    return Err(closed);
                }
            }
            Step::CloseWith { conn, code, reason } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                let frame = CloseFrame {
                    code: code.into(),
                    reason: reason.into(),
                };
                if !done(&handle.cmds, |sent| Cmd::Close(Some(frame), sent)).await {
                    return Err(closed);
                }
            }
            // The step ends once the client's pong arrives; a connection that ends first fails
            // it (FBC-3il).
            Step::Barrier { conn } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                if !done(&handle.cmds, Cmd::Ping).await {
                    return Err(closed);
                }
            }
            // The step ends once the connection has stopped reading (Codex r4177514250).
            Step::Silent { conn } => {
                let (handle, closed) = handle(&mut conns, step, conn)?;
                if !done(&handle.cmds, Cmd::Silent).await {
                    return Err(closed);
                }
            }
        }
    }
    played.send_replace(all);
    Ok(())
}

/// What `with` computes from `frame`; a panic in it is a refusal, so a script whose responder
/// panicked never reads as finished.
pub(crate) fn respond(with: &Responder, frame: &Frame) -> Result<Vec<Frame>, String> {
    let caught = catch_unwind(AssertUnwindSafe(|| with.respond(frame)));
    caught.unwrap_or_else(|panic| Err(format!("panicked: {}", panic_text(&*panic))))
}

/// A panic's message, when it is a string.
pub(crate) fn panic_text(panic: &(dyn Any + Send)) -> &str {
    let text = panic.downcast_ref::<&str>().copied();
    let text = text.or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    text.unwrap_or("a panic")
}

/// Asks the connection's task, through its `cmds`, for `cmd` and waits for its outcome: false
/// when the write failed or the connection had already ended.
pub(crate) async fn done(
    cmds: &mpsc::UnboundedSender<Cmd>,
    cmd: impl FnOnce(oneshot::Sender<bool>) -> Cmd,
) -> bool {
    let (sent, ok) = oneshot::channel();
    cmds.send(cmd(sent)).is_ok() && ok.await.unwrap_or(false)
}

/// The next accepted connection once upgraded; `None` when its upgrade failed or the listener
/// stopped.
async fn next_conn(accepted: &mut mpsc::UnboundedReceiver<Ready>) -> Option<Conn> {
    accepted.recv().await?.await.ok().flatten()
}

/// The player's handle on connection `conn`, and the error step `step` fails with if it closed.
fn handle(
    conns: &mut [Conn],
    step: usize,
    conn: usize,
) -> Result<(&mut Conn, ScriptError), ScriptError> {
    let found = conns.get_mut(conn);
    let handle = found.ok_or(ScriptError::NoConnection { step, conn })?;
    Ok((handle, ScriptError::Closed { step, conn }))
}

async fn accept_http(
    listener: impl Accept,
    routes: Arc<HttpRouter>,
    requests: Shared<Vec<Option<String>>>,
    mut stop: watch::Receiver<()>,
) {
    loop {
        let stream = tokio::select! {
            r = listener.accept() => r,
            _ = stop.changed() => return,
        };
        let Ok((stream, _)) = stream else { return };
        // The connection's slot is taken now, so a slow request keeps its place (Codex
        // r4177464418), and its exchange is open from now on, its request still to be read.
        let slot = {
            let mut requests = lock(&requests);
            requests.push(None);
            requests.len() - 1
        };
        let exchange = routes.exchange();
        let (routes, requests, mut stop) = (routes.clone(), requests.clone(), stop.clone());
        tokio::spawn(async move {
            tokio::select! {
                _ = serve_http(stream, &routes, &requests, slot, exchange) => {}
                _ = stop.changed() => {}
            }
        });
    }
}

/// Answers one request on `stream`, then closes it: its `exchange` open until the client has
/// closed the connection after reading the response.
async fn serve_http(
    mut stream: TcpStream,
    routes: &HttpRouter,
    requests: &Mutex<Vec<Option<String>>>,
    slot: usize,
    exchange: Exchange,
) {
    let given = match read_request(&mut stream).await {
        Some((line, request)) => {
            lock(requests)[slot] = Some(line.clone());
            match routes.take(&request) {
                Some(later) => return answer_later(stream, later, exchange).await,
                None => {
                    let routed = format!("the request {line}, answered by the setup's routes");
                    exchange.is(routed);
                    routes.answer(request)
                }
            }
        }
        None => {
            let unread = HttpReply {
                status: 400,
                body: Vec::new(),
            };
            Some((unread, Vec::new()))
        }
    };
    match given {
        Some((reply, headers)) => write_reply(&mut stream, &reply, &headers).await,
        // A login never answered: nothing is on its way, so the exchange is no longer open.
        None => {
            drop(exchange);
            drain(&mut stream).await;
        }
    }
}

/// Answers a request taken from the rules once its answer comes, and tells `later` when the
/// client has closed the connection. A withheld answer writes nothing: the connection is held
/// until the client gives up on it, and its `exchange` closes at once, since nothing is on its
/// way, counted withheld until the client closes the connection; a given one's closes as the
/// client closes the connection.
async fn answer_later(mut stream: TcpStream, later: Later, exchange: Exchange) {
    exchange.is(later.what);
    match later.reply.await.ok().flatten() {
        Some(reply) => {
            write_reply(&mut stream, &reply, &[]).await;
            drop(exchange);
        }
        None => {
            let withheld = exchange.withhold(later.epoch);
            drain(&mut stream).await;
            drop(withheld);
        }
    }
    let _ = later.closed.send(());
}

/// Writes `reply` with `headers` on `stream`, then closes it.
async fn write_reply(stream: &mut TcpStream, reply: &HttpReply, headers: &[(String, String)]) {
    let more: String = headers
        .iter()
        .map(|(name, value)| format!("{name}: {value}\r\n"))
        .collect();
    let head = format!(
        "HTTP/1.1 {} \r\n{more}Content-Length: {}\r\nConnection: close\r\n\r\n",
        reply.status,
        reply.body.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(&reply.body).await;
    let _ = stream.shutdown().await;
    // A lingering close: what the client sent past what was read is drained, so closing does
    // not reset the connection under a response it has not read yet.
    drain(stream).await;
}

/// Reads `stream` until the client closes it.
async fn drain(stream: &mut TcpStream) {
    let _ = tokio::io::copy(stream, &mut tokio::io::sink()).await;
}

/// Reads a request's head and body: its method and target as recorded, and the request, or
/// `None` when it is not a request the stub can read within [`MAX_REQUEST`]. A body is read by
/// its Content-Length only; a request that names a transfer coding is refused, never handed on
/// with its body missing.
async fn read_request(stream: &mut TcpStream) -> Option<(String, HttpRequest)> {
    let mut seen = Vec::new();
    let head_end = loop {
        if let Some(i) = seen.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if seen.len() > MAX_REQUEST {
            return None;
        }
        let mut chunk = [0u8; 1024];
        let n = stream.read(&mut chunk).await.ok().filter(|n| *n > 0)?;
        seen.extend_from_slice(&chunk[..n]);
    };
    // The delimiter can arrive in the read that passes the limit (Codex r4177464412).
    if head_end > MAX_REQUEST {
        return None;
    }
    let head = std::str::from_utf8(&seen[..head_end - 4]).ok()?;
    let mut lines = head.split("\r\n");
    let (method, rest) = lines.next()?.split_once(' ')?;
    let (target, _version) = rest.rsplit_once(' ')?;
    let line = format!("{method} {target}");
    let method = Method::from_bytes(method.as_bytes()).ok()?;
    let headers: Vec<(String, String)> = lines
        .map(|l| {
            l.split_once(':')
                .map(|(k, v)| (k.to_owned(), v.trim().to_owned()))
        })
        .collect::<Option<_>>()?;
    let named = |name: &str| headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name));
    if named("transfer-encoding").is_some() {
        return None;
    }
    let length = named("content-length").map_or(Some(0), |(_, v)| v.parse::<usize>().ok())?;
    if length > MAX_REQUEST {
        return None;
    }
    let mut body = seen[head_end..].to_vec();
    while body.len() < length {
        let mut chunk = [0u8; 1024];
        let n = stream.read(&mut chunk).await.ok().filter(|n| *n > 0)?;
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(length);
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query.to_owned())),
        None => (target, None),
    };
    let request = HttpRequest {
        method,
        path: path.to_owned(),
        query,
        headers,
        body,
        params: Vec::new(),
    };
    Some((line, request))
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use super::*;

    /// A listener whose every accept fails.
    struct Refusing;

    impl Accept for Refusing {
        async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
            Err(io::Error::other("out of descriptors"))
        }
    }

    /// A listener that accepts through the stub's own ([`Accept`] for [`TcpListener`]) and
    /// keeps a second handle on each socket it hands on, so a test reads the socket's options as
    /// the stub left them.
    struct Kept {
        listener: TcpListener,
        kept: Shared<Vec<std::net::TcpStream>>,
    }

    impl Accept for Kept {
        async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
            let (stream, addr) = <TcpListener as Accept>::accept(&self.listener).await?;
            let stream = stream.into_std()?;
            lock(&self.kept).push(stream.try_clone()?);
            Ok((TcpStream::from_std(stream)?, addr))
        }
    }

    fn listened() -> Listened {
        Listened {
            conns: Shared::default(),
            changed: Arc::new(watch::channel(()).0),
        }
    }

    /// How long, on the wall clock, a test waits for what the stub owes it before failing, as
    /// `tests/serving.rs` waits: a regression fails by name instead of hanging the run.
    const PATIENCE: std::time::Duration = std::time::Duration::from_secs(30);

    /// `wait`, or a failure naming `what` once [`PATIENCE`] has passed on the wall clock. It
    /// yields meanwhile, so the runtime keeps polling its sockets.
    async fn within<T>(what: &str, wait: impl Future<Output = T>) -> T {
        let deadline = std::time::Instant::now() + PATIENCE;
        let expired = async {
            while std::time::Instant::now() < deadline {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            done = wait => done,
            () = expired => panic!("waited {PATIENCE:?} for {what}"),
        }
    }

    /// Yields until `done` holds: an event, never a time, failing by `what` past [`PATIENCE`].
    async fn until(what: &str, done: impl Fn() -> bool) {
        within(what, async {
            while !done() {
                tokio::task::yield_now().await;
            }
        })
        .await
    }

    fn poll_once<F: Future>(f: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        f.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn every_socket_either_endpoint_accepts_has_tcp_nodelay_set() {
        let bind = || TcpListener::bind((Ipv4Addr::LOCALHOST, 0));
        // Without the stub's accept, an accepted socket has it unset: the test can tell.
        let plain = bind().await.unwrap();
        let _client = TcpStream::connect(plain.local_addr().unwrap()).await;
        let (accepted, _) = plain.accept().await.unwrap();
        assert!(!accepted.nodelay().unwrap());

        let (_held, stop) = watch::channel(());
        let kept: Shared<Vec<std::net::TcpStream>> = Shared::default();
        let (ws, http) = (bind().await.unwrap(), bind().await.unwrap());
        let (ws_at, http_at) = (ws.local_addr().unwrap(), http.local_addr().unwrap());
        let ws = Kept {
            listener: ws,
            kept: kept.clone(),
        };
        let http = Kept {
            listener: http,
            kept: kept.clone(),
        };
        let (accepted, _ready) = mpsc::unbounded_channel();
        tokio::spawn(accept_ws(ws, listened(), accepted, None, stop.clone()));
        let router = Arc::new(HttpRouter::new());
        tokio::spawn(accept_http(http, router, Shared::default(), stop));
        let mut clients = Vec::new();
        for at in [ws_at, ws_at, http_at, http_at] {
            clients.push(TcpStream::connect(at).await.unwrap());
        }
        until("four accepted sockets", || lock(&kept).len() == 4).await;
        for socket in lock(&kept).iter() {
            assert!(socket.nodelay().unwrap());
        }
    }

    #[tokio::test]
    async fn a_pong_to_a_later_ping_resolves_every_barrier_before_it() {
        let never = crate::script::Responder::new(|_| Ok(Vec::new()));
        let (script, pusher) = WsScript::serving(move |_| never.clone());
        let server = StubServer::start(script, crate::HttpRoutes::new()).await;
        let server = server.unwrap();
        let tcp = TcpStream::connect(server.ws).await.unwrap();
        let client = tokio_tungstenite::client_async(server.ws_url("/"), tcp).await;
        let (mut client, _) = client.unwrap();
        until("connection 0's upgrade", || {
            server.connections()[0].upgraded
        })
        .await;
        let mut first = pin!(pusher.barrier(0));
        let mut second = pin!(pusher.barrier(0));
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(poll_once(second.as_mut()).is_pending());
        // Written once both pings were: the client, which reads nothing, has answered neither.
        let after = pusher.push(0, Frame::text("after"));
        within("the push after both pings", after).await.unwrap();
        // A pong to no ping of a barrier's resolves none; the data frame after it, recorded,
        // says the stub has read it.
        client
            .send(Message::Pong(b"other".to_vec().into()))
            .await
            .unwrap();
        client.send(Message::text("mark")).await.unwrap();
        let marked = || server.connections()[0].received.len() == 1;
        until("the client's mark recorded", marked).await;
        assert!(poll_once(first.as_mut()).is_pending());
        // The client answers only the later ping, as RFC 6455 lets it: both barriers resolve.
        client
            .send(Message::Pong(b"barrier-2".to_vec().into()))
            .await
            .unwrap();
        assert!(within("the second barrier's pong", second).await);
        assert!(poll_once(first.as_mut()) == Poll::Ready(true));
    }

    fn report() -> Report {
        Report {
            failures: Shared::default(),
            result: Arc::new(watch::channel(None).0),
            played: Arc::new(watch::channel(0).0),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_serving_scripts_accept_error_is_its_failure_and_a_step_scripts_is_not() {
        let (_held, stop) = watch::channel(());
        let served = report();
        let (accepted, mut ready) = mpsc::unbounded_channel();
        let pair = Some((Arc::new(Link::default()), served.clone()));
        accept_ws(Refusing, listened(), accepted, pair, stop.clone()).await;
        // The listener is dropped: no connection is handed on, and the failure is the script's.
        assert!(ready.recv().await.is_none());
        let failure = ScriptError::Listen {
            reason: "out of descriptors".to_owned(),
        };
        assert_eq!(*lock(&served.failures), vec![failure.clone()]);
        assert_eq!(*served.result.borrow(), Some(Err(failure.clone())));
        let shown = "the WebSocket listener failed to accept: out of descriptors";
        assert_eq!(failure.to_string(), shown);
        // A step script's listener reports nothing: its next Accept step fails instead.
        let (accepted, mut ready) = mpsc::unbounded_channel();
        accept_ws(Refusing, listened(), accepted, None, stop).await;
        assert!(ready.recv().await.is_none());
    }
}
