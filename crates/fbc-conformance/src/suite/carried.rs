//! The order-entry checks' stub for a venue whose session carries its requests over HTTP
//! (decision 0181; [`Replier::over_http`](super::Replier::over_http)): each request a check sends
//! is answered over the stub's HTTP endpoint as `live.rs`'s step script answers one in a frame,
//! and each dead-man refresh (decision 0182) on its own whenever the session sends it.
//!
//! The order-entry connection is a serving script (decision 0150) that answers nothing itself
//! and hands every connection and frame to one task, the [`Venue`], which plays what the step
//! script plays, epoch by epoch: it waits for the epoch's connection, answers the opening's
//! frames with the setup's responders, on a reconnect's connection only once a barrier says the
//! session has read every frame before the last, then each command in turn with the setup's
//! reply, its items answered as the check asks, and ends the epoch with a barrier, after which
//! it closes the connection when another epoch follows. The commands are answered in the order
//! the stub took them, which is the check's: a check sends its next command only once the stub
//! has taken the one before (`Ctx::send`), since no order holds between two requests (decision
//! 0181 item 7), while the answers may still overlap. A command's answer pushes its frames on the
//! epoch's connection, then waits on a barrier, then gives the response; the command counts as
//! answered once the client has closed the connection after reading the response, which it does
//! in the poll that hands the response to its session, or at once when the answer is withheld
//! (decision 0188). A command the plan does not answer is withheld. The frames the session
//! writes after the opening are recorded and never answered.
//!
//! A refresh is answered by a task of its own, so no wait of the venue's holds it: the frames
//! its answer brings are pushed on the connection the stub took it on, whatever connection the
//! venue's epoch is on by then, and a frame the stub cannot send there, that connection closed,
//! is not sent; then the response is given.
//!
//! Every HTTP exchange, a command's, a refresh's and one the setup's router answers alike, is
//! open from its connection's accept until the client has closed the connection after reading
//! the response, or until the answer is withheld, and a withheld one is counted until the client
//! closes its connection, under the session's connection epoch it was taken in: the check tells
//! the stub each epoch's end as its handler hears it ([`Ends`]). The check moves the clock only
//! once none is open ([`Carrier::on_their_way`]) and the session holds no request of its current
//! epoch in flight but those withheld in that epoch ([`Carrier::withheld_open`]), those of an
//! ended epoch counted apart (`live.rs`), so no deadline passes while an answer is on its way,
//! however late the host or a proxy delivers it, the request included (decision 0188). A request
//! the setup's router answers (a resync over REST) takes no place among the session's requests
//! in flight, so only its exchange is waited for: a delay before the stub accepts its connection
//! is not seen. A request of an ended epoch the stub takes only after that epoch's end counts as
//! the next epoch's, which can let the clock move with one of the next epoch's still on its way,
//! never hold it.
//!
//! A venue whose session writes its commands and its refreshes in frames on that one connection
//! ([`Replier::in_frames`]; decision 0199) is served by the same [`Venue`], which then reads each
//! command from the connection's frames, in the order written, in place of an HTTP request. A
//! refresh, and after the opening a frame that carries no command (a read of the codec's own),
//! never reaches it: the connection's own responder answers each as it is read, on the
//! connection it came on. The check moves the clock only once the stub has answered every such
//! frame it has read, every opening frame and every command the plan answers
//! ([`Carrier::owed`]), and a barrier after them says the session has read those answers and the
//! stub every frame the session wrote before it ([`settle`]); a connection's upgrade, and the
//! stub's close of one, hold the clock too.

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};

use super::stub::{Answer, Carried, HttpAnswer, OverHttp, Replier};
use crate::routes::{Exchanges, HttpReply, HttpRequest, HttpRouter, Later};
use crate::script::{Frame, Responded, Responder, WsScript};
use crate::server::{StubServer, lock, panic_text, respond};
use crate::serving::Pusher;

/// Why the venue stopped when the stub's channels closed under it.
const STOPPED: &str = "the stub stopped";

/// What the stub has done so far, as the checks read it.
#[derive(Default)]
struct State {
    /// How many of the check's commands the venue has answered, a withheld one included.
    answered: usize,
    /// The body of each command the session carried over HTTP, in the order read.
    commands: Vec<Vec<u8>>,
    /// The connection the venue's current epoch is on.
    current: usize,
    /// How many of the session's connections, from the first, the stub has taken a refresh on.
    refreshed: usize,
    /// The last connection whose first refresh the stub withheld, if it withheld one.
    withheld: Option<usize>,
    /// How many of the session's connection epochs have ended, as the check's handler heard them
    /// end: an answer the stub withholds to a request it takes now counts under the epoch after
    /// them.
    ended: usize,
    /// The connection the venue is on, or waits for the session to open.
    at: usize,
    /// In frames, how many frames the venue has yet to answer: an opening's or a planned
    /// command's, read on the connection it is on or waits for.
    owed: usize,
    /// The venue's end: played to its end, or stopped and why.
    end: Option<Result<(), String>>,
}

impl State {
    /// Stops the venue's play for `why`, unless it stopped already, so the first failure stays
    /// its end: a refresh's answer failing once the plan has played to its end still stops it.
    fn fail(&mut self, why: String) {
        if !matches!(self.end, Some(Err(_))) {
            self.end = Some(Err(why));
        }
    }

    /// A refresh taken on connection `conn`, its answer withheld where `withheld` says: kept
    /// where it is the connection's first, which its epoch waits for before it takes places.
    fn refresh(&mut self, conn: usize, withheld: bool) {
        if conn >= self.refreshed {
            self.refreshed = conn + 1;
            if withheld {
                self.withheld = Some(conn);
            }
        }
    }
}

/// What the checks read of the stub answering over HTTP, or telling what frames carry.
pub(crate) struct Carrier {
    state: Arc<Mutex<State>>,
    exchanges: Exchanges,
    pusher: Pusher,
    reply: Replier,
}

impl Carrier {
    /// The venue's end, once it has played to its end or stopped.
    pub(crate) fn end(&self) -> Option<Result<(), String>> {
        lock(&self.state).end.clone()
    }

    /// How many of the check's commands the venue has answered.
    pub(crate) fn answered(&self) -> usize {
        lock(&self.state).answered
    }

    /// The body of each command the session carried over HTTP, in the order read.
    pub(crate) fn commands(&self) -> Vec<Vec<u8>> {
        lock(&self.state).commands.clone()
    }

    /// How many commands the stub has taken.
    pub(crate) fn taken(&self) -> usize {
        lock(&self.state).commands.len()
    }

    /// The last connection whose first refresh the stub withheld, if it withheld one.
    pub(crate) fn withheld(&self) -> Option<usize> {
        lock(&self.state).withheld
    }

    /// Whether the session's commands and refreshes come in frames, not over HTTP.
    pub(crate) fn in_frames(&self) -> bool {
        self.reply.tells_frames()
    }

    /// In frames, those of `frames`, one connection's in the order read, that its opening of
    /// `opening` frames and the check's commands are: neither a refresh nor, after the opening,
    /// a frame carrying no command. One telling it panics on, which stops the stub's script,
    /// counts as a command.
    pub(crate) fn asked_in_frames(&self, frames: Vec<Frame>, opening: usize) -> Vec<Frame> {
        let mut asked = Vec::new();
        for frame in frames {
            match self.reply.told(&frame) {
                Ok(Some(Carried::Refresh)) => {}
                Ok(None) if asked.len() >= opening => {}
                _ => asked.push(frame),
            }
        }
        asked
    }

    /// In frames, how many frames the venue has read and still has to answer; none once it has
    /// stopped.
    pub(crate) fn owed(&self) -> usize {
        let state = lock(&self.state);
        if state.end.is_some() { 0 } else { state.owed }
    }

    /// The connection the venue is on, or waits for: it has closed, or is closing, every one
    /// before it.
    pub(crate) fn at(&self) -> usize {
        lock(&self.state).at
    }

    /// Waits until the session has read every frame the stub sent on `conn`, and the stub every
    /// frame the session wrote before that: true then, false when `conn` is not open or ends
    /// first.
    pub(crate) async fn barrier(&self, conn: usize) -> bool {
        self.pusher.barrier(conn).await
    }

    /// What each HTTP exchange still on its way is, in the order the stub accepted them: one
    /// whose request the stub has not read whole, or whose answer is to come or not yet read by
    /// the session; none whose answer is withheld.
    pub(crate) fn on_their_way(&self) -> Vec<String> {
        self.exchanges.open()
    }

    /// How many requests the stub took in the session's current connection epoch and withholds
    /// the answer to whose connection the client has not closed yet: each one the session holds
    /// in flight until its deadline.
    pub(crate) fn withheld_open(&self) -> usize {
        let epoch = lock(&self.state).ended;
        self.exchanges.withheld(epoch)
    }

    /// What tells the stub each end of the session's connection epochs.
    pub(crate) fn ends(&self) -> Ends {
        Ends(self.state.clone())
    }
}

/// Tells the stub answering over HTTP that one of the session's connection epochs has ended, as
/// the check's handler hears it, before the session takes a place for a request of the next: an
/// answer the stub withholds from then on counts under the next epoch.
#[derive(Clone)]
pub(crate) struct Ends(Arc<Mutex<State>>);

impl Ends {
    /// The session's current connection epoch has ended.
    pub(crate) fn epoch_ended(&self) {
        lock(&self.0).ended += 1;
    }
}

/// Waits, however long, until nothing is on its way between the session and `server`, which tells
/// what its frames carry through `carrier` (decision 0199): the stub has answered all it has read
/// ([`answered`]), and a barrier on the last connection found that still so and nothing changed
/// since before it: neither the connections and frames the stub took nor `look`, what the
/// session holds and has written. `settled` keeps how things stood when a barrier last found
/// so: while it holds no other barrier is sent.
pub(crate) async fn settle<L: Copy + PartialEq>(
    server: &StubServer,
    carrier: &Carrier,
    settled: &Cell<Option<(usize, usize, L)>>,
    look: impl Fn() -> L,
) {
    let now = || {
        let (conns, received) = server.received();
        (conns, received, look())
    };
    loop {
        let before = now();
        if answered(server, carrier) {
            if settled.get() == Some(before) {
                return;
            }
            if let Some(last) = before.0.checked_sub(1) {
                carrier.barrier(last).await;
            }
            if answered(server, carrier) && now() == before {
                settled.set(Some(before));
                return;
            }
        }
        tokio::task::yield_now().await;
    }
}

/// Whether the stub has taken up every frame it read and answered each it answers, no HTTP
/// exchange is open, and no connection's upgrade, nor the stub's close of one, is on its way.
fn answered(server: &StubServer, carrier: &Carrier) -> bool {
    server.played() == server.received().1
        && carrier.owed() == 0
        && carrier.on_their_way().is_empty()
        && !server.changing(carrier.at())
}

/// What the stub's order-entry connection hands the venue.
enum Ws {
    /// Connection `n`'s upgrade completed.
    Opened(usize),
    /// Connection `n` sent a data frame.
    Frame(usize, Frame),
}

/// A command the session carried over HTTP, waiting for its answer.
struct Asked {
    /// Which command it is, from 1.
    n: usize,
    request: HttpRequest,
    reply: oneshot::Sender<Option<HttpReply>>,
    /// Told once the client has closed the connection.
    closed: oneshot::Receiver<()>,
}

/// Where the venue reads the check's commands, and how it answers them.
enum Commands {
    /// Over HTTP, as the router takes them.
    Http(OverHttp, mpsc::UnboundedReceiver<Asked>),
    /// In frames on the order-entry connection, each told a command.
    Frames(Replier),
}

/// The task answering the session's opening frames and the check's commands, epoch by epoch.
pub(crate) struct Venue {
    epochs: Vec<Vec<Vec<Answer>>>,
    opening: Vec<Responder>,
    commands: Commands,
    /// How many of the opening's answers the stub has given, over every connection.
    given: Arc<AtomicUsize>,
    ws: mpsc::UnboundedReceiver<Ws>,
    pusher: Pusher,
    state: Arc<Mutex<State>>,
}

/// The stub's script and router for `epochs`, answered as `Live::run_epochs` answers them by its
/// step script, but over HTTP or in frames told from refreshes, as `reply` states; what the
/// checks read of it; and the venue to run once the stub runs. `router` answers the requests
/// that carry neither a command nor a refresh.
pub(crate) fn carried(
    epochs: Vec<Vec<Vec<Answer>>>,
    opening: Vec<Responder>,
    reply: Replier,
    router: HttpRouter,
    given: Arc<AtomicUsize>,
) -> (WsScript, HttpRouter, Carrier, Venue) {
    let state = Arc::new(Mutex::new(State::default()));
    let (heard, ws) = mpsc::unbounded_channel();
    // How many frames of each connection the venue answers.
    let planned: Vec<usize> = epochs.iter().map(|r| opening.len() + r.len()).collect();
    let (told, counted, first) = (reply.clone(), state.clone(), opening.len());
    let (script, pusher) = WsScript::serving(move |conn| {
        let (heard, told, state) = (heard.clone(), told.clone(), counted.clone());
        let planned = planned.get(conn).copied().unwrap_or(0);
        // How many of the connection's frames went to the venue.
        let handed = Mutex::new(0);
        let _ = heard.send(Ws::Opened(conn));
        Responder::new(move |frame| {
            let mut handed = lock(&handed);
            match told.told(frame)? {
                Some(Carried::Refresh) => {
                    let answer = answered_as_read(&told, frame, "a refresh", &[Answer::Accept])?;
                    lock(&state).refresh(conn, answer.is_empty());
                    return Ok(answer);
                }
                None if *handed >= first => {
                    let what = "a frame carrying neither command nor refresh";
                    return answered_as_read(&told, frame, what, &[]);
                }
                None | Some(Carried::Command) => {}
            }
            *handed += 1;
            let mut state = lock(&state);
            if told.tells_frames() && *handed <= planned && state.at == conn {
                state.owed += 1;
            }
            drop(state);
            let _ = heard.send(Ws::Frame(conn, frame.clone()));
            Ok(Vec::new())
        })
    });
    let (router, commands) = match reply.http().cloned() {
        Some(http) => {
            let (ask, asked) = mpsc::unbounded_channel();
            let take = Take {
                http: http.clone(),
                pusher: pusher.clone(),
                state: state.clone(),
                ask,
            };
            let router = router.taking(move |request| take.take(request));
            (router, Commands::Http(http, asked))
        }
        None => (router, Commands::Frames(reply.clone())),
    };
    let carrier = Carrier {
        state: state.clone(),
        exchanges: router.exchanges(),
        pusher: pusher.clone(),
        reply,
    };
    let venue = Venue {
        epochs,
        opening,
        commands,
        given,
        ws,
        pusher,
        state,
    };
    (script, router, carrier, venue)
}

/// The frames answering `frame`, `what` it is, at once and on its own, asked to answer it as
/// `answers` says.
fn answered_as_read(reply: &Replier, frame: &Frame, what: &str, answers: &[Answer]) -> Responded {
    let answer = reply.reply(frame, answers);
    answer.map_err(|reason| format!("the answer to {what} failed: {reason}"))
}

/// What takes the session's commands and refreshes from the setup's router.
struct Take {
    http: OverHttp,
    pusher: Pusher,
    state: Arc<Mutex<State>>,
    ask: mpsc::UnboundedSender<Asked>,
}

impl Take {
    /// The answer to come to `request`, or `None` for one the setup's router answers. A command
    /// is recorded and handed to the venue; a refresh is answered by a task of its own, on the
    /// epoch current as it is taken. One whose kind cannot be told is withheld and stops the
    /// venue. Its answer, should it be withheld, counts under the session's connection epoch
    /// current as it is taken.
    fn take(&self, request: &HttpRequest) -> Option<Later> {
        let carried = catch_unwind(AssertUnwindSafe(|| self.http.carries(request)));
        let (reply, response) = oneshot::channel();
        let (closed, heard) = oneshot::channel();
        let what = match carried {
            Ok(None) => return None,
            Ok(Some(Carried::Command)) => {
                let n = {
                    let mut state = lock(&self.state);
                    state.commands.push(request.body.clone());
                    state.commands.len()
                };
                let request = request.clone();
                let asked = Asked {
                    n,
                    request,
                    reply,
                    closed: heard,
                };
                // Once the venue has played to its end nothing receives it: it is withheld.
                let _ = self.ask.send(asked);
                format!("command {n}")
            }
            Ok(Some(Carried::Refresh)) => {
                let answer = answer(&self.http, request, &[Answer::Accept]);
                let conn = {
                    let mut state = lock(&self.state);
                    let conn = state.current;
                    state.refresh(conn, matches!(&answer, Ok(HttpAnswer { reply: None, .. })));
                    conn
                };
                let (pusher, state) = (self.pusher.clone(), self.state.clone());
                tokio::spawn(refreshed(answer, conn, reply, pusher, state));
                format!("a dead-man refresh the stub took on connection {conn}")
            }
            Err(panic) => {
                let text = panic_text(&*panic);
                let why = format!("telling what an HTTP request carries panicked: {text}");
                lock(&self.state).fail(why);
                "a request whose kind could not be told".to_owned()
            }
        };
        Some(Later {
            reply: response,
            closed,
            what,
            epoch: lock(&self.state).ended,
        })
    }
}

/// Gives a refresh taken on connection `conn` its `answer`: its frames pushed on `conn`, then
/// its response. A failed answer stops the venue and withholds the response. A push that does
/// not go (`conn` closed) fails nothing, and the frames after it are not sent: the refresh is the
/// session's, not the check's.
async fn refreshed(
    answer: Result<HttpAnswer, String>,
    conn: usize,
    reply: oneshot::Sender<Option<HttpReply>>,
    pusher: Pusher,
    state: Arc<Mutex<State>>,
) {
    match answer {
        Ok(answer) => {
            let _ = pushed(&pusher, conn, answer.push).await;
            let _ = reply.send(answer.reply);
        }
        Err(reason) => lock(&state).fail(format!("the answer to a refresh failed: {reason}")),
    }
}

/// Sends `frames` on `conn`, in order, until one does not go.
async fn pushed(pusher: &Pusher, conn: usize, frames: Vec<Frame>) -> Result<(), String> {
    for frame in frames {
        pusher.push(conn, frame).await.map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// What `http` answers `request` with, its items answered as `answers` says; a panic in it is a
/// refusal.
fn answer(
    http: &OverHttp,
    request: &HttpRequest,
    answers: &[Answer],
) -> Result<HttpAnswer, String> {
    let caught = catch_unwind(AssertUnwindSafe(|| http.reply(request, answers)));
    caught.unwrap_or_else(|panic| Err(format!("panicked: {}", panic_text(&*panic))))
}

impl Venue {
    /// Plays every epoch, then records the end: played to its end, or stopped and why.
    pub(crate) async fn play(mut self) {
        let end = self.epochs().await;
        let mut state = lock(&self.state);
        match end {
            // A refresh's answer that failed meanwhile stays the end.
            Ok(()) if state.end.is_some() => {}
            Ok(()) => state.end = Some(Ok(())),
            Err(why) => state.fail(why),
        }
    }

    async fn epochs(&mut self) -> Result<(), String> {
        let epochs = std::mem::take(&mut self.epochs);
        let opening = self.opening.clone();
        for (conn, requests) in epochs.into_iter().enumerate() {
            lock(&self.state).at = conn;
            if let Some(before) = conn.checked_sub(1) {
                let closed = self.pusher.close(before).await;
                closed.map_err(|e| format!("closing the epoch's connection: {e}"))?;
            }
            self.accept(conn).await?;
            lock(&self.state).current = conn;
            for (i, with) in opening.iter().enumerate() {
                let frame = self.frame(conn).await?;
                if conn > 0 && i + 1 == opening.len() {
                    self.barrier(conn).await?;
                }
                let refused = |reason| format!("connection {conn}, opening answer {i}: {reason}");
                let out = respond(with, &frame).map_err(refused)?;
                self.given.fetch_add(1, Ordering::SeqCst);
                self.push(conn, out).await?;
            }
            for answers in requests {
                self.command(conn, &answers).await?;
                lock(&self.state).answered += 1;
            }
            self.barrier(conn).await?;
        }
        Ok(())
    }

    /// Waits until connection `conn`'s upgrade completes.
    async fn accept(&mut self, conn: usize) -> Result<(), String> {
        loop {
            if let Ws::Opened(n) = self.ws.recv().await.ok_or(STOPPED)?
                && n == conn
            {
                return Ok(());
            }
        }
    }

    /// The next data frame of connection `conn`; another connection's are passed over.
    async fn frame(&mut self, conn: usize) -> Result<Frame, String> {
        loop {
            if let Ws::Frame(n, frame) = self.ws.recv().await.ok_or(STOPPED)?
                && n == conn
            {
                return Ok(frame);
            }
        }
    }

    /// Waits until the session has read every frame the stub sent on `conn`.
    async fn barrier(&self, conn: usize) -> Result<(), String> {
        let read = self.pusher.barrier(conn).await;
        read.then_some(())
            .ok_or_else(|| format!("connection {conn} closed at a barrier"))
    }

    /// Sends the answer `out` to a frame of `conn`, which the venue then no longer owes.
    async fn push(&self, conn: usize, out: Vec<Frame>) -> Result<(), String> {
        pushed(&self.pusher, conn, out).await?;
        let mut state = lock(&self.state);
        state.owed = state.owed.saturating_sub(1);
        Ok(())
    }

    /// Answers the check's next command as `answers` says. In a frame: its answer sent on
    /// `conn`, and the session waited for to read it. Over HTTP: its frames pushed on `conn`,
    /// and once the session has read them its response given, then the client's close waited
    /// for; a withheld response waits for nothing.
    async fn command(&mut self, conn: usize, answers: &[Answer]) -> Result<(), String> {
        let (http, asked) = match &mut self.commands {
            Commands::Http(http, asked) => (http, asked),
            Commands::Frames(reply) => {
                let with = reply.responder(answers.to_vec());
                let frame = self.frame(conn).await?;
                let out = respond(&with, &frame);
                let out = out.map_err(|reason| {
                    format!("connection {conn}, the answer to a command failed: {reason}")
                })?;
                self.push(conn, out).await?;
                return self.barrier(conn).await;
            }
        };
        let asked = asked.recv().await.ok_or(STOPPED)?;
        let n = asked.n;
        let answer = answer(http, &asked.request, answers);
        let answer =
            answer.map_err(|reason| format!("the answer to command {n} failed: {reason}"))?;
        if !answer.push.is_empty() {
            pushed(&self.pusher, conn, answer.push).await?;
            self.barrier(conn).await?;
        }
        let given = answer.reply.is_some();
        let _ = asked.reply.send(answer.reply);
        if given {
            let _ = asked.closed.await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::{Pin, pin};
    use std::task::Poll;

    use fbc_runtime::ws::{Message, WebSocket};
    use fbc_runtime::{Connector, ProxyConfig};
    use futures_util::{SinkExt, StreamExt};

    use super::*;

    /// A venue reading what `ws` hands it, with nothing planned.
    fn venue(ws: mpsc::UnboundedReceiver<Ws>) -> Venue {
        let (_, asked) = mpsc::unbounded_channel();
        let (_, pusher) = WsScript::serving(|_| Responder::new(|_| Ok(Vec::new())));
        let replier = Replier::new(|_, _| Ok(Vec::new()));
        let replier = replier.over_http(|_| None, |_, _| Err("nothing".into()));
        Venue {
            epochs: Vec::new(),
            opening: Vec::new(),
            commands: Commands::Http(replier.http().cloned().unwrap(), asked),
            given: Arc::default(),
            ws,
            pusher,
            state: Arc::default(),
        }
    }

    /// The first failure stays the venue's end, a later one changing nothing, and a failure
    /// replaces an end played to its end.
    #[test]
    fn the_first_failure_stays_the_end() {
        let mut state = State {
            end: Some(Ok(())),
            ..State::default()
        };
        state.fail("first".into());
        state.fail("second".into());
        assert_eq!(state.end, Some(Err("first".into())));
    }

    /// Another connection's frames and openings are passed over, as an earlier connection's
    /// frame still on its way is once the venue has moved on, and the stub's end stops the
    /// venue.
    #[tokio::test]
    async fn another_connections_frames_and_openings_are_passed_over() {
        let (tx, ws) = mpsc::unbounded_channel();
        let mut venue = venue(ws);
        let text = |t: &str| Frame::Text(t.into());
        for ws in [
            Ws::Frame(0, text("ping|ts=1")),
            Ws::Opened(2),
            Ws::Opened(1),
            Ws::Frame(0, text("ping|ts=2")),
            Ws::Opened(3),
            Ws::Frame(1, text("auth")),
        ] {
            tx.send(ws).unwrap_or_else(|_| panic!("the venue reads"));
        }
        assert_eq!(venue.accept(1).await, Ok(()));
        assert_eq!(venue.frame(1).await, Ok(text("auth")));
        drop(tx);
        assert_eq!(venue.frame(1).await, Err(STOPPED.to_owned()));
        assert_eq!(venue.accept(2).await, Err(STOPPED.to_owned()));
    }

    /// A client's order-entry connection to `stub`.
    async fn connect(stub: &StubServer) -> WebSocket {
        let connector = Connector::new(ProxyConfig::Direct);
        connector.websocket(&stub.ws_url("/ws")).await.unwrap()
    }

    /// Lets every task run until `done` holds, failing the test when it does not by the wall
    /// clock's thirty seconds.
    async fn until(what: &str, done: impl Fn() -> bool) {
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !done() {
            assert!(std::time::Instant::now() < give_up, "waited for {what}");
            tokio::task::yield_now().await;
        }
    }

    /// The next text frame the stub sent.
    async fn read(client: &mut WebSocket) -> String {
        loop {
            if let Message::Text(text) = client.next().await.unwrap().unwrap() {
                return text.as_str().to_owned();
            }
        }
    }

    /// In frames, what the venue owes is each frame it has read and will answer, on the
    /// connection it is on, until it answers it: not a refresh nor a read of the codec's own,
    /// answered at once meanwhile, nor a frame past the plan, which nothing answers (decision
    /// 0199). The opening is the connection's first frames, whatever they are told to carry.
    #[tokio::test]
    async fn in_frames_the_venue_owes_each_planned_frame_until_it_answers_it() {
        let reply = Replier::new(|frame, _| match frame {
            Frame::Text(text) => Ok(vec![Frame::Text(format!("re:{text}"))]),
            Frame::Binary(_) => Err("a binary frame".into()),
        });
        let carries = |frame: &Frame| match frame {
            Frame::Text(text) if text == "refresh" => Some(Carried::Refresh),
            Frame::Text(text) if text == "auth" || text == "read" => None,
            _ => Some(Carried::Command),
        };
        let commands = vec![vec![Answer::Accept]; 2];
        let (script, router, carrier, venue) = carried(
            vec![commands.clone(), commands],
            vec![Responder::new(|_| Ok(vec![Frame::text("opened")]))],
            reply.in_frames(carries),
            HttpRouter::new(),
            Arc::default(),
        );
        let stub = StubServer::start(script, router).await.unwrap();
        let run = tokio::spawn(venue.play());
        let mut client = connect(&stub).await;
        // The client reads nothing yet, so the venue waits at its barrier after the first
        // command's answer and still has the second to answer.
        for text in [
            "refresh",
            "auth",
            "read",
            "one",
            "two",
            "refresh",
            "unplanned",
        ] {
            client.send(Message::text(text)).await.unwrap();
        }
        until("every frame taken up", || stub.played() == 7).await;
        until("the first command's answer", || carrier.owed() == 1).await;
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }
        assert_eq!((carrier.owed(), carrier.answered()), (1, 0));
        let mut heard = Vec::new();
        for _ in 0..6 {
            heard.push(read(&mut client).await);
        }
        // The other answers waited for nothing; the second command's came last.
        assert_eq!(heard.last().unwrap(), "re:two");
        heard.sort();
        let all = [
            "opened",
            "re:one",
            "re:read",
            "re:refresh",
            "re:refresh",
            "re:two",
        ];
        assert_eq!(heard, all);
        let received = stub.connections().remove(0).received;
        let asked = ["auth", "one", "two", "unplanned"].map(Frame::text);
        assert_eq!(carrier.asked_in_frames(received, 1), asked);
        until("the answers' sending heard", || carrier.owed() == 0).await;
        // The venue closes the connection and waits on the next, whose frames it then owes.
        while let Some(Ok(_)) = client.next().await {}
        let mut client = connect(&stub).await;
        for text in ["auth", "three", "four"] {
            client.send(Message::text(text)).await.unwrap();
        }
        until("the next's frames taken up", || stub.played() == 10).await;
        // It waits for the session to read what came before the opening's last answer.
        assert_eq!(carrier.owed(), 3);
        for answer in ["opened", "re:three", "re:four"] {
            assert_eq!(read(&mut client).await, answer);
        }
        until("the last answer's sending heard", || carrier.owed() == 0).await;
        drop(client);
        run.await.unwrap();
        assert_eq!(stub.received(), (2, 10));
    }

    /// What every test below answers a frame with: "re:" and its text, twice for "two".
    fn echoing() -> Replier {
        let reply = Replier::new(|frame, _| match frame {
            Frame::Text(text) if text == "two" => {
                Ok(vec![Frame::text("re:two"), Frame::text("re:two")])
            }
            Frame::Text(text) => Ok(vec![Frame::Text(format!("re:{text}"))]),
            Frame::Binary(_) => Err("a binary frame".into()),
        });
        reply.in_frames(|frame| match frame {
            Frame::Text(text) if text == "refresh" => Some(Carried::Refresh),
            _ => Some(Carried::Command),
        })
    }

    /// A stub telling what its frames carry, for `epochs` with no opening, and its venue, not
    /// playing yet.
    async fn unplayed(epochs: Vec<Vec<Vec<Answer>>>) -> (Arc<StubServer>, Arc<Carrier>, Venue) {
        let (router, given) = (HttpRouter::new(), Arc::default());
        let (script, router, carrier, venue) =
            carried(epochs, Vec::new(), echoing(), router, given);
        let stub = StubServer::start(script, router).await.unwrap();
        (Arc::new(stub), Arc::new(carrier), venue)
    }

    /// Whether `wait` is over, polled once.
    async fn over<T>(mut wait: Pin<&mut impl Future<Output = T>>) -> bool {
        poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx).is_ready())).await
    }

    /// Whether `wait` still waits, polled over and over by turns that let every task run.
    async fn waits(mut wait: Pin<&mut impl Future<Output = ()>>) -> bool {
        for _ in 0..1_000 {
            if over(wait.as_mut()).await {
                return false;
            }
            tokio::task::yield_now().await;
        }
        true
    }

    /// Reads what the stub sends `client`, answering its pings, until the connection ends: the
    /// texts read, as they come.
    fn reading(mut client: WebSocket) -> Arc<Mutex<Vec<String>>> {
        let heard = Arc::new(Mutex::new(Vec::new()));
        let texts = heard.clone();
        tokio::spawn(async move {
            while let Some(Ok(message)) = client.next().await {
                if let Message::Text(text) = message {
                    lock(&texts).push(text.as_str().to_owned());
                }
            }
        });
        heard
    }

    /// The wait holds while the venue owes an answer, though the client answers every ping: it
    /// ends once the venue has answered and the client has read the answer (decision 0199).
    #[tokio::test]
    async fn the_wait_holds_while_the_venue_owes_an_answer() {
        let (stub, carrier, venue) = unplayed(vec![vec![vec![Answer::Accept]]]).await;
        let mut client = connect(&stub).await;
        client.send(Message::text("one")).await.unwrap();
        until("the command taken up", || stub.played() == 1).await;
        let heard = reading(client);
        let settled = Cell::new(None);
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        assert!(!over(wait.as_mut()).await);
        // A barrier the wait asked for by now would be over before this one is.
        assert!(carrier.barrier(0).await);
        assert!(waits(wait.as_mut()).await);
        tokio::spawn(venue.play());
        wait.await;
        assert_eq!(*lock(&heard), ["re:one"]);
        assert_eq!(settled.get(), Some((1, 1, ())));
    }

    /// The wait holds until the client has read what the stub answered at once, and a frame the
    /// stub reads and answers while a barrier is on its way has it wait for another.
    #[tokio::test]
    async fn the_wait_holds_until_the_client_has_read_every_answer() {
        let (stub, carrier, _venue) = unplayed(vec![Vec::new()]).await;
        let mut client = connect(&stub).await;
        let settled = Cell::new(None);
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        // Its barrier's ping goes out, and the client reads nothing.
        assert!(waits(wait.as_mut()).await);
        client.send(Message::text("refresh")).await.unwrap();
        until("the refresh answered", || stub.played() == 1).await;
        // The client answers that ping, sent before the refresh's answer, and reads no further.
        let first = client.next().await.unwrap().unwrap();
        assert!(matches!(first, Message::Ping(_)), "{first:?}");
        client.flush().await.unwrap();
        assert!(waits(wait.as_mut()).await);
        assert_eq!(settled.get(), None);
        let heard = reading(client);
        wait.await;
        assert_eq!(*lock(&heard), ["re:refresh"]);
        // While nothing changes, it holds nothing and sends no other barrier.
        let again = settle(&stub, &carrier, &settled, || ());
        assert!(over(pin!(again)).await);
    }

    /// The wait holds while an HTTP exchange is open, one opened while a barrier is on its way
    /// included, though nothing it looks at has changed.
    #[tokio::test]
    async fn the_wait_holds_while_an_http_exchange_is_open() {
        let (stub, carrier, _venue) = unplayed(vec![Vec::new()]).await;
        let mut client = connect(&stub).await;
        let settled = Cell::new(None);
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        assert!(waits(wait.as_mut()).await);
        let http = stub.http_url("");
        let http = tokio::net::TcpStream::connect(http.trim_start_matches("http://")).await;
        until("the exchange open", || !carrier.on_their_way().is_empty()).await;
        assert!(matches!(client.next().await, Some(Ok(Message::Ping(_)))));
        client.flush().await.unwrap();
        reading(client);
        assert!(carrier.barrier(0).await);
        assert!(waits(wait.as_mut()).await);
        drop(http);
        wait.await;
        assert!(carrier.on_their_way().is_empty());
    }

    /// The wait holds while a connection's upgrade is on its way, though no barrier reaches it.
    #[tokio::test]
    async fn the_wait_holds_while_an_upgrade_is_on_its_way() {
        let (stub, carrier, _venue) = unplayed(vec![Vec::new()]).await;
        let settled = Cell::new(None);
        let url = stub.ws_url("");
        let raw = tokio::net::TcpStream::connect(url.trim_start_matches("ws://")).await;
        until("the connection accepted", || stub.received().0 == 1).await;
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        assert!(waits(wait.as_mut()).await);
        drop(raw);
        wait.await;
    }

    /// The wait holds while the stub's close of a connection is on its way, though no barrier
    /// reaches the client any more.
    #[tokio::test]
    async fn the_wait_holds_while_a_close_is_on_its_way() {
        let (stub, carrier, venue) = unplayed(vec![Vec::new(), Vec::new()]).await;
        let mut client = connect(&stub).await;
        tokio::spawn(venue.play());
        // The client answers the epoch's last ping, and does not read the close behind it.
        assert!(matches!(client.next().await, Some(Ok(Message::Ping(_)))));
        client.flush().await.unwrap();
        until("the stub closing it", || carrier.at() == 1).await;
        assert!(!carrier.barrier(0).await);
        let settled = Cell::new(Some((1, 0, ())));
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        assert!(waits(wait.as_mut()).await);
        reading(client);
        wait.await;
        assert!(!stub.connections()[0].open);
    }

    /// The stub has not answered a frame it has read and not taken up yet, whatever else holds:
    /// a refresh, answered at once, is owed nothing.
    #[tokio::test]
    async fn a_frame_read_and_not_taken_up_is_unanswered() {
        type Shared = Arc<Mutex<Option<(Arc<StubServer>, Arc<Carrier>)>>>;
        let shared = Shared::default();
        let (seen, stub) = (Arc::new(Mutex::new(Vec::new())), shared.clone());
        let told = seen.clone();
        // Asked while the stub takes the frame up.
        let reply = Replier::new(move |_, _| {
            let stub = lock(&stub).clone().unwrap();
            lock(&told).push((stub.1.owed(), answered(&stub.0, &stub.1)));
            Ok(Vec::new())
        });
        let reply = reply.in_frames(|_| Some(Carried::Refresh));
        let (router, given) = (HttpRouter::new(), Arc::default());
        let (script, router, carrier, _venue) =
            carried(vec![Vec::new()], Vec::new(), reply, router, given);
        let server = Arc::new(StubServer::start(script, router).await.unwrap());
        let carrier = Arc::new(carrier);
        *lock(&shared) = Some((server.clone(), carrier.clone()));
        let mut client = connect(&server).await;
        client.send(Message::text("refresh")).await.unwrap();
        until("the refresh taken up", || server.played() == 1).await;
        assert_eq!(*lock(&seen), [(0, false)]);
        assert!(answered(&server, &carrier));
        // The closure holds the stub, which would keep itself running.
        lock(&shared).take();
    }

    /// An answer of several frames is owed until the last has gone: a barrier asked once it is
    /// not follows them all.
    #[tokio::test]
    async fn an_answer_of_two_frames_is_owed_until_both_are_sent() {
        let (stub, carrier, venue) = unplayed(vec![vec![vec![Answer::Accept]]]).await;
        let mut client = connect(&stub).await;
        client.send(Message::text("two")).await.unwrap();
        until("the command owed", || carrier.owed() == 1).await;
        // Polled by hand, so that nothing else runs between the venue's turn and the look at it.
        let mut play = pin!(venue.play());
        loop {
            assert!(!over(play.as_mut()).await);
            if carrier.owed() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let mut barrier = pin!(carrier.barrier(0));
        assert!(!over(barrier.as_mut()).await);
        for _ in 0..2 {
            let next = client.next().await.unwrap().unwrap();
            assert_eq!(next, Message::text("re:two"));
        }
        reading(client);
        assert!(barrier.await);
    }

    /// The wait holds for a connection upgraded since a barrier last found nothing on its way,
    /// before any frame comes on it.
    #[tokio::test]
    async fn the_wait_holds_for_a_connection_opened_since() {
        let (stub, carrier, _venue) = unplayed(vec![Vec::new()]).await;
        reading(connect(&stub).await);
        let settled = Cell::new(None);
        settle(&stub, &carrier, &settled, || ()).await;
        let client = connect(&stub).await;
        until("the upgrade recorded", || !stub.changing(0)).await;
        let mut wait = pin!(settle(&stub, &carrier, &settled, || ()));
        assert!(waits(wait.as_mut()).await);
        reading(client);
        wait.await;
        assert_eq!(settled.get(), Some((2, 0, ())));
    }

    /// The venue owes nothing to a frame on a connection it is not on: the session reconnected
    /// by itself, and the venue still waits on the one before.
    #[tokio::test]
    async fn a_frame_on_a_connection_the_venue_is_not_on_is_not_owed() {
        let epoch = vec![vec![Answer::Accept]];
        let (stub, carrier, _venue) = unplayed(vec![epoch.clone(), epoch]).await;
        let _first = connect(&stub).await;
        let mut second = connect(&stub).await;
        second.send(Message::text("one")).await.unwrap();
        until("the frame taken up", || stub.played() == 1).await;
        assert_eq!(carrier.owed(), 0);
    }

    /// A venue that has ended owes nothing, whatever it had still to answer: a check then steps
    /// on, and reports why it ended.
    #[test]
    fn a_venue_that_ended_owes_nothing() {
        let reply = Replier::new(|_, _| Ok(Vec::new())).in_frames(|_| None);
        let (router, given) = (HttpRouter::new(), Arc::default());
        let (_, _, carrier, _venue) = carried(Vec::new(), Vec::new(), reply, router, given);
        lock(&carrier.state).owed = 2;
        assert_eq!(carrier.owed(), 2);
        lock(&carrier.state).fail("stopped".into());
        assert_eq!(carrier.owed(), 0);
    }
}
