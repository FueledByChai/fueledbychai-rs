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

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};

use super::stub::{Answer, Carried, HttpAnswer, OverHttp};
use crate::routes::{Exchanges, HttpReply, HttpRequest, HttpRouter, Later};
use crate::script::{Frame, Responder, WsScript};
use crate::server::{lock, panic_text, respond};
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
    /// How many HTTP requests the setup's router answered.
    routed: usize,
    /// The connection the venue's current epoch is on.
    current: usize,
    /// The connection the stub took the first refresh it withheld on, if it withheld one.
    withheld: Option<usize>,
    /// How many of the session's connection epochs have ended, as the check's handler heard them
    /// end: an answer the stub withholds to a request it takes now counts under the epoch after
    /// them.
    ended: usize,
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
}

/// What the checks read of the stub answering over HTTP.
pub(crate) struct Carrier {
    state: Arc<Mutex<State>>,
    exchanges: Exchanges,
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

    /// The connection the stub took the first refresh it withheld on, if it withheld one.
    pub(crate) fn withheld(&self) -> Option<usize> {
        lock(&self.state).withheld
    }

    /// How many HTTP requests the setup's router answered.
    pub(crate) fn routed(&self) -> usize {
        lock(&self.state).routed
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

/// The task answering the session's opening frames and the check's commands, epoch by epoch.
pub(crate) struct Venue {
    epochs: Vec<Vec<Vec<Answer>>>,
    opening: Vec<Responder>,
    http: OverHttp,
    /// How many of the opening's answers the stub has given, over every connection.
    given: Arc<AtomicUsize>,
    ws: mpsc::UnboundedReceiver<Ws>,
    asked: mpsc::UnboundedReceiver<Asked>,
    pusher: Pusher,
    state: Arc<Mutex<State>>,
}

/// The stub's script and router for `epochs`, answered as `Live::run_epochs` answers them in
/// frames but over HTTP; what the checks read of it; and the venue to run once the stub runs.
/// `router` answers the requests `http` says carry neither a command nor a refresh.
pub(crate) fn carried(
    epochs: Vec<Vec<Vec<Answer>>>,
    opening: Vec<Responder>,
    http: OverHttp,
    router: HttpRouter,
    given: Arc<AtomicUsize>,
) -> (WsScript, HttpRouter, Carrier, Venue) {
    let state = Arc::new(Mutex::new(State::default()));
    let (heard, ws) = mpsc::unbounded_channel();
    let (script, pusher) = WsScript::serving(move |conn| {
        let heard = heard.clone();
        let _ = heard.send(Ws::Opened(conn));
        Responder::new(move |frame| {
            let _ = heard.send(Ws::Frame(conn, frame.clone()));
            Ok(Vec::new())
        })
    });
    let (ask, asked) = mpsc::unbounded_channel();
    let take = Take {
        http: http.clone(),
        pusher: pusher.clone(),
        state: state.clone(),
        ask,
    };
    let router = router.taking(move |request| take.take(request));
    let carrier = Carrier {
        state: state.clone(),
        exchanges: router.exchanges(),
    };
    let venue = Venue {
        epochs,
        opening,
        http,
        given,
        ws,
        asked,
        pusher,
        state,
    };
    (script, router, carrier, venue)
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
            Ok(None) => {
                lock(&self.state).routed += 1;
                return None;
            }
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
                    let withheld = matches!(&answer, Ok(HttpAnswer { reply: None, .. }));
                    if withheld && state.withheld.is_none() {
                        state.withheld = Some(conn);
                    }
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
                pushed(&self.pusher, conn, out).await?;
            }
            for answers in requests {
                let asked = self.asked.recv().await.ok_or(STOPPED)?;
                self.command(conn, asked, &answers).await?;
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

    /// Answers `asked` as `answers` says: its frames pushed on `conn`, and once the session has
    /// read them its response given, then the client's close waited for; a withheld response
    /// waits for nothing.
    async fn command(
        &mut self,
        conn: usize,
        asked: Asked,
        answers: &[Answer],
    ) -> Result<(), String> {
        let n = asked.n;
        let answer = answer(&self.http, &asked.request, answers);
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
    use super::*;
    use crate::suite::Replier;

    /// A venue reading what `ws` hands it, with nothing planned.
    fn venue(ws: mpsc::UnboundedReceiver<Ws>) -> Venue {
        let (_, asked) = mpsc::unbounded_channel();
        let (_, pusher) = WsScript::serving(|_| Responder::new(|_| Ok(Vec::new())));
        let replier = Replier::new(|_, _| Ok(Vec::new()));
        let replier = replier.over_http(|_| None, |_, _| Err("nothing".into()));
        Venue {
            epochs: Vec::new(),
            opening: Vec::new(),
            http: replier.http().cloned().unwrap(),
            given: Arc::default(),
            ws,
            asked,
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
}
