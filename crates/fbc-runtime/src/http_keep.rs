//! The HTTP connections a session keeps for the next request (FBC-yfc7, decision 0191).
//!
//! A request opens a connection, TLS and any proxy handshake included, unless the session kept
//! one to the same place that is idle. How many it keeps, and for how long, is the consumer's
//! [`HttpKeep`], with no default (0009). Each connection a session drives has a pool of its own,
//! emptied as each of its epochs opens: what was opened before a drop may have died with it, and a
//! request written on it would only time out.
//!
//! No task drives an idle connection. It is looked at when a request would take it, which finds one
//! the server closed meanwhile, and again as the request is written; one past its time is closed the
//! next time the session takes or keeps a connection.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use fbc_core::HttpRequest;
use futures_util::task::noop_waker_ref;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use tokio::time::Instant;

use crate::http;
use crate::last_check::{Checked, FirstByte, Guarded};
use crate::target::Target;
use crate::tcp::Tcp;
use crate::transport::Transport;

/// How many idle HTTP connections a session keeps for later requests, and for how long, from the
/// consumer's configuration (decision 0191). Each connection the session drives keeps its own.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct HttpKeep {
    count: u32,
    idle: Duration,
}

/// Why an [`HttpKeep`] was refused.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum HttpKeepError {
    /// No connection kept; [`HttpKeep::none`] says that.
    NoConnections,
    /// A connection kept for no time could never be used again.
    NoIdleTime,
}

impl fmt::Display for HttpKeepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            HttpKeepError::NoConnections => "the number of HTTP connections to keep is zero",
            HttpKeepError::NoIdleTime => "the time to keep an idle HTTP connection is zero",
        })
    }
}

impl std::error::Error for HttpKeepError {}

impl HttpKeep {
    /// At most `count` idle connections, whatever they are to, none used once it has been idle for
    /// `idle`. That should be shorter than the venue, or anything between, keeps an idle connection
    /// open: a request written on one just closed there is
    /// [`HttpFailure::Lost`](fbc_core::HttpFailure::Lost).
    pub fn new(count: u32, idle: Duration) -> Result<HttpKeep, HttpKeepError> {
        if count == 0 {
            return Err(HttpKeepError::NoConnections);
        }
        if idle.is_zero() {
            return Err(HttpKeepError::NoIdleTime);
        }
        Ok(HttpKeep { count, idle })
    }

    /// No connection is kept: each request opens its own and closes it.
    pub const fn none() -> HttpKeep {
        HttpKeep {
            count: 0,
            idle: Duration::ZERO,
        }
    }

    /// The most idle connections kept.
    pub fn count(&self) -> u32 {
        self.count
    }

    /// How long an idle connection may still be used.
    pub fn idle(&self) -> Duration {
        self.idle
    }
}

/// The stream of a codec's HTTP request, as hyper drives it.
type Io = TokioIo<Guarded<Transport<Checked<Tcp>>>>;

/// One open HTTP connection of a session, with a request on it or idle.
pub(crate) struct Conn {
    to: Target,
    /// Since when it is idle, once it is.
    since: Instant,
    sender: SendRequest<Full<Bytes>>,
    /// What reads and writes it: dropped once it has completed, the connection over, so a request
    /// it never took is told so.
    driver: Option<http1::Connection<Io, Full<Bytes>>>,
    /// The last check and the first byte of the request on it.
    pub(crate) first: FirstByte,
}

impl Conn {
    /// The HTTP connection to `to` over the open `stream`, whose writes `first` watches.
    pub(crate) async fn open(
        to: Target,
        stream: Transport<Checked<Tcp>>,
        first: FirstByte,
    ) -> hyper::Result<Conn> {
        let io = TokioIo::new(Guarded::new(stream, first.clone()));
        let (sender, driver) = http1::handshake(io).await?;
        Ok(Conn {
            to,
            since: Instant::now(),
            sender,
            driver: Some(driver),
            first,
        })
    }

    /// Runs what `call` makes of the sender, driving the connection beside it.
    pub(crate) async fn drive<F: Future>(
        &mut self,
        call: impl FnOnce(&mut SendRequest<Full<Bytes>>) -> F,
    ) -> F::Output {
        let mut call = std::pin::pin!(call(&mut self.sender));
        let driver = &mut self.driver;
        std::future::poll_fn(move |cx| {
            let polled = call.as_mut().poll(cx);
            if polled.is_pending() {
                run(driver, cx);
            }
            polled
        })
        .await
    }

    /// Closes the connection as HTTP does, returning once it is over.
    pub(crate) async fn close(self) {
        drop(self.sender);
        if let Some(driver) = self.driver {
            let _ = driver.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn idle_since(&self) -> Instant {
        self.since
    }

    /// Whether another request may go on it, as far as this process knows: it is still open and
    /// done with the last one. It reads what has come, a close above all, whatever is left of the
    /// task's budget, and registers no wake.
    pub(crate) fn idle(&mut self) -> bool {
        let look = std::pin::pin!(tokio::task::unconstrained(std::future::poll_fn(|cx| {
            run(&mut self.driver, cx);
            Poll::Ready(())
        })));
        let _ = look.poll(&mut Context::from_waker(noop_waker_ref()));
        self.driver.is_some() && self.sender.is_ready() && self.first.flushed()
    }
}

/// Reads and writes what `driver`'s connection can, dropping it once the connection is over.
fn run(driver: &mut Option<http1::Connection<Io, Full<Bytes>>>, cx: &mut Context<'_>) {
    if let Some(open) = driver
        && Pin::new(open).poll(cx).is_ready()
    {
        *driver = None;
    }
}

/// The idle connections of one of a session's connections, the one kept last at the end.
pub(crate) struct Pool {
    keep: HttpKeep,
    /// How often it was emptied: a connection taken before the last time is not kept.
    age: u64,
    idle: Vec<Conn>,
}

/// A [`Pool`] as the session and its requests in flight share it, on one thread.
#[derive(Clone)]
pub(crate) struct Keeper(Rc<RefCell<Pool>>);

/// Where a request's connection goes back to once it is done.
#[derive(Clone)]
pub(crate) struct Back {
    keeper: Keeper,
    age: u64,
}

impl Keeper {
    pub(crate) fn new(keep: HttpKeep) -> Keeper {
        Keeper(Rc::new(RefCell::new(Pool {
            keep,
            age: 0,
            idle: Vec::new(),
        })))
    }

    /// The connection idle for the shortest time, still open, to where `req` goes, if one is kept.
    /// Those past their time, and those found closed on the way, are dropped.
    pub(crate) fn take(&self, req: &HttpRequest) -> Option<Conn> {
        let mut pool = self.0.borrow_mut();
        pool.expire();
        if pool.idle.is_empty() {
            return None;
        }
        let to = http::target_of(req)?;
        while let Some(at) = pool.idle.iter().rposition(|conn| conn.to == to) {
            let mut conn = pool.idle.remove(at);
            if conn.idle() {
                return Some(conn);
            }
        }
        None
    }

    /// Puts back a connection just taken, on which nothing was sent, idle since it was before; of
    /// several, the one taken last first.
    pub(crate) fn untake(&self, conn: Conn) {
        self.0.borrow_mut().idle.push(conn);
    }

    /// Where a request's connection goes once it is done, or `None` where none is kept.
    pub(crate) fn back(&self) -> Option<Back> {
        let pool = self.0.borrow();
        (pool.keep.count > 0).then(|| Back {
            keeper: self.clone(),
            age: pool.age,
        })
    }

    /// Closes every idle connection, and keeps none now in use.
    pub(crate) fn empty(&self) {
        let mut pool = self.0.borrow_mut();
        pool.age += 1;
        pool.idle.clear();
    }
}

impl Back {
    /// Whether `conn`, idle until now, may still be used.
    pub(crate) fn fresh(&self, conn: &Conn) -> bool {
        self.keeper.0.borrow().fresh(conn, Instant::now())
    }

    /// Keeps `conn`, whose response was read whole, if it can take another request and the pool was
    /// not emptied meanwhile; the one idle longest makes room. Returns it otherwise, to be closed.
    pub(crate) fn put(self, mut conn: Conn) -> Option<Conn> {
        let mut pool = self.keeper.0.borrow_mut();
        if pool.age != self.age || !conn.idle() {
            return Some(conn);
        }
        pool.expire();
        if pool.idle.len() >= pool.keep.count as usize {
            let oldest = (0..pool.idle.len()).min_by_key(|&at| pool.idle[at].since);
            oldest.map(|at| pool.idle.remove(at));
        }
        conn.since = Instant::now();
        pool.idle.push(conn);
        None
    }
}

impl Pool {
    /// Drops each connection idle for its whole time.
    fn expire(&mut self) {
        let now = Instant::now();
        let mut idle = std::mem::take(&mut self.idle);
        idle.retain(|conn| self.fresh(conn, now));
        self.idle = idle;
    }

    fn fresh(&self, conn: &Conn, now: Instant) -> bool {
        now.saturating_duration_since(conn.since) < self.keep.idle
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;
    use std::sync::Arc;
    use std::task::{Wake, Waker};

    use fbc_core::{HttpFailure, HttpMethod, WireSlice, WireUrl};
    use futures_util::FutureExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;

    use super::*;
    use crate::connector::{Connector, ProxyConfig};
    use crate::driver_turn::driver_turn;
    use crate::http::{Over, StatusCode};
    use crate::last_check::LastCheck;
    use crate::session_core::IngestClock;

    #[test]
    fn zero_of_either_is_refused_and_none_keeps_nothing() {
        let second = Duration::from_secs(1);
        let (count, idle) = (HttpKeepError::NoConnections, HttpKeepError::NoIdleTime);
        assert_eq!(HttpKeep::new(0, second), Err(count));
        assert_eq!(HttpKeep::new(1, Duration::ZERO), Err(idle));
        assert!(count.to_string().contains("number of HTTP connections"));
        assert!(idle.to_string().contains("time to keep"));
        let keep = HttpKeep::new(3, second).unwrap();
        assert_eq!((keep.count(), keep.idle()), (3, second));
        assert_eq!(HttpKeep::none().count(), 0);
        assert!(Keeper::new(HttpKeep::none()).back().is_none());
    }

    /// A server and a pool of a session that talks to it.
    struct Rig {
        server: TcpListener,
        keeper: Keeper,
        /// The connections opened to replace a kept one, and whether one may be.
        admitted: Cell<u32>,
        admits: bool,
    }

    impl Rig {
        async fn new(admits: bool) -> Rig {
            Rig {
                server: TcpListener::bind("127.0.0.1:0").await.unwrap(),
                keeper: Keeper::new(HttpKeep::new(1, Duration::from_secs(60)).unwrap()),
                admitted: Cell::new(0),
                admits,
            }
        }

        fn request(&self) -> HttpRequest {
            let url = format!("http://{}/orders", self.server.local_addr().unwrap());
            HttpRequest {
                method: HttpMethod::Post,
                url: WireUrl::plain(url),
                headers: Vec::new(),
                body: WireSlice::plain(b"an order".to_vec()),
            }
        }

        /// Makes the request on `kept`, asking `check` before its first byte.
        async fn send(
            &self,
            kept: Option<Conn>,
            check: impl Fn() -> Result<(), HttpFailure> + 'static,
        ) -> Result<u16, HttpFailure> {
            let admit = || {
                self.admitted.set(self.admitted.get() + 1);
                self.admits
            };
            let over = Over {
                kept,
                back: self.keeper.back(),
                admit: &admit,
            };
            let ready = http::ready(&self.request()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            let ask = LastCheck::asking(check).by(IngestClock::new().now());
            let heard = &mut |_: StatusCode| {};
            Connector::new(ProxyConfig::Direct)
                .http_by(ready, deadline, 64, heard, Some(ask), over)
                .await
                .map(|response| response.status().as_u16())
        }

        /// Accepts a connection and answers the request on it, which is given back open.
        async fn answers(&self) -> TcpStream {
            let mut stream = soon(async {
                let (mut stream, _) = self.server.accept().await.unwrap();
                read_request(&mut stream).await;
                stream
            })
            .await;
            let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(answer).await.unwrap();
            stream
        }

        /// A connection taken from the pool, one request having been made on it, and the server's
        /// end of it.
        async fn taken(&self) -> (Conn, TcpStream) {
            let (sent, stream) = tokio::join!(self.send(None, || Ok(())), self.answers());
            assert_eq!(sent, Ok(200));
            let conn = self.keeper.take(&self.request()).expect("kept");
            (conn, stream)
        }

        /// Whether nobody waits to be accepted.
        async fn nobody_else(&self) -> bool {
            let wait = Duration::from_millis(50);
            tokio::time::timeout(wait, self.server.accept())
                .await
                .is_err()
        }
    }

    /// What `wait` gives, failing rather than hanging when it does not come.
    async fn soon<T>(wait: impl Future<Output = T>) -> T {
        let patience = Duration::from_secs(10);
        tokio::time::timeout(patience, wait)
            .await
            .expect("it never came")
    }

    async fn read_request(stream: &mut TcpStream) {
        let mut seen = Vec::new();
        while !seen.ends_with(b"an order") {
            assert_ne!(stream.read_buf(&mut seen).await.unwrap(), 0);
        }
    }

    /// The waker a kept connection's own socket wakes once something has come on it: bytes, or the
    /// server's close. Only then is it certain that whoever reads the connection finds it; nothing
    /// another socket shows says so.
    #[derive(Default)]
    pub(crate) struct Told(Notify);

    impl Wake for Told {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    impl Told {
        /// Woken by what comes on `conn` from here on. It reads `conn` once, before anything has
        /// come, which leaves this waker with the socket.
        pub(crate) async fn by(conn: &mut Conn) -> Arc<Told> {
            let told = Arc::new(Told::default());
            let waker = Waker::from(Arc::clone(&told));
            tokio::task::unconstrained(std::future::poll_fn(|_| {
                run(&mut conn.driver, &mut Context::from_waker(&waker));
                Poll::Ready(())
            }))
            .await;
            assert!(conn.driver.is_some(), "still open");
            told.only_the_socket().await;
            told
        }

        /// Forgets each wake so far, and lets the runtime make those it owes a poll the task's
        /// budget cut short, so the next is the socket's.
        async fn only_the_socket(&self) {
            assert!(driver_turn().await);
            let _ = self.0.notified().now_or_never();
        }

        /// Until the socket has something to read.
        pub(crate) async fn has_come(&self) {
            soon(self.0.notified()).await;
        }
    }

    /// Closes the server's end, and waits until the client's could read that.
    async fn closes(stream: TcpStream, conn: &mut Conn) {
        let told = Told::by(conn).await;
        drop(stream);
        told.has_come().await;
        assert!(conn.driver.is_some(), "nobody has looked yet");
    }

    #[tokio::test]
    async fn a_connection_closed_after_it_was_taken_leaves_the_request_to_a_new_one_once() {
        let rig = Rig::new(true).await;
        let (mut conn, stream) = rig.taken().await;
        closes(stream, &mut conn).await;
        let (sent, _stream) = tokio::join!(rig.send(Some(conn), || Ok(())), rig.answers());
        assert_eq!((sent, rig.admitted.get()), (Ok(200), 1));
        assert!(rig.nobody_else().await);
        assert!(
            rig.keeper.take(&rig.request()).is_some(),
            "the new one is kept"
        );
    }

    #[tokio::test]
    async fn a_new_connection_the_buckets_refuse_leaves_the_request_not_sent() {
        let rig = Rig::new(false).await;
        let (mut conn, stream) = rig.taken().await;
        closes(stream, &mut conn).await;
        let sent = rig.send(Some(conn), || Ok(())).await;
        assert_eq!((sent, rig.admitted.get()), (Err(HttpFailure::NotSent), 1));
        assert!(rig.nobody_else().await);
    }

    #[tokio::test]
    async fn the_last_check_is_asked_as_a_kept_connection_is_written_not_as_it_was_taken() {
        let rig = Rig::new(true).await;
        let (conn, mut stream) = rig.taken().await;
        let stale = Rc::new(Cell::new(false));
        let check = {
            let stale = Rc::clone(&stale);
            move || match stale.get() {
                false => Ok(()),
                true => Err(HttpFailure::Stale),
            }
        };
        assert_eq!(check(), Ok(()));
        let sending = rig.send(Some(conn), check);
        stale.set(true);
        assert_eq!(sending.await, Err(HttpFailure::Stale));
        // Not a byte, then the close; and no second connection.
        assert_eq!(stream.read(&mut [0; 8]).await.unwrap(), 0);
        assert_eq!(rig.admitted.get(), 0);
        assert!(rig.nobody_else().await);
    }

    #[tokio::test]
    async fn the_last_check_is_asked_again_on_the_connection_that_replaces_a_closed_one() {
        let rig = Rig::new(true).await;
        let (mut conn, stream) = rig.taken().await;
        closes(stream, &mut conn).await;
        let asked = Rc::new(Cell::new(0));
        let check = {
            let asked = Rc::clone(&asked);
            move || {
                asked.set(asked.get() + 1);
                Err(HttpFailure::Stale)
            }
        };
        let accepted = soon(async { rig.server.accept().await.unwrap().0 });
        let (sent, mut stream) = tokio::join!(rig.send(Some(conn), check), accepted);
        assert_eq!((sent, asked.get()), (Err(HttpFailure::Stale), 1));
        assert_eq!(rig.admitted.get(), 1);
        assert_eq!(stream.read(&mut [0; 8]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_connection_the_server_closed_or_spoke_on_unasked_is_not_taken() {
        for speaks in [false, true] {
            let rig = Rig::new(true).await;
            let (mut conn, mut stream) = rig.taken().await;
            let told = Told::by(&mut conn).await;
            rig.keeper.untake(conn);
            if speaks {
                stream.write_all(b"stray").await.unwrap();
            } else {
                stream.shutdown().await.unwrap();
            }
            told.has_come().await;
            assert!(rig.keeper.take(&rig.request()).is_none(), "{speaks}");
        }
    }

    #[tokio::test]
    async fn a_connection_is_taken_only_for_where_it_goes() {
        let rig = Rig::new(true).await;
        let (conn, _stream) = rig.taken().await;
        rig.keeper.untake(conn);
        let elsewhere = HttpRequest {
            url: WireUrl::plain("http://localhost:9/orders".to_owned()),
            ..rig.request()
        };
        assert!(rig.keeper.take(&elsewhere).is_none());
        assert!(rig.keeper.take(&rig.request()).is_some());
    }

    /// What comes between the poll that queues the request and the one that could write it.
    #[derive(Copy, Clone, Debug, PartialEq)]
    enum Between {
        Closes,
        Answers,
        Stale,
    }

    /// A task that has spent its budget cannot write the request it queued until its next poll. A
    /// server that closed meanwhile, or gave an answer to nothing, has the request go to a new
    /// connection and never sees a byte of it; and the last check is asked at the poll that would
    /// write it. Swept over what is left of the budget, since how much each step takes is tokio's
    /// and hyper's.
    #[tokio::test]
    async fn a_request_queued_and_not_yet_written_is_never_written_on_what_ended_meanwhile() {
        const BUDGET: usize = 128;
        for between in [Between::Closes, Between::Answers, Between::Stale] {
            let mut held_back = 0;
            for left in 0..8 {
                let rig = Rig::new(true).await;
                let (mut conn, mut stream) = rig.taken().await;
                let told = Told::by(&mut conn).await;
                let waker = Waker::from(Arc::clone(&told));
                let first = conn.first.clone();
                let stale = Rc::new(Cell::new(false));
                let read = Rc::clone(&stale);
                let check = move || (!read.get()).then_some(()).ok_or(HttpFailure::Stale);
                let mut sending = std::pin::pin!(rig.send(Some(conn), check));
                tokio::task::yield_now().await;
                for _ in left..BUDGET {
                    tokio::task::consume_budget().await;
                }
                // Polled with the socket's waker, which a read in this poll leaves there again.
                let mut cx = Context::from_waker(&waker);
                let once = std::future::poll_fn(|_| Poll::Ready(sending.as_mut().poll(&mut cx)));
                let once = once.await;
                assert!(once.is_pending());
                if !first.due() {
                    // Enough was left to write it at once.
                    continue;
                }
                held_back += 1;
                told.only_the_socket().await;
                match between {
                    Between::Closes => stream.shutdown().await.unwrap(),
                    Between::Answers => {
                        let stray = b"HTTP/1.1 408 Request Timeout\r\nContent-Length: 0\r\n\r\n";
                        stream.write_all(stray).await.unwrap();
                    }
                    Between::Stale => stale.set(true),
                }
                let sent = if between == Between::Stale {
                    sending.await
                } else {
                    told.has_come().await;
                    tokio::join!(sending, rig.answers()).0
                };
                let want = match between {
                    Between::Stale => Err(HttpFailure::Stale),
                    _ => Ok(200),
                };
                assert_eq!(sent, want, "{between:?}, {left} left");
                let mut seen = Vec::new();
                let _ = soon(stream.read_to_end(&mut seen)).await;
                assert_eq!(seen, b"", "{between:?}, {left} left");
            }
            assert!(held_back > 0, "{between:?}: no budget held a request back");
        }
    }

    /// One whose time ran out after it was taken, waiting behind a batch's frames, is not used.
    #[tokio::test]
    async fn a_connection_whose_time_ran_out_since_it_was_taken_is_not_used() {
        let rig = Rig::new(true).await;
        let (mut conn, _stream) = rig.taken().await;
        conn.since = Instant::now().checked_sub(Duration::from_secs(60)).unwrap();
        let (sent, _new) = tokio::join!(rig.send(Some(conn), || Ok(())), rig.answers());
        assert_eq!((sent, rig.admitted.get()), (Ok(200), 1));
    }

    /// One idle for its whole time is dropped as a request looks for one, so that request is charged
    /// for its new connection with itself.
    #[tokio::test]
    async fn a_connection_past_its_time_is_not_taken() {
        let rig = Rig::new(true).await;
        let (mut conn, _stream) = rig.taken().await;
        conn.since = Instant::now().checked_sub(Duration::from_secs(60)).unwrap();
        rig.keeper.untake(conn);
        assert!(rig.keeper.take(&rig.request()).is_none());
    }

    /// A server that answers before it has read the whole request leaves part of it to be written,
    /// which would be taken for the next one's: that connection is not kept.
    #[tokio::test]
    async fn a_connection_with_a_request_still_going_out_is_not_kept() {
        let rig = Rig::new(true).await;
        let request = HttpRequest {
            method: HttpMethod::Get,
            headers: vec![fbc_core::Header {
                name: "x-long",
                value: "x".repeat(32 << 20),
                redact: false,
            }],
            body: WireSlice::plain(Vec::new()),
            ..rig.request()
        };
        let over = Over {
            kept: None,
            back: rig.keeper.back(),
            admit: &|| false,
        };
        let ready = http::ready(&request).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let connector = Connector::new(ProxyConfig::Direct);
        let heard = Cell::new(false);
        let mut on_status = |_: StatusCode| heard.set(true);
        let sending = connector.http_by(ready, deadline, 64, &mut on_status, None, over);
        let server = soon(async {
            let (mut stream, _) = rig.server.accept().await.unwrap();
            assert!(stream.read(&mut [0; 1024]).await.unwrap() > 0);
            let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(answer).await.unwrap();
            // The rest is read only once the answer was.
            while !heard.get() {
                tokio::task::yield_now().await;
            }
            stream.read_to_end(&mut Vec::new()).await
        });
        let (sent, _) = tokio::join!(sending, server);
        assert_eq!(sent.unwrap().status().as_u16(), 200);
        assert!(rig.keeper.take(&rig.request()).is_none());
    }
}
