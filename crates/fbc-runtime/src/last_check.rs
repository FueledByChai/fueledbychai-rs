//! The last check of an order-entry request carried over HTTP, just before its first byte
//! (FBC-4nfb, decision 0181 item 2).
//!
//! A request may wait for its connection to open, as a frame never does, so what the session checked
//! before it started may no longer hold by the time it is written: a thread that stalled, or a
//! host that slept, can resume there late. [`LastCheck`] is what the session asks again then: an
//! order-affecting command's authorization, and for a place, a batch, an amend or the session's
//! own dead-man refresh its epoch, its deadline and what holds it.
//!
//! [`Checked`] is where it is asked: the TCP stream itself, beneath TLS. hyper queues a request
//! before its connection writes it, and tokio-rustls takes plaintext and may keep its ciphertext
//! when the socket takes none yet, writing it at a later flush, so a check made as the request is
//! handed over, or above TLS, could be stale by the time a byte leaves. Asked here, it runs in the
//! same poll as the write, right before it, and again at every attempt until one wrote a byte;
//! never after that. Armed once the TLS handshake is over, or on a connection the session kept
//! (decision 0191), it lets what came before by, and takes any byte written after it for the
//! request's. A TLS 1.3 key-update reply queued ahead of the request, if the server asked for one
//! before it, would be taken for the request's first byte, so the request's own would go unchecked,
//! but only on a socket that had room for those few bytes alone. Once it refused, nothing more is
//! written on the stream, TLS's closing bytes included, and the refusal is the request's result
//! whatever its connection reports after it.
//!
//! The same stream says whether a byte of the request was written ([`FirstByte`]), with a check or
//! without one, which is what lets a request whose kept connection had closed go out on a new one
//! (decision 0181 item 6). It says none was only where none can follow either: a connection that
//! closes, or whose first write fails, or on which the server closes or speaks first, writes nothing more.
//!
//! The check asks what the session asks of a command at its turn, with one exception: the silence
//! window (decision 0160). A place written in the very turn that finds the window run out, on a
//! connection that opened then or was kept, goes: 0181 item 2 does not list silence, and an input
//! heard at that instant would have kept the epoch open.

use std::cell::{Cell, RefCell};
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use fbc_core::{HttpFailure, VenueCommand};
use fbc_oms::Handed;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::drain_bound::DrainBound;
use crate::exec_gate::{At, reached};
use crate::exec_orders::Shared;

/// Whether `cmd` places or amends: what a dead-man timer's margin holds (decision 0182 item 5),
/// and what needs a protection that covers an order whatever connection brought it to go over
/// HTTP (decision 0181 item 1).
pub(crate) fn places(cmd: &VenueCommand) -> bool {
    matches!(
        cmd,
        VenueCommand::Place(_) | VenueCommand::PlaceBatch(_) | VenueCommand::Amend(_)
    )
}

/// What the session asks of one request right before its first byte, given the request's deadline
/// on both of the session's clocks: the failure that says why nothing of it may be written any
/// more, if so.
pub(crate) struct LastCheck(Box<dyn Fn(At) -> Result<(), HttpFailure>>);

/// The epoch a request was asked on, as its last check reads it.
pub(crate) struct AskedOn {
    /// The drop of the session's control, which ends the epoch at once (decision 0053).
    pub(crate) stop: watch::Receiver<()>,
    /// The drain the session was asked for, if it was (decision 0169).
    pub(crate) drain: watch::Receiver<Option<DrainBound>>,
    /// When the epoch's connection rotates, if it does (decision 0160).
    pub(crate) rotate_at: Option<Instant>,
    pub(crate) orders: Rc<Shared>,
    pub(crate) epoch: u32,
}

impl AskedOn {
    /// Whether the epoch is still the current one, its stream still reported authenticated, with
    /// no stop asked, and neither clock says at `now` that the request's deadline `due` has passed.
    fn open(&self, now: At, due: At) -> bool {
        let stopped = self.stop.has_changed().is_err();
        !stopped && self.orders.ready() == Some(self.epoch) && !reached(now, due)
    }

    fn draining(&self) -> bool {
        self.drain.borrow().is_some()
    }

    /// Whether the epoch's rotation has fallen due, as the session's turn asks it (decision 0160
    /// item 6): the request may be written in the very turn that finds it, before the session
    /// tells the gate. Once a drain is asked none is taken (0169 item 2).
    fn rotating(&self) -> bool {
        !self.draining() && self.rotate_at.is_some_and(|at| at <= Instant::now())
    }
}

impl LastCheck {
    /// Of an order-affecting command: its authorization again ([`Handed::check_at_submit`],
    /// decisions 0060 and 0161), which a cancel and a cancel-many always pass and an instrument
    /// cancel-all may not; and for a place, a batch or an amend, that its epoch is still open and
    /// its deadline has not passed ([`AskedOn::open`]), that its connection's rotation has not
    /// fallen due ([`AskedOn::rotating`]), and that the gate still admits it, as it asks of a
    /// command at its turn ([`Gate::admits`](crate::exec_gate::Gate::admits)): its market not
    /// within the margin of its dead-man protection's end and no market's protection ended
    /// (decision 0182 item 5).
    ///
    /// It holds the authorization, which pins the orders its command names (decision 0157 item
    /// 3d), until it is dropped.
    pub(crate) fn order(handed: Handed, on: AskedOn) -> LastCheck {
        LastCheck::counted(Rc::clone(&on.orders), move |due| {
            if handed.check_at_submit().is_err() {
                return Err(HttpFailure::Stale);
            }
            let cmd = handed.command();
            if !places(cmd) {
                return Ok(());
            }
            let now = on.orders.clock().now();
            let gate = on.orders.gate.borrow();
            let places = on.open(now, due) && !on.rotating();
            let admitted = places && gate.admits(cmd, on.epoch, || now).is_ok();
            admitted.then_some(()).ok_or(HttpFailure::NotSent)
        })
    }

    /// Of the session's own dead-man refresh: that its epoch is still open and its deadline has
    /// not passed ([`AskedOn::open`]), and that no drain has begun (decision 0182 item 8).
    pub(crate) fn refresh(on: AskedOn) -> LastCheck {
        LastCheck::counted(Rc::clone(&on.orders), move |due| {
            let refreshing = !on.draining() && on.open(on.orders.clock().now(), due);
            refreshing.then_some(()).ok_or(HttpFailure::NotSent)
        })
    }

    /// `check`, its refusal counted among what `orders`'s session reported sent and never wrote
    /// ([`ExecCounters::last_check_refusals`](crate::ExecCounters::last_check_refusals)): once a
    /// request, since nothing asks again after a refusal ([`Checked::write`]).
    fn counted(
        orders: Rc<Shared>,
        check: impl Fn(At) -> Result<(), HttpFailure> + 'static,
    ) -> LastCheck {
        LastCheck(Box::new(move |due| {
            check(due).inspect_err(|_| orders.count_last_check_refusal())
        }))
    }

    /// A check that asks `check`.
    #[cfg(test)]
    pub(crate) fn asking(check: impl Fn() -> Result<(), HttpFailure> + 'static) -> LastCheck {
        LastCheck(Box::new(move |_| check()))
    }

    /// This check as the stream of a request whose deadline is `due` asks it.
    pub(crate) fn by(self, due: At) -> Ask {
        Ask { last: self, due }
    }
}

/// A request's last check as its stream asks it ([`Checked`]).
pub(crate) struct Ask {
    last: LastCheck,
    /// The request's deadline, on both clocks.
    due: At,
}

/// The first byte of the request on a connection (decisions 0181 items 2 and 6, 0191): whether one
/// was written, and the last check asked before it. Shared by the connection's stream, beneath any
/// TLS ([`Checked`]) and above it ([`Guarded`]), and whoever sends the request.
#[derive(Clone)]
pub(crate) struct FirstByte(Rc<First>);

struct First {
    state: RefCell<State>,
    /// Whether something was written on the connection, above any TLS, since it last flushed.
    unflushed: Cell<bool>,
}

/// Where a connection's request stands.
enum State {
    /// No request whose first byte is still to come: none was armed, or a byte of it was written.
    /// What its last check held is dropped.
    Open,
    /// A request's first byte is still to come, its last check, if it has one, asked before the
    /// next write.
    Due(Option<Ask>),
    /// The connection ended, or a write on it failed, before a byte of the request was written:
    /// nothing more is written.
    Unwritten(Option<Ask>),
    /// The last check refused: nothing more is written.
    Refused(HttpFailure),
}

/// What became of a request's first byte.
pub(crate) enum Fate {
    /// Written, or possibly.
    Written,
    /// No byte of it was, nor will be on that connection, with its last check to ask again.
    Unwritten(Option<Ask>),
    /// Its last check refused it with this failure, and no byte was written.
    Refused(HttpFailure),
}

impl FirstByte {
    /// Of a connection with no request on it yet.
    pub(crate) fn new() -> FirstByte {
        FirstByte(Rc::new(First {
            state: RefCell::new(State::Open),
            unflushed: Cell::new(false),
        }))
    }

    /// Asks `ask` before the next byte written: everything from here on is its request's.
    pub(crate) fn arm(&self, ask: Option<Ask>) {
        *self.0.state.borrow_mut() = State::Due(ask);
    }

    /// What became of the request, once its connection has ended or is dropped with it, or its
    /// response has come.
    pub(crate) fn fate(&self) -> Fate {
        match self.0.state.replace(State::Open) {
            State::Open => Fate::Written,
            State::Due(ask) | State::Unwritten(ask) => Fate::Unwritten(ask),
            State::Refused(failure) => Fate::Refused(failure),
        }
    }

    /// The connection is closing: a request not written by now is not, nor are the closing bytes of
    /// TLS, which could not be told from it.
    fn closing(&self) {
        let mut state = self.0.state.borrow_mut();
        if let State::Due(ask) = &mut *state {
            *state = State::Unwritten(ask.take());
        }
    }

    /// Whether a request is still to have its first byte written.
    pub(crate) fn due(&self) -> bool {
        matches!(*self.0.state.borrow(), State::Due(_))
    }

    /// Whether all that was written on the connection has gone to the socket, so none of it can be
    /// taken for the next request's.
    pub(crate) fn flushed(&self) -> bool {
        !self.0.unflushed.get()
    }
}

/// A connection's TCP stream, which asks its request's last check before the first byte (the module
/// docs say how); with no request to come it writes as the stream it wraps does.
pub(crate) struct Checked<S> {
    stream: S,
    first: FirstByte,
}

impl<S> Checked<S> {
    pub(crate) fn new(stream: S, first: FirstByte) -> Checked<S> {
        Checked { stream, first }
    }

    /// Writes through `write` once the last check, if it is still due, lets it.
    fn write(
        &mut self,
        write: impl FnOnce(&mut S) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let mut state = self.first.0.state.borrow_mut();
        if let State::Due(Some(ask)) = &*state
            && let Err(failure) = (ask.last.0)(ask.due)
        {
            *state = State::Refused(failure);
        }
        if let State::Refused(_) | State::Unwritten(_) = *state {
            return Poll::Ready(Err(refused()));
        }
        let wrote = write(&mut self.stream);
        if let State::Due(ask) = &mut *state {
            // A write that took nothing yet leaves the check due again at the next attempt; one
            // that failed took nothing, and is the last on this connection.
            match wrote {
                Poll::Ready(Ok(1..)) => *state = State::Open,
                Poll::Ready(Err(_)) => *state = State::Unwritten(ask.take()),
                Poll::Ready(Ok(0)) | Poll::Pending => {}
            }
        }
        wrote
    }
}

/// What a write on a stream that writes nothing more fails with.
fn refused() -> io::Error {
    io::Error::other("nothing more is written on this connection")
}

impl<S: AsyncRead + Unpin> AsyncRead for Checked<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Checked<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().write(|s| Pin::new(s).poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut()
            .write(|s| Pin::new(s).poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// A connection's stream above any TLS, as hyper drives it. Closing it settles a request not yet
/// written ([`FirstByte::closing`]) before TLS would write its closing bytes, or a request it still
/// holds. So does whatever is read before the request's first byte, the server's close above all:
/// nothing the server says then can answer it, and hyper, which reads before it writes, would
/// otherwise still write a request it had queued, or take what it read for the answer.
pub(crate) struct Guarded<S> {
    stream: S,
    first: FirstByte,
}

impl<S> Guarded<S> {
    pub(crate) fn new(stream: S, first: FirstByte) -> Guarded<S> {
        Guarded { stream, first }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Guarded<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let read = Pin::new(&mut this.stream).poll_read(cx, buf);
        if read.is_ready() && this.first.due() {
            this.first.closing();
            return Poll::Ready(Err(io::Error::other(SPOKE_FIRST)));
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Guarded<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.first.0.unflushed.set(true);
        Pin::new(&mut this.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.first.0.unflushed.set(true);
        Pin::new(&mut this.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let flushed = Pin::new(&mut this.stream).poll_flush(cx);
        if let Poll::Ready(Ok(())) = flushed {
            this.first.0.unflushed.set(false);
        }
        flushed
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.first.closing();
        Pin::new(&mut this.stream).poll_shutdown(cx)
    }
}

const SPOKE_FIRST: &str = "the server closed or spoke before the request was written";

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// What a [`Fake`]'s next write does: takes nothing yet, takes so many bytes, or fails.
    #[derive(Copy, Clone)]
    enum Takes {
        Nothing,
        Bytes(usize),
        Fails,
    }

    /// A socket whose writes are scripted, keeping the bytes it took and whether it was shut
    /// down; it reads as ended.
    #[derive(Default)]
    struct Fake {
        next: VecDeque<Takes>,
        took: Vec<u8>,
        flushed: u32,
        shut: bool,
    }

    impl Fake {
        fn taking(next: &[Takes]) -> Fake {
            Fake {
                next: next.iter().copied().collect(),
                ..Fake::default()
            }
        }
    }

    impl AsyncRead for Fake {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for Fake {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.next.pop_front().expect("a write the test scripted") {
                Takes::Nothing => Poll::Pending,
                Takes::Fails => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
                Takes::Bytes(n) => {
                    self.took.extend_from_slice(&buf[..n]);
                    Poll::Ready(Ok(n))
                }
            }
        }

        fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flushed += 1;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.shut = true;
            Poll::Ready(Ok(()))
        }
    }

    /// A check whose answers are scripted, counting how often it was asked; asked past its
    /// script, it panics.
    fn scripted(answers: &[Result<(), HttpFailure>]) -> (LastCheck, Rc<Cell<usize>>) {
        let (asked, answers) = (Rc::new(Cell::new(0)), answers.to_vec());
        let count = Rc::clone(&asked);
        let check = LastCheck(Box::new(move |_| {
            let at = count.replace(count.get() + 1);
            answers[at]
        }));
        (check, asked)
    }

    /// A deadline no scripted check reads.
    fn due() -> At {
        (fbc_core::MonoNs(0), fbc_core::WallNs(0))
    }

    fn armed(fake: Fake, check: LastCheck) -> (Checked<Fake>, FirstByte) {
        let first = FirstByte::new();
        first.arm(Some(check.by(due())));
        (Checked::new(fake, first.clone()), first)
    }

    /// What the last check refused with, if it has.
    fn refusal(first: &FirstByte) -> Option<HttpFailure> {
        match &*first.0.state.borrow() {
            State::Refused(failure) => Some(*failure),
            _ => None,
        }
    }

    /// What a write came to, its error as it reads.
    type Wrote = Poll<Result<usize, String>>;

    fn write(stream: &mut Checked<Fake>, bytes: &[u8]) -> Wrote {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let wrote = Pin::new(stream).poll_write(&mut cx, bytes);
        wrote.map_err(|e| e.to_string())
    }

    /// A write the last check refused.
    fn refusal_of_it() -> Wrote {
        Poll::Ready(Err("nothing more is written on this connection".to_owned()))
    }

    /// The socket takes nothing at the first attempt, so the check, passed then, is asked again
    /// at the second: refused there, no byte was ever written, and none is after it, though the
    /// check would pass now (it is not asked) and TLS wants to write its closing bytes.
    #[test]
    fn a_check_passed_before_a_pending_write_is_asked_again_and_its_refusal_is_for_good() {
        let (check, asked) = scripted(&[Ok(()), Err(HttpFailure::Stale), Ok(())]);
        let room = [Takes::Nothing, Takes::Bytes(4), Takes::Bytes(4)];
        let (mut stream, first) = armed(Fake::taking(&room), check);
        assert!(write(&mut stream, b"POST").is_pending());
        assert_eq!((asked.get(), refusal(&first)), (1, None));
        assert_eq!(write(&mut stream, b"POST"), refusal_of_it());
        assert_eq!(
            (asked.get(), refusal(&first)),
            (2, Some(HttpFailure::Stale))
        );
        assert_eq!(write(&mut stream, b"close"), refusal_of_it());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let bufs = [IoSlice::new(b"close")];
        let wrote = Pin::new(&mut stream).poll_write_vectored(&mut cx, &bufs);
        assert_eq!(wrote.map_err(|e| e.to_string()), refusal_of_it());
        assert_eq!(
            (asked.get(), refusal(&first)),
            (2, Some(HttpFailure::Stale))
        );
        assert!(stream.stream.took.is_empty());
        // Its socket may still be closed, which writes nothing.
        assert!(Pin::new(&mut stream).poll_shutdown(&mut cx).is_ready());
        assert!(stream.stream.shut);
    }

    /// One byte written, the request has left: what it held is dropped and nothing asks the
    /// check again, though it would refuse now. A write that took no byte at all settles
    /// nothing.
    #[test]
    fn once_one_byte_is_written_the_check_is_dropped_and_never_asked_again() {
        let (check, asked) = scripted(&[Ok(()), Ok(()), Err(HttpFailure::NotSent)]);
        let held = Rc::new(());
        let holds = Rc::clone(&held);
        let check = LastCheck(Box::new(move |due| {
            let _ = &holds;
            (check.0)(due)
        }));
        let room = [Takes::Bytes(0), Takes::Bytes(1), Takes::Bytes(3)];
        let (mut stream, first) = armed(Fake::taking(&room), check);
        assert_eq!(write(&mut stream, b"POST"), Poll::Ready(Ok(0)));
        assert_eq!((asked.get(), Rc::strong_count(&held)), (1, 2));
        assert_eq!(write(&mut stream, b"POST"), Poll::Ready(Ok(1)));
        assert_eq!((asked.get(), Rc::strong_count(&held)), (2, 1));
        assert_eq!(write(&mut stream, b"OST"), Poll::Ready(Ok(3)));
        assert_eq!((asked.get(), refusal(&first)), (2, None));
        assert_eq!(stream.stream.took, b"POST");
    }

    /// Nothing is asked of what is written before the check is armed, a TLS handshake's bytes,
    /// nor on a stream never armed, every request's that has no last check; and reading,
    /// flushing and asking how it writes are the socket's own.
    #[test]
    fn a_stream_asks_nothing_before_it_is_armed() {
        let (check, asked) = scripted(&[Err(HttpFailure::NotSent)]);
        let first = FirstByte::new();
        let mut stream = Checked::new(Fake::taking(&[Takes::Bytes(5)]), first.clone());
        assert_eq!(write(&mut stream, b"hello"), Poll::Ready(Ok(5)));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(Pin::new(&mut stream).poll_flush(&mut cx).is_ready());
        let mut buf = ReadBuf::new(&mut []);
        assert!(
            Pin::new(&mut stream)
                .poll_read(&mut cx, &mut buf)
                .is_ready()
        );
        assert!(!stream.is_write_vectored());
        assert_eq!((asked.get(), stream.stream.flushed), (0, 1));
        first.arm(Some(check.by(due())));
        assert_eq!(write(&mut stream, b"POST"), refusal_of_it());
        assert_eq!(
            (asked.get(), refusal(&first)),
            (1, Some(HttpFailure::NotSent))
        );
        assert_eq!(stream.stream.took, b"hello");
    }

    /// A first write that fails wrote nothing, and is the last: the check comes back to be asked
    /// on another connection, and one asked there refuses there.
    #[test]
    fn a_first_write_that_fails_gives_the_check_back_and_nothing_follows_it() {
        let (check, asked) = scripted(&[Ok(()), Err(HttpFailure::Stale)]);
        let (mut stream, first) = armed(Fake::taking(&[Takes::Fails, Takes::Bytes(5)]), check);
        assert!(matches!(
            write(&mut stream, b"POST"),
            Poll::Ready(Err(why)) if why != "nothing more is written on this connection"
        ));
        assert_eq!(write(&mut stream, b"close"), refusal_of_it());
        assert_eq!(asked.get(), 1);
        assert!(stream.stream.took.is_empty());
        drop(stream);
        let Fate::Unwritten(ask) = first.fate() else {
            panic!("a byte was written")
        };
        let next = FirstByte::new();
        next.arm(ask);
        let mut stream = Checked::new(Fake::taking(&[]), next.clone());
        assert_eq!(write(&mut stream, b"POST"), refusal_of_it());
        assert_eq!(asked.get(), 2);
        assert!(matches!(next.fate(), Fate::Refused(HttpFailure::Stale)));
    }

    /// A connection closing before the request's first byte writes nothing more, neither the
    /// closing bytes of TLS nor a request TLS still held, and asks nothing; one closing after it
    /// writes on. So it is with no check at all.
    #[test]
    fn a_connection_that_closes_before_the_first_byte_writes_none() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        for checked in [true, false] {
            let (check, asked) = scripted(&[]);
            let first = FirstByte::new();
            first.arm(checked.then(|| check.by(due())));
            let stream = Checked::new(Fake::taking(&[]), first.clone());
            let mut stream = Guarded::new(stream, first.clone());
            assert!(Pin::new(&mut stream).poll_shutdown(&mut cx).is_ready());
            assert!(stream.stream.stream.shut);
            assert_eq!(write(&mut stream.stream, b"close"), refusal_of_it());
            assert_eq!(asked.get(), 0);
            assert!(matches!(first.fate(), Fate::Unwritten(ask) if ask.is_some() == checked));
        }
        let first = FirstByte::new();
        first.arm(None);
        let stream = Checked::new(
            Fake::taking(&[Takes::Bytes(4), Takes::Bytes(5)]),
            first.clone(),
        );
        let mut stream = Guarded::new(stream, first.clone());
        assert_eq!(write(&mut stream.stream, b"POST"), Poll::Ready(Ok(4)));
        assert!(Pin::new(&mut stream).poll_shutdown(&mut cx).is_ready());
        assert_eq!(write(&mut stream.stream, b"close"), Poll::Ready(Ok(5)));
        assert!(matches!(first.fate(), Fate::Written));
    }

    /// What the server says before a request's first byte, a close included, ends the connection
    /// with none of the request written then or after; what it says once one was written is read.
    #[test]
    fn a_server_that_speaks_first_leaves_the_request_unwritten() {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let read = |stream: &mut Guarded<Checked<Fake>>, cx: &mut Context<'_>| {
            let mut into = [0; 8];
            let read = Pin::new(stream).poll_read(cx, &mut ReadBuf::new(&mut into));
            read.map_err(|e| e.to_string())
        };
        let guarded = |takes: &[Takes]| {
            let (check, asked) = scripted(&[Ok(()), Ok(())]);
            let (checked, first) = armed(Fake::taking(takes), check);
            (Guarded::new(checked, first.clone()), first, asked)
        };
        let (mut stream, first, asked) = guarded(&[Takes::Nothing]);
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut cx, b"order")
                .is_pending()
        );
        assert!(!first.flushed());
        let spoke = Poll::Ready(Err(SPOKE_FIRST.to_owned()));
        assert_eq!(read(&mut stream, &mut cx), spoke);
        let wrote = Pin::new(&mut stream).poll_write(&mut cx, b"order");
        assert!(matches!(wrote, Poll::Ready(Err(_))));
        assert_eq!((stream.stream.stream.took.len(), asked.get()), (0, 1));
        assert!(matches!(first.fate(), Fate::Unwritten(Some(_))));

        let (mut stream, first, _) = guarded(&[Takes::Bytes(5)]);
        assert!(
            Pin::new(&mut stream)
                .poll_write(&mut cx, b"order")
                .is_ready()
        );
        assert!(!first.flushed());
        assert!(Pin::new(&mut stream).poll_flush(&mut cx).is_ready());
        assert!(first.flushed());
        assert_eq!(read(&mut stream, &mut cx), Poll::Ready(Ok(())));
        assert!(matches!(first.fate(), Fate::Written));
    }
}
