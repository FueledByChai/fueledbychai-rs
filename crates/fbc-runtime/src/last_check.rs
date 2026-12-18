//! The last check of an order-entry request carried over HTTP, just before its first byte
//! (FBC-4nfb, decision 0181 item 2).
//!
//! A request waits for its connection to open, as a frame never does, so what the session checked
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
//! never after that. Armed once the TLS handshake is over, it lets the handshake's own bytes by,
//! and takes any byte written after them for the request's. A TLS 1.3 key-update reply queued ahead
//! of the request, if the server asked for one before it, would be taken for the request's first
//! byte, so the request's own would go unchecked, but only on a socket that had room for those few
//! bytes alone. Once it refused, nothing more is written on the stream, TLS's closing bytes
//! included, and the refusal is the request's result whatever its connection reports after it.

use std::cell::Cell;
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

    /// This check as the stream of a request whose deadline is `due` asks it.
    pub(crate) fn by(self, due: At) -> Ask {
        Ask {
            last: self,
            due,
            refused: Rc::default(),
        }
    }
}

/// A request's last check as its stream asks it ([`Checked`]), and the failure it refused with,
/// once it has.
pub(crate) struct Ask {
    last: LastCheck,
    /// The request's deadline, on both clocks.
    due: At,
    refused: Rc<Cell<Option<HttpFailure>>>,
}

impl Ask {
    /// Where the refusal is read once the request is over.
    pub(crate) fn refusal(&self) -> Rc<Cell<Option<HttpFailure>>> {
        Rc::clone(&self.refused)
    }
}

/// A stream that asks a request's last check before its first byte (the module docs say how);
/// one never armed writes as the stream it wraps does.
pub(crate) struct Checked<S> {
    stream: S,
    state: State,
}

/// Where a stream's last check stands.
enum State {
    /// None to ask: no request was armed, or a byte of it was written. What it held is dropped.
    Open,
    /// Asked before the next write.
    Due(Ask),
    /// It refused: nothing more is written.
    Refused,
}

impl<S> Checked<S> {
    /// `stream`, unarmed.
    pub(crate) fn new(stream: S) -> Checked<S> {
        Checked {
            stream,
            state: State::Open,
        }
    }

    /// Asks `ask` before the next byte written: everything from here on is its request's.
    pub(crate) fn arm(&mut self, ask: Ask) {
        self.state = State::Due(ask);
    }

    /// Writes through `write` once the last check, if it is still due, lets it.
    fn write(
        &mut self,
        write: impl FnOnce(&mut S) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if let State::Due(ask) = &self.state
            && let Err(failure) = (ask.last.0)(ask.due)
        {
            ask.refused.set(Some(failure));
            self.state = State::Refused;
        }
        if let State::Refused = self.state {
            return Poll::Ready(Err(refused()));
        }
        let wrote = write(&mut self.stream);
        // A write that took nothing yet leaves the check due again at the next attempt.
        if let Poll::Ready(Ok(1..)) = wrote {
            self.state = State::Open;
        }
        wrote
    }
}

/// What a write on a stream whose last check refused fails with.
fn refused() -> io::Error {
    io::Error::other("the request's last check refused it")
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// What a [`Fake`]'s next write does: takes nothing yet, or so many bytes.
    #[derive(Copy, Clone)]
    enum Takes {
        Nothing,
        Bytes(usize),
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

    fn armed(fake: Fake, check: LastCheck) -> (Checked<Fake>, Rc<Cell<Option<HttpFailure>>>) {
        let ask = check.by(due());
        let refusal = ask.refusal();
        let mut stream = Checked::new(fake);
        stream.arm(ask);
        (stream, refusal)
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
        Poll::Ready(Err("the request's last check refused it".to_owned()))
    }

    /// The socket takes nothing at the first attempt, so the check, passed then, is asked again
    /// at the second: refused there, no byte was ever written, and none is after it, though the
    /// check would pass now (it is not asked) and TLS wants to write its closing bytes.
    #[test]
    fn a_check_passed_before_a_pending_write_is_asked_again_and_its_refusal_is_for_good() {
        let (check, asked) = scripted(&[Ok(()), Err(HttpFailure::Stale), Ok(())]);
        let room = [Takes::Nothing, Takes::Bytes(4), Takes::Bytes(4)];
        let (mut stream, refusal) = armed(Fake::taking(&room), check);
        assert!(write(&mut stream, b"POST").is_pending());
        assert_eq!((asked.get(), refusal.get()), (1, None));
        assert_eq!(write(&mut stream, b"POST"), refusal_of_it());
        assert_eq!((asked.get(), refusal.get()), (2, Some(HttpFailure::Stale)));
        assert_eq!(write(&mut stream, b"close"), refusal_of_it());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let bufs = [IoSlice::new(b"close")];
        let wrote = Pin::new(&mut stream).poll_write_vectored(&mut cx, &bufs);
        assert_eq!(wrote.map_err(|e| e.to_string()), refusal_of_it());
        assert_eq!((asked.get(), refusal.get()), (2, Some(HttpFailure::Stale)));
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
        let (mut stream, refusal) = armed(Fake::taking(&room), check);
        assert_eq!(write(&mut stream, b"POST"), Poll::Ready(Ok(0)));
        assert_eq!((asked.get(), Rc::strong_count(&held)), (1, 2));
        assert_eq!(write(&mut stream, b"POST"), Poll::Ready(Ok(1)));
        assert_eq!((asked.get(), Rc::strong_count(&held)), (2, 1));
        assert_eq!(write(&mut stream, b"OST"), Poll::Ready(Ok(3)));
        assert_eq!((asked.get(), refusal.get()), (2, None));
        assert_eq!(stream.stream.took, b"POST");
    }

    /// Nothing is asked of what is written before the check is armed, a TLS handshake's bytes,
    /// nor on a stream never armed, every request's that has no last check; and reading,
    /// flushing and asking how it writes are the socket's own.
    #[test]
    fn a_stream_asks_nothing_before_it_is_armed() {
        let (check, asked) = scripted(&[Err(HttpFailure::NotSent)]);
        let mut stream = Checked::new(Fake::taking(&[Takes::Bytes(5)]));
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
        let ask = check.by(due());
        let refusal = ask.refusal();
        stream.arm(ask);
        assert_eq!(write(&mut stream, b"POST"), refusal_of_it());
        assert_eq!(
            (asked.get(), refusal.get()),
            (1, Some(HttpFailure::NotSent))
        );
        assert_eq!(stream.stream.took, b"hello");
    }
}
