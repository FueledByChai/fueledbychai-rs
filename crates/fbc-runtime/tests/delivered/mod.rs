//! A write that returns once what it wrote is on the reading end's socket, for the tests of what
//! the kernel holds and the runtime's I/O driver has not reported (`shard_host.rs`,
//! `exec_endpoints.rs`; FBC-hu5l).
//!
//! Both ends of these connections are in the test's own process, so the kernel is asked about the
//! reading socket itself, through its descriptor and on the calling thread. A watch of the test's
//! own (`mio`, as the runtime's driver has its) is put on the socket before the write and waited
//! for, and then the socket's unread bytes are peeked at. Nothing is read and the runtime's driver
//! is not polled, so the runtime knows no more of the socket than before.
//!
//! - The watch, because bytes in the socket's buffer are not enough: under load macOS showed them
//!   there before it had told the driver's own queue that the socket is readable. The kernel tells
//!   every watch on a socket in one go, holding the socket's lock.
//! - The peek after it, because it takes that lock, so the telling is over once it returns, and
//!   because it says that the whole write has come, which one wake does not.
//!
//! A byte brought back on another connection would not do: no operating system promises that what
//! two connections carry arrives in the order it was written.

use std::io::Write;
use std::net::{SocketAddr, SocketAddrV4, TcpStream};
use std::os::fd::RawFd;
use std::time::{Duration, Instant};

use mio::unix::SourceFd;
use mio::{Events, Interest, Poll, Token};
use nix::errno::Errno;
use nix::sys::socket::{MsgFlags, SockaddrIn, getpeername, getsockname, recv};

/// The longest a write may take to arrive, in wall time, before the test fails.
const PATIENCE: Duration = Duration::from_secs(10);

/// Writes `bytes` on `stream` and returns once the socket at its other end holds them unread and
/// the kernel has told whatever watches it so.
///
/// That end is a socket of this process, over IPv4, whose reader is of the calling thread, so it
/// reads nothing meanwhile; and whatever was written on `stream` before has reached it already,
/// read or not, so the bytes it gains are these.
pub fn write(stream: &mut TcpStream, bytes: &[u8]) {
    let reader = other_end(stream);
    let (mut watch, mut told) = (Poll::new().unwrap(), Events::with_capacity(1));
    let registry = watch.registry();
    registry
        .register(&mut SourceFd(&reader), Token(0), Interest::READABLE)
        .unwrap();
    // What it holds already is told at once, and is not this write.
    watch.poll(&mut told, Some(Duration::ZERO)).unwrap();
    let want = unread(reader, usize::MAX) + bytes.len();
    stream.write_all(bytes).unwrap();
    let begun = Instant::now();
    let in_time = || assert!(begun.elapsed() < PATIENCE, "the bytes never arrived");
    loop {
        // A signal may cut a wait short.
        let _ = watch.poll(&mut told, Some(PATIENCE));
        if !told.is_empty() {
            break;
        }
        in_time();
    }
    while unread(reader, want) < want {
        in_time();
        std::thread::yield_now();
    }
}

/// The descriptor of the socket `stream` is connected to, found among this process's by the two
/// addresses no other connection has.
fn other_end(stream: &TcpStream) -> RawFd {
    let ends = (stream.peer_addr().unwrap(), stream.local_addr().unwrap());
    let v4 = |addr: SockaddrIn| SocketAddr::V4(SocketAddrV4::from(addr));
    std::fs::read_dir("/dev/fd")
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .find(|&fd| {
            // A descriptor that is no connected IPv4 socket, or closed since it was listed, has none.
            let local = getsockname::<SockaddrIn>(fd).map(v4);
            local == Ok(ends.0) && getpeername::<SockaddrIn>(fd).map(v4) == Ok(ends.1)
        })
        .expect("the other end is a socket of this process")
}

/// The bytes `fd` holds unread, counted up to `most`.
fn unread(fd: RawFd, most: usize) -> usize {
    let mut seen = vec![0; most.min(1 << 20)];
    match recv(fd, &mut seen, MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT) {
        Ok(held) => held,
        Err(Errno::EAGAIN) => 0,
        Err(e) => panic!("the other end cannot be peeked at: {e}"),
    }
}
