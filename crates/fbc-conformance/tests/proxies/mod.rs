//! Proxies in front of the stub server that hold back, by the wall clock, what a test names of
//! the toy's order-entry socket ([`socket_through_proxy`]) or of its HTTP requests
//! ([`http_through_proxy`]), shared by the tests of the order-entry checks behind a dead-man
//! timer.

#![allow(dead_code)]

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fbc_conformance::StubServer;
use fbc_conformance::toy;
use fbc_core::VenueConfig;

/// What a socket proxy asks its [`Hold`] of a close frame with, in place of its payload.
pub const CLOSE: &[u8] = b"<close>";

/// What a socket proxy holds back, and by how long: by the connection (from 0) and the text
/// frame sent on it, a close frame given as [`CLOSE`].
pub trait Hold: Fn(usize, &[u8]) -> Option<Duration> + Send + Sync + 'static {}

impl<F: Fn(usize, &[u8]) -> Option<Duration> + Send + Sync + 'static> Hold for F {}

/// Points the toy's socket at a proxy in front of the stub's that forwards every frame at once,
/// but for each text or close frame of the stub's `down` holds back, which it forwards that long
/// after it read it, in order: what follows that frame waits behind it.
pub fn socket_through_proxy(cfg: &mut VenueConfig, stub: &StubServer, down: impl Hold) {
    socket_through_proxy_both(cfg, stub, |_, _| None, down);
}

/// As [`socket_through_proxy`], holding back the frames of the session's `up` says, too.
pub fn socket_through_proxy_both(
    cfg: &mut VenueConfig,
    stub: &StubServer,
    up: impl Hold,
    down: impl Hold,
) {
    let url = stub.ws_url("");
    let upstream: SocketAddr = url.trim_start_matches("ws://").parse().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let (up, down) = (Arc::new(up), Arc::new(down));
    thread::spawn(move || {
        for (conn, client) in listener.incoming().enumerate() {
            let Ok(client) = client else { return };
            let Ok(server) = TcpStream::connect(upstream) else {
                return;
            };
            let ends = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let (up, down) = (up.clone(), down.clone());
            thread::spawn(move || {
                let (from, mut to) = ends;
                let _ = forward(conn, &mut BufReader::new(from), &mut to, &*up);
                let _ = to.shutdown(Shutdown::Write);
            });
            thread::spawn(move || {
                let mut to = client;
                let _ = forward(conn, &mut BufReader::new(server), &mut to, &*down);
                let _ = to.shutdown(Shutdown::Both);
            });
        }
    });
    cfg.insert(toy::EXEC_URL_KEY, &format!("ws://{at}/exec"));
}

/// Forwards one side of socket connection `conn` from `from` to `to`: the upgrade's head as it
/// is, then each frame whole, holding back what `hold` says.
fn forward(
    conn: usize,
    from: &mut BufReader<TcpStream>,
    to: &mut TcpStream,
    hold: &impl Hold,
) -> io::Result<()> {
    let mut line = Vec::new();
    loop {
        line.clear();
        if from.read_until(b'\n', &mut line)? == 0 {
            return Ok(());
        }
        to.write_all(&line)?;
        if line == b"\r\n" {
            break;
        }
    }
    loop {
        let mut head = [0u8; 2];
        from.read_exact(&mut head)?;
        let mut raw = head.to_vec();
        let mut read = |n: usize| {
            let mut bytes = vec![0u8; n];
            from.read_exact(&mut bytes)?;
            raw.extend_from_slice(&bytes);
            io::Result::Ok(bytes)
        };
        let be = |bytes: Vec<u8>| bytes.iter().fold(0, |n, b| n << 8 | usize::from(*b));
        let len = match head[1] & 0x7f {
            126 => be(read(2)?),
            127 => be(read(8)?),
            n => usize::from(n),
        };
        // The session's frames are masked, the stub's are not.
        let mask = read(if head[1] & 0x80 == 0 { 0 } else { 4 })?;
        let mut payload = read(len)?;
        for (byte, mask) in payload.iter_mut().zip(mask.iter().cycle()) {
            *byte ^= mask;
        }
        let late = match head[0] & 0x0f {
            1 => hold(conn, &payload),
            8 => hold(conn, CLOSE),
            _ => None,
        };
        thread::sleep(late.unwrap_or_default());
        to.write_all(&raw)?;
    }
}

/// Whether `bytes` holds `needle`.
pub fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|w| w == needle)
}

/// What a request proxy holds back of one request, by the wall clock.
#[derive(Copy, Clone, Default)]
pub struct Held {
    /// Before it connects to the stub, which sees nothing of the request meanwhile.
    pub connecting: Duration,
    /// Once connected, before it forwards the request: the stub has accepted the connection and
    /// read nothing of it.
    pub forwarding: Duration,
    /// Once it forwarded the request, before it forwards the response back: the stub has
    /// answered, and the session read nothing of the answer.
    pub answering: Duration,
}

/// Points the configuration's `key` at a proxy in front of the stub's HTTP endpoint that
/// forwards each request and its response, holding back of each what `hold` says by what it read
/// of the request: its head and the start of its body.
pub fn http_through_proxy(
    cfg: &mut VenueConfig,
    stub: &StubServer,
    key: &str,
    hold: impl Fn(&[u8]) -> Held + Send + Sync + 'static,
) {
    let url = stub.http_url("");
    let upstream: SocketAddr = url.trim_start_matches("http://").parse().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let hold = Arc::new(hold);
    thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(client) = client else { return };
            let hold = hold.clone();
            thread::spawn(move || request_proxy(client, upstream, &*hold));
        }
    });
    cfg.insert(key, &format!("http://{at}"));
}

/// Whether `read` holds a request's head and enough of its body to tell what it is: its first
/// eight bytes, or all of it where it is shorter.
fn told(read: &[u8]) -> bool {
    let Some(at) = read.windows(4).position(|w| w == b"\r\n\r\n") else {
        return false;
    };
    let head = String::from_utf8_lossy(&read[..at]).to_ascii_lowercase();
    let length = head.lines().find_map(|l| l.strip_prefix("content-length:"));
    let length: usize = length.and_then(|l| l.trim().parse().ok()).unwrap_or(0);
    read.len() >= at + 4 + length.min(b"deadman|".len())
}

/// Forwards one request from `client` to `upstream`, and its response back, holding back what
/// `hold` says of it once read.
fn request_proxy(mut client: TcpStream, upstream: SocketAddr, hold: &dyn Fn(&[u8]) -> Held) {
    let mut read = Vec::new();
    let mut chunk = [0u8; 4096];
    while !told(&read) {
        match client.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => read.extend_from_slice(&chunk[..n]),
        }
    }
    let held = hold(&read);
    thread::sleep(held.connecting);
    let Ok(mut server) = TcpStream::connect(upstream) else {
        return;
    };
    thread::sleep(held.forwarding);
    if server.write_all(&read).is_err() {
        return;
    }
    let (mut up_from, mut up_to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    thread::spawn(move || {
        let _ = io::copy(&mut up_from, &mut up_to);
        let _ = up_to.shutdown(Shutdown::Write);
    });
    thread::sleep(held.answering);
    let _ = io::copy(&mut server, &mut client);
    let _ = client.shutdown(Shutdown::Both);
}
