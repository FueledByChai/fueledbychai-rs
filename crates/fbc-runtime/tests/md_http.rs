//! FBC-klr's done line, for one endpoint: a codec's HTTP request comes back to its `on_http` as
//! a response with its status and headers, or as `TimedOut`, `NotSent` or `Lost`; a response
//! that arrives after its stream reconnected reaches no codec and is counted, while the new
//! epoch's own request reaches its codec with its events stamped under that epoch (FBC-moe's
//! done line too); and a poll endpoint opens no socket, delivers what it polls and refuses a
//! frame or a reconnect. And FBC-yfc7's (decision 0191): a session that keeps a connection makes
//! its requests on it, straight to the server, and opens another only for one made meanwhile.

mod common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::posts::{Came, Post, Posts};
use common::toy::{self, ToyVenue};
use common::{ScriptedHttp, ScriptedWs, closed_port, hanging, once_then_hanging};
use fbc_core::{
    ConnKey, EndpointPlan, Envelope, LimitScope, MdEvent, MdTransport, OpKind, RateLimit, TagSet,
    VenueConfig, WireUrl,
};
use fbc_runtime::{
    BucketKey, Connector, HttpKeep, IngestClock, Input, Liveness, MdSession, MdSessionConfig,
    ProxyConfig, ReconnectPacing, WriteStall,
};
use tokio::sync::oneshot;
use tokio::time::Instant;

type Seen = Rc<RefCell<Vec<Envelope<MdEvent>>>>;

fn keep(seen: &Seen) -> impl FnMut(Envelope<MdEvent>) + use<> {
    let seen = seen.clone();
    move |env| seen.borrow_mut().push(env)
}

const CONN: u16 = 3;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A session of `venue` on `transport`, wanting trades on instrument 1.
fn session(venue: &'static ToyVenue, transport: MdTransport) -> MdSessionConfig {
    MdSessionConfig {
        venue,
        cfg: VenueConfig::new(),
        plan: EndpointPlan {
            stream: toy::STREAM,
            transport,
            subs: vec![toy::sub(1)],
        },
        specs: toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(ms(10), ms(100), 100, ms(60_000), ms(5_000)).unwrap(),
        clock: IngestClock::new(),
        http_max_body: 64 * 1024,
        http_keep: fbc_runtime::HttpKeep::none(),
        conn: CONN,
        limiter: venue.limiter(0),
        liveness: Liveness::new(Duration::from_secs(3_600), Duration::from_millis(1)).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
    }
}

fn socket(url: String) -> MdTransport {
    MdTransport::Socket {
        url: WireUrl::plain(url),
    }
}

async fn until(done: impl Fn() -> bool) {
    while !done() {
        tokio::time::sleep(ms(2)).await;
    }
}

/// Holds tokio's paused clock still until dropped. A paused clock otherwise jumps to its next
/// timer whenever the runtime waits on socket I/O; while a blocking task runs it does not
/// (tokio's test-util), so time moves only by `tokio::time::advance`, and neither machine load
/// nor the CPU a 64 MiB frame takes to build can use up a deadline (FBC-3dj).
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Lets the session run, without moving the clock, until `done`; what it waits for needs no
/// socket I/O, so it comes within a few turns of the runtime or not at all.
async fn settle(done: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("not settled");
}

/// Lets the session run a while without moving the clock.
async fn churn() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

fn key(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

#[tokio::test]
async fn an_answered_request_reaches_on_http_with_its_status_and_headers() {
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let seen = Seen::default();
    let (mut session, control) =
        MdSession::new(session(venue, socket(ws.url())), keep(&seen)).unwrap();
    let watch = seen.clone();
    let script = async move {
        let mut peer = ws.accept().await;
        assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
        assert_eq!(peer.recv().await, "sub|add=A");
        peer.send(&format!("get|tag=1|ms=5000|url={}", http.url("/snap")));
        let exchange = http.request().await;
        assert_eq!(exchange.line, "GET /snap");
        let head = "HTTP/1.1 203 Non-Authoritative Information\r\nX-Toy: yes";
        exchange
            .answer(head, "trade|sym=A|px=7|qty=1|seq=4\nsay")
            .await;
        // The effects on_http asked for are executed on the socket.
        assert_eq!(peer.recv().await, "said");
        until(|| watch.borrow().len() == 1).await;
        // A response the codec cannot decode is counted.
        peer.send(&format!("get|tag=7|ms=5000|url={}", http.url("/bad")));
        let head = "HTTP/1.1 500 Internal Server Error";
        http.request().await.answer(head, "junk").await;
        until(|| venue.http_log().len() == 2).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(venue.http_log(), ["0/1:203:yes", "0/7:500:-"]);
    assert_eq!(session.counters().decode_errors, 1);
    let seen = seen.borrow();
    assert_eq!((seen[0].stamp.conn, seen[0].venue_seq), (key(0), Some(4)));
    assert_eq!(session.stale(Input::Http), 0);
}

#[tokio::test]
async fn an_unanswered_request_times_out_and_a_refused_or_lost_one_says_so() {
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, socket(ws.url())), |_| {}).unwrap();
    let refusing = closed_port().await;
    let closed = format!("http://127.0.0.1:{}/x", refusing.port());
    let script = async move {
        let mut peer = ws.accept().await;
        assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
        assert_eq!(peer.recv().await, "sub|add=A");
        // Never answered: TimedOut once its 150 ms have passed.
        let start = Instant::now();
        peer.send(&format!("get|tag=2|ms=150|url={}", http.url("/slow")));
        let held = http.request().await;
        until(|| venue.http_log().len() == 1).await;
        assert!(start.elapsed() >= ms(150));
        drop(held);
        // Refused at connect: no byte written.
        peer.send(&format!("get|tag=3|ms=5000|url={closed}"));
        until(|| venue.http_log().len() == 2).await;
        // A URL the runtime cannot call: no byte written either.
        peer.send("get|tag=4|ms=5000|url=ftp://127.0.0.1/x");
        until(|| venue.http_log().len() == 3).await;
        // Written, then the connection closed with no answer.
        peer.send(&format!("get|tag=5|ms=5000|url={}", http.url("/lost")));
        drop(http.request().await);
        until(|| venue.http_log().len() == 4).await;
        // A timeout past the end of the clock bounds nothing: refused at once, never sent
        // (Codex r4177481307).
        peer.send(&format!("get|tag=6|ms=max|url={}", http.url("/forever")));
        tokio::time::sleep(ms(300)).await;
        assert_eq!(venue.http_log().len(), 5, "{:?}", venue.http_log());
        assert!(http.try_request().is_none());
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    let log = venue.http_log();
    let want = [
        "0/2:TimedOut",
        "0/3:NotSent",
        "0/4:NotSent",
        "0/5:Lost",
        "0/6:NotSent",
    ];
    assert_eq!(log, want);
}

#[tokio::test(start_paused = true)]
async fn a_request_goes_out_and_times_out_while_a_write_waits_on_a_stalled_peer() {
    let frozen = freeze();
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, socket(ws.url())), |_| {}).unwrap();
    let script = async move {
        let mut peer = ws.accept().await;
        assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
        assert_eq!(peer.recv().await, "sub|add=A");
        // A GET with a 150 ms timeout, then a 64 MiB frame the peer holds back until the test
        // lets it go (Codex r4177481297), so the write cannot end before then; the clock moves
        // only when the test moves it (FBC-3dj).
        let url = http.url("/during");
        let start = Instant::now();
        peer.send(&format!("get|tag=9|ms=150|kb=65536|url={url}"));
        let release = peer.hold();
        // The request goes out while the write waits.
        let held = http.request().await;
        // It times out by its own deadline, 150 ms after it was asked for, while the write
        // still waits: not a moment before, and not from when the write ends.
        tokio::time::advance(ms(149)).await;
        churn().await;
        assert!(venue.http_log().is_empty(), "{:?}", venue.http_log());
        tokio::time::advance(ms(1)).await;
        settle(|| venue.http_log().len() == 1).await;
        assert_eq!(start.elapsed(), ms(150));
        // The write was waiting all along: its frame arrives once the peer reads again.
        release.send(()).unwrap();
        assert_eq!(peer.recv().await.len(), 65536 * 1024);
        drop((held, control));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(frozen);
    assert_eq!(venue.http_log(), ["0/9:TimedOut"]);
}

#[tokio::test(start_paused = true)]
async fn a_request_asked_for_by_a_result_that_comes_back_during_a_write_starts_at_once() {
    let frozen = freeze();
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, socket(ws.url())), |_| {}).unwrap();
    let script = async move {
        let mut peer = ws.accept().await;
        assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
        assert_eq!(peer.recv().await, "sub|add=A");
        // A GET, then a 64 MiB frame the peer holds back until the test lets it go. The GET's
        // answer asks for a second GET with a 150 ms timeout that is never answered (Codex
        // r4177887264). The clock moves only when the test moves it (FBC-3dj).
        peer.send(&format!(
            "get|tag=9|ms=5000|kb=65536|url={}",
            http.url("/during")
        ));
        let release = peer.hold();
        let start = Instant::now();
        let nested = format!("get|tag=5|ms=150|url={}", http.url("/nested"));
        http.request()
            .await
            .answer("HTTP/1.1 200 OK", &nested)
            .await;
        // The second request goes out while the write waits.
        let held = http.request().await;
        // It times out 150 ms after the codec asked for it, while the write still waits.
        tokio::time::advance(ms(149)).await;
        churn().await;
        assert_eq!(venue.http_log(), ["0/9:200:-"]);
        tokio::time::advance(ms(1)).await;
        settle(|| venue.http_log().len() == 2).await;
        assert_eq!(start.elapsed(), ms(150));
        release.send(()).unwrap();
        assert_eq!(peer.recv().await.len(), 65536 * 1024);
        drop((held, control));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    drop(frozen);
    assert_eq!(venue.http_log(), ["0/9:200:-", "0/5:TimedOut"]);
}

/// A GET, then a 64 MiB frame the stalled peer holds back for 600 ms, and with `bye`, then a
/// reconnect. The GET's answer is `body`, which asks for a second GET at `/nested`.
async fn a_request_behind_a_reconnect_during_a_write(bye: bool, body: impl Fn(&str) -> String) {
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, socket(ws.url())), |_| {}).unwrap();
    let script = async move {
        let mut first = ws.accept().await;
        assert_eq!(first.recv().await, "hello|codec=0|plan=1");
        assert_eq!(first.recv().await, "sub|add=A");
        let bye = if bye { "|bye=1" } else { "" };
        let url = http.url("/during");
        first.send(&format!("get|tag=9|ms=5000|kb=65536{bye}|url={url}"));
        first.stall_for(ms(600));
        let nested = body(&http.url("/nested"));
        http.request()
            .await
            .answer("HTTP/1.1 200 OK", &nested)
            .await;
        let mut second = ws.accept().await;
        assert_eq!(second.recv().await, "hello|codec=1|plan=1");
        tokio::time::sleep(ms(50)).await;
        // The reconnect ended the epoch before the second GET's turn, so it never went out.
        assert_eq!(http.connections(), 1);
        assert!(http.try_request().is_none());
        drop((first, second, control));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert_eq!(venue.http_log(), ["0/9:200:-"]);
}

#[tokio::test]
async fn a_request_asked_for_during_a_write_after_its_own_reconnect_is_not_sent() {
    // The answer asks for a reconnect, then a GET (Codex r4177934308).
    let body = |url: &str| format!("bye\nget|tag=5|ms=5000|url={url}");
    a_request_behind_a_reconnect_during_a_write(false, body).await;
}

#[tokio::test]
async fn a_request_asked_for_during_a_write_with_a_reconnect_still_queued_is_not_sent() {
    // The write's own batch has a reconnect waiting behind it; the answer asks for a GET.
    let body = |url: &str| format!("get|tag=5|ms=5000|url={url}");
    a_request_behind_a_reconnect_during_a_write(true, body).await;
}

#[tokio::test]
async fn a_result_that_is_ready_as_the_control_drops_reaches_no_codec() {
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    for _ in 0..20 {
        let (venue, seen) = (ToyVenue::leak(), Seen::default());
        let config = session(venue, socket(ws.url()));
        let (mut session, control) = MdSession::new(config, keep(&seen)).unwrap();
        let mut run = Box::pin(session.run());
        let script = async {
            let mut peer = ws.accept().await;
            assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
            assert_eq!(peer.recv().await, "sub|add=A");
            peer.send(&format!("get|tag=4|ms=5000|url={}", http.url("/ready")));
            (peer, http.request().await)
        };
        let (peer, exchange) = tokio::select! {
            _ = &mut run => panic!("the session stopped"),
            got = script => got,
        };
        // The answer is in before the session runs again, and the control drops with it
        // (Codex r4177887269).
        let body = "trade|sym=A|px=1|qty=1|seq=1";
        tokio::spawn(exchange.answer("HTTP/1.1 200 OK", body));
        tokio::time::sleep(ms(20)).await;
        drop(control);
        run.await.unwrap();
        drop(peer);
        assert!(venue.http_log().is_empty(), "{:?}", venue.http_log());
        assert!(seen.borrow().is_empty());
    }
}

#[tokio::test]
async fn a_response_that_arrives_after_its_stream_reconnected_is_dropped_and_counted() {
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let venue = ToyVenue::leak();
    let seen = Seen::default();
    let (mut session, control) =
        MdSession::new(session(venue, socket(ws.url())), keep(&seen)).unwrap();
    let watch = seen.clone();
    let script = async move {
        let mut first = ws.accept().await;
        assert_eq!(first.recv().await, "hello|codec=0|plan=1");
        assert_eq!(first.recv().await, "sub|add=A");
        first.send(&format!("get|tag=6|ms=5000|url={}", http.url("/snapshot")));
        let snapshot = http.request().await;
        first.send("bye");
        assert_eq!(first.next().await, None);
        let mut second = ws.accept().await;
        assert_eq!(second.recv().await, "hello|codec=1|plan=1");
        assert_eq!(second.recv().await, "sub|add=A");
        // The old epoch's snapshot arrives now; it must not anchor the new epoch.
        let head = "HTTP/1.1 200 OK";
        snapshot.answer(head, "trade|sym=A|px=1|qty=1|seq=1").await;
        tokio::time::sleep(ms(50)).await;
        second.send("trade|sym=A|px=2|qty=1|seq=2");
        until(|| watch.borrow().len() == 1).await;
        // The new epoch's own request reaches its codec, and what on_http pushes is stamped
        // under that epoch (FBC-moe).
        second.send(&format!("get|tag=7|ms=5000|url={}", http.url("/fresh")));
        let fresh = http.request().await;
        assert_eq!(fresh.line, "GET /fresh");
        fresh.answer(head, "trade|sym=A|px=3|qty=1|seq=3").await;
        until(|| watch.borrow().len() == 2).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    // Only the new epoch's codec (1) saw an HTTP result, and only its own: the old epoch's
    // snapshot (tag 6) reached no codec.
    assert_eq!(venue.http_log(), ["1/7:200:-"]);
    let seen = seen.borrow();
    let seqs: Vec<_> = seen.iter().map(|e| (e.stamp.conn, e.venue_seq)).collect();
    assert_eq!(seqs, [(key(1), Some(2)), (key(1), Some(3))]);
    assert_eq!(session.stale(Input::Http), 1);
}

/// The first connection asks for a GET that times out after 200 ms, then for a reconnect;
/// later attempts hang. With `floor`, the result comes back while the session waits to
/// reconnect (a long floor) or while its next attempt hangs (a short one).
async fn an_ended_epochs_request_comes_back_into_nothing(floor: Duration) {
    let mut http = ScriptedHttp::start().await;
    let get = format!("get|tag=8|ms=200|url={}", http.url("/late"));
    let texts: &'static [&'static str] = Box::leak(Box::new([get.leak() as &str, "bye"]));
    let (addr, mut accepts) = once_then_hanging(texts).await;
    let venue = ToyVenue::leak();
    let mut config = session(venue, socket(format!("ws://{addr}/md")));
    config.pacing = ReconnectPacing::new(floor, floor, 100, ms(60_000), ms(5_000)).unwrap();
    let (mut session, control) = MdSession::new(config, |_| {}).unwrap();
    let script = async move {
        let held = http.request().await;
        accepts.recv().await.unwrap();
        tokio::time::sleep(ms(400)).await;
        drop((held, control));
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    assert!(venue.http_log().is_empty(), "{:?}", venue.http_log());
    assert_eq!(session.stale(Input::Http), 1);
}

#[tokio::test]
async fn a_request_of_an_ended_epoch_comes_back_into_nothing_while_disconnected() {
    an_ended_epochs_request_comes_back_into_nothing(ms(300)).await;
}

#[tokio::test]
async fn a_request_of_an_ended_epoch_comes_back_into_nothing_while_an_attempt_hangs() {
    an_ended_epochs_request_comes_back_into_nothing(ms(10)).await;
}

#[tokio::test]
async fn a_poll_endpoint_opens_no_socket_delivers_what_it_polls_and_refuses_frames() {
    let mut http = ScriptedHttp::start().await;
    let venue = ToyVenue::leak();
    let seen = Seen::default();
    let poll = MdTransport::Poll {
        base_url: WireUrl::plain(http.url("")),
    };
    let (mut session, control) = MdSession::new(session(venue, poll), keep(&seen)).unwrap();
    let watch = seen.clone();
    let mut lines = Vec::new();
    let script = async {
        let ok = "HTTP/1.1 200 OK";
        let first = http.request().await;
        lines.push(first.line.clone());
        // A frame and a reconnect named for the poll stream: refused, nothing written.
        first
            .answer(ok, "trade|sym=A|px=9|qty=1|seq=1\nsay\nbye")
            .await;
        let second = http.request().await;
        lines.push(second.line.clone());
        second.answer(ok, "trade|sym=A|px=10|qty=1|seq=2").await;
        until(|| watch.borrow().len() == 2).await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    while let Some(late) = http.try_request() {
        lines.push(late.line.clone());
    }
    // Every connection the endpoint made was one of its polls, subscribed as planned.
    assert!(lines.iter().all(|l| l == "GET /poll?syms=A"), "{lines:?}");
    assert!(lines.len() >= 2 && http.connections() >= lines.len());
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.refused_effects), (0, 2));
    assert_eq!(&venue.http_log()[..2], ["0/0:200:-", "0/0:200:-"]);
    let seen = seen.borrow();
    let seqs: Vec<_> = seen.iter().map(|e| (e.stamp.conn, e.venue_seq)).collect();
    assert_eq!(seqs, [(key(0), Some(1)), (key(0), Some(2))]);
    assert_eq!(session.current(), key(0));
}

#[tokio::test]
async fn a_poll_session_whose_control_has_dropped_builds_no_codec_and_asks_for_nothing() {
    let venue = ToyVenue::leak();
    let closed = closed_port().await;
    let poll = MdTransport::Poll {
        base_url: WireUrl::plain(format!("http://127.0.0.1:{}", closed.port())),
    };
    let (mut session, control) = MdSession::new(session(venue, poll), |_| {}).unwrap();
    // Dropped before the session first runs, as when a venue drains a session it has just
    // started: no codec is built, so its first poll is never asked for (Codex r4177698436).
    drop(control);
    session.run().await.unwrap();
    assert_eq!(venue.codecs(), 0);
    assert!(venue.http_log().is_empty());
}

/// A WebSocket server for one connection: it reads the upgrade request, reports it on `asked`,
/// answers it only once `answer` fires, then returns every byte the client sends until it
/// closes.
async fn held_handshake(
    asked: oneshot::Sender<()>,
    answer: oneshot::Receiver<()>,
) -> (String, tokio::task::JoinHandle<Vec<u8>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/md", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let (mut head, mut chunk) = (Vec::new(), [0u8; 1024]);
        while !head.ends_with(b"\r\n\r\n") {
            let n = tcp.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            head.extend_from_slice(&chunk[..n]);
        }
        let head = String::from_utf8(head).unwrap();
        let key = head.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| value.trim().to_owned())
        });
        asked.send(()).unwrap();
        answer.await.unwrap();
        let accept = derive_accept_key(key.unwrap().as_bytes());
        let reply = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        );
        tcp.write_all(reply.as_bytes()).await.unwrap();
        let mut after = Vec::new();
        let _ = tcp.read_to_end(&mut after).await;
        after
    });
    (url, server)
}

#[tokio::test]
async fn a_control_dropped_as_the_handshake_completes_sends_nothing_on_the_new_socket() {
    use futures_util::FutureExt;
    for _ in 0..20 {
        let (asked_tx, mut asked) = oneshot::channel();
        let (answer, held) = oneshot::channel();
        let (url, server) = held_handshake(asked_tx, held).await;
        let config = session(ToyVenue::leak(), socket(url));
        let (mut session, control) = MdSession::new(config, |_| {}).unwrap();
        let mut run = Box::pin(session.run());
        // Polled until its upgrade request is in; the answer then waits for the session while
        // the control drops (Codex r4177790164).
        while asked.try_recv().is_err() {
            assert!((&mut run).now_or_never().is_none());
            tokio::time::sleep(ms(1)).await;
        }
        answer.send(()).unwrap();
        tokio::time::sleep(ms(20)).await;
        drop(control);
        run.await.unwrap();
        assert_eq!(server.await.unwrap(), b"");
    }
}

#[tokio::test]
async fn a_result_that_comes_back_during_a_write_keeps_its_place_in_the_shards_ingest_order() {
    let (mut ws1, mut ws2) = (ScriptedWs::start().await, ScriptedWs::start().await);
    let mut http = ScriptedHttp::start().await;
    let (venue, seen) = (ToyVenue::leak(), Seen::default());
    let clock = IngestClock::new();
    let mut first = session(venue, socket(ws1.url()));
    first.clock = clock.clone();
    let mut second = session(venue, socket(ws2.url()));
    (second.clock, second.conn) = (clock, CONN + 1);
    let (mut one, control_one) = MdSession::new(first, keep(&seen)).unwrap();
    let (mut two, control_two) = MdSession::new(second, keep(&seen)).unwrap();
    let watch = seen.clone();
    let has = move |seq| watch.borrow().iter().any(|e| e.venue_seq == Some(seq));
    let script = async move {
        let (mut a, mut b) = (ws1.accept().await, ws2.accept().await);
        for peer in [&mut a, &mut b] {
            assert!(peer.recv().await.starts_with("hello|"));
            assert_eq!(peer.recv().await, "sub|add=A");
        }
        // The first session's write waits on a stalled peer while its request is answered;
        // then the second session gets a frame (Codex r4177547758).
        let url = http.url("/during");
        a.send(&format!("get|tag=9|ms=5000|kb=65536|url={url}"));
        a.stall_for(ms(500));
        let ok = "HTTP/1.1 200 OK";
        http.request()
            .await
            .answer(ok, "trade|sym=A|px=1|qty=1|seq=1")
            .await;
        b.send("trade|sym=A|px=2|qty=1|seq=2");
        until(|| has(2)).await;
        until(|| has(1)).await;
        drop((control_one, control_two));
    };
    let (r1, r2, ()) = tokio::join!(one.run(), two.run(), script);
    r1.unwrap();
    r2.unwrap();
    let seen = seen.borrow();
    let at = |seq| seen.iter().find(|e| e.venue_seq == Some(seq)).unwrap();
    let (answer, frame) = (at(1), at(2));
    assert_eq!(
        (answer.stamp.conn, frame.stamp.conn),
        (
            key(0),
            ConnKey {
                conn: CONN + 1,
                epoch: 0
            }
        )
    );
    assert!(answer.stamp.ingest_seq < frame.stamp.ingest_seq);
    // The shared handler gets them in that order too (Codex r4177698441).
    let order: Vec<_> = seen.iter().map(|e| e.stamp.ingest_seq).collect();
    assert!(order.windows(2).all(|w| w[0] < w[1]), "{order:?}");
}

#[tokio::test]
async fn a_control_dropped_as_the_first_attempt_falls_due_stops_the_session_without_one() {
    use futures_util::FutureExt;
    let (addr, mut accepts) = hanging().await;
    for _ in 0..20 {
        let config = session(ToyVenue::leak(), socket(format!("ws://{addr}/md")));
        let (mut session, control) = MdSession::new(config, |_| {}).unwrap();
        let mut run = Box::pin(session.run());
        assert!((&mut run).now_or_never().is_none());
        // The attempt falls due and the control drops before the session runs again: the drop
        // wins, so no connection starts (Codex r4177547754).
        drop(control);
        tokio::time::sleep(ms(5)).await;
        run.await.unwrap();
        assert_eq!(session.counters().attempts, 0);
    }
    tokio::time::sleep(ms(50)).await;
    assert!(accepts.try_recv().is_err());
}

/// Ten requests one after another go on one connection, and one asked for while another waits for
/// its answer opens its own, kept beside it. Straight to the server, with no proxy between.
#[tokio::test]
async fn requests_one_after_another_go_on_a_kept_connection() {
    let (mut ws, mut posts) = (ScriptedWs::start().await, Posts::start().await);
    let per = Duration::from_secs(3_600);
    let connects = RateLimit {
        scope: LimitScope::Ip,
        ops: TagSet::of(&[OpKind::Connect]),
        per,
        units: 3,
    };
    let venue = ToyVenue::with_limits(vec![connects]);
    let config = MdSessionConfig {
        http_keep: HttpKeep::new(2, Duration::from_secs(3_600)).unwrap(),
        ..session(venue, socket(ws.url()))
    };
    let rates = config.limiter.clone();
    let used = || rates.used(Instant::now(), 0, BucketKey::Shared);
    let (mut session, control) = MdSession::new(config, |_| {}).unwrap();
    let url = format!("http://{}/snap", posts.addr);
    let get = format!("get|tag=1|ms=60000|url={url}");
    let script = async {
        let peer = ws.accept().await;
        let mut open = Vec::new();
        for n in 1..=10 {
            peer.send(&get);
            let post = came(&mut posts).await;
            assert_eq!((post.conn, post.line.as_str()), (0, "GET /snap"));
            open.push(post.answer_open(""));
            until(|| venue.http_log().len() == n).await;
        }
        // The session's own connection and the one all ten went on.
        assert_eq!(used(), 2);
        peer.send(&get);
        let first = came(&mut posts).await;
        peer.send(&get);
        let second = came(&mut posts).await;
        assert_eq!((first.conn, second.conn), (0, 1));
        assert_eq!(used(), 3);
        open.push(second.answer_open(""));
        until(|| venue.http_log().len() == 11).await;
        open.push(first.answer_open(""));
        until(|| venue.http_log().len() == 12).await;
        // The one done last is used first; dropped by the server, it is gone, the other still kept.
        peer.send(&get);
        let lost = came(&mut posts).await;
        assert_eq!(lost.conn, 0);
        drop(lost);
        until(|| venue.http_log().len() == 13).await;
        peer.send(&get);
        let busy = came(&mut posts).await;
        assert_eq!(busy.conn, 1);
        // No room for another connection beside it, and none kept.
        peer.send(&get);
        until(|| venue.http_log().len() == 14).await;
        assert_eq!(used(), 3);
        drop(control);
        open
    };
    let (run, _open) = tokio::join!(session.run(), script);
    run.unwrap();
    let mut log = vec!["0/1:200:-"; 12];
    log.extend(["0/1:Lost", "0/1:NotSent"]);
    assert_eq!(venue.http_log(), log);
}

#[tokio::test]
async fn a_codecs_empty_post_says_its_length_is_zero_on_a_new_connection_and_a_kept_one() {
    // FBC-s4qo: a codec's own request, as Monaco's session refresh is one, and not the connector's.
    let (mut ws, mut posts) = (ScriptedWs::start().await, Posts::start().await);
    let venue = ToyVenue::leak();
    let config = MdSessionConfig {
        http_keep: HttpKeep::new(1, Duration::from_secs(3_600)).unwrap(),
        ..session(venue, socket(ws.url()))
    };
    let (mut session, control) = MdSession::new(config, |_| {}).unwrap();
    let url = format!("http://{}/refresh", posts.addr);
    let script = async {
        let peer = ws.accept().await;
        let mut open = Vec::new();
        for (n, (verb, line, lengths)) in [
            ("post=1|", "POST /refresh", vec!["content-length: 0"]),
            ("post=1|", "POST /refresh", vec!["content-length: 0"]),
            ("", "GET /refresh", vec![]),
        ]
        .into_iter()
        .enumerate()
        {
            peer.send(&format!("get|tag=1|ms=60000|{verb}url={url}"));
            let post = came(&mut posts).await;
            // All on the first one's connection, kept.
            assert_eq!((post.conn, post.line.as_str()), (0, line));
            let headers = post.headers.to_ascii_lowercase();
            let framing = |h: &&str| h.starts_with("content-length") || h.starts_with("transfer-");
            assert_eq!(headers.lines().filter(framing).collect::<Vec<_>>(), lengths);
            open.push(post.answer_open(""));
            until(|| venue.http_log().len() == n + 1).await;
        }
        drop(control);
        open
    };
    let (run, _open) = tokio::join!(session.run(), script);
    run.unwrap();
}

/// The next request the server read.
async fn came(posts: &mut Posts) -> Post {
    let next = tokio::time::timeout(Duration::from_secs(10), posts.next());
    match next.await.expect("a request") {
        Came::Post(post) => post,
        Came::Closed(bytes) => panic!("closed after {bytes} bytes"),
    }
}
