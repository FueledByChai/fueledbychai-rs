//! FBC-asng's done line, the stub test: fbc-runtime's market-data session runs the GRVT codec
//! against the conformance kit's stub server on a paused clock, every feed of BTC and ETH's book on
//! one connection to `/ws/full` on the configured origin (decisions 0023, 0039). The stub plays the
//! script below; the test moves the clock only where the script waits for it, and reads the books a
//! consumer's `MdBooks` builds:
//!
//! - the first connection asks for each stream the feeds need, each market's ticker included, and
//!   once the answers come, not in the order asked, decodes BTC's book, touch, trades, mark, index,
//!   funding, stats and status, and ETH's book;
//! - a lost `v1.book.d` frame gaps BTC's book alone; the codec ends the stream, asks for it again
//!   once that is answered, passes over a frame before the new snapshot, and holds the book of that
//!   snapshot and the change after it, as a fresh codec builds it from the same frames;
//! - the venue's close ends the epoch, gapping every book; the runtime reconnects after its floor,
//!   every stream is asked for again, and the fresh snapshot makes BTC's book valid; the trades
//!   sent again as past ones are not reported;
//! - ETH's book snapshot is withheld on that connection: when `grvt.resubscribe_wait` ends the
//!   codec gaps that book, ends the stream and asks for it again, and the snapshot sent then makes
//!   the book valid too, BTC's untouched, so that wait ends in the runtime and in the replay below;
//! - decoder replay of the session's journal gives the same events, epoch ends and books, byte for
//!   byte (decision 0006).
//!
//! The clock moves only when the test moves it: a blocking task that never ends keeps tokio from
//! jumping it while socket I/O is under way, and every wait is for something the test observes,
//! bounded by wall-clock time from another thread (as Monaco's `tests/md_stub.rs`).

mod common;

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fbc_book::{BookState, L2Book};
use fbc_conformance::{Frame, HttpRoutes, Step, StubServer, WsScript};
use fbc_core::{
    ConnKey, EndpointPlan, Envelope, Feed, FeedHealth, InstrumentId, Lvl, MdEvent, Subscription,
    TradingStatus, VenueConfig, VenueFactory,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_runtime::{
    Connector, IngestClock, Journal, Liveness, MdBooks, MdHandler, MdReplay, MdReplayConfig,
    MdSession, MdSessionConfig, ProxyConfig, RateLimiter, ReconnectPacing, SafetyReserve,
    TradingBooks, WriteStall,
};
use fbc_venue_grvt::{BOOK_DELTA, Grvt, KEY_DATA_WS_URL};
use tokio::time::advance;

use common::{
    BOOK, BTC, BTC_NAME, ETH, ETH_NAME, MINI, TICKER, TRADE, WAIT, answer, book_sub, btc_lvl,
    config, every_feed, first_of, frame, specs, subscribe, unsubscribe,
};

const CONN: u16 = 4;
const SHARD: u16 = 1;
/// The pacing's floor: the wait after a connection that opened drops.
const FLOOR: Duration = Duration::from_millis(100);

/// What the consumer sees: every event, each epoch's end, and the books `MdBooks` builds, with
/// every book as each epoch's end found it.
#[derive(Clone, Default)]
struct Seen {
    events: Rc<RefCell<Vec<Envelope<MdEvent>>>>,
    ends: Rc<RefCell<Vec<ConnKey>>>,
    books: Rc<RefCell<Option<MdBooks>>>,
    before_end: Rc<RefCell<Vec<MdBooks>>>,
}

impl Seen {
    fn new() -> Seen {
        let seen = Seen::default();
        *seen.books.borrow_mut() = Some(MdBooks::new(TradingBooks::default()));
        seen
    }

    fn book(&self, inst: InstrumentId) -> L2Book {
        let books = self.books.borrow();
        books
            .as_ref()
            .unwrap()
            .book(inst, BOOK_DELTA)
            .unwrap()
            .clone()
    }

    fn valid(&self, inst: InstrumentId) -> bool {
        matches!(self.book(inst).state(), BookState::Valid { .. })
    }

    fn bodies(&self) -> Vec<MdEvent> {
        self.events.borrow().iter().map(|e| e.body).collect()
    }
}

impl MdHandler for Seen {
    fn on_md(&mut self, env: Envelope<MdEvent>) {
        let mut books = self.books.borrow_mut();
        books
            .as_mut()
            .unwrap()
            .apply(env.stamp.conn, &env.body)
            .unwrap();
        self.events.borrow_mut().push(env);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        let mut books = self.books.borrow_mut();
        let books = books.as_mut().unwrap();
        self.before_end.borrow_mut().push(books.clone());
        books.end_epoch(key);
        self.ends.borrow_mut().push(key);
    }
}

/// BTC's every feed and ETH's book.
fn subs() -> BTreeSet<Subscription> {
    let mut subs: BTreeSet<Subscription> = every_feed(BTC).into_iter().collect();
    subs.insert(book_sub(ETH));
    subs
}

/// The requests every connection opens with: each stream of BTC's, then ETH's book and ticker.
fn opening() -> Vec<String> {
    let btc = [BOOK, MINI, TRADE, TICKER].map(|s| (s, BTC_NAME));
    let eth = [BOOK, TICKER].map(|s| (s, ETH_NAME));
    let streams = btc.into_iter().chain(eth);
    (1..)
        .zip(streams)
        .map(|(id, (stream, name))| subscribe(stream, name, id))
        .collect()
}

/// The script, with the step count after each point the test acts at.
struct Script {
    steps: Vec<Step>,
    marks: Vec<usize>,
}

impl Script {
    fn push(&mut self, conn: usize, names: &[&str]) {
        for name in names {
            self.push_text(conn, frame(name));
        }
    }

    fn push_text(&mut self, conn: usize, text: String) {
        let frame = Frame::text(text);
        self.steps.push(Step::Push { conn, frame });
    }

    /// Reads the opening requests of `conn` and answers them, the last first.
    fn open(&mut self, conn: usize) {
        self.steps.push(Step::Accept);
        self.read(conn, opening().len());
        for asked in opening().iter().rev() {
            self.push_text(conn, answer(asked, first_of(asked)));
        }
    }

    fn read(&mut self, conn: usize, n: usize) {
        for _ in 0..n {
            self.steps.push(Step::Read { conn });
        }
    }

    /// A barrier, after which the test acts: its position.
    fn mark(&mut self, conn: usize) {
        self.steps.push(Step::Barrier { conn });
        self.marks.push(self.steps.len());
    }
}

/// The timeline. Each `mark` is a point the stub then waits at for the client, where the test
/// checks and moves the clock.
fn script() -> Script {
    let mut s = Script {
        steps: Vec::new(),
        marks: Vec::new(),
    };
    // Connection 0: every stream answered, its snapshot and a frame of each.
    s.open(0);
    s.push(
        0,
        &[
            "book_snapshot",
            "book_101",
            "book_snapshot_eth",
            "book_eth_51",
            "mini_snapshot",
            "mini_301",
            "trade_past",
            "trade_past_2",
            "trade_501",
            "ticker_snapshot",
            "ticker_701",
            // A frame lost: the codec ends BTC's book stream.
            "book_103",
        ],
    );
    s.read(0, 1);
    // A frame still in flight, then the end's answer; the codec asks for the stream again.
    s.push(0, &["book_104"]);
    s.push_text(0, answer(&unsubscribe(BOOK, BTC_NAME, 7), 0));
    s.read(0, 1);
    s.push_text(0, answer(&subscribe(BOOK, BTC_NAME, 8), 201));
    s.push(0, &["book_snapshot_2", "book_201"]);
    s.mark(0); // 0: BTC's book healed.
    // The test asks for nothing here: the venue closes the connection.
    s.steps.push(Step::CloseWith {
        conn: 0,
        code: 1001,
        reason: "going away".to_owned(),
    });
    // Connection 1: every stream asked for again, and fresh snapshots.
    s.open(1);
    s.push(
        1,
        &[
            "book_snapshot",
            "mini_snapshot",
            "trade_past",
            "trade_past_2",
            "ticker_snapshot",
            "ticker_snapshot_eth",
        ],
    );
    s.mark(1); // 1: every stream but ETH's book has sent its snapshot.
    // The test moves the clock past the wait: the codec ends ETH's book and asks for it again.
    s.read(1, 1);
    s.push_text(1, answer(&unsubscribe(BOOK, ETH_NAME, 7), 0));
    s.read(1, 1);
    s.push_text(1, answer(&subscribe(BOOK, ETH_NAME, 8), 51));
    s.push(1, &["book_snapshot_eth"]);
    s.mark(1); // 2: both books valid again.
    s
}

fn key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[7; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Stops tokio's paused clock from jumping while socket I/O is under way: it moves only by
/// `advance`, until the returned sender drops.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Lets every task run, without moving the clock, until `done`; panics after a minute of
/// wall-clock time, so a regression fails instead of hanging.
async fn until(what: &str, done: impl Fn() -> bool) {
    let expired = Arc::new(AtomicBool::new(false));
    let flag = expired.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(60));
        flag.store(true, Ordering::SeqCst);
    });
    while !done() {
        assert!(!expired.load(Ordering::SeqCst), "{what}: not within 60 s");
        tokio::task::yield_now().await;
    }
}

/// Lets every task run a while without moving the clock.
async fn churn() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

fn plan(cfg: &VenueConfig) -> EndpointPlan {
    let mut plans = Grvt.plan_md(cfg, &specs(), &subs()).unwrap();
    assert_eq!(plans.len(), 1);
    plans.remove(0)
}

fn session_config(cfg: &VenueConfig) -> MdSessionConfig {
    let caps = Grvt.caps(cfg).unwrap();
    MdSessionConfig {
        venue: &Grvt,
        cfg: cfg.clone(),
        plan: plan(cfg),
        specs: specs(),
        connector: Connector::new(ProxyConfig::Direct),
        // No attempt deadline: a pending deadline would be a timer the test has to step past.
        pacing: ReconnectPacing::new(
            FLOOR,
            FLOOR * 8,
            100,
            Duration::from_secs(60),
            Duration::MAX,
        )
        .unwrap(),
        clock: IngestClock::new(),
        http_max_body: 1024,
        http_keep: fbc_runtime::HttpKeep::none(),
        conn: CONN,
        limiter: RateLimiter::new(&caps.limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        liveness: Liveness::new(Duration::from_secs(3_600), Duration::from_millis(1)).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
    }
}

/// BTC's book after `book_snapshot_2` and `book_201`, best first.
fn healed() -> (Vec<Lvl>, Vec<Lvl>) {
    (
        vec![
            btc_lvl("64250.0", "0.2"),
            btc_lvl("64249.0", "1"),
            btc_lvl("64248.8", "0.6"),
        ],
        vec![btc_lvl("64253.0", "1.5")],
    )
}

fn top(book: &L2Book) -> (Vec<Lvl>, Vec<Lvl>) {
    let top = book.top(10).unwrap();
    (top.bids, top.asks)
}

#[tokio::test(start_paused = true)]
async fn the_session_decodes_every_stream_heals_a_lost_frame_and_reconnects_and_replay_agrees() {
    let frozen = freeze();
    let Script { steps, marks } = script();
    let server = StubServer::start(WsScript::new(steps), HttpRoutes::new())
        .await
        .unwrap();
    let mut cfg = config();
    cfg.insert(KEY_DATA_WS_URL, &server.ws_url(""));
    let root = fresh_dir("grvt_md_stub");
    let sink_config = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (sink, drain) = journal_queue(sink_config, key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, key()).unwrap())
        .unwrap();
    let seen = Seen::new();
    let (mut session, control) = MdSession::new(session_config(&cfg), seen.clone()).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(sink))));

    let watch = seen.clone();
    let (server, marks) = (&server, &marks);
    let drive = async {
        let at = |n: usize| async move {
            until(&format!("mark {n}"), || server.played() >= marks[n]).await
        };
        // 0: BTC's book is the second snapshot and the frame after it, the book a fresh codec
        // builds from those frames (in the session, it is the book's second snapshot: its epoch
        // is 2); ETH's was never touched by BTC's gap.
        at(0).await;
        assert_eq!(watch.book(BTC).state(), BookState::Valid { epoch: 2 });
        assert_eq!(top(&watch.book(BTC)), healed());
        let mut fresh = common::Driver::new(&[book_sub(BTC)]);
        let (asked, _) = fresh.sent_and_timers();
        fresh.feed_text(&answer(&asked[0], 201));
        fresh.feed("book_snapshot_2");
        fresh.feed("book_201");
        assert_eq!(top(fresh.book(BTC)), healed());
        assert!(watch.valid(ETH));
        let events = watch.bodies();
        let gaps: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, MdEvent::Health { .. }))
            .collect();
        assert_eq!(
            gaps,
            [&MdEvent::Health {
                inst: BTC,
                feed: Feed::Book(BOOK_DELTA),
                h: FeedHealth::Gap,
            }]
        );
        for wanted in [
            |e: &MdEvent| matches!(e, MdEvent::Touch { inst: BTC, .. }),
            |e: &MdEvent| matches!(e, MdEvent::Mark { inst: BTC, .. }),
            |e: &MdEvent| matches!(e, MdEvent::Index { inst: BTC, .. }),
            |e: &MdEvent| matches!(e, MdEvent::Funding { inst: BTC, .. }),
            |e: &MdEvent| matches!(e, MdEvent::Stats { inst: BTC, .. }),
        ] {
            assert!(events.iter().any(wanted), "{events:?}");
        }
        let trades = |events: &[MdEvent]| {
            let trade = |e: &&MdEvent| matches!(e, MdEvent::Trade { .. });
            events.iter().filter(trade).count()
        };
        assert_eq!(trades(&events), 1, "the live one alone");
        let statuses: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, MdEvent::Status { .. }))
            .collect();
        assert_eq!(
            statuses,
            [&MdEvent::Status {
                inst: BTC,
                status: TradingStatus::Trading,
            }]
        );
        until("connection 0 closed", || watch.ends.borrow().len() == 1).await;
        // The close gapped every book at the epoch's end; nothing reconnects before the floor.
        assert!(!watch.valid(BTC));
        assert!(!watch.valid(ETH));
        churn().await;
        assert_eq!(server.connections().len(), 1, "no attempt before the floor");
        while server.connections().len() < 2 {
            advance(FLOOR / 10).await;
            churn().await;
        }
        // 1: every stream asked for again; the fresh snapshot made BTC's book valid.
        at(1).await;
        assert!(watch.valid(BTC));
        assert!(!watch.valid(ETH));
        // Nothing is asked before the wait ends, and then ETH's book alone.
        advance(WAIT - FLOOR).await;
        churn().await;
        assert_eq!(server.connections()[1].received.len(), opening().len());
        let before = watch.bodies().len();
        advance(FLOOR).await;
        at(2).await;
        until("ETH's book", || watch.valid(ETH)).await;
        assert!(watch.valid(BTC));
        assert_eq!(watch.bodies()[before], common::book_gap(ETH));
        assert_eq!(trades(&watch.bodies()), 1, "no past trade is live");
        let mut fresh = common::Driver::open(&[book_sub(BTC)]);
        fresh.feed("book_snapshot");
        assert_eq!(
            watch.book(BTC).canonical_bytes(),
            fresh.book(BTC).canonical_bytes()
        );
        server.finished().await.unwrap();
        churn().await;
        drop(control);
    };
    let (run, ()) = tokio::join!(session.run(), drive);
    run.unwrap();
    drop(frozen);
    writer.close().unwrap();
    assert_eq!(session.counters().decode_errors, 0);
    assert_eq!(session.counters().attempts, 2);

    // What each connection was sent: a request a stream, and on the first the codec's own end of
    // BTC's book stream and its request for it again.
    let conns = server.connections();
    assert_eq!(conns.len(), 2);
    let texts = |frames: Vec<String>| frames.into_iter().map(Frame::text).collect::<Vec<_>>();
    let mut first = opening();
    first.extend([unsubscribe(BOOK, BTC_NAME, 7), subscribe(BOOK, BTC_NAME, 8)]);
    assert_eq!(conns[0].received, texts(first));
    let mut second = opening();
    second.extend([unsubscribe(BOOK, ETH_NAME, 7), subscribe(BOOK, ETH_NAME, 8)]);
    assert_eq!(conns[1].received, texts(second));

    // Decoder replay of the journal: the same events, epoch ends and books, byte for byte.
    let live_events = seen.events.borrow().clone();
    let live_books = seen.books.borrow().clone().unwrap();
    for _ in 0..2 {
        let replayed = Seen::new();
        let config = MdReplayConfig {
            venue: &Grvt,
            cfg: cfg.clone(),
            plan: plan(&cfg),
            specs: specs(),
            conn: CONN,
        };
        let mut replay = MdReplay::new(config, replayed.clone()).unwrap();
        replay
            .run(JournalReader::open(&root, SHARD).unwrap())
            .unwrap();
        assert_eq!(replay.counters().epochs, 2);
        drop(replay);
        assert_eq!(*replayed.events.borrow(), live_events);
        assert_eq!(*replayed.ends.borrow(), *seen.ends.borrow());
        assert_eq!(*replayed.before_end.borrow(), *seen.before_end.borrow());
        let books = replayed.books.borrow().clone().unwrap();
        assert_eq!(books, live_books);
        for inst in [BTC, ETH] {
            assert_eq!(
                replayed.book(inst).canonical_bytes(),
                seen.book(inst).canonical_bytes()
            );
            // Each book was valid when the venue closed the first connection.
            let (live, again) = (
                &seen.before_end.borrow()[0],
                &replayed.before_end.borrow()[0],
            );
            let live = live.book(inst, BOOK_DELTA).unwrap();
            assert!(matches!(live.state(), BookState::Valid { .. }));
            assert_eq!(
                again.book(inst, BOOK_DELTA).unwrap().canonical_bytes(),
                live.canonical_bytes()
            );
        }
    }
    fs::remove_dir_all(&root).unwrap();
}
