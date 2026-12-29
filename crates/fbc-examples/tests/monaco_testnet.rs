//! FBC-hwz4's done line: monaco_testnet's program run whole, offline, against a model of Monaco on
//! the conformance kit's stub ([`venue`]), with the synthetic credentials of
//! `fixtures/monaco/signing/`. Every step runs; a Stop from each of them leaves nothing resting; a
//! place never answered is never sent again; a lagging list is recorded and not taken for a
//! cancel; a timer that does not fire is reported as a failure; a mainnet origin is refused before
//! anything connects; and no key, address or id is in the report or on the terminal.
//!
//! The runs are on real time, with a timer of 5 s, Monaco's shortest.

#[path = "../examples/monaco_testnet/args.rs"]
mod args;
#[path = "../src/auth_monaco.rs"]
mod auth_monaco;
use fbc_live::link;
#[allow(dead_code)]
#[path = "../examples/md_watch/monaco.rs"]
mod monaco;
#[allow(dead_code)]
#[path = "../examples/md_watch/read.rs"]
mod read;
#[path = "../examples/monaco_testnet/reads.rs"]
mod reads;
#[path = "../examples/monaco_testnet/report.rs"]
mod report;
#[path = "../examples/monaco_testnet/run.rs"]
mod run;
#[allow(dead_code)]
#[path = "../src/testnet.rs"]
mod testnet;
#[path = "../src/unread.rs"]
mod unread;
#[path = "monaco_testnet/venue.rs"]
mod venue;
mod watch {
    pub use crate::testnet::wall_now as now;
}

use std::cell::{Cell, RefCell};
use std::io::Write;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use args::{Options, Parsed};
use auth_monaco::{CLIENT_VAR, ChallengeText, KeyIn, OWNER_VAR, SEED_VAR, WALLET_VAR};
use fbc_core::{MarketLease, SignedLots, VenueFactory, VenueSymbol, dispatch_market_data};
use fbc_oms::{ArmRefusal, Leases, PreTradeCaps, Registry};
use rust_decimal::Decimal;
use tokio::sync::Notify;
use venue::{Knobs, Venue};

/// `fixtures/monaco/signing/derived.tsv`: the synthetic seed and wallet, and a derived key.
fn derived() -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/monaco/signing/derived.tsv"
    );
    std::fs::read_to_string(path).expect("derived.tsv")
}

fn header(name: &str) -> String {
    let (text, name) = (derived(), format!("# {name}: "));
    let line = text.lines().find_map(|l| l.strip_prefix(&name));
    line.expect("a header").to_owned()
}

/// The session key the fixture's challenge names.
fn derived_key() -> String {
    let text = derived();
    let row = text.lines().find(|l| l.starts_with("agent\t"));
    let key = row.and_then(|row| row.split('\t').nth(3));
    key.expect("a key").to_owned()
}

fn environment(var: &str) -> Option<String> {
    Some(match var {
        WALLET_VAR => header("wallet_key"),
        SEED_VAR => header("seed"),
        OWNER_VAR => "0e0e0000-0000-4000-8000-000000000001".to_owned(),
        CLIENT_VAR => "made-up-client".to_owned(),
        _ => return None,
    })
}

/// A directory of this test's own, removed at its end.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-monaco-testnet-{}-{n}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).expect("a directory");
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The command line of a run in `dir` against the origins given, and `more`.
fn line(dir: &Dir, rest: &str, ws: &str, more: &[&str]) -> Vec<String> {
    let at = |name: &str| dir.0.join(name).display().to_string();
    let fixed = "--sole-trader --namespace 7 --symbol BTC/USDC --side buy --size 0.0015 \
                 --away-bps 200 --resting-cap-usd 200 --inventory-cap-usd 200 --leverage 10 \
                 --margin-mode isolated --timer-s 5 --duration-s 300 --wait-s 4";
    let sells = more.starts_with(&["--side", "sell"]);
    let fixed = if sells {
        fixed.replace("--side buy ", "")
    } else {
        fixed.to_owned()
    };
    // On production only the pair's smallest order is taken.
    let fixed = if more.contains(&"--production") {
        fixed.replace("0.0015", "0.0001")
    } else {
        fixed
    };
    let mut line: Vec<String> = fixed.split_whitespace().map(str::to_owned).collect();
    line.extend(["--evidence-dir".to_owned(), at("evidence")]);
    line.extend(["--lease-dir".to_owned(), at("leases")]);
    line.extend(["--rest-url".to_owned(), rest.to_owned()]);
    line.extend(["--ws-url".to_owned(), ws.to_owned()]);
    line.extend(more.iter().map(|m| (*m).to_owned()));
    line
}

fn options(line: Vec<String>) -> Options {
    match args::parse(line) {
        Ok(Parsed::Run(opts)) => *opts,
        other => panic!("{other:?}"),
    }
}

/// The run's market, as Monaco spells it.
fn symbol() -> VenueSymbol {
    let dir = Dir::new();
    let opts = options(line(&dir, "http://127.0.0.1:1", "ws://127.0.0.1:1", &[]));
    let caps = fbc_venue_monaco::Monaco.caps(&monaco::config(&opts.pair()));
    let caps = caps.expect("market data's caps");
    dispatch_market_data(&caps, |scope| scope.venue_symbol("BTC/USDC")).expect("a symbol")
}

/// The terminal: what was written, and an interrupt once `at` was.
struct Terminal {
    text: Rc<RefCell<String>>,
    at: Option<&'static str>,
    pressed: Rc<Notify>,
    /// Where the run's leases are, and whether its market's was held as the last read was told.
    leases: PathBuf,
    /// Its account's label there.
    label: &'static str,
    held: Rc<Cell<Option<bool>>>,
    /// How many orders of the run rest.
    resting: Box<dyn Fn() -> usize>,
}

impl Write for Terminal {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut text = self.text.borrow_mut();
        text.push_str(std::str::from_utf8(bytes).expect("text"));
        if self.at.is_some_and(|at| text.contains(at)) {
            self.at = None;
            self.pressed.notify_one();
        }
        if text.ends_with("each one read by its id has ended\n") {
            assert_eq!((self.resting)(), 0, "said too soon:\n{text}");
        }
        let last = text.contains("FACT the last read shows no position,");
        if last && self.held.get().is_none() {
            let lease = MarketLease::acquire(&self.leases, "MONACO", self.label, &symbol());
            self.held.set(Some(lease.is_err()));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A run that ended: whether it was ok, its report and what it printed.
struct Ran {
    ok: bool,
    report: String,
    printed: String,
}

impl Ran {
    /// What the report says of the step `name`.
    fn step(&self, name: &str) -> &str {
        let from = format!("### {name}\n");
        let at = self.report.find(&from);
        let at = at.unwrap_or_else(|| panic!("no step {name}:\n{}", self.report));
        let rest = &self.report[at + from.len()..];
        rest.split("\n#").next().expect("a part")
    }

    /// The table's row of `list`: the comparisons it missed, and the longest it was behind, in ms.
    fn lag(&self, list: &str) -> (u64, u64) {
        let mut rows = self.report.lines();
        let row = rows.find(|l| l.starts_with(&format!("| {list} |")));
        let row = row.unwrap_or_else(|| panic!("no row {list}:\n{}", self.report));
        let cell = |n: usize| row.split('|').nth(n).expect("a cell").trim();
        let number = |n: usize| cell(n).trim_end_matches(" ms").parse().expect("a number");
        (number(3), number(4))
    }
}

/// How many runs go on at once: their timers are real, so a machine too busy to answer them in time
/// would show as a venue that does not.
static RUNS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

/// Runs the program against `venue`, pressing Ctrl-C once `press` was printed.
async fn go(venue: &Venue, press: Option<&'static str>, more: &[&str]) -> Ran {
    let _turn = RUNS.acquire().await.expect("never closed");
    let dir = Dir::new();
    let opts = options(line(
        &dir,
        &venue.stub.http_url(""),
        &venue.stub.ws_url(""),
        more,
    ));
    let (text, pressed) = (Rc::new(RefCell::new(String::new())), Rc::new(Notify::new()));
    let held = Rc::new(Cell::new(None));
    let out = Rc::new(RefCell::new(Terminal {
        text: Rc::clone(&text),
        at: press,
        pressed: Rc::clone(&pressed),
        leases: dir.0.join("leases"),
        label: if opts.production {
            "production"
        } else {
            "testnet"
        },
        held: Rc::clone(&held),
        resting: Box::new(venue.ours_resting()),
    }));
    let interrupt = async move { pressed.notified().await };
    let ran = run::run(&opts, &environment, out, interrupt);
    let ran = tokio::time::timeout(Duration::from_secs(150), ran).await;
    let printed = text.borrow().clone();
    let outcome = ran
        .unwrap_or_else(|_| panic!("the run did not end:\n{printed}"))
        .unwrap_or_else(|e| panic!("refused: {e}\n{printed}"));
    let report = std::fs::read_to_string(&outcome.report).expect("the report");
    clean(&report);
    clean(&printed);
    // The market is Started, and its lease taken, before the first order.
    let placed = printed.contains("RESTING");
    assert!(
        !placed || held.get() != Some(false),
        "the lease went before the last read:\n{printed}"
    );
    Ran {
        ok: outcome.ok,
        report,
        printed,
    }
}

/// `text` holds no credential, address or id: nothing the environment gave, no UUID, no address,
/// no long run of hex, and none of the prices or the size of the run's orders.
fn clean(text: &str) {
    for var in [WALLET_VAR, SEED_VAR, OWNER_VAR, CLIENT_VAR] {
        assert!(!text.contains(&environment(var).unwrap()), "{var}:\n{text}");
    }
    let address = header("wallet_address");
    let words = text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '.'));
    for word in words {
        let hex = word.bytes().filter(|b| b.is_ascii_hexdigit()).count();
        assert!(!word.contains(&address), "{text}");
        assert!(
            word.contains('/') || word.starts_with("fbc-") || hex < 20,
            "{word}:\n{text}"
        );
        for shown in ["62000", "60760", "0.0015", "0.0001", "00000000000"] {
            assert!(!word.contains(shown), "{word}:\n{text}");
        }
    }
}

/// Nothing rests, no position is left, and no more was placed than answered for.
fn left_clean(venue: &Venue, ran: &Ran) {
    let state = venue.state();
    assert_eq!(state.resting(), 0, "{}", ran.printed);
    assert_eq!(state.position(), Decimal::ZERO, "{}", ran.printed);
}

#[tokio::test]
async fn every_step_runs_and_the_report_says_what_was_seen() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, &["--allow-fill", "10"]).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    for (step, said) in [
        ("sign-in", "is as the adapter requires"),
        ("sign-in", "a refresh of the session was accepted"),
        ("arm", "the open orders read agreed with the stream"),
        ("rest", "a cancel was answered in"),
        ("cross", "refused in"),
        ("cross", "PostOnlyWouldCross"),
        ("fill", "an IOC, answered in"),
        ("fill", "the trade list shows it as 3 trades"),
        ("fill", "told it as: OrderPlaced, OrderFilled (trades: 3)"),
        ("fill", "told it as: OrderPlaced, OrderFilled (trades: 1)"),
        ("fill", "flat again"),
        // Its REST readings may bring a fill again.
        ("reconnect", "fills (0 unexplained)"),
        ("reconnect", "was sent 0 order events from before it"),
        ("timer-1", "its reason CANCEL_ALL_AFTER"),
        ("timer-2", "its reason CANCEL_ALL_AFTER"),
        ("restart", "after the restart the order was found"),
        ("stop", "each one read by its id has ended"),
        ("stop", "the last read shows no position"),
        ("key-again", "were registered again"),
    ] {
        assert!(
            ran.step(step).contains(said),
            "{step}: {said}\n{}",
            ran.report
        );
    }
    // The model's lists are never behind, and nothing of the run's own making says they were.
    assert_eq!(
        ran.report.matches("| 0 | 0 ms |").count(),
        3,
        "{}",
        ran.report
    );
    let state = venue.state();
    assert_eq!(state.fired, 2, "{}", ran.printed);
    assert_eq!(state.refreshes, 1);
    // A resting one, one refused, the IOC and its flatten, then one a step.
    assert_eq!(state.places, 8, "{}", ran.printed);
    // The warning comes before anything is placed and again at the end.
    assert!(ran.printed.find("WARNING").unwrap() < ran.printed.find("BEGIN").unwrap());
    assert!(ran.report.contains("until then the timer may still fire"));
}

/// Stops each run as `press` is printed: nothing rests after it.
fn stops(presses: &[&'static str]) {
    // Each on a thread of its own, as the program runs: one's work never holds up another's timer.
    let one = |press: &'static str| async move {
        let venue = Venue::start(Knobs::default()).await;
        let ran = go(&venue, Some(press), &["--allow-fill", "10"]).await;
        assert!(!ran.ok, "{press}: {}", ran.printed);
        assert!(ran.report.contains("ended early: Ctrl-C"), "{}", ran.report);
        left_clean(&venue, &ran);
    };
    std::thread::scope(|threads| {
        for press in presses {
            threads.spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread();
                let runtime = { runtime }.enable_all().build().expect("a runtime");
                runtime.block_on(one(press));
            });
        }
    });
}

#[test]
fn a_stop_as_each_early_step_begins_leaves_nothing_resting() {
    stops(&[
        "BEGIN sign-in",
        "BEGIN arm",
        "BEGIN rest",
        "BEGIN cross",
        "BEGIN fill",
    ]);
}

#[test]
fn a_stop_as_each_late_step_begins_leaves_nothing_resting() {
    stops(&[
        "BEGIN reconnect",
        "BEGIN timer-1",
        "BEGIN timer-2",
        "BEGIN restart",
    ]);
}

/// The same with an order resting: the text pressed at is that of the step's own order.
#[test]
fn a_stop_with_an_order_resting_cancels_it() {
    stops(&[
        "RESTING",
        "the socket was dropped with the order resting",
        "WAITING for the timer",
        // A position is held: it is flattened first.
        "FACT an IOC, answered in",
        "BEGIN restart\nFACT a session opened",
    ]);
}

#[tokio::test]
async fn a_place_never_answered_is_not_sent_again_and_is_cancelled() {
    // Heard on the socket, and shown by the lists alone.
    tokio::join!(never_answered(false), never_answered(true));
}

async fn never_answered(unheard_place: bool) {
    let knobs = Knobs {
        silent_place: Some(1),
        unheard_place,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok, "{}", ran.printed);
    assert!(
        ran.step("rest")
            .contains("FAILED: a place was not answered"),
        "{}",
        ran.report
    );
    left_clean(&venue, &ran);
    let state = venue.state();
    assert_eq!(state.places, 1);
    assert_eq!(state.orders[0].reason, Some("USER_REQUESTED"));
}

#[tokio::test]
async fn a_lagging_list_is_recorded_and_ends_no_order() {
    let knobs = Knobs {
        orders_lag: Duration::from_millis(1_500),
        lists_lag: Duration::from_millis(1_500),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--allow-fill", "10"]).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    let rows = ran.report.lines().filter(|l| l.starts_with("| "));
    let longest = |list: &str| -> u64 {
        let row = rows.clone().find(|l| l.contains(list)).expect("a row");
        let cell = row.split('|').nth(4).expect("a cell").trim();
        cell.trim_end_matches(" ms").parse().expect("a time")
    };
    for list in ["open orders", "position", "trades"] {
        let took = longest(list);
        assert!(
            (1_000..4_000).contains(&took),
            "{list} {took}\n{}",
            ran.report
        );
    }
    // Each order that rested ended by a cancel of ours or by the timer, none by an absence: the
    // model shows each one's end, and the timer ended two.
    assert_eq!(venue.state().fired, 2);
}

/// A list that never comes round fails its step, and the run goes on to its end.
#[tokio::test]
async fn a_list_behind_for_longer_than_the_wait_is_a_failure_and_not_a_cancel() {
    let knobs = Knobs {
        orders_lag: Duration::from_secs(9),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN cross"), &[]).await;
    assert!(!ran.ok);
    let rest = ran.step("rest");
    assert!(rest.contains("did not agree with the stream"), "{rest}");
    assert!(rest.contains("a cancel was answered"), "{rest}");
    let row = ran.report.lines().find(|l| l.starts_with("| open orders"));
    let took = row
        .expect("a row")
        .split('|')
        .nth(4)
        .expect("a cell")
        .trim();
    let took: u64 = took.trim_end_matches(" ms").parse().expect("a time");
    assert!((3_000..5_000).contains(&took), "{took}");
    assert_eq!(venue.state().resting(), 0, "{}", ran.printed);
}

#[tokio::test]
async fn a_timer_that_does_not_fire_is_a_failure_and_the_order_is_cancelled() {
    let knobs = Knobs {
        no_timer: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok);
    let step = ran.step("timer-1");
    assert!(
        step.contains("FAILED: THE TIMER DID NOT CANCEL THE ORDER"),
        "{step}"
    );
    left_clean(&venue, &ran);
}

#[tokio::test]
async fn a_timers_cancel_the_stream_does_not_show_is_said() {
    let knobs = Knobs {
        quiet_timer: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok);
    let step = ran.step("timer-1");
    assert!(step.contains("did not reach the stream"), "{step}");
    assert!(step.contains("read by its id, the order was CANCELLED"));
    left_clean(&venue, &ran);
}

/// The stream says that the order ended and it did not: Stop reads it by its id and says so.
#[tokio::test]
async fn an_order_still_resting_at_the_end_is_a_failure_whatever_the_stream_said() {
    // Listed, and shown by its id alone.
    tokio::join!(still_resting(false), still_resting(true));
}

async fn still_resting(hidden_orders: bool) {
    let knobs = Knobs {
        false_ends: true,
        no_timer: true,
        hidden_orders,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN cross"), &["--wait-s", "2"]).await;
    assert!(!ran.ok);
    let stop = ran.step("stop");
    assert!(
        stop.contains("1 orders of ours are still listed, or not shown ended"),
        "{stop}"
    );
    assert!(ran.report.contains("by hand in Monaco's app"));
}

/// Stopped with the order forgotten and no session open: it is found, and cancelled, not left for
/// the timer.
#[tokio::test]
async fn a_stop_with_the_order_forgotten_finds_it() {
    let knobs = Knobs {
        // The first reading of the new session does not show it.
        orders_lag: Duration::from_secs(2),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let press = "everything known of the order resting was forgotten";
    let ran = go(&venue, Some(press), &[]).await;
    left_clean(&venue, &ran);
    let state = venue.state();
    let last = state.orders.last().expect("an order");
    assert_eq!(last.reason, Some("USER_REQUESTED"), "{}", ran.printed);
}

/// A place unanswered whose order nothing shows: a list without it is believed only once the timer
/// would have ended it.
#[tokio::test]
async fn an_order_nothing_shows_is_waited_out() {
    let knobs = Knobs {
        silent_place: Some(1),
        unheard_place: true,
        hidden_place: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok);
    left_clean(&venue, &ran);
    let state = venue.state();
    let said = "no position, though not every order of ours could be read by its id";
    assert!(ran.step("stop").contains(said), "{}", ran.report);
    assert_eq!(state.places, 1);
    assert_eq!(state.orders[0].reason, Some("CANCEL_ALL_AFTER"));
}

/// The same, the list refused once the timer has fired: an earlier reading is not told as the last.
#[tokio::test]
async fn a_list_refused_at_the_end_is_said() {
    let knobs = Knobs {
        silent_place: Some(1),
        unheard_place: true,
        hidden_place: true,
        orders_fail: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    let stop = ran.step("stop");
    assert!(
        stop.contains("orders could not be read at the end"),
        "{stop}"
    );
    assert!(!stop.contains("the last read lists no order"), "{stop}");
}

/// An order never answered nor heard, which traded, and lists that do not show it yet: a flat
/// position is not believed at once.
#[tokio::test]
async fn a_flat_position_is_not_believed_at_once_with_an_order_in_doubt() {
    let knobs = Knobs {
        silent_place: Some(3),
        unheard_place: true,
        lists_wait_the_timer: Some(Duration::from_secs(5)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--allow-fill", "10"]).await;
    let stop = ran.step("stop");
    assert!(stop.contains("a position is left"), "{stop}");
    assert_eq!(venue.state().places, 3);
}

/// A position held is closed though the order book cannot be read for a while.
#[tokio::test]
async fn a_read_refused_does_not_leave_the_position() {
    let knobs = Knobs {
        books_fail: Some((3, 3)),
        ..Knobs::default()
    };
    closes_it(knobs).await;
    let knobs = Knobs {
        refreshes_fail: Some((3, 2)),
        ..Knobs::default()
    };
    closes_it(knobs).await;
}

async fn closes_it(knobs: Knobs) {
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN reconnect"), &["--allow-fill", "10"]).await;
    assert!(ran.step("fill").contains("flat again"), "{}", ran.report);
    left_clean(&venue, &ran);
    let knobs = &venue.state().knobs;
    let refused = knobs.books_fail.or(knobs.refreshes_fail);
    assert_eq!(refused, Some((3, 0)));
}

/// A Stop asked before the order that takes is sent opens no position; one asked after waits until
/// it is closed.
#[tokio::test]
async fn a_stop_before_the_order_that_takes_opens_nothing() {
    for (press, orders) in [("BEGIN fill", 0), ("FACT an IOC, answered in", 2)] {
        let venue = Venue::start(Knobs::default()).await;
        let ran = go(&venue, Some(press), &["--allow-fill", "10"]).await;
        left_clean(&venue, &ran);
        let state = venue.state();
        let took = state.orders.iter().filter(|o| o.tif == "IOC").count();
        assert_eq!(took, orders, "{press}:\n{}", ran.printed);
    }
}

/// An order traded that should not have, the position list behind: the owner is told.
#[tokio::test]
async fn a_position_left_is_told_whatever_a_lagging_list_shows() {
    // Its fills heard before the steps end, and not.
    tokio::join!(position_left(0), position_left(9));
}

async fn position_left(lag_s: u64) {
    let knobs = Knobs {
        cross_trades: true,
        lists_lag: Duration::from_secs(lag_s),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--allow-fill", "10"]).await;
    assert!(!ran.ok);
    // The one that rested and the one that traded: none after it, though no fill was heard yet.
    assert_eq!(venue.state().places, 2, "{}", ran.printed);
    assert!(
        ran.step("stop").contains("a position is left"),
        "{}",
        ran.report
    );
    let owner = ran.report.split("## Left for the owner").nth(1);
    let owner = owner.expect("the owner's part");
    assert!(owner.contains("close it by hand"), "{owner}");
    assert_ne!(venue.state().position(), Decimal::ZERO);
}

/// A frame that could not be read is a failure of the run, though a restart forgot the session
/// that heard it.
#[tokio::test]
async fn an_event_not_read_fails_the_run_across_the_restart() {
    let knobs = Knobs {
        garbled: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(ran.printed.contains("BEGIN restart"), "{}", ran.printed);
    assert!(!ran.ok, "{}", ran.printed);
    assert!(ran.printed.contains("NOTE "), "{}", ran.printed);
    assert!(
        ran.step("stop").contains("could not read"),
        "{}",
        ran.report
    );
}

/// The watching socket's own end is not told as something Monaco did.
#[tokio::test]
async fn a_watching_socket_cut_off_is_said() {
    let knobs = Knobs {
        watch_closes: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-2"), &[]).await;
    let step = ran.step("timer-1");
    assert!(
        step.contains("was not watched to the order's end"),
        "{step}"
    );
    assert!(!step.contains("did not reach the stream"), "{step}");
}

/// A frame it cannot read may have been of an order: nothing it told is then taken for all.
#[tokio::test]
async fn a_watching_socket_sent_what_it_cannot_read_says_so() {
    for (sent, whole) in [
        ("not json", false),
        ("", false),
        (r#"{"type":"Error","code":"MADE_UP"}"#, false),
        (r#"{"type":"Event","channel":"orders","data":{}}"#, false),
        (r#"{"type":"Added","data":{"orderId":7}}"#, false),
        (r#"{"type":"Added","data":{"more":7}}"#, true),
    ] {
        let knobs = Knobs {
            watch_sent: Some(sent),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, Some("BEGIN timer-1"), &["--allow-fill", "10"]).await;
        for step in ["fill", "reconnect"] {
            let step = ran.step(step);
            let said = "could not be read: what the stream alone told is not known whole";
            assert_eq!(!step.contains(said), whole, "{sent}\n{step}");
        }
    }
}

/// The end of an order a sweep cancelled comes late, and the order list later still: the list is
/// timed from the cancel's answer, not from where the comparison began.
#[tokio::test]
async fn a_list_behind_after_a_sweep_is_timed_from_the_cancels_answer() {
    tokio::join!(cancels_late(1_500, 0), cancels_late(2_500, 2));
}

async fn cancels_late(late_ms: u64, misses: u64) {
    let knobs = Knobs {
        cancels_late: Duration::from_millis(late_ms),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert_eq!(ran.ok, misses == 0, "{}\n{}", ran.printed, ran.report);
    let (missed, longest) = ran.lag("open orders");
    // The sweeps of the reconnect and the restart.
    assert_eq!(missed, misses, "{}\n{}", ran.printed, ran.report);
    let least = late_ms * 2 - 200;
    assert!(
        (least..least + 1_400).contains(&longest),
        "{late_ms} {longest}"
    );
    left_clean(&venue, &ran);
}

/// The order list still shows the run's own order after the timer ended it, within the wait and
/// past it: its lag is timed from that end.
#[tokio::test]
async fn a_list_behind_after_the_timer_is_timed_from_the_orders_end() {
    tokio::join!(timer_listed(2, 0), timer_listed(6, 2));
}

async fn timer_listed(listed_s: u64, misses: u64) {
    let knobs = Knobs {
        timer_listed: Duration::from_secs(listed_s),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert_eq!(ran.ok, misses == 0, "{}\n{}", ran.printed, ran.report);
    let (missed, longest) = ran.lag("open orders");
    assert_eq!(missed, misses, "{}", ran.report);
    // One that never came round is timed to its last reading, within `--wait-s`.
    let least = listed_s.min(4) * 1_000 - 1_000;
    assert!(
        (least..least + 2_500).contains(&longest),
        "{listed_s} {longest}"
    );
    left_clean(&venue, &ran);
}

#[tokio::test]
async fn a_timer_that_fires_early_is_a_failure() {
    let knobs = Knobs {
        early_timer: Duration::from_secs(2),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-2"), &[]).await;
    let step = ran.step("timer-1");
    assert!(step.contains("before the timer's time"), "{step}");
}

#[tokio::test]
async fn an_order_ended_by_something_else_is_not_the_timers() {
    let knobs = Knobs {
        timer_reason: Some("SELF_TRADE_PREVENTION"),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-2"), &[]).await;
    let step = ran.step("timer-1");
    assert!(step.contains("something other than the timer"), "{step}");
}

#[tokio::test]
async fn a_position_list_behind_for_longer_than_the_wait_is_a_failure() {
    let knobs = Knobs {
        positions_lag: Duration::from_secs(9),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN reconnect"), &["--allow-fill", "10"]).await;
    let step = ran.step("fill");
    assert!(step.contains("the position read did not agree"), "{step}");
    assert_eq!(venue.state().position(), Decimal::ZERO);
}

#[tokio::test]
async fn what_a_new_socket_replays_is_counted() {
    let knobs = Knobs {
        replays: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-1"), &[]).await;
    // The first step's order and the reconnect's own.
    let step = ran.step("reconnect");
    assert!(
        step.contains("was sent 2 order events from before it"),
        "{step}"
    );
}

#[tokio::test]
async fn an_order_by_hand_the_timer_left_is_told() {
    let knobs = Knobs {
        hand_after: Some(4),
        hand_survives: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "20"]).await;
    let step = ran.step("timer-1");
    assert!(step.contains("by hand is not shown ended"), "{step}");
    assert!(step.contains("FAILED: the timer is not shown"), "{step}");
    assert!(ran.report.contains("- cancel the order you placed by hand"));
    assert!(
        step.contains("filled is not known: nothing more is placed"),
        "{step}"
    );
    assert_eq!(venue.state().places, 4, "{}", ran.printed);
}

/// What the owner's order filled is in no cap of the run's: nothing is placed beside it.
#[tokio::test]
async fn an_order_by_hand_that_filled_ends_the_steps() {
    let knobs = Knobs {
        hand_after: Some(4),
        hand_fills: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "20"]).await;
    assert!(!ran.ok);
    assert_eq!(venue.state().places, 4, "{}", ran.printed);
    let step = ran.step("timer-1");
    assert!(step.contains("filled: nothing more is placed"), "{step}");
    assert!(ran.report.contains("- the order you placed by hand filled"));
    assert!(ran.step("stop").contains("a position is left"));
}

/// The owner's order ended by another hand than the timer's is no evidence of the timer.
#[tokio::test]
async fn an_order_by_hand_that_something_else_ended_is_told() {
    let knobs = Knobs {
        hand_after: Some(4),
        hand_reason: Some("USER_REQUESTED"),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-2"), &["--by-hand", "20"]).await;
    let step = ran.step("timer-1");
    assert!(step.contains("by something other than the timer"), "{step}");
    assert!(step.contains("FAILED: the timer is not shown"), "{step}");
}

/// A position list that comes round after the wait, and before a second one: a failure, its lag
/// timed from the answer.
#[tokio::test]
async fn a_position_list_behind_for_a_little_longer_than_the_wait_is_a_failure() {
    let knobs = Knobs {
        positions_lag: Duration::from_secs(6),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN reconnect"), &["--allow-fill", "10"]).await;
    let step = ran.step("fill");
    assert!(
        step.contains("FAILED: the position read did not agree"),
        "{step}"
    );
    let row = ran.report.lines().find(|l| l.starts_with("| position"));
    let row = row.expect("a row");
    let took = row.split('|').nth(4).expect("a cell").trim();
    let took: u64 = took.trim_end_matches(" ms").parse().expect("a time");
    assert!((5_500..8_000).contains(&took), "{row}");
    let missed = row.split('|').nth(3).expect("a cell").trim();
    assert_ne!(missed, "0", "{row}");
    assert_eq!(venue.state().position(), Decimal::ZERO);
}

/// An order that was to rest filled in part, heard by the session or read after the timer: the run
/// goes on to no other order, and the position is told.
#[tokio::test]
async fn an_order_to_rest_that_filled_ends_the_steps() {
    let heard = Knobs {
        fills_resting: Some(3),
        ..Knobs::default()
    };
    let unheard = Knobs {
        fills_unheard: true,
        ..Knobs::default()
    };
    for (knobs, places) in [(heard, 3), (unheard, 4)] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, &[]).await;
        assert!(!ran.ok);
        let step = ran.step("timer-1");
        assert!(step.contains("filled: nothing more is placed"), "{step}");
        assert_eq!(venue.state().places, places, "{}", ran.printed);
        let stop = ran.step("stop");
        assert!(stop.contains("a position is left"), "{}", ran.printed);
        assert_eq!(venue.state().resting(), 0, "{}", ran.printed);
    }
}

/// The first order fills in part as it is cancelled, which every list then agrees on.
#[tokio::test]
async fn a_fill_that_a_cancel_met_ends_the_steps() {
    let knobs = Knobs {
        fills_at_cancel: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--allow-fill", "10"]).await;
    let step = ran.step("cross");
    assert!(step.contains("filled: nothing more is placed"), "{step}");
    assert_eq!(venue.state().places, 1, "{}", ran.printed);
    assert!(ran.step("stop").contains("a position is left"));
}

/// A member Monaco adds is passed over, and named once at WARN, never one that could be an id.
#[tokio::test]
async fn a_member_added_is_named_once_and_passed_over() {
    static LINES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    struct Capture;
    impl log::Log for Capture {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, record: &log::Record<'_>) {
            let line = format!("{} {}", record.level(), record.args());
            LINES.lock().unwrap().push(line);
        }
        fn flush(&self) {}
    }
    log::set_logger(&Capture).expect("no other logger in this test binary");
    log::set_max_level(log::LevelFilter::Warn);
    let knobs = Knobs {
        added_members: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let lines = LINES.lock().unwrap();
    for (name, place) in [
        ("addedLater", "the order book"),
        ("addedLater", "an order read by its id"),
        ("<a name not shown>", "an order read by its id"),
    ] {
        let said =
            format!("WARN Monaco sent a member the sample does not read, `{name}` in {place};");
        let times = lines.iter().filter(|l| l.starts_with(&said)).count();
        assert_eq!(times, 1, "{said}\n{lines:#?}");
    }
    assert!(!lines.iter().any(|l| l.contains("5a5a5a5a")), "{lines:#?}");
}

/// The trade list says what the order that takes filled, so while it is behind the stream does not:
/// both lists are timed from the answer all the same.
#[tokio::test]
async fn both_lists_behind_for_longer_than_the_wait_are_failures() {
    // Past one wait of 4 s, and past two.
    tokio::join!(both_behind(6), both_behind(10));
}

async fn both_behind(lag_s: u64) {
    let knobs = Knobs {
        lists_lag: Duration::from_secs(lag_s),
        flatten_of_three: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN reconnect"), &["--allow-fill", "10"]).await;
    assert!(ran.step("fill").contains("FAILED: "), "{}", ran.report);
    assert!(ran.step("fill").contains("flat again"), "{}", ran.report);
    for list in ["position", "trades"] {
        let (missed, longest) = ran.lag(list);
        // The order that takes and the flatten.
        assert_eq!(missed, 2, "{list}\n{}", ran.printed);
        let least = lag_s * 1_000 - 500;
        assert!(
            (least..least + 3_000).contains(&longest),
            "{list} {longest}"
        );
    }
    left_clean(&venue, &ran);
}

/// A fill never told in three waits: the step fails, and the position is the owner's to close.
#[tokio::test]
async fn fills_never_told_fail_the_step() {
    let knobs = Knobs {
        lists_lag: Duration::from_secs(60),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--allow-fill", "10", "--wait-s", "2"]).await;
    assert!(
        ran.step("fill").contains("its fills were not heard"),
        "{}",
        ran.report
    );
    for list in ["position", "trades"] {
        let (missed, longest) = ran.lag(list);
        assert_eq!(missed, 1, "{list}\n{}", ran.report);
        assert!((5_000..8_000).contains(&longest), "{list} {longest}");
    }
    assert!(
        ran.step("stop").contains("a position is left"),
        "{}",
        ran.report
    );
}

/// Before an order that is to rest the position list is read again until it is flat, for the wait;
/// one that shows a position, or cannot be read, ends the steps after it.
#[tokio::test]
async fn an_order_that_is_to_rest_waits_for_a_flat_position() {
    let run = |within, refuses, places| async move {
        let knobs = Knobs {
            positions_wrong: Some((Duration::from_secs(within), refuses)),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, &[]).await;
        assert!(!ran.ok);
        assert_eq!(venue.state().places, places, "{refuses}\n{}", ran.printed);
        assert_eq!(venue.state().resting(), 0, "{}", ran.printed);
    };
    tokio::join!(
        run(6, false, 6),
        run(6, true, 6),
        run(600, false, 4),
        run(600, true, 4)
    );
}

/// The order list cannot be read after the owner's order ended: that is said, and not that it
/// still shows the order.
#[tokio::test]
async fn an_order_list_not_read_after_the_order_by_hand_ends_the_steps() {
    let knobs = Knobs {
        hand_after: Some(4),
        orders_fail: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "20"]).await;
    let step = ran.step("timer-1");
    let said = "the open orders could not be read after the order by hand ended";
    assert!(step.contains(said), "{step}");
    assert_eq!(venue.state().places, 4, "{}", ran.printed);
}

/// Of an order whose fills are never told, only the list behind Monaco's own count is counted: the
/// position, short here, is right by it.
#[tokio::test]
async fn a_position_list_that_is_right_by_the_count_is_not_behind() {
    let knobs = Knobs {
        trades_lag: Duration::from_secs(60),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let more = ["--side", "sell", "--allow-fill", "10", "--wait-s", "2"];
    let ran = go(&venue, None, &more).await;
    assert!(venue.state().position() < Decimal::ZERO);
    assert_eq!(ran.lag("position").0, 0, "{}", ran.report);
    assert_eq!(ran.lag("trades").0, 1, "{}", ran.report);
}

/// The stream did not show the end, and sent something else that could not be read: which of the
/// two it was is not known.
#[tokio::test]
async fn an_end_that_may_have_been_the_unread_frame_is_not_known() {
    let knobs = Knobs {
        quiet_timer: true,
        watch_sent: Some("not json"),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN timer-2"), &[]).await;
    let step = ran.step("timer-1");
    let said = "whether the timer's cancel reaches the stream is not known";
    assert!(step.contains(said), "{step}");
    assert!(!step.contains("did not reach the stream"), "{step}");
}

/// How long the order list goes on showing the owner's order after its end: within the wait, past
/// it, and past the longest Monaco's lists are known to lag.
#[tokio::test]
async fn the_wait_for_the_order_by_hand_to_leave_the_list_is_its_lag() {
    tokio::join!(
        hand_listed(2, 0, 6),
        hand_listed(6, 1, 6),
        hand_listed(17, 1, 4)
    );
}

async fn hand_listed(listed_s: u64, misses: u64, places: usize) {
    let knobs = Knobs {
        hand_after: Some(4),
        hand_listed: Duration::from_secs(listed_s),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "20"]).await;
    assert_eq!(ran.ok, misses == 0, "{}\n{}", ran.printed, ran.report);
    let (missed, longest) = ran.lag("open orders");
    assert_eq!(missed, misses, "{}", ran.report);
    let least = listed_s.min(14) * 1_000 - 1_000;
    assert!(
        (least..least + 3_000).contains(&longest),
        "{listed_s} {longest}"
    );
    let step = ran.step("timer-1");
    assert_eq!(
        step.contains("still shows an order that has ended"),
        listed_s > 14,
        "{step}"
    );
    assert_eq!(venue.state().places, places, "{}", ran.printed);
}

/// The owner's order filled before any list showed it: the position says so.
#[tokio::test]
async fn a_position_from_an_order_never_listed_ends_the_steps() {
    let knobs = Knobs {
        hand_after: Some(4),
        hand_fills: true,
        hand_never_listed: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "10"]).await;
    let step = ran.step("timer-2");
    assert!(
        step.contains("the position list shows a position"),
        "{step}"
    );
    assert_eq!(venue.state().places, 4, "{}", ran.printed);
}

/// Only a cancel for the timer's reason is the timer's, and only a status Monaco documents an end.
#[test]
fn how_an_order_ended_is_read_from_what_monaco_documents() {
    let stands = |status: &str, reason: Option<&str>| reads::Stands {
        filled: 0,
        status: status.to_owned(),
        reason: reason.map(str::to_owned),
    };
    for (status, reason, ended, by_timer) in [
        ("CANCELLED", Some("CANCEL_ALL_AFTER"), true, true),
        ("CANCELLED", Some("USER_REQUESTED"), true, false),
        ("CANCELLED", None, true, false),
        ("FILLED", Some("CANCEL_ALL_AFTER"), true, false),
        ("SUBMITTED", None, false, false),
        ("A_STATUS_NOT_KNOWN", None, false, false),
    ] {
        let stands = stands(status, reason);
        assert_eq!(
            (stands.ended(), stands.by_timer()),
            (ended, by_timer),
            "{stands:?}"
        );
    }
}

#[tokio::test]
async fn an_order_placed_by_hand_is_watched_and_the_run_goes_on() {
    let knobs = Knobs {
        hand_end_lag: Duration::from_secs(1),
        // After the resting order, the refused one, the reconnect's and the first timer's.
        hand_after: Some(4),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--by-hand", "20"]).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let step = ran.step("timer-1");
    assert!(
        step.contains("the order placed by hand was cancelled by the timer too"),
        "{step}"
    );
    left_clean(&venue, &ran);
}

#[tokio::test]
async fn a_market_that_is_not_empty_is_left_alone() {
    let knobs = Knobs {
        order_before: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok);
    assert!(
        ran.step("sign-in").contains("the market is not empty"),
        "{}",
        ran.report
    );
    let state = venue.state();
    assert_eq!((state.places, state.set, state.resting()), (0, 0, 1));
}

#[tokio::test]
async fn a_text_the_wallet_must_not_sign_is_described_and_not_shown() {
    let knobs = Knobs {
        shouted_key: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &[]).await;
    assert!(!ran.ok);
    let step = ran.step("sign-in");
    assert!(step.contains("IS NOT as the adapter requires"), "{step}");
    assert!(step.contains("OtherCase"), "{step}");
    assert!(step.contains("Wallet, Session key, Nonce"), "{step}");
    assert_eq!(venue.state().places, 0);
}

#[tokio::test]
async fn a_session_key_refused_the_second_time_is_a_finding() {
    let knobs = Knobs {
        same_keys_refused: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN arm"), &[]).await;
    let step = ran.step("key-again");
    assert!(step.contains("were not registered again"), "{step}");
    assert!(step.contains("409"), "{step}");
}

/// The keys registered again are those of the sign-in that passed, not of one that failed first.
#[tokio::test]
async fn the_keys_registered_again_are_those_the_session_had() {
    let knobs = Knobs {
        first_challenge_fails: true,
        same_keys_refused: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, Some("BEGIN arm"), &[]).await;
    let step = ran.step("key-again");
    assert!(step.contains("were not registered again"), "{step}");
    assert!(venue.state().keys.values().any(|times| *times == 2));
}

/// A list that does not hold the whole account is no reading of it: nothing is set or placed.
#[tokio::test]
async fn a_list_that_is_not_whole_is_not_taken_for_an_empty_market() {
    let short = Knobs {
        short_orders: true,
        ..Knobs::default()
    };
    let second = Knobs {
        second_positions: true,
        ..Knobs::default()
    };
    let unnamed = Knobs {
        unnamed_position: true,
        ..Knobs::default()
    };
    let capped = Knobs {
        capped_orders: true,
        ..Knobs::default()
    };
    for (knobs, why) in [
        (short, "it does not list them all"),
        (capped, "it does not list them all"),
        (second, "a second list beside them"),
        (unnamed, "a row names no market"),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, &[]).await;
        assert!(ran.step("sign-in").contains(why), "{}", ran.report);
        let state = venue.state();
        assert_eq!((state.places, state.set), (0, 0));
    }
}

/// The caps are the owner's in USD: a price that rose since they were read in lots is judged too.
#[tokio::test]
async fn an_order_beyond_a_cap_at_the_price_now_is_not_sent() {
    // Either cap alone, then an order whose own price is far below the ask, judged at the ask.
    for (places, step, resting, inventory) in [
        (1, "cross", "200", "1000"),
        (1, "cross", "1000", "200"),
        (2, "reconnect", "200", "200"),
    ] {
        let knobs = Knobs {
            ask_after: Some((places, "150000.00")),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let caps = [
            "--resting-cap-usd",
            resting,
            "--inventory-cap-usd",
            inventory,
        ];
        let ran = go(&venue, None, &caps).await;
        let said = ran.step(step);
        assert!(said.contains("beyond a cap"), "{said}");
        left_clean(&venue, &ran);
        assert_eq!(venue.state().places, places);
    }
}

/// Every refusal here comes before a directory, a line or a connection.
#[tokio::test]
async fn an_origin_that_is_not_the_testnets_is_refused_before_anything_connects() {
    let venue = Venue::start(Knobs::default()).await;
    let (rest, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
    for (rest, ws) in [
        ("https://api.monaco.xyz", "wss://ws.monaco.xyz"),
        ("https://api.monaco.xyz", ws.as_str()),
        (rest.as_str(), "wss://ws.monaco.xyz"),
    ] {
        let dir = Dir::new();
        let opts = options(line(&dir, rest, ws, &[]));
        let text = Rc::new(RefCell::new(String::new()));
        let out = Rc::new(RefCell::new(Terminal {
            text: Rc::clone(&text),
            at: None,
            pressed: Rc::default(),
            leases: PathBuf::new(),
            label: "",
            held: Rc::default(),
            resting: Box::new(|| 0),
        }));
        let refused = run::run(&opts, &environment, out, std::future::pending()).await;
        let refused = refused.expect_err("an origin of mainnet's");
        assert!(refused.contains("monaco."), "{refused}");
        assert_eq!(*text.borrow(), "");
        assert!(!dir.0.join("evidence").exists());
    }
    assert!(venue.stub.http_requests().is_empty());
    assert!(venue.stub.connections().is_empty());
}

/// The whole run as the owner makes it on production: under the adapter's `production_probe`, each
/// order of the pair's smallest size, its leases and its words its own.
#[tokio::test]
async fn a_production_run_is_whole_and_says_the_money_is_real() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, &["--production", "--allow-fill", "10"]).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    {
        let state = venue.state();
        let smallest: Decimal = "0.0001".parse().unwrap();
        assert!(state.places > 6 && state.orders.iter().all(|o| o.qty == smallest));
    }
    // Before anything else is said, and the caps on the terminal alone.
    let mut said = ran.printed.lines();
    let first = said.next().expect("a line");
    assert!(first.starts_with("PRODUCTION"), "{first}");
    let caps = said.next().expect("a line");
    assert!(caps.contains("REAL MONEY") && caps.contains("200 USD"));
    assert!(!ran.report.contains("USD "), "{}", ran.report);
    let head = "Monaco's PRODUCTION, real money";
    assert!(ran.report.contains(head), "{}", ran.report);
    assert!(!ran.report.contains("testnet;"));

    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, Some("BEGIN arm"), &[]).await;
    assert!(ran.report.contains("Monaco's testnet"), "{}", ran.report);
    assert!(!ran.printed.contains("REAL MONEY") && !ran.report.contains("PRODUCTION"));
}

/// With the flag the defaults are production's, and without it the testnet's.
#[test]
fn the_flag_chooses_the_origins_and_the_lease_directory() {
    let dir = Dir::new();
    let parsed = |more: &[&str]| {
        let mut line = line(&dir, "", "", more);
        for flag in ["--rest-url", "--ws-url", "--lease-dir"] {
            let at = line.iter().position(|a| a == flag).expect("a flag");
            line.drain(at..=at + 1);
        }
        options(line)
    };
    for (more, rest, ws, leases) in [
        (
            &["--production"][..],
            "https://apimonaco.xyz",
            "wss://ws.apimonaco.xyz",
            "monaco_production",
        ),
        (
            &[],
            "https://staging.apimonaco.xyz",
            "wss://ws-staging.apimonaco.xyz",
            "monaco_testnet",
        ),
    ] {
        let opts = parsed(more);
        assert_eq!((opts.rest_url.as_str(), opts.ws_url.as_str()), (rest, ws));
        assert!(opts.lease_dir.ends_with(leases), "{:?}", opts.lease_dir);
        assert_eq!(opts.production, !more.is_empty());
    }
    assert!(args::USAGE.contains("THE MONEY IS REAL"));
}

/// A size of the testnet's is refused once the pair is read: nothing signs in and nothing is placed.
#[tokio::test]
async fn a_production_size_that_is_not_the_smallest_is_refused() {
    for size in ["0.0002", "0.0015", "0.00005"] {
        let venue = Venue::start(Knobs::default()).await;
        let dir = Dir::new();
        let (rest, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
        let mut line = line(&dir, &rest, &ws, &["--production"]);
        let at = line.iter().position(|a| a == "--size").expect("a flag");
        line[at + 1] = size.to_owned();
        let out = Rc::new(RefCell::new(Vec::new()));
        let refused = run::run(&options(line), &environment, out, std::future::pending()).await;
        let refused = refused.expect_err("a size that is not the smallest");
        assert!(refused.contains("--size"), "{refused}");
        assert!(!refused.contains(size), "{refused}");
        let state = venue.state();
        assert_eq!((state.places, state.set, state.keys.len()), (0, 0, 0));
        assert!(venue.stub.connections().is_empty());
    }
}

/// Each network's origins are refused under the other's flag, before anything connects.
#[tokio::test]
async fn an_origin_of_the_other_network_is_refused() {
    let test = (args::TESTNET_REST, args::TESTNET_WS);
    let production = (args::PRODUCTION_REST, args::PRODUCTION_WS);
    for (more, (rest, ws)) in [
        (&["--production"][..], test),
        (&["--production"], (production.0, test.1)),
        (&["--production"], (test.0, production.1)),
        (&[], production),
        (&[], (test.0, production.1)),
    ] {
        let dir = Dir::new();
        let opts = options(line(&dir, rest, ws, more));
        let out = Rc::new(RefCell::new(Vec::new()));
        let refused = run::run(&opts, &environment, Rc::clone(&out) as _, async {}).await;
        let refused = refused.expect_err("the other network's");
        assert!(refused.contains("monaco."), "{refused}");
        assert!(out.borrow().is_empty() && !dir.0.join("evidence").exists());
    }
}

/// The market is seeded only once the position read flat just before: at the first session, and at
/// the one after a restart, whose resting order Stop then cancels on a market never seeded.
#[tokio::test]
async fn a_position_found_before_a_seed_stops_the_run() {
    let at_first: fn(&venue::State) -> bool = |state| state.set > 0;
    let at_restart: fn(&venue::State) -> bool = |state| state.places >= 6;
    for (once, step, places) in [(at_first, "arm", 0), (at_restart, "restart", 6)] {
        let knobs = Knobs {
            position_once: Some(once),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, &["--production"]).await;
        assert!(!ran.ok);
        let said = ran.step(step);
        assert!(said.contains("shows a position"), "{said}\n{}", ran.printed);
        assert_eq!(venue.state().places, places, "{}", ran.printed);
        assert_eq!(venue.state().resting(), 0, "{}", ran.printed);
    }
}

/// After a restart that failed with its order resting, Stop cancels that order itself, soon, and
/// waits for nothing it does not need: not a reading of the position, a refresh of the sample's own
/// session or a seed. The timer, which the run is there to measure, is not what ends it.
async fn stop_cancels_at_once(knobs: Knobs) {
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, &["--production", "--timer-s", "12"]).await;
    assert!(!ran.ok, "{}", ran.printed);
    assert!(ran.printed.contains("FAILED restart"), "{}", ran.printed);
    let state = venue.state();
    assert_eq!(state.places, 6, "{}", ran.printed);
    let last = state.orders.last().expect("the restart's order");
    assert_eq!(last.reason, Some("USER_REQUESTED"), "{}", ran.printed);
    // One reading of the position may wait `--wait-s` before Stop, and none after it began.
    let rested = last.ended.expect("its end") - last.placed;
    assert!(rested < Duration::from_secs(8), "{rested:?}");
}

#[tokio::test]
async fn stop_cancels_where_a_position_is_shown() {
    let shown = Knobs {
        position_once: Some(|state| state.places >= 6),
        ..Knobs::default()
    };
    stop_cancels_at_once(shown).await;
}

#[tokio::test]
async fn stop_cancels_where_the_samples_session_is_not_refreshed() {
    let refused = Knobs {
        refreshes_fail: Some((6, 9)),
        ..Knobs::default()
    };
    stop_cancels_at_once(refused).await;
}

/// The restart's session never came up, so Stop opens another, which cancels before all else.
#[tokio::test]
async fn stop_cancels_on_a_session_it_had_to_open() {
    let late = Knobs {
        timer_fails: Some((6, Duration::from_millis(4_500))),
        position_once: Some(|state| state.places >= 6),
        ..Knobs::default()
    };
    stop_cancels_at_once(late).await;
}

/// The order's fill is heard while the position list is still behind: the flat seed is refused.
#[tokio::test]
async fn stop_cancels_where_a_fill_moved_the_market_before_its_seed() {
    let moved = Knobs {
        fills_resting: Some(6),
        positions_lag: Duration::from_secs(3),
        ..Knobs::default()
    };
    stop_cancels_at_once(moved).await;
}

/// On production the registry arms no seed but a flat one, which a testnet run's would.
#[test]
fn a_production_registry_is_a_probes_and_never_a_testnet_runs() {
    let start = |production, held| {
        let reg = Registry::with_caps(PreTradeCaps::new());
        let mut reg = run::declared(reg, production);
        reg.seed_position(testnet::INST, SignedLots(held)).unwrap();
        reg.start(testnet::INST, Leases::default()).unwrap_err()
    };
    assert!(matches!(start(true, 5), ArmRefusal::SeededByHand { .. }));
    // Refused only for the leases this test does not give.
    for reached in [start(true, 0), start(false, 5)] {
        assert!(
            !matches!(reached, ArmRefusal::SeededByHand { .. }),
            "{reached:?}"
        );
    }
}

/// However an origin is spelled, the first line names whose it is.
#[test]
fn an_origin_spelled_otherwise_is_still_named_for_what_it_is() {
    let dir = Dir::new();
    let named = |rest: &str, more: &[&str]| {
        run::whose(&options(line(&dir, rest, "wss://ws.apimonaco.xyz", more)))
    };
    for rest in ["https://apimonaco.xyz/", "https://APIMONACO.xyz:443"] {
        assert_eq!(named(rest, &["--production"]), "Monaco's production");
    }
    let test = "https://staging.apimonaco.xyz:443/";
    assert_eq!(named(test, &[]), "Monaco's testnet");
    for rest in ["http://127.0.0.1:1", "http://[::1]:1", "https://localhost"] {
        assert!(named(rest, &["--production"]).contains("stub"), "{rest}");
    }
}

/// Refused for where it runs, whatever it asked, the run places nothing more and signs in no more.
#[tokio::test]
async fn a_region_refusal_ends_the_run() {
    let place = |n| Knobs {
        region_from: Some(n),
        ..Knobs::default()
    };
    let timer = |n| Knobs {
        region_timer: Some(n),
        ..Knobs::default()
    };
    for (knobs, places) in [(place(1), 1), (place(2), 2), (timer(0), 0), (timer(3), 3)] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, &["--production"]).await;
        assert!(!ran.ok, "{}", ran.printed);
        assert_eq!(venue.state().places, places, "{}", ran.printed);
        assert_eq!(venue.state().resting(), 0, "{}", ran.printed);
        assert!(ran.report.contains("(451)"), "{}", ran.report);
        // The step that goes on past a refusal ends for it, before it asks for another place.
        let mut lines = ran.printed.lines();
        let ended = lines.any(|l| l.starts_with("FAILED") && l.contains("(451)"));
        assert!(ended || places != 2, "{}", ran.printed);
        assert!(!ran.printed.contains("BEGIN timer-1"), "{}", ran.printed);
        assert!(!ran.printed.contains("registered again"), "{}", ran.printed);
    }
}

#[tokio::test]
async fn a_variable_not_set_is_named_and_nothing_connects() {
    let venue = Venue::start(Knobs::default()).await;
    for missing in [WALLET_VAR, SEED_VAR, OWNER_VAR, CLIENT_VAR] {
        let dir = Dir::new();
        let opts = options(line(
            &dir,
            &venue.stub.http_url(""),
            &venue.stub.ws_url(""),
            &[],
        ));
        let out = Rc::new(RefCell::new(Vec::new()));
        let lookup = |var: &str| environment(var).filter(|_| var != missing);
        let refused = run::run(&opts, &lookup, out, std::future::pending()).await;
        let refused = refused.expect_err("a variable is missing");
        assert!(refused.starts_with(missing), "{refused}");
    }
    assert!(venue.stub.http_requests().is_empty());
}

#[test]
fn the_text_is_judged_by_how_the_key_stands_in_it() {
    let key = derived_key();
    let read = |text: String| ChallengeText::read(&text, &key);
    let good = read(format!("Hello.\n\nSession key: {key}\nNonce: 1"));
    assert!(good.fits());
    let names = [
        None,
        None,
        Some("Session key".to_owned()),
        Some("Nonce".to_owned()),
    ];
    assert_eq!(good.lines, names);
    for (text, found) in [
        (format!("key {key}0"), KeyIn::BesideHex),
        (format!("key a{key}"), KeyIn::BesideHex),
        (format!("key {}", key.to_uppercase()), KeyIn::OtherCase),
        ("no key".to_owned(), KeyIn::Absent),
    ] {
        let read = read(text);
        assert_eq!(read.key, found);
        assert!(!read.fits());
    }
    // Beside one that stands in a longer run, one alone is enough, as the adapter reads it.
    assert_eq!(read(format!("{key}0 {key}")).key, KeyIn::Alone);
    assert!(!read(format!("{key} {}", " ".repeat(4_096))).fits());
    // A line's name is a few plain words, never what an id or a sentence could be.
    let odd = read(format!(
        "0xabc12: x\nabcdefabcdefabcdef: y\na b c d e: z\n{key}"
    ));
    assert_eq!(odd.lines, [None, None, None, None]);
}

#[test]
fn the_command_line_is_refused_by_name_and_never_by_value() {
    let dir = Dir::new();
    let whole = || line(&dir, "http://127.0.0.1:1", "ws://127.0.0.1:1", &[]);
    options(whole());
    // Each required flag left out is named.
    for flag in [
        "--sole-trader",
        "--namespace",
        "--symbol",
        "--side",
        "--size",
        "--away-bps",
        "--resting-cap-usd",
        "--inventory-cap-usd",
        "--leverage",
        "--margin-mode",
        "--timer-s",
        "--duration-s",
        "--evidence-dir",
    ] {
        let mut without = whole();
        let at = without.iter().position(|a| a == flag).expect("a flag");
        let values = usize::from(flag != "--sole-trader");
        without.drain(at..=at + values);
        let refused = args::parse(without).expect_err(flag);
        assert!(refused.contains(flag), "{flag}: {refused}");
    }
    // A value out of range or of the wrong shape is refused, and not shown.
    for (flag, value) in [
        ("--namespace", "0"),
        ("--symbol", "BTC-USDC"),
        ("--side", "long"),
        ("--size", "-1"),
        ("--away-bps", "99"),
        ("--resting-cap-usd", "0"),
        ("--margin-mode", "both"),
        ("--timer-s", "4"),
        ("--timer-s", "901"),
        ("--duration-s", "29"),
        ("--allow-fill", "101"),
        ("--by-hand", "9"),
        ("--wait-s", "0"),
        ("--evidence-dir", "here"),
        ("--socks5", "nowhere"),
    ] {
        let mut with = whole();
        with.extend([flag.to_owned(), value.to_owned()]);
        let refused = args::parse(with).expect_err(flag);
        assert!(refused.contains(flag), "{flag}: {refused}");
        let told = refused.replace(flag, "");
        assert!(value.len() < 4 || !told.contains(value), "{refused}");
    }
    let mut odd = whole();
    odd.push("deadbeef".repeat(8));
    let refused = args::parse(odd).expect_err("not a flag");
    assert!(!refused.contains("deadbeef"), "{refused}");
    let help = args::parse(["--help".to_owned()]);
    assert_eq!(help, Ok(Parsed::Help));
    assert!(args::USAGE.contains("THE TIMER CANCELS EVERYTHING ON THE MARKET"));
}
