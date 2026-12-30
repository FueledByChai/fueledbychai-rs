//! FBC-pwzb's done line: grvt_session's program run whole, offline, against grvt_production's model of GRVT on
//! the conformance kit's stub ([`venue`]), with the synthetic key of `fixtures/grvt/signing/`. Every origin is
//! a loopback one: [`go`] asserts it before each run. The clock is paused.

#[path = "../examples/grvt_session/args.rs"]
mod args;
#[allow(dead_code)]
#[path = "../src/auth_grvt.rs"]
mod auth_grvt;
use fbc_live::link;
#[path = "grvt_production/common.rs"]
mod common;
#[allow(dead_code)]
#[path = "../examples/md_watch/counting.rs"]
mod counting;
#[allow(dead_code)]
#[path = "../examples/md_watch/grvt.rs"]
mod grvt;
#[allow(dead_code)]
#[path = "../src/grvt_samples.rs"]
mod grvt_samples;
#[allow(dead_code)]
#[path = "../examples/md_watch/read.rs"]
mod read;
#[allow(dead_code)]
#[path = "../examples/grvt_production/reads.rs"]
mod reads;
#[allow(dead_code)]
#[path = "../examples/monaco_testnet/report.rs"]
mod report;
#[path = "../examples/grvt_session/run.rs"]
mod run;
#[path = "../examples/grvt_session/session.rs"]
mod session;
#[allow(dead_code)]
#[path = "../src/testnet.rs"]
mod testnet;
#[path = "../src/unread.rs"]
mod unread;
#[allow(dead_code)]
#[path = "grvt_production/venue.rs"]
mod venue;
mod watch {
    pub use crate::testnet::wall_now as now;
}

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use args::{Options, Parsed};
use auth_grvt::{KEY_VAR, SIGNING_VAR, SUB_VAR};
use common::{Dir, Terminal, client_id, environment, journal_is_clean, no_secret, without_times};
use rust_decimal::Decimal;
use tokio::sync::Notify;
use venue::{Goes, Knobs, Login, Model, Place, Timer, Venue, dec};

/// The flags of a run, but for its directories and its origins.
const FLAGS: &str = "--production --sole-trader --namespace 7 --symbol BTC_USDT_Perp --size 0.004 \
     --resting-cap-usd 911.37 --inventory-cap-usd 733.91 --away-bps 50 --requote-bps 10 \
     --timer-s 60 --duration-s 90";

/// The whole command line of a run in `dir` against `http` and `ws`, with `more` in place of the flags of the
/// same name.
fn line(dir: &Dir, (http, ws): (&str, &str), more: &str) -> Vec<String> {
    let given: Vec<&str> = more.split_whitespace().collect();
    let mut line = Vec::new();
    let mut fixed = FLAGS.split_whitespace().peekable();
    while let Some(flag) = fixed.next() {
        let value = fixed.next_if(|value| !value.starts_with("--"));
        if !given.contains(&flag) {
            line.push(flag.to_owned());
            line.extend(value.map(str::to_owned));
        }
    }
    line.extend(given.into_iter().map(str::to_owned));
    let at = |name: &str| dir.0.join(name).display().to_string();
    for (flag, value) in [
        ("--evidence-dir", at("evidence")),
        ("--lease-dir", at("leases")),
        ("--data-rest-url", http.to_owned()),
        ("--data-ws-url", ws.to_owned()),
        ("--edge-url", http.to_owned()),
        ("--trade-url", ws.to_owned()),
    ] {
        line.extend([flag.to_owned(), value]);
    }
    line
}

fn options(line: Vec<String>) -> Options {
    match args::parse(line) {
        Ok(Parsed::Run(opts)) => *opts,
        other => panic!("{other:?}"),
    }
}

/// A run that ended: whether it was ok, its report and what it printed.
struct Ran {
    ok: bool,
    report: String,
    printed: String,
}

impl Ran {
    /// The report says `said`, somewhere.
    fn says(&self, said: &str) {
        let report = &self.report;
        assert!(report.contains(said), "{said}\n{report}\n{}", self.printed);
    }

    /// The session Stopped early for `why`.
    fn stopped_for(&self, why: &str) {
        assert!(!self.ok, "{}", self.printed);
        self.says(&format!("**the steps ended early: {why}"));
    }

    /// What is left for the owner, as the report lists it.
    fn owner(&self) -> &str {
        let left = self.report.split_once("## Left for the owner\n");
        left.expect("a part").1
    }
}

/// Runs the program against `venue`, pressing Ctrl-C once `press` was printed, and checks what holds of every
/// run: no secret and no number of the owner's in what it writes, no order sent twice, and never more than one
/// order a side.
async fn go(venue: &Venue, press: Option<&'static str>, more: &str) -> Ran {
    go_in(&Dir::new(), venue, press, more).await
}

async fn go_in(dir: &Dir, venue: &Venue, press: Option<&'static str>, more: &str) -> Ran {
    let (http, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
    for origin in [&http, &ws] {
        let (_, host) = origin.split_once("://").expect("an origin");
        assert!(host.starts_with("127.0.0.1:"), "{origin}");
    }
    let opts = options(line(dir, (&http, &ws), more));
    assert!(!opts.production());
    let (text, pressed) = (Rc::<RefCell<String>>::default(), Rc::new(Notify::new()));
    let out = Rc::new(RefCell::new(Terminal {
        text: Rc::clone(&text),
        press,
        pressed: Rc::clone(&pressed),
    }));
    let interrupt = async move { pressed.notified().await };
    let ran = run::run(&opts, &environment, out, venue.wall(), interrupt);
    let ran = tokio::time::timeout(Duration::from_secs(3_600), ran).await;
    let printed = text.borrow().clone();
    let outcome = ran
        .unwrap_or_else(|_| panic!("the run did not end:\n{printed}"))
        .unwrap_or_else(|e| panic!("refused: {e}\n{printed}"));
    let evidence = dir.0.join("evidence");
    let report = std::fs::read_to_string(evidence.join("report.md")).expect("a report");
    no_secret("the terminal", &printed);
    no_secret("report.md", &report);
    no_number(&report, venue);
    journal_is_clean(&evidence.join("journal"));
    let failures = venue.stub.failures();
    assert!(failures.is_empty(), "{failures:?}\n{printed}");
    let state = venue.state();
    let mut ids: Vec<String> = state.places.iter().map(client_id).collect();
    let sent = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), sent, "{printed}");
    assert!(
        state.most_at_once() <= 2 + usize::from(state.strange()),
        "{printed}"
    );
    Ran {
        ok: outcome.ok,
        report,
        printed,
    }
}

/// No size, cap, price or order's id of the run is in its report.
fn no_number(report: &str, venue: &Venue) {
    let text = &without_times(report);
    let mut told: Vec<String> = [
        "911.37", "733.91", "20936", "0x0d0e", "made up", "6200", "0.004",
    ]
    .map(str::to_owned)
    .to_vec();
    for place in &venue.state().places {
        told.push(client_id(place));
        let price = &place["params"]["order"]["legs"][0]["limit_price"];
        told.push(price.as_str().expect("a price").to_owned());
    }
    for value in told {
        assert!(!text.contains(&value), "the report holds {value}:\n{text}");
    }
}

/// Nothing rests at GRVT, as a reading made after the last change showed the run.
fn left_none(venue: &Venue, ran: &Ran) {
    let state = venue.state();
    assert_eq!(state.resting(), 0, "{}", ran.printed);
    let (at, rows) = state.open_reads.last().expect("a reading");
    assert_eq!(*rows, 0, "{}", ran.printed);
    assert!(*at > state.last_change(), "{}", ran.printed);
    ran.says("read after it: every order of the session ended, and no order is open");
}

fn is_buy(place: &serde_json::Value) -> bool {
    place["params"]["order"]["legs"][0]["is_buying_asset"] == true
}

// -- the command line

#[test]
fn every_flag_is_required_by_name() {
    let dir = Dir::new();
    let whole = line(&dir, ("http://127.0.0.1:1", "ws://127.0.0.1:1"), "");
    options(whole.clone());
    let named: Vec<&String> = whole
        .iter()
        .filter(|flag| flag.starts_with("--"))
        .filter(|flag| !flag.ends_with("-url") && *flag != "--lease-dir")
        .collect();
    assert_eq!(named.len(), 12, "{named:?}");
    for var in [KEY_VAR, SIGNING_VAR, SUB_VAR] {
        assert!(args::USAGE.contains(var), "{var}");
    }
    for flag in named {
        assert!(args::USAGE.contains(&format!("\n  {flag} ")), "{flag}");
        let at = whole.iter().position(|f| f == flag).expect("there");
        let mut less = whole.clone();
        let value = less.get(at + 1).is_some_and(|v| !v.starts_with("--"));
        less.drain(at..=at + usize::from(value));
        let refused = args::parse(less).expect_err(flag);
        assert!(
            refused.starts_with(&format!("{flag} is required")),
            "{refused}"
        );
    }
    assert_eq!(args::parse(["--help".to_owned()]), Ok(Parsed::Help));
}

#[test]
fn a_flag_out_of_its_bounds_is_refused_by_name_and_shows_no_value() {
    let dir = Dir::new();
    let local = ("http://127.0.0.1:1", "ws://127.0.0.1:1");
    for (more, flag) in [
        ("--away-bps 19", "--away-bps"),
        ("--requote-bps 0", "--requote-bps"),
        ("--requote-bps 50", "--requote-bps"),
        ("--timer-s 59", "--timer-s"),
        ("--timer-s 301", "--timer-s"),
        ("--duration-s 3601", "--duration-s"),
        ("--size -1", "--size"),
        ("--resting-cap-usd 0", "--resting-cap-usd"),
        ("--inventory-cap-usd 0", "--inventory-cap-usd"),
        ("--symbol BTC-USDT", "--symbol"),
        ("--socks5 127.0.0.1:1080", "--socks5"),
    ] {
        let refused = args::parse(line(&dir, local, more)).expect_err(more);
        assert!(refused.contains(flag), "{more}: {refused}");
    }
    let secret = "a9853622d6cf4adf2c6d208c3f41f250";
    for (pasted, said) in [(secret, "argument 1: not a flag"), ("--sizes", "--sizes")] {
        let refused = args::parse([pasted.to_owned()]).expect_err("no flag");
        assert!(!refused.contains(secret), "{refused}");
        assert!(refused.contains(said), "{refused}");
    }
}

/// Refused before anything is written or connects: an origin the adapter does not admit, and a variable not
/// set.
#[tokio::test(start_paused = true)]
async fn an_origin_or_a_missing_credential_is_refused_before_anything() {
    let venue = Venue::start(Knobs::default()).await;
    let (http, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
    let refused = async |change: Option<(&str, &str)>, missing: Option<&'static str>| {
        let dir = Dir::new();
        let mut line = line(&dir, (&http, &ws), "");
        if let Some((flag, value)) = change {
            let at = line.iter().position(|f| f == flag).expect("there");
            line[at + 1] = value.to_owned();
        }
        let lookup = move |var: &str| environment(var).filter(|_| Some(var) != missing);
        let out = Rc::new(RefCell::new(Vec::new()));
        let never = std::future::pending::<()>();
        let ran = run::run(&options(line), &lookup, out, venue.wall(), never).await;
        assert!(!dir.0.join("evidence").exists());
        ran.expect_err("refused")
    };
    for (flag, value) in [
        ("--trade-url", args::TRADE),
        ("--edge-url", args::EDGE),
        ("--trade-url", "wss://trades.testnet.grvt.io"),
    ] {
        let why = refused(Some((flag, value)), None).await;
        assert!(why.contains("grvt."), "{flag}: {why}");
    }
    for var in [KEY_VAR, SIGNING_VAR, SUB_VAR] {
        let why = refused(None, Some(var)).await;
        assert!(why.starts_with(&format!("{var} is not set")), "{why}");
    }
    assert!(venue.stub.connections().is_empty());
    assert!(venue.stub.http_requests().is_empty());
}

// -- before the session

#[tokio::test(start_paused = true)]
async fn a_sub_account_that_is_not_empty_opens_no_session() {
    for (theirs, said) in [
        ((true, false), "1 open order and 0 positions"),
        ((false, true), "0 open orders and 1 position"),
    ] {
        let venue = Venue::start(Knobs {
            theirs,
            ..Knobs::default()
        })
        .await;
        let ran = go(&venue, None, "").await;
        ran.stopped_for("the sub-account is not empty");
        ran.says(said);
        let state = venue.state();
        assert!(state.refreshes.is_empty() && state.places.is_empty());
        assert_eq!(state.logins, 1);
    }
}

/// A size that a cap or GRVT's smallest order value does not admit opens no session.
#[tokio::test(start_paused = true)]
async fn a_size_that_does_not_fit_opens_no_session() {
    for (more, why) in [
        ("--resting-cap-usd 200", "past your resting cap"),
        ("--inventory-cap-usd 200", "pass your inventory cap"),
        (
            "--size 0.002 --away-bps 2000",
            "under GRVT's smallest order value",
        ),
    ] {
        let venue = Venue::start(Knobs::default()).await;
        let ran = go(&venue, None, more).await;
        ran.stopped_for("--size: at the touch now no Buy");
        ran.says(why);
        assert!(venue.state().refreshes.is_empty());
    }
}

// -- the session

/// A whole session: both sides rest behind the touch, are placed again as it moves, and Stop leaves none.
#[tokio::test(start_paused = true)]
async fn it_quotes_both_sides_and_stop_leaves_no_order() {
    let venue = Venue::start(Knobs {
        moves: Some((2, dec("1.01"))),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    ran.says("--duration-s has passed");
    ran.says("the market's position is flat");
    assert_eq!(ran.owner().trim(), "", "{}", ran.report);
    let state = venue.state();
    let sides: Vec<bool> = state.places.iter().map(is_buy).collect();
    assert_eq!(sides, [true, false, true, false], "{}", ran.printed);
    for (place, px) in state
        .places
        .iter()
        .zip(["61690.0", "62310.2", "62307.0", "62933.2"])
    {
        let order = &place["params"]["order"];
        assert_eq!(order["post_only"], true);
        assert_eq!(order["reduce_only"], false);
        let price = order["legs"][0]["limit_price"].as_str().expect("a price");
        assert_eq!(dec(price), dec(px), "{}", ran.printed);
    }
    // The timer was set all along, and compared readings agreed.
    assert!(state.refreshes.len() >= 6, "{}", state.refreshes.len());
    assert!(state.position_reads.len() >= 5);
}

/// The touch jumps through an order on its way: GRVT refuses it as post-only, and it is placed again.
#[tokio::test(start_paused = true)]
async fn an_order_that_would_cross_is_placed_again_behind_the_next_touch() {
    let venue = Venue::start(Knobs {
        moves: Some((1, dec("1.01"))),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    let refused = "NOTE an order was refused: PostOnlyWouldCross";
    assert!(ran.printed.contains(refused), "{}", ran.printed);
    assert_eq!(venue.state().places.len(), 4, "{}", ran.printed);
}

/// A fill moves the position, the readings follow it, the side that would pass the cap is left out, and the
/// position is the owner's.
#[tokio::test(start_paused = true)]
async fn a_fill_is_counted_and_its_position_left_to_the_owner() {
    let venue = Venue::start(Knobs {
        places: vec![(1, Place::Trades(Decimal::ONE, Duration::from_secs(5)))],
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "--inventory-cap-usd 400").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    assert_eq!(venue.state().position(), dec("0.004"));
    ran.says("1 fill came");
    assert!(ran.owner().contains("a position on BTC_USDT_Perp is left"));
    assert!(ran.printed.contains("no Buy: a fill of it would pass"));
    let buys = venue.state().places.iter().filter(|p| is_buy(p)).count();
    assert_eq!(buys, 1, "{}", ran.printed);
}

/// Part of an order fills: what is left of it rests on, and the position is the part.
#[tokio::test(start_paused = true)]
async fn a_part_filled_leaves_the_rest_until_stop() {
    let venue = Venue::start(Knobs {
        places: vec![(2, Place::Trades(dec("0.5"), Duration::from_secs(5)))],
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    assert_eq!(venue.state().position(), dec("-0.002"));
}

/// The done line's third: a position that disagrees is read once more, and then the session Stops, placing
/// nothing from the first reading on.
#[tokio::test(start_paused = true)]
async fn a_position_that_disagrees_twice_stops_the_session() {
    let venue = Venue::start(Knobs {
        misstates: Some((2, usize::MAX)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    ran.stopped_for("GRVT's position differs from the one the fills add up to");
    left_none(&venue, &ran);
    assert!(ran.owner().contains("a position on BTC_USDT_Perp is left"));
    let state = venue.state();
    assert_eq!(state.places.len(), 2, "{}", ran.printed);
    // The sub-account's first, the one while the first orders rested or before, the disagreeing pair 10 s
    // apart, and Stop's pair.
    let reads = &state.position_reads;
    let pair = &reads[reads.len() - 4..];
    let apart = pair[1] - pair[0];
    assert!(
        (Duration::from_secs(10)..Duration::from_secs(13)).contains(&apart),
        "{apart:?}"
    );
    let stopped = state.open_reads.last().expect("a reading").0;
    assert!(pair[1] < stopped && stopped < pair[2]);
}

/// One reading that disagrees and then agrees holds the orders back, and the session goes on.
#[tokio::test(start_paused = true)]
async fn a_position_that_agrees_when_read_again_goes_on() {
    let venue = Venue::start(Knobs {
        misstates: Some((2, 1)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    ran.says("| 0 | 10000 ms |");
    left_none(&venue, &ran);
}

/// The order-entry connection is lost: on the next one every order of the one before is cancelled, or was as it
/// dropped, before anything is placed.
#[tokio::test(start_paused = true)]
async fn a_lost_connection_is_cleared_before_it_quotes_again() {
    for cancels_on_drop in [None, Some("CANCEL_ON_DISCONNECT")] {
        let venue = Venue::start(Knobs {
            loses: Some((1, 2)),
            cancels_on_drop,
            ..Knobs::default()
        })
        .await;
        let ran = go(&venue, None, "").await;
        assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
        left_none(&venue, &ran);
        ran.says("the session connected 2 times");
        assert_eq!(venue.state().places.len(), 4, "{}", ran.printed);
    }
}

/// The reading socket is lost, and opened again.
#[tokio::test(start_paused = true)]
async fn a_lost_reading_socket_is_opened_again() {
    let venue = Venue::start(Knobs {
        loses: Some((0, 2)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    assert!(ran.printed.contains("the reading socket was opened again"));
    left_none(&venue, &ran);
}

/// Ctrl-C at any time Stops, and is no failure.
#[tokio::test(start_paused = true)]
async fn ctrl_c_stops_it_wherever_it_is() {
    for press in ["OK account", "STARTED", "QUOTING"] {
        let knobs = Knobs {
            // What a side is left out for is said at the first pass after it.
            places: vec![(1, Place::Trades(Decimal::ONE, Duration::from_secs(5)))],
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, Some(press), "--inventory-cap-usd 400").await;
        assert!(ran.ok, "{press}\n{}\n{}", ran.printed, ran.report);
        ran.says("you pressed Ctrl-C");
        left_none(&venue, &ran);
    }
}

// -- what goes wrong

/// An answer that never comes: the ladder finds the order by its client id, and nothing is sent twice.
#[tokio::test(start_paused = true)]
async fn an_unanswered_place_is_asked_about_and_never_sent_again() {
    let venue = Venue::start(Knobs {
        places: vec![(1, Place::RestsUnanswered)],
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
}

/// A place that GRVT never had is in doubt until its signed expiry: the session Stops after a minute, and
/// the order is named for the owner, since a list that lacks it proves nothing.
#[tokio::test(start_paused = true)]
async fn an_order_in_doubt_stops_the_session_and_is_named() {
    let venue = Venue::start(Knobs {
        places: vec![(1, Place::Vanishes)],
        ..Knobs::default()
    })
    .await;
    let watch = async {
        placed(&venue, 2).await;
        tokio::time::sleep(Duration::from_secs(55)).await;
        // Before it, the first two; then one every 10 s at the most.
        let lists = venue.state().open_reads.len();
        assert!((4..=8).contains(&lists), "{lists}");
    };
    let run = go(&venue, None, "--duration-s 600 --timer-s 300");
    let (ran, ()) = tokio::join!(run, watch);
    ran.stopped_for("an order was in doubt for a minute");
    assert_eq!(venue.state().resting(), 0);
    assert!(
        ran.owner()
            .contains("1 order of the session's not seen to end"),
        "{}\n{}",
        ran.report,
        ran.printed
    );
    assert!(ran.owner().contains("1200 s after it was placed"));
}

/// Cancels that end nothing: with the session closed the timer runs out, and a reading shows that it cancelled
/// them. Without it they are the owner's to cancel.
#[tokio::test(start_paused = true)]
async fn orders_that_no_cancel_ends_are_left_to_the_timer() {
    for (timer, ends) in [(Knobs::default().timer, true), (Timer::Never, false)] {
        let venue = Venue::start(Knobs {
            cancels: Some((1, Goes::Ignored)),
            timer,
            ..Knobs::default()
        })
        .await;
        // The orders were signed to outlast the wait for the timer.
        let ran = go(&venue, None, "--timer-s 300").await;
        assert!(!ran.ok, "{}", ran.report);
        ran.says("not every order was seen to end by its cancel");
        if ends {
            left_none(&venue, &ran);
            assert_eq!(ran.owner().trim(), "", "{}", ran.report);
        } else {
            assert_eq!(venue.state().resting(), 2);
            let owner = ran.owner();
            assert!(owner.contains("2 orders of the session's not seen to end"));
            assert!(
                owner.contains("2 open orders on the sub-account"),
                "{owner}"
            );
        }
    }
}

/// An order GRVT refused and has all the same: the last reading shows it, and the timer cancels it.
#[tokio::test(start_paused = true)]
async fn an_order_refused_that_rests_is_seen_after_stop() {
    let venue = Venue::start(Knobs {
        places: vec![(2, Place::RefusedRests(2080))],
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    ran.stopped_for("GRVT refused an order (Margin)");
    left_none(&venue, &ran);
    let most = venue.state().open_reads.iter().map(|(_, rows)| *rows).max();
    assert_eq!(most, Some(1), "{}", ran.printed);
}

/// A market that stands still: the same two orders rest from the first pass to Stop.
#[tokio::test(start_paused = true)]
async fn orders_whose_price_stays_right_rest_until_stop() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, "--duration-s 900").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    assert_eq!(venue.state().places.len(), 2, "{}", ran.printed);
}

/// The second run on a sub-account hears of the first one's orders as its stream begins, and goes on.
#[tokio::test(start_paused = true)]
async fn the_orders_of_an_earlier_run_are_the_past() {
    let venue = Venue::start(Knobs::default()).await;
    for places in [2, 4] {
        let ran = go(&venue, None, "").await;
        assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
        left_none(&venue, &ran);
        assert_eq!(venue.state().places.len(), places, "{}", ran.printed);
    }
}

#[tokio::test(start_paused = true)]
async fn what_it_does_not_expect_stops_it() {
    let knobs = |change: fn(&mut Knobs)| {
        let mut knobs = Knobs::default();
        change(&mut knobs);
        knobs
    };
    for (knobs, why) in [
        (
            knobs(|k| k.stranger = Some(2)),
            "an order that is not the session's is on the sub-account",
        ),
        (
            knobs(|k| k.trades_beside = Some(2)),
            "a fill that is not the session's came",
        ),
        (
            // The timer fires 10 s after it was set, not 60.
            knobs(|k| k.timer = Timer::Early(Duration::from_secs(50))),
            "an order ended, and not by this program (Canceled, Disconnect)",
        ),
        (
            knobs(|k| k.elsewhere = Some(2)),
            "GRVT's position could not be read",
        ),
        (
            knobs(|k| k.places = vec![(2, Place::Refused(2080))]),
            "GRVT refused an order",
        ),
        (
            knobs(|k| k.touches = Some((4, 500))),
            "the touch could not be read for 30 s",
        ),
        (
            knobs(|k| k.touches = Some((4, 451))),
            "GRVT serves no one where this runs",
        ),
        (
            knobs(|k| k.lists = Some((2, 1002))),
            "GRVT's position could not be read",
        ),
        (
            knobs(|k| k.logins = Some((2, Login::Status(451)))),
            "GRVT serves no one where this runs",
        ),
        (
            knobs(|k| k.logins = Some((2, Login::Location))),
            "GRVT serves no one where this runs",
        ),
        (
            knobs(|k| k.logins = Some((2, Login::Status(401)))),
            "GRVT refused the order-entry session's login",
        ),
        (
            knobs(|k| k.logins = Some((2, Login::Status(503)))),
            "the order-entry session was not connected for 30 s",
        ),
        (
            knobs(|k| k.held_in_session = true),
            "the session's first reading does not show the market flat",
        ),
        (
            knobs(|k| k.refreshes = Some((1, Goes::Refused(1002)))),
            "the order-entry session was not connected for 30 s",
        ),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, "").await;
        ran.stopped_for(why);
        assert!(venue.state().position().is_zero());
    }
}

/// A refusal for its rate holds the orders back, and they are placed later.
#[tokio::test(start_paused = true)]
async fn a_place_refused_for_its_rate_waits() {
    let venue = Venue::start(Knobs {
        places: vec![(1, Place::Refused(1006))],
        ..Knobs::default()
    })
    .await;
    let watch = async {
        placed(&venue, 2).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(venue.state().places.len(), 2);
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), watch);
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    assert_eq!(venue.state().places.len(), 3, "{}", ran.printed);
}

// -- what happens at its own time, beside the run

/// Waits until `so` holds of the model.
async fn until(venue: &Venue, so: impl Fn(&Model) -> bool) {
    for _ in 0..6_000 {
        if so(&venue.state()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("it never came");
}

async fn placed(venue: &Venue, places: usize) {
    until(venue, |state| state.places.len() >= places).await;
}

/// The connection is lost while Stop's cancels wait for their answers: on the next one they are sent again.
#[tokio::test(start_paused = true)]
async fn a_connection_lost_during_stop_is_swept_again() {
    let venue = Venue::start(Knobs {
        cancels: Some((1, Goes::Unanswered)),
        ..Knobs::default()
    })
    .await;
    let lose = async {
        until(&venue, |state| !state.cancels.is_empty()).await;
        let mut state = venue.state();
        state.knobs.cancels = None;
        state.lose(1);
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), lose);
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
    ran.says("the session connected 2 times");
    assert!(!ran.printed.contains("WAITING"), "{}", ran.printed);
}

/// The same, and it does not come back: the run says so, and the timer cancels them.
#[tokio::test(start_paused = true)]
async fn a_connection_lost_for_good_during_stop_is_no_clean_end() {
    let venue = Venue::start(Knobs {
        cancels: Some((1, Goes::Unanswered)),
        logins: Some((3, Login::Status(503))),
        ..Knobs::default()
    })
    .await;
    let lose = async {
        until(&venue, |state| !state.cancels.is_empty()).await;
        venue.state().lose(1);
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), lose);
    assert!(!ran.ok, "{}", ran.report);
    ran.says("not every order was seen to end by its cancel");
    assert!(!ran.report.contains("every order of the session was seen"));
    left_none(&venue, &ran);
}

/// What Stops it is reported and fails the run, though Ctrl-C comes at the same moment.
#[tokio::test(start_paused = true)]
async fn a_reason_to_stop_is_not_lost_to_ctrl_c() {
    let venue = Venue::start(Knobs {
        misstates: Some((2, usize::MAX)),
        ..Knobs::default()
    })
    .await;
    let second = "add up to 0 lots\nNOTE GRVT's position reads";
    let ran = go(&venue, Some(second), "").await;
    ran.stopped_for("GRVT's position differs from the one the fills add up to");
}

/// From a first reading that disagrees nothing is placed, whatever the touch does, until one agrees.
#[tokio::test(start_paused = true)]
async fn nothing_is_placed_while_a_reading_disagrees() {
    let venue = Venue::start(Knobs {
        misstates: Some((2, 1)),
        ..Knobs::default()
    })
    .await;
    let watch = async {
        until(&venue, |state| state.knobs.misstates == Some((2, 0))).await;
        venue.state().move_touch(dec("1.01"));
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(venue.state().places.len(), 2);
        placed(&venue, 4).await;
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), watch);
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
}

/// The session's own reading after a reconnect disagrees: it counts as a first one, and holds the orders.
#[tokio::test(start_paused = true)]
async fn a_resync_that_disagrees_holds_the_orders() {
    let venue = Venue::start(Knobs::default()).await;
    let watch = async {
        placed(&venue, 2).await;
        {
            let mut state = venue.state();
            state.knobs.held_in_session = true;
            state.lose(1);
        }
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(venue.state().places.len(), 2);
        placed(&venue, 4).await;
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), watch);
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    assert!(ran.printed.contains("GRVT's position reads 250 lots"));
    left_none(&venue, &ran);
}

/// GRVT's stream tells of a position that the fills do not make: nothing is placed, and 30 s of it Stop it.
#[tokio::test(start_paused = true)]
async fn a_streamed_position_the_fills_do_not_make_stops_it() {
    let venue = Venue::start(Knobs::default()).await;
    let tell = async {
        placed(&venue, 2).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        venue.state().tell_position("0.5");
        tokio::time::sleep(Duration::from_secs(1)).await;
        venue.state().move_touch(dec("1.01"));
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), tell);
    ran.stopped_for("GRVT's order, fill and position streams did not agree for 30 s");
    assert_eq!(venue.state().places.len(), 2, "{}", ran.printed);
    left_none(&venue, &ran);
}

/// After a reconnect nothing is placed until every order of the connection before was seen to end.
#[tokio::test(start_paused = true)]
async fn nothing_is_placed_before_the_last_connection_is_cleared() {
    let venue = Venue::start(Knobs {
        loses: Some((1, 2)),
        // The first of the two is cancelled, the other is not.
        cancels: Some((2, Goes::Ignored)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "").await;
    ran.stopped_for("the orders of the connection before were not all seen to end in 30 s");
    assert_eq!(venue.state().places.len(), 2, "{}", ran.printed);
    left_none(&venue, &ran);
}

/// A cancel that is never answered leaves its order in doubt, as a place does.
#[tokio::test(start_paused = true)]
async fn an_unanswered_cancel_is_a_doubt_too() {
    let venue = Venue::start(Knobs {
        moves: Some((2, dec("1.01"))),
        cancels: Some((1, Goes::Unanswered)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "--duration-s 600").await;
    ran.stopped_for("an order was in doubt for a minute");
    left_none(&venue, &ran);
}

/// Another client of the account's cancels the session's orders, or does something on another market.
#[tokio::test(start_paused = true)]
async fn another_hand_on_the_sub_account_stops_it() {
    let elsewhere = "an order or a trade on another market is on the sub-account";
    for (does, why) in [
        (
            Model::cancel_by_hand as fn(&mut Model),
            "an order ended, and not by this program",
        ),
        (|m| m.tell_elsewhere(true), elsewhere),
        (|m| m.tell_elsewhere(false), elsewhere),
        (Model::tell_trade_elsewhere, elsewhere),
        (
            // Told by the snapshot alone, as the reading socket opens again.
            |m| {
                m.holds_elsewhere(true);
                m.lose(0);
            },
            elsewhere,
        ),
    ] {
        let venue = Venue::start(Knobs::default()).await;
        let act = async {
            placed(&venue, 2).await;
            tokio::time::sleep(Duration::from_secs(10)).await;
            does(&mut venue.state());
            tokio::time::sleep(Duration::from_secs(8)).await;
            let others = usize::from(venue.state().strange());
            assert_eq!(venue.state().resting(), others, "it was Stopped by then");
        };
        let (ran, ()) = tokio::join!(go(&venue, None, ""), act);
        ran.stopped_for(why);
        left_none(&venue, &ran);
    }
}

/// The reading socket does not come back: nothing is placed meanwhile, and 30 s of it Stop the session.
#[tokio::test(start_paused = true)]
async fn a_reading_socket_lost_for_good_stops_it() {
    let venue = Venue::start(Knobs {
        logins: Some((3, Login::Status(503))),
        ..Knobs::default()
    })
    .await;
    let lose = async {
        placed(&venue, 2).await;
        venue.state().lose(0);
        tokio::time::sleep(Duration::from_secs(1)).await;
        venue.state().move_touch(dec("1.01"));
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), lose);
    ran.stopped_for("the reading socket was lost, and not back in 30 s");
    assert_eq!(venue.state().resting(), 0);
    assert_eq!(venue.state().places.len(), 2, "{}", ran.printed);
    assert!(
        ran.owner()
            .contains("whether an order is open is not known")
    );
}

/// GRVT answers a reading of one order with another that is over: the one asked for is not taken for ended.
#[tokio::test(start_paused = true)]
async fn an_answer_about_another_order_ends_none() {
    let venue = Venue::start(Knobs {
        cancels: Some((1, Goes::Ignored)),
        timer: Timer::Never,
        ..Knobs::default()
    })
    .await;
    let answer = async {
        placed(&venue, 2).await;
        // The session's 90 s and Stop's 30 s for its cancels are over: each order is read by its id.
        tokio::time::sleep(Duration::from_secs(130)).await;
        venue.state().answer_with_another();
    };
    let (ran, ()) = tokio::join!(go(&venue, None, "--timer-s 300"), answer);
    let owner = ran.owner();
    assert!(
        owner.contains("2 orders of the session's not seen to end"),
        "{owner}"
    );
}

/// An order on another market that was over before the run is the sub-account's past.
#[tokio::test(start_paused = true)]
async fn an_order_long_over_on_another_market_is_the_past() {
    let venue = Venue::start(Knobs::default()).await;
    venue.state().holds_elsewhere(false);
    let ran = go(&venue, None, "").await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
}

/// A list of positions asked for before a resync disagreed, and answered after it, is not the second reading:
/// it neither clears the first nor confirms it.
#[tokio::test(start_paused = true)]
async fn a_list_asked_for_before_a_resync_is_not_the_second_reading() {
    // What that list shows: a flat market, or the position the resync shows.
    for misstates in [None, Some((2, 1))] {
        let venue = Venue::start(Knobs::default()).await;
        let watch = async {
            placed(&venue, 2).await;
            {
                let mut state = venue.state();
                state.knobs.misstates = misstates;
                state.knobs.slow_positions = Some(Duration::from_secs(4));
            }
            until(&venue, |state| state.knobs.slow_positions.is_none()).await;
            {
                let mut state = venue.state();
                state.knobs.held_in_session = true;
                state.lose(1);
            }
            tokio::time::sleep(Duration::from_secs(8)).await;
            assert_eq!(venue.state().places.len(), 2, "{misstates:?}");
            placed(&venue, 4).await;
        };
        let (ran, ()) = tokio::join!(go(&venue, None, ""), watch);
        assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
        left_none(&venue, &ran);
    }
}

/// A fill heard while the positions are read has them read again soon, not a whole round later.
#[tokio::test(start_paused = true)]
async fn a_fill_during_a_reading_asks_for_the_next_one_soon() {
    let venue = Venue::start(Knobs::default()).await;
    let watch = async {
        placed(&venue, 2).await;
        venue.state().knobs.slow_positions = Some(Duration::from_secs(4));
        until(&venue, |state| state.knobs.slow_positions.is_none()).await;
        venue.state().fill_first();
        let reads = venue.state().position_reads.len();
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert!(venue.state().position_reads.len() > reads);
    };
    let (ran, ()) = tokio::join!(go(&venue, None, ""), watch);
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_none(&venue, &ran);
}

/// After a reconnect no cancel is answered: each time it begins again, the sweep has only the time left.
#[tokio::test(start_paused = true)]
async fn a_sweep_that_begins_again_has_no_new_time() {
    let venue = Venue::start(Knobs {
        loses: Some((1, 2)),
        cancels: Some((1, Goes::Unanswered)),
        ..Knobs::default()
    })
    .await;
    let ran = go(&venue, None, "--duration-s 600").await;
    ran.stopped_for("the orders of the connection before were not all seen to end in 30 s");
    left_none(&venue, &ran);
}

/// A high-water mark that cannot be read opens no session, and the report does not hold its path.
#[tokio::test(start_paused = true)]
async fn an_unreadable_mark_opens_no_session_and_shows_no_path() {
    let venue = Venue::start(Knobs::default()).await;
    let dir = Dir::new();
    let leases = dir.0.join("leases");
    let mark = testnet::HighWater::at(&leases, fbc_core::Namespace::new(7));
    std::fs::create_dir_all(&leases).expect("a directory");
    mark.write(1).expect("a mark");
    for file in std::fs::read_dir(&leases).expect("a directory") {
        std::fs::write(file.expect("a file").path(), "no number").expect("written");
    }
    let ran = go_in(&dir, &venue, None, "").await;
    ran.stopped_for("the client ids' mark could not be read");
    let path = dir.0.display().to_string();
    assert!(!ran.report.contains(&path), "{}", ran.report);
    assert!(venue.state().refreshes.is_empty());
}
