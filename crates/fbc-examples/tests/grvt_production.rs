//! FBC-o7bh's done line: grvt_production's program run whole, offline, against a model of GRVT on the
//! conformance kit's stub ([`venue`]), with the synthetic key of `fixtures/grvt/signing/`. Every origin is a
//! loopback one: [`go`] asserts it before each run.
//!
//! The clock is paused, so a run of several minutes takes a few seconds: the model's pump gives the kernel a
//! moment of real time at every turn, and nothing here sleeps on the real clock beside it.

#[path = "../examples/grvt_production/args.rs"]
mod args;
#[path = "../src/auth_grvt.rs"]
mod auth_grvt;
use fbc_live::link;
#[allow(dead_code)]
#[path = "../examples/md_watch/counting.rs"]
mod counting;
#[allow(dead_code)]
#[path = "../examples/md_watch/grvt.rs"]
mod grvt;
#[allow(dead_code)]
#[path = "../examples/md_watch/read.rs"]
mod read;
#[path = "../examples/grvt_production/reads.rs"]
mod reads;
#[path = "../examples/monaco_testnet/report.rs"]
mod report;
#[path = "../examples/grvt_production/run.rs"]
mod run;
#[path = "../examples/grvt_production/sizes.rs"]
mod sizes;
#[allow(dead_code)]
#[path = "../src/testnet.rs"]
mod testnet;
#[path = "../src/unread.rs"]
mod unread;
#[path = "grvt_production/venue.rs"]
mod venue;
mod watch {
    pub use crate::testnet::wall_now as now;
}

use std::cell::RefCell;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use args::{Options, Parsed};
use auth_grvt::{KEY_VAR, SIGNING_VAR, SUB_VAR};
use fbc_journal::{JournalReader, Record};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::Notify;
use venue::{ACCOUNT_ID, COOKIE, Goes, Knobs, Login, Place, Timer, Venue, dec};

const API_KEY: &str = "synthetic-api-key";
const SUB_ACCOUNT: &str = "1234567890123456";

/// A header of `fixtures/grvt/signing/orders.tsv`: the synthetic key and its address.
fn header(name: &str) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/grvt/signing/orders.tsv"
    );
    let text = std::fs::read_to_string(path).expect("orders.tsv");
    let name = format!("# {name}: ");
    let line = text.lines().find_map(|l| l.strip_prefix(&name));
    line.expect("a header").to_owned()
}

fn environment(var: &str) -> Option<String> {
    Some(match var {
        KEY_VAR => API_KEY.to_owned(),
        SIGNING_VAR => header("private_key"),
        SUB_VAR => SUB_ACCOUNT.to_owned(),
        _ => return None,
    })
}

/// A directory of this test's own, removed at its end.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-grvt-production-{}-{n}", std::process::id());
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

/// The flags of a run, but for its directories and its origins.
const FLAGS: &str = "--sole-trader --namespace 7 --symbol BTC_USDT_Perp --size 0.004 \
     --resting-cap-usd 911.37 --inventory-cap-usd 733.91 --away-bps 200 --through-bps 10 \
     --fall-bps 500 --timer-s 60 --long-expiry-s 180 --short-expiry-s 20 --duration-s 1800";

/// [`FLAGS`] with `more` in place of those of the same name.
fn flags(more: &str) -> Vec<String> {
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
    line
}

/// The whole command line of a run in `dir` against `http` and `ws`.
fn line(dir: &Dir, (http, ws): (&str, &str), more: &str) -> Vec<String> {
    let at = |name: &str| dir.0.join(name).display().to_string();
    let mut line = flags(more);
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

/// The terminal: what was written, and Ctrl-C once `press` was.
struct Terminal {
    text: Rc<RefCell<String>>,
    press: Option<&'static str>,
    pressed: Rc<Notify>,
}

impl Write for Terminal {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut text = self.text.borrow_mut();
        text.push_str(std::str::from_utf8(bytes).expect("text"));
        if self.press.is_some_and(|press| text.contains(press)) {
            self.press = None;
            self.pressed.notify_one();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A run that ended: whether it was ok, its files and what it printed.
struct Ran {
    ok: bool,
    report: String,
    evidence: Value,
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

    /// The report says each of `said` in the step beside it.
    fn says(&self, said: &[(&str, &str)]) {
        for (step, said) in said {
            let of = self.step(step);
            assert!(
                of.contains(said),
                "{step}: {said}\n{}\n{}",
                self.report,
                self.printed
            );
        }
    }

    /// What is left for the owner, as the report lists it.
    fn owner(&self) -> &str {
        let (_, left) = self
            .report
            .split_once("## Left for the owner\n")
            .expect("a part");
        left
    }

    /// The table's row of `list`: the comparisons it agreed in and missed, and the longest it was behind.
    fn lag(&self, list: &str) -> [u64; 3] {
        let mut rows = self.report.lines();
        let row = rows.find(|l| l.starts_with(&format!("| {list} |")));
        let row = row.unwrap_or_else(|| panic!("no row {list}:\n{}", self.report));
        let cell = |n: usize| row.split('|').nth(n).expect("a cell").trim();
        [2, 3, 4].map(|n| cell(n).trim_end_matches(" ms").parse().expect("a number"))
    }

    /// The steps the report has.
    fn steps(&self) -> Vec<&str> {
        self.report
            .lines()
            .filter_map(|l| l.strip_prefix("### "))
            .collect()
    }
}

/// Runs the program against `venue`, pressing Ctrl-C once `press` was printed.
async fn go(venue: &Venue, press: Option<&'static str>, more: &str) -> Ran {
    let (http, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
    for origin in [&http, &ws] {
        let (_, host) = origin.split_once("://").expect("an origin");
        assert!(host.starts_with("127.0.0.1:"), "{origin}");
    }
    let dir = Dir::new();
    let opts = options(line(&dir, (&http, &ws), more));
    assert!(!opts.production());
    let (text, pressed) = (Rc::<RefCell<String>>::default(), Rc::new(Notify::new()));
    let out = Rc::new(RefCell::new(Terminal {
        text: Rc::clone(&text),
        press,
        pressed: Rc::clone(&pressed),
    }));
    let interrupt = async move { pressed.notified().await };
    let ran = run::run(&opts, &environment, out, venue.wall(), interrupt);
    let ran = tokio::time::timeout(Duration::from_secs(7_200), ran).await;
    let printed = text.borrow().clone();
    let outcome = ran
        .unwrap_or_else(|_| panic!("the run did not end:\n{printed}"))
        .unwrap_or_else(|e| panic!("refused: {e}\n{printed}"));
    let evidence = dir.0.join("evidence");
    let read = |name: &str| std::fs::read_to_string(evidence.join(name)).expect("a file");
    let (report, json) = (read("report.md"), read("evidence.json"));
    no_secret("the terminal", &printed);
    for (name, text) in [("report.md", &report), ("evidence.json", &json)] {
        no_secret(name, text);
        no_number(name, text, venue);
    }
    journal_is_clean(&evidence.join("journal"));
    let failures = venue.stub.failures();
    assert!(failures.is_empty(), "{failures:?}\n{printed}");
    // Whatever went wrong, no order went out twice.
    let mut ids: Vec<String> = venue.state().places.iter().map(client_id).collect();
    let sent = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), sent, "{printed}");
    // One of the run's at a time, beside one that is not.
    let strangers = usize::from(venue.state().strange());
    assert!(venue.state().most_at_once() <= 1 + strangers, "{printed}");
    Ran {
        ok: outcome.ok,
        report,
        evidence: serde_json::from_str(&json).expect("JSON"),
        printed,
    }
}

fn client_id(place: &Value) -> String {
    let id = &place["params"]["order"]["metadata"]["client_order_id"];
    id.as_str().expect("a client id").to_owned()
}

/// No credential, cookie, account id or address is in `text`.
fn no_secret(name: &str, text: &str) {
    let bare = |hex: String| hex.trim_start_matches("0x").to_lowercase();
    let lower = text.to_lowercase();
    for secret in [
        API_KEY.to_owned(),
        bare(header("private_key")),
        bare(header("address")),
        SUB_ACCOUNT.to_owned(),
        COOKIE.trim_start_matches("gravity=").to_owned(),
        "gravity=".to_owned(),
        ACCOUNT_ID.to_owned(),
    ] {
        assert!(!lower.contains(&secret), "{name} holds {secret}:\n{text}");
    }
}

/// `text` without its times, any of which may be a price of the run's by chance: each number before "ms" in a
/// report, each member named as one in the evidence.
fn without_times(text: &str) -> String {
    let mut kept = String::new();
    let time = |line: &&str| line.contains("_ms\"") || line.contains("_ms_");
    for line in text.lines().filter(|line| !time(line)) {
        let words: Vec<&str> = line.split(' ').collect();
        for (i, word) in words.iter().enumerate() {
            if !words.get(i + 1).is_some_and(|next| next.starts_with("ms")) {
                kept.push_str(word);
                kept.push(' ');
            }
        }
        kept.push('\n');
    }
    kept
}

/// No size, cap, price, amount or order's id of the run is in `text`, a file it wrote for others.
fn no_number(name: &str, text: &str, venue: &Venue) {
    let text = &without_times(text);
    let state = venue.state();
    let mut told = vec!["911.37".to_owned(), "733.91".to_owned(), "20936".to_owned()];
    told.extend(["0x0d0e", "made up"].map(str::to_owned));
    for place in &state.places {
        let leg = &place["params"]["order"]["legs"][0];
        told.push(client_id(place));
        for member in ["size", "limit_price"] {
            told.push(leg[member].as_str().expect("a number").to_owned());
        }
    }
    told.extend(["62000", "0.004"].map(str::to_owned));
    for value in told {
        assert!(!text.contains(&value), "{name} holds {value}:\n{text}");
    }
}

/// The journal holds no credential: neither what it wrote as it stands, nor any frame read back.
fn journal_is_clean(root: &Path) {
    let reader = JournalReader::open(root, 0).expect("a journal");
    for record in reader {
        let bytes = match record.expect("a record") {
            Record::Outbound { frame, .. } => frame.bytes().to_vec(),
            Record::Inbound { bytes, .. } => bytes.0,
            _ => continue,
        };
        no_secret("the journal", &String::from_utf8_lossy(&bytes));
    }
}

/// Nothing rests and no position is left at GRVT.
fn left_clean(venue: &Venue, ran: &Ran) {
    let state = venue.state();
    assert_eq!(state.resting(), 0, "{}", ran.printed);
    assert_eq!(state.position(), Decimal::ZERO, "{}", ran.printed);
}

/// The steps ended in `step` saying `why`, and Stop left nothing.
fn ended_in(ran: &Ran, step: &str, why: &str) {
    assert!(!ran.ok, "{}", ran.printed);
    ran.says(&[(step, why)]);
    let steps = ran.steps();
    assert_eq!(steps[steps.len() - 2..], [step, "stop"], "{}", ran.report);
}

const NO_FILL: &str = "";
const FILL: &str = "--allow-fill";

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
    assert_eq!(named.len(), 14, "{named:?}");
    for var in [KEY_VAR, SIGNING_VAR, SUB_VAR] {
        assert!(args::USAGE.contains(var), "{var}");
    }
    for flag in named {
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
}

#[test]
fn a_flag_out_of_its_bounds_is_refused_by_name_and_shows_no_value() {
    let dir = Dir::new();
    for (more, flag) in [
        ("--away-bps 19", "--away-bps"),
        ("--through-bps 101", "--through-bps"),
        ("--fall-bps 0", "--fall-bps"),
        ("--timer-s 59", "--timer-s"),
        ("--timer-s 301", "--timer-s"),
        ("--long-expiry-s 179", "--long-expiry-s"),
        ("--timer-s 61", "--long-expiry-s"),
        ("--short-expiry-s 14", "--short-expiry-s"),
        ("--short-expiry-s 60", "--short-expiry-s"),
        ("--duration-s 3601", "--duration-s"),
        ("--size -1", "--size"),
        ("--resting-cap-usd 0", "--resting-cap-usd"),
        ("--symbol BTC-USDT", "--symbol"),
    ] {
        let line = line(&dir, ("http://127.0.0.1:1", "ws://127.0.0.1:1"), more);
        let refused = args::parse(line).expect_err(more);
        assert!(refused.starts_with(flag), "{more}: {refused}");
    }
    let secret = "a9853622d6cf4adf2c6d208c3f41f250";
    let mut pasted = flags("");
    pasted.push(secret.to_owned());
    let refused = args::parse(pasted).expect_err("no flag");
    assert!(!refused.contains(secret), "{refused}");
}

/// Refused before anything is written or connects: an origin the adapter's mode does not admit, and a
/// variable not set.
#[tokio::test(start_paused = true)]
async fn an_origin_or_a_missing_credential_is_refused_before_anything() {
    let venue = Venue::start(Knobs::default()).await;
    let (http, ws) = (venue.stub.http_url(""), venue.stub.ws_url(""));
    let refused = async |change: &[(&str, &str)], missing: Option<&'static str>| {
        let dir = Dir::new();
        let mut line = line(&dir, (&http, &ws), "");
        for (flag, value) in change {
            let at = line.iter().position(|f| f == flag).expect("there");
            line[at + 1] = (*value).to_owned();
        }
        let lookup = move |var: &str| environment(var).filter(|_| Some(var) != missing);
        let out = Rc::new(RefCell::new(Vec::new()));
        let never = std::future::pending::<()>();
        let ran = run::run(&options(line), &lookup, out, venue.wall(), never).await;
        assert!(!dir.0.join("evidence").exists());
        ran.expect_err("refused")
    };
    // One of GRVT's among the stub's, and a host that is neither.
    for (flag, value, key) in [
        ("--trade-url", args::TRADE, "grvt."),
        ("--edge-url", args::EDGE, "grvt."),
        ("--data-rest-url", args::DATA_REST, "grvt."),
        ("--data-ws-url", args::DATA_WS, "grvt."),
        ("--trade-url", "wss://trades.testnet.grvt.io", "grvt."),
        ("--edge-url", "https://edge.grvt.io.example.com", "grvt."),
    ] {
        let why = refused(&[(flag, value)], None).await;
        assert!(why.contains(key), "{flag}: {why}");
    }
    for var in [KEY_VAR, SIGNING_VAR, SUB_VAR] {
        let why = refused(&[], Some(var)).await;
        assert!(why.starts_with(&format!("{var} is not set")), "{why}");
    }
    assert!(venue.stub.connections().is_empty());
    assert!(venue.stub.http_requests().is_empty());
}

// -- before the first session

/// A sub-account that is not empty: no order-entry session is opened, so no timer is set.
#[tokio::test(start_paused = true)]
async fn a_sub_account_that_is_not_empty_opens_no_session() {
    for (theirs, said, left) in [
        ((true, false), "1 open order and 0 positions", "order"),
        ((false, true), "0 open orders and 1 position", "position"),
    ] {
        let knobs = Knobs {
            theirs,
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, FILL).await;
        ended_in(&ran, "account", said);
        assert!(ran.owner().contains(left), "{}", ran.report);
        assert!(ran.owner().contains("not the run's"), "{}", ran.report);
        let state = venue.state();
        assert!(state.refreshes.is_empty() && state.places.is_empty());
        assert_eq!(state.logins, 1);
    }
}

/// A size that does not fit places nothing, opens no session, and is told which would do on the terminal.
#[tokio::test(start_paused = true)]
async fn a_size_that_does_not_fit_places_nothing() {
    for (size, why, would) in [
        ("0.002", "could not be closed", "from 0.004 to 0.006"),
        ("0.008", "past the fence", "from 0.004 to 0.006"),
    ] {
        let venue = Venue::start(Knobs::default()).await;
        let ran = go(&venue, None, &format!("--size {size}")).await;
        ended_in(&ran, "account", why);
        assert!(ran.printed.contains(would), "{}", ran.printed);
        assert!(!ran.report.contains(size), "{}", ran.report);
        assert!(venue.state().refreshes.is_empty());
    }
    // A cap of the owner's that no buy fits under.
    for cap in ["--resting-cap-usd 200", "--inventory-cap-usd 200"] {
        let venue = Venue::start(Knobs::default()).await;
        let ran = go(&venue, None, cap).await;
        ended_in(&ran, "account", "beyond a cap");
        assert!(venue.state().refreshes.is_empty());
    }
}

// -- a good run

#[tokio::test(start_paused = true)]
async fn every_step_runs_and_the_report_says_what_was_seen() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    let steps = [
        "account",
        "1-open",
        "2-expiry",
        "3-race",
        "4-cancel",
        "5-cross",
        "6-fill",
        "7-drop",
        "8-timer",
        "9-timer",
        "10-history",
        "stop",
    ];
    assert_eq!(ran.steps(), steps);
    ran.says(&[
        ("account", "holds no open order and no position"),
        ("1-open", "stayed open and still answers"),
        ("2-expiry", "ms after its expiry: EXPIRED"),
        ("3-race", "the place won, and its cancel ended the order"),
        ("4-cancel", "CLIENT_CANCEL"),
        ("5-cross", "PostOnlyWouldCross"),
        ("6-fill", "a buy IOC filled whole"),
        ("6-fill", "the position is closed"),
        ("7-drop", "GRVT did not cancel the order in the 10 s"),
        ("7-drop", "found the order by its client id"),
        ("8-timer", "the timer cancelled the order"),
        ("8-timer", "GRVT's own time for the end is"),
        ("9-timer", "the timer cancelled the order"),
        ("10-history", "every trade the run was told of"),
        ("stop", "every order of the run was seen to end"),
        ("stop", "shows no position"),
    ]);
    // The first lines, on the terminal alone.
    let first: Vec<&str> = ran.printed.lines().take(3).collect();
    assert!(first[0].contains("THE MONEY IS REAL"), "{first:?}");
    assert!(
        first[1].contains("EVERY order of the sub-account"),
        "{first:?}"
    );
    assert!(
        first[2].contains("911.37") && first[2].contains("733.91"),
        "{first:?}"
    );
    // What the run leaves unshown.
    for unshown in ["a used nonce", "untriggered stop order", "a short position"] {
        assert!(ran.report.contains(unshown), "{unshown}:\n{}", ran.report);
    }
    assert!(!ran.report.contains("since nothing traded"));
    for list in ["open orders", "positions", "fills"] {
        let [agreed, missed, longest] = ran.lag(list);
        assert!(agreed > 0 && missed == 0 && longest == 0, "{}", ran.report);
    }

    let runs = ran.evidence["timer_runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 2);
    for run in runs {
        let late = run["late_ms"].as_u64().expect("a time");
        // The model's 700 ms, its turn and its event's way, which a busy machine makes longer.
        assert!((700..=10_000).contains(&late), "{run}");
        assert_eq!(run["seen_by"], "its event");
    }

    let state = venue.state();
    // Eight buys and one close, each within the fence, each buy of the owner's size.
    assert_eq!(state.places.len(), 9);
    let of = |order: &Value, member: &str| order["params"]["order"][member].clone();
    let sells: Vec<&Value> = state
        .places
        .iter()
        .filter(|p| of(p, "legs")[0]["is_buying_asset"] == false)
        .collect();
    assert_eq!(sells.len(), 1);
    assert_eq!(of(sells[0], "reduce_only"), true);
    assert_eq!(of(sells[0], "time_in_force"), "IMMEDIATE_OR_CANCEL");
    for place in &state.places {
        assert_eq!(
            dec(of(place, "legs")[0]["size"].as_str().unwrap()),
            dec("0.004")
        );
    }
    // One login for the reading socket, and one for each of four sessions.
    assert_eq!(state.logins, 5);
    // Step 3's cancel named the order by our id, step 4's by GRVT's.
    assert!(state.cancels[0]["params"]["client_order_id"].is_string());
    assert!(state.cancels[1]["params"]["order_id"].is_string());
}

#[tokio::test(start_paused = true)]
async fn without_allow_fill_nothing_trades_and_the_report_says_so() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    ran.says(&[("6-fill", "--allow-fill was not given")]);
    assert!(
        ran.report.contains("since nothing traded"),
        "{}",
        ran.report
    );
    assert_eq!(venue.state().places.len(), 7);
}

// -- Stop, from each step

/// Ctrl-C once an order rests in each step that rests one: Stop cancels it, and says that it ended.
#[tokio::test(start_paused = true)]
async fn a_stop_from_each_step_leaves_nothing_resting() {
    for (step, nth) in [
        ("3-race", 2),
        ("2-expiry", 1),
        ("4-cancel", 3),
        ("7-drop", 5),
        ("8-timer", 6),
        ("9-timer", 7),
    ] {
        let venue = Venue::start(Knobs::default()).await;
        let press: &'static str = match nth {
            1 => "RESTING",
            _ => Box::leak(format!("SENT an order of step {step}").into_boxed_str()),
        };
        let ran = go(&venue, Some(press), NO_FILL).await;
        ended_in(&ran, step, "you pressed Ctrl-C");
        ran.says(&[("stop", "every order of the run was seen to end")]);
        assert_eq!(venue.state().places.len(), nth, "{}", ran.printed);
        assert!(!venue.state().cancels.is_empty(), "{}", ran.printed);
        left_clean(&venue, &ran);
    }
}

/// Ctrl-C once the session was dropped with an order resting: Stop opens one of its own on the registry that
/// held the order, which cancels and does nothing else.
#[tokio::test(start_paused = true)]
async fn a_stop_with_no_session_opens_one_that_only_cancels() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, Some("DROPPED"), NO_FILL).await;
    ended_in(&ran, "7-drop", "you pressed Ctrl-C");
    ran.says(&[("stop", "every order of the run was cancelled, or had ended")]);
    left_clean(&venue, &ran);
    let state = venue.state();
    assert_eq!(state.places.len(), 5);
    assert!(state.cancels.last().unwrap()["params"]["order_id"].is_string());
}

/// Ctrl-C between the buy and the sell: the position is closed all the same, and the steps end after it.
#[tokio::test(start_paused = true)]
async fn a_stop_between_the_buy_and_the_sell_waits_for_the_close() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, Some("BOUGHT"), FILL).await;
    ended_in(&ran, "6-fill", "you pressed Ctrl-C");
    ran.says(&[
        ("6-fill", "the position is closed"),
        ("stop", "shows no position"),
    ]);
    left_clean(&venue, &ran);
}

/// The price moved since the first look, so the size no longer fits: nothing more is placed, and which sizes
/// would do is said again.
#[tokio::test(start_paused = true)]
async fn a_size_that_no_longer_fits_ends_the_steps() {
    let knobs = Knobs {
        moves: Some((1, dec("0.5"))),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "3-race", "the size does not fit at the price now");
    assert!(
        ran.printed.contains("SIZES at the price now"),
        "{}",
        ran.printed
    );
    assert_eq!(venue.state().places.len(), 1);
    left_clean(&venue, &ran);
}

#[tokio::test(start_paused = true)]
async fn the_duration_stops_the_run() {
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, "--duration-s 60").await;
    assert!(!ran.ok && ran.report.contains("--duration-s has passed"));
    left_clean(&venue, &ran);
}

// -- the timer

/// A timer that does not fire: the order is still open 30 s after its time, the steps end, and Stop cancels
/// it.
#[tokio::test(start_paused = true)]
async fn a_timer_that_does_not_fire_ends_the_steps() {
    let knobs = Knobs {
        timer: Timer::Never,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(
        &ran,
        "8-timer",
        "the timer was not seen to fire: the order is still open",
    );
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], false);
    left_clean(&venue, &ran);
}

#[tokio::test(start_paused = true)]
async fn a_timer_that_fires_early_is_not_one_that_fired() {
    let knobs = Knobs {
        timer: Timer::Early(Duration::from_secs(3)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "8-timer", "ms before its time");
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], false);
    left_clean(&venue, &ran);
}

/// A timer that cancels only what was open at its last refresh: step 9 shows it.
#[tokio::test(start_paused = true)]
async fn a_timer_that_leaves_a_later_order_open_ends_the_steps() {
    let knobs = Knobs {
        timer: Timer::LeavesLater,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "9-timer", "the timer was not seen to fire");
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], true);
    left_clean(&venue, &ran);
}

/// The stream says nothing of an end: each is found by reading the order, and the timer's is said to be seen
/// so.
#[tokio::test(start_paused = true)]
async fn ends_the_stream_does_not_tell_are_read() {
    let knobs = Knobs {
        silent_ends: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    left_clean(&venue, &ran);
    ran.says(&[("8-timer", "first read ended")]);
    let run = &ran.evidence["timer_runs"][0];
    assert_eq!(run["seen_by"], "a reading", "{run}");
}

/// The same with a timer that runs out early: a reading cannot say that it kept its time.
#[tokio::test(start_paused = true)]
async fn an_early_end_the_stream_does_not_tell_is_not_the_timers() {
    let knobs = Knobs {
        silent_ends: true,
        timer: Timer::Early(Duration::from_secs(1)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "8-timer", "the timer cancelled the order");
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], false);
    left_clean(&venue, &ran);
}

/// The timer runs out early, and the stream tells so only after its time: a reading showed the end before,
/// and an event that comes late does not make the end look late.
#[tokio::test(start_paused = true)]
async fn an_early_end_told_late_is_not_the_timers() {
    let knobs = Knobs {
        late_ends: Duration::from_millis(1_900),
        timer: Timer::Early(Duration::from_millis(1_500)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "8-timer", "before its time");
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], false);
    left_clean(&venue, &ran);
}

/// GRVT cancels as the connection drops, for any reason of the client's side: steps 8 and 9 are not shown,
/// nor is that a new session finds an order by its client id, and the reason is told.
#[tokio::test(start_paused = true)]
async fn a_cancel_as_the_connection_drops_leaves_the_timer_unshown() {
    for reason in [
        "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED",
        "CLIENT_SESSION_END",
        "CLIENT_BULK_CANCEL",
    ] {
        let knobs = Knobs {
            cancels_on_drop: Some(reason),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, NO_FILL).await;
        assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
        ran.says(&[
            ("7-drop", "long before the timer's time"),
            (
                "7-drop",
                "not shown: that a new session finds an order by its client id after a restart",
            ),
            ("8-timer", "not shown"),
            ("9-timer", "not shown"),
        ]);
        let head = format!(
            "not shown by this run, since GRVT cancels as the connection drops ({reason}): the timer's own \
             cancel, and that a new session finds an order by its client id after a restart"
        );
        assert!(ran.report.contains(&head), "{}", ran.report);
        let told = &ran.evidence["cancels_as_the_connection_drops_reason"];
        assert_eq!(told, reason);
        assert_eq!(ran.evidence["timer_runs"].as_array().unwrap().len(), 0);
        left_clean(&venue, &ran);
    }
}

/// An end as the connection drops that no cancel of the client's side explains is not the drop's: the steps
/// end, and the timer is not said to be unshown for it.
#[tokio::test(start_paused = true)]
async fn another_end_as_the_connection_drops_ends_the_steps() {
    for reason in ["EXPIRED", "SYSTEM_FAILOVER", "UNSPECIFIED", "MADE_UP"] {
        let knobs = Knobs {
            cancels_on_drop: Some(reason),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, NO_FILL).await;
        ended_in(&ran, "7-drop", "not by a cancel that may be the drop's");
        ran.says(&[("7-drop", reason)]);
        assert!(!ran.report.contains("since GRVT cancels as"));
        assert!(ran.evidence["cancels_as_the_connection_drops_ms"].is_null());
        left_clean(&venue, &ran);
    }
}

/// The timer runs out a moment early while the reading socket is down. The one opened again begins with a
/// snapshot in which the order is over, which says nothing of when: it is not a timer seen to fire. Nor is it
/// where the snapshot is an old one, in which the order is still open.
#[tokio::test(start_paused = true)]
async fn an_early_end_hidden_by_a_lost_socket_is_not_the_timers() {
    for early in [60, 120, 200, 300].map(Duration::from_millis) {
        for before in [20, 150].map(Duration::from_millis) {
            for stale in [Duration::ZERO, Duration::from_secs(2)] {
                let knobs = Knobs {
                    timer: Timer::Early(early),
                    loses_before_timer: Some(early + before),
                    stale,
                    ..Knobs::default()
                };
                let venue = Venue::start(knobs).await;
                let ran = go(&venue, None, NO_FILL).await;
                ended_in(&ran, "8-timer", "the timer cancelled the order");
                let run = &ran.evidence["timer_runs"][0];
                assert_eq!(run["fired"], false, "{early:?} {before:?} {stale:?}: {run}");
                left_clean(&venue, &ran);
            }
        }
    }
}

/// The same, and the socket opened again is then told of the end as an event too, after the timer's time: the
/// snapshot said it first, so when it ended is still not known.
#[tokio::test(start_paused = true)]
async fn an_event_after_a_snapshot_does_not_say_when_an_order_ended() {
    let knobs = Knobs {
        timer: Timer::Early(Duration::from_millis(200)),
        loses_before_timer: Some(Duration::from_millis(250)),
        repeats_end: Some(Duration::from_millis(500)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "8-timer", "whether before its time was not seen");
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], false);
    let orders = ran.evidence["orders"].as_array().expect("the orders");
    let last = orders.last().expect("an order");
    assert_eq!(last["end_known_by"], "its event", "{last}");
    left_clean(&venue, &ran);
}

/// One that keeps its time is seen to, though the reading socket is lost just before.
#[tokio::test(start_paused = true)]
async fn a_timer_is_seen_to_fire_over_a_socket_opened_again() {
    let knobs = Knobs {
        loses_before_timer: Some(Duration::from_millis(500)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    assert_eq!(ran.evidence["timer_runs"][0]["fired"], true);
    left_clean(&venue, &ran);
}

/// What the account did before is not something else that trades it now: a run after another, whose orders
/// and trades are in every snapshot and history it is sent, goes as the first did.
#[tokio::test(start_paused = true)]
async fn a_run_after_another_on_one_account_goes_as_it_did() {
    let venue = Venue::start(Knobs::default()).await;
    let first = go(&venue, None, FILL).await;
    assert!(first.ok, "{}\n{}", first.printed, first.report);
    let placed = venue.state().places.len();
    let second = go(&venue, None, FILL).await;
    assert!(second.ok, "{}\n{}", second.printed, second.report);
    assert_eq!(second.steps(), first.steps());
    assert_eq!(venue.state().places.len(), 2 * placed);
    left_clean(&venue, &second);
}

// -- what the reading socket is sent

/// Client ids sent as numbers that a reader may have rounded: those of one run are all the same then, and
/// every order is told from the others by GRVT's id.
#[tokio::test(start_paused = true)]
async fn client_ids_sent_as_numbers_are_not_taken_for_each_other() {
    let knobs = Knobs {
        numbers: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let rounded = |place: &Value| client_id(place).parse::<u64>().expect("a number") as f64;
    let state = venue.state();
    let mut ids: Vec<f64> = state.places.iter().map(rounded).collect();
    ids.dedup();
    assert!(ids.len() < state.places.len(), "{ids:?}");
    drop(state);
    left_clean(&venue, &ran);
}

/// The words for an order that may be the run's, as the steps end on it.
const MAY_BE: &str = "an order that may be the run's is on the sub-account";

/// An order taken for never had that rests after all, its client id sent as a number: it may be the run's, so
/// the steps end with no order placed beside it, and Stop finds it by its id and cancels it.
#[tokio::test(start_paused = true)]
async fn an_order_that_may_be_the_runs_ends_the_steps() {
    // It comes in another step each time: beside an order that rests, and beside none.
    for after in [45, 60, 75].map(Duration::from_secs) {
        let knobs = Knobs {
            numbers: true,
            places: vec![(2, Place::Haunts(after))],
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, NO_FILL).await;
        assert!(!ran.ok, "{after:?}: {}", ran.printed);
        assert!(ran.report.contains(MAY_BE), "{after:?}: {}", ran.report);
        let placed = venue.state().places.len();
        assert_eq!(
            venue.state().placed_before_it,
            Some(placed),
            "{}",
            ran.printed
        );
        left_clean(&venue, &ran);
    }
}

/// An order GRVT refused and that rests, its client id sent as a number and GRVT finding it by no id: the
/// program cannot tell that it is its own, and says so instead of all clear.
#[tokio::test(start_paused = true)]
async fn an_order_that_may_be_the_runs_is_named_at_stop() {
    let knobs = Knobs {
        numbers: true,
        hides: true,
        places: vec![(1, Place::RefusedRests(2064))],
        timer: Timer::Never,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    assert!(!ran.ok, "{}", ran.printed);
    assert_eq!(venue.state().places.len(), 1);
    assert_eq!(venue.state().resting(), 1);
    let owner = ran.owner();
    assert!(
        owner.contains("1 order on BTC_USDT_Perp may be the run's"),
        "{owner}"
    );
    assert!(owner.contains("did not cancel it"), "{owner}");
    for clear in [
        "every order of the run was seen to end",
        "every order of the run was cancelled",
    ] {
        assert!(!ran.report.contains(clear), "{clear}: {}", ran.report);
    }
    assert!(ran.printed.contains("OWNER GRVT's id"), "{}", ran.printed);
}

/// What the streams tell of an order under such a client id before its place is answered is that order's: it
/// ends nothing, and its trade counts once the answer gives GRVT's id.
#[tokio::test(start_paused = true)]
async fn a_place_waiting_for_its_answer_explains_what_is_told_of_it() {
    let late = Place::AnswersLate(Duration::from_secs(1));
    let knobs = Knobs {
        numbers: true,
        places: (1..=8).map(|n| (n, late)).collect(),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    assert!(!ran.printed.contains(MAY_BE), "{}", ran.printed);
    ran.says(&[
        ("6-fill", "a buy IOC filled whole"),
        ("6-fill", ", 1 trade"),
    ]);
    for order in ran.evidence["orders"].as_array().expect("the orders") {
        // One refused never gets an id of GRVT's.
        if order["end_known_by"] == "the answer" {
            continue;
        }
        let heard = order["event_ms"].as_u64().expect("an event");
        assert!(heard < 1000, "heard of only after its answer: {order}");
    }
    left_clean(&venue, &ran);
}

/// A live trade that may be the run's by its client id, and is of no order the run waits for: the steps end,
/// nothing is sent beside it, the position the run holds is left to the owner, and nothing says all clear.
#[tokio::test(start_paused = true)]
async fn a_trade_that_may_be_the_runs_ends_the_steps() {
    for (at, flags) in [(3, NO_FILL), (5, FILL)] {
        let knobs = Knobs {
            numbers: true,
            // GRVT never gives this one an id, so that the trade may be its.
            places: vec![(2, Place::Vanishes)],
            trades_beside: Some(at),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, flags).await;
        assert!(!ran.ok, "{}", ran.printed);
        assert_eq!(venue.state().places.len(), at, "{}", ran.printed);
        assert_eq!(venue.state().resting(), 0);
        assert!(ran.owner().contains("may be the run's"), "{}", ran.report);
        if at == 3 {
            assert!(ran.report.contains(MAY_BE), "{}", ran.report);
        } else {
            assert!(ran.owner().contains("position"), "{}", ran.report);
        }
        for clear in [
            "every order of the run was seen to end",
            "every order of the run was cancelled",
        ] {
            assert!(!ran.report.contains(clear), "{clear}: {}", ran.report);
        }
    }
}

/// A trade of someone else's told live ends the steps, though nothing is told of its order.
#[tokio::test(start_paused = true)]
async fn a_trade_that_is_not_the_runs_ends_the_steps() {
    let knobs = Knobs {
        trades_beside: Some(3),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "4-cancel", "an order that is not the run's");
    assert!(
        ran.owner()
            .contains("1 order or trade on BTC_USDT_Perp is not the run's"),
        "{}",
        ran.report
    );
    assert_eq!(venue.state().places.len(), 3);
    left_clean(&venue, &ran);
}

/// A reading by an order's id that is answered with another order says nothing of the one asked for.
#[tokio::test(start_paused = true)]
async fn a_reading_answered_with_another_order_is_none() {
    let knobs = Knobs {
        answers_another: Some(1),
        silent_ends: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    // The first order is over by its expiry, not filled as the other was.
    let first = &ran.evidence["orders"][0];
    assert_eq!(first["end"], "EXPIRED", "{first}");
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
}

/// An order GRVT refused and then lists as not taken yet is not over: it is not said to be.
#[tokio::test(start_paused = true)]
async fn an_order_refused_and_listed_as_pending_is_not_over() {
    let knobs = Knobs {
        hides: true,
        silent_ends: true,
        pending: true,
        places: vec![(1, Place::RefusedLists(2064))],
        timer: Timer::Never,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    assert!(!ran.ok);
    let shown = "GRVT showed the order of step 2-expiry open";
    assert!(ran.report.contains(shown), "{}", ran.report);
}

/// A second buy beside one that rests is refused where every order is sent.
#[tokio::test(start_paused = true)]
async fn no_order_is_sent_beside_one_that_rests() {
    run::TWICE.set(true);
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, NO_FILL).await;
    run::TWICE.set(false);
    ended_in(
        &ran,
        "2-expiry",
        "an earlier order of the run is open or in doubt",
    );
    assert_eq!(venue.state().places.len(), 1);
    left_clean(&venue, &ran);
}

/// A reading socket opened again that GRVT does not let follow every stream is not taken for one: it is
/// opened once more.
#[tokio::test(start_paused = true)]
async fn a_socket_that_follows_not_every_stream_is_opened_again() {
    // Three for the reading socket and three for the session, then the second of the socket opened again.
    let knobs = Knobs {
        loses: Some((0, 1)),
        refuses_follow: Some(8),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    for said in [
        "did not reopen: the v1.fill stream",
        "the reading socket was opened again",
    ] {
        assert_eq!(
            ran.printed.matches(said).count(),
            1,
            "{said}\n{}",
            ran.printed
        );
    }
    left_clean(&venue, &ran);
}

/// An event that never came shows as a gap, which is told; what it said is read.
#[tokio::test(start_paused = true)]
async fn a_gap_in_the_reading_stream_is_told() {
    let knobs = Knobs {
        drops: Some(3),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let gap = "a gap in the v1.order stream";
    assert_eq!(ran.printed.matches(gap).count(), 1, "{}", ran.printed);
    left_clean(&venue, &ran);
}

/// A member GRVT adds beside those of an answer or a frame is passed over, and named once at WARN: never
/// its value, nor a name that could be an id.
#[tokio::test(start_paused = true)]
async fn a_member_added_is_named_once_and_passed_over() {
    static LINES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    struct Capture;
    impl log::Log for Capture {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, record: &log::Record<'_>) {
            let line = format!("{} {}", record.level(), record.args());
            LINES.lock().expect("the lines").push(line);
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
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let lines = LINES.lock().expect("the lines");
    for name in ["addedLater", "<a name not shown>"] {
        for place in ["an answer", "a stream's frame"] {
            let said =
                format!("WARN GRVT sent a member the sample does not read, `{name}` in {place};");
            let times = lines.iter().filter(|l| l.starts_with(&said)).count();
            assert_eq!(times, 1, "{said}\n{lines:#?}");
        }
    }
    assert!(!lines.iter().any(|l| l.contains("5a5a5a5a")), "{lines:#?}");
}

// -- two connections

#[tokio::test(start_paused = true)]
async fn a_second_login_that_ends_the_first_ends_the_steps() {
    let knobs = Knobs {
        one_login: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "1-open", "");
    assert!(venue.state().places.is_empty());
    assert!(
        ran.step("1-open")
            .contains("login ended the reading socket's"),
        "{}",
        ran.report
    );
}

/// The reading socket lost for a moment is opened again and the steps go on; one that cannot be is not.
#[tokio::test(start_paused = true)]
async fn a_reading_socket_lost_is_opened_again_within_30_s() {
    let knobs = Knobs {
        loses: Some((0, 1)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs.clone()).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);

    let knobs = Knobs {
        logins: Some((3, Login::Status(500))),
        ..knobs
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    ended_in(
        &ran,
        "2-expiry",
        "the reading socket was lost, and not back in 30 s",
    );
    // The session cancelled the order, and nothing could be read of it.
    assert!(
        ran.owner().contains("an order of step 2-expiry"),
        "{}",
        ran.report
    );
    assert!(ran.owner().contains("unknown"), "{}", ran.report);
}

/// The session lost comes back by itself, and the steps go on.
#[tokio::test(start_paused = true)]
async fn a_session_lost_for_a_moment_goes_on() {
    let knobs = Knobs {
        loses: Some((1, 1)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
}

/// The session lost and not back in 30 s: the steps end, and Stop names what it cannot see ended.
#[tokio::test(start_paused = true)]
async fn a_session_that_does_not_come_back_ends_the_steps() {
    let knobs = Knobs {
        loses: Some((1, 1)),
        logins: Some((3, Login::Status(503))),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    ended_in(&ran, "2-expiry", "the session was not connected for 30 s");
    ran.says(&[("stop", "every order of the run was seen to end")]);
    assert_eq!(venue.state().places.len(), 1);
    left_clean(&venue, &ran);
}

// -- lists

/// Lists that lag are waited for, their lag told, and never taken for an end.
#[tokio::test(start_paused = true)]
async fn lists_that_lag_are_told_and_believed_late() {
    let knobs = Knobs {
        lag: Duration::from_secs(4),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    left_clean(&venue, &ran);
    for list in ["open orders", "positions", "fills"] {
        let [_, missed, longest] = ran.lag(list);
        // A reading every 1.25 s, three lists in turn.
        assert!(
            missed == 0 && (4_000..=9_000).contains(&longest),
            "{}",
            ran.report
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_list_that_never_agrees_ends_the_steps() {
    let knobs = Knobs {
        lag: Duration::from_secs(300),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    ended_in(&ran, "2-expiry", "a list still disagrees with the stream");
    left_clean(&venue, &ran);
}

#[tokio::test(start_paused = true)]
async fn a_history_that_lacks_an_order_fails_its_step() {
    let knobs = Knobs {
        forgets: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(!ran.ok);
    ran.says(&[("10-history", "the histories lack 1 order and 0 trades")]);
}

/// Before each seed every earlier order is read again: by its id, in the history where GRVT finds only open
/// orders by theirs, and one that is nowhere stops the run.
#[tokio::test(start_paused = true)]
async fn an_earlier_order_found_nowhere_seeds_nothing() {
    let knobs = Knobs {
        finds_open_only: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs.clone()).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);

    let knobs = Knobs {
        forgets: true,
        ..knobs
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(
        &ran,
        "4-cancel",
        "an earlier order of the run is found nowhere at GRVT",
    );
    assert_eq!(venue.state().places.len(), 2);
}

// -- answers that do not come

/// A place never answered is never sent again: the steps end, and Stop finds the order and cancels it.
#[tokio::test(start_paused = true)]
async fn a_place_never_answered_is_not_sent_again() {
    let knobs = Knobs {
        places: vec![(1, Place::RestsUnanswered)],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--short-expiry-s 59").await;
    ended_in(&ran, "2-expiry", "it may rest, and is not sent again");
    assert_eq!(venue.state().places.len(), 1);
    left_clean(&venue, &ran);
}

/// Step 3's create blocked by its cancel leaves no trace: decision 0198 ends it, and the steps go on.
#[tokio::test(start_paused = true)]
async fn a_create_blocked_by_its_cancel_is_waited_out() {
    let knobs = Knobs {
        places: vec![(2, Place::Vanishes)],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    ran.says(&[
        ("3-race", "the place was not answered"),
        ("3-race", "GRVT never had it (decision 0198)"),
    ]);
    left_clean(&venue, &ran);
}

/// Step 3's place refused: for a reason of its own it ends the steps, and under a code that does not say why
/// the report gives the code and claims nothing.
#[tokio::test(start_paused = true)]
async fn a_refusal_in_the_race_is_told_as_what_it_says() {
    let of = |code| Knobs {
        places: vec![(2, Place::Refused(code))],
        ..Knobs::default()
    };
    let venue = Venue::start(of(2064)).await;
    let ran = go(&venue, None, NO_FILL).await;
    let why = "the place was refused, and not for its cancel: InvalidPrice (code 2064)";
    ended_in(&ran, "3-race", why);
    assert!(!ran.report.contains("the cancel won"), "{}", ran.report);
    left_clean(&venue, &ran);

    let venue = Venue::start(of(2082)).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(ran.ok, "{}\n{}", ran.printed, ran.report);
    let said =
        "the place was refused, Other (code 2082), which does not say whether its cancel was";
    ran.says(&[("3-race", said)]);
    assert!(!ran.report.contains("the cancel won"), "{}", ran.report);
    left_clean(&venue, &ran);
}

/// A place refused in its answer that rests all the same: Stop cancels it, and the report names it.
#[tokio::test(start_paused = true)]
async fn an_order_refused_that_rests_is_cancelled_and_named() {
    // Shown by its event; by its id alone, its event lost with the reading socket; by the list alone.
    for (loses, hides) in [(None, false), (Some((0, 1)), false), (Some((0, 1)), true)] {
        let knobs = Knobs {
            places: vec![(1, Place::RefusedRests(2064))],
            loses,
            hides,
            timer: Timer::Never,
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, "--short-expiry-s 59").await;
        ended_in(&ran, "2-expiry", "");
        ran.says(&[
            ("stop", "GRVT showed the order of step 2-expiry open"),
            ("stop", "every order of the run was cancelled, or had ended"),
        ]);
        assert_eq!(ran.evidence["orders"][0]["end"], "CLIENT_CANCEL");
        assert_eq!(venue.state().cancels.len(), 1, "{}", ran.printed);
        assert_eq!(venue.state().places.len(), 1);
        left_clean(&venue, &ran);
    }
}

/// An order taken for never had (decision 0198) that GRVT then shows open: the steps end, Stop cancels it.
#[tokio::test(start_paused = true)]
async fn an_order_never_had_that_rests_is_cancelled_and_named() {
    let knobs = Knobs {
        places: vec![(2, Place::Haunts(Duration::from_secs(75)))],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    assert!(!ran.ok);
    ran.says(&[
        ("3-race", "GRVT never had it (decision 0198)"),
        ("stop", "GRVT showed the order of step 3-race open"),
        ("stop", "every order of the run was cancelled, or had ended"),
    ]);
    assert_eq!(ran.evidence["orders"][1]["end"], "CLIENT_CANCEL");
    left_clean(&venue, &ran);
}

/// An order that ended by its own event and that the list of open orders shows to the last: named for the
/// owner, and not every order is said to have ended.
#[tokio::test(start_paused = true)]
async fn an_ended_order_still_listed_is_named() {
    let knobs = Knobs {
        lingers: Some(1),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "2-expiry", "a list still disagrees with the stream");
    ran.says(&[(
        "stop",
        "GRVT disagrees with itself on the order of step 2-expiry",
    )]);
    let said = "an order of step 2-expiry on BTC_USDT_Perp ended by GRVT's own word (EXPIRED)";
    assert!(ran.owner().contains(said), "{}", ran.report);
    assert!(
        !ran.report.contains("every order of the run was"),
        "{}",
        ran.report
    );
    let id = client_id(&venue.state().places[0]);
    assert!(
        ran.printed
            .contains(&format!("OWNER its client id is {id}"))
    );
}

/// An end the stream told stands when the refusal comes after it.
#[tokio::test(start_paused = true)]
async fn an_end_the_stream_told_stands_over_a_later_answer() {
    let late = Place::RefusedLate(2064, Duration::from_secs(2));
    let knobs = Knobs {
        places: vec![(1, late)],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "2-expiry", "a place was refused");
    let order = &ran.evidence["orders"][0];
    assert_eq!(order["end"], "FAIL_POST_ONLY", "{order}");
    assert_eq!(order["end_known_by"], "its event");
    assert!(order["ended_ms"].as_u64().expect("a time") < 2_000);
    left_clean(&venue, &ran);
}

/// A connection's failure is told by its step and cause, without a library's own words.
#[test]
fn a_connections_failure_quotes_nothing() {
    use fbc_runtime::{Cause, Step};
    let quoted = Cause::Detail("bad header: id 1234567890123456".to_owned());
    let said = auth_grvt::failed(Step::Http, &quoted);
    assert!(said.ends_with(" failed"), "{said}");
    let said = auth_grvt::failed(Step::Http, &Cause::Status(503));
    assert!(said.ends_with(" failed: status 503"), "{said}");
}

/// A refusal by the registry's own cap: the files hold its name, and no cap, size or client id.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_the_registrys_is_told_by_its_name_alone() {
    run::ONE_LOT.set(true);
    let venue = Venue::start(Knobs::default()).await;
    let ran = go(&venue, None, NO_FILL).await;
    run::ONE_LOT.set(false);
    let why = "the order was refused before it was sent (Capped, RestingCap)";
    ended_in(&ran, "2-expiry", why);
    assert_eq!(
        ran.evidence["ended_early"],
        format!("in 2-expiry: {why}").as_str()
    );
    // The whole of it is on the terminal.
    assert!(ran.printed.contains("Lots("), "{}", ran.printed);
    for text in [&ran.report, &ran.evidence.to_string()] {
        for held in ["Lots", "ClientOrderId", "cap:"] {
            assert!(!text.contains(held), "{held}: {text}");
        }
    }
    assert!(venue.state().places.is_empty());
}

/// A place lost outside step 3 ends the steps; nothing of it is found, so Stop names it, as unknown.
#[tokio::test(start_paused = true)]
async fn a_place_lost_outside_the_race_is_named_as_unknown() {
    let knobs = Knobs {
        places: vec![(3, Place::Vanishes)],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "4-cancel", "it may rest, and is not sent again");
    assert!(
        ran.owner().contains("an order of step 4-cancel"),
        "{}",
        ran.report
    );
    assert!(
        ran.owner().contains("whether it does is unknown"),
        "{}",
        ran.report
    );
    assert_eq!(venue.state().places.len(), 3);
}

/// A refusal where the step expects none ends the steps: of a place, of a cancel, of the timer.
#[tokio::test(start_paused = true)]
async fn a_refusal_or_silence_where_none_is_expected_ends_the_steps() {
    let of = |place, cancels, refreshes| Knobs {
        places: place,
        cancels,
        refreshes,
        ..Knobs::default()
    };
    for (knobs, step, why) in [
        (
            of(vec![(3, Place::Refused(2064))], None, None),
            "4-cancel",
            "a place was refused",
        ),
        (
            of(vec![], None, Some((2, Goes::Refused(6000)))),
            "2-expiry",
            "a refresh of the timer was refused",
        ),
        (
            of(vec![], None, Some((2, Goes::Unanswered))),
            "2-expiry",
            "a refresh of the timer was not answered",
        ),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, "--short-expiry-s 59").await;
        ended_in(&ran, step, why);
        left_clean(&venue, &ran);
    }
    // A cancel GRVT does not act on: the order outlives Stop's cancels, and the timer ends it.
    for (goes, why) in [
        (Goes::Refused(2301), "a cancel was refused"),
        (Goes::Unanswered, "a cancel was not answered"),
        (Goes::Ignored, "was not seen to end in 30 s"),
    ] {
        let venue = Venue::start(of(vec![], Some((2, goes)), None)).await;
        let ran = go(&venue, None, NO_FILL).await;
        ended_in(&ran, "4-cancel", why);
        ran.says(&[("stop", "every order of the run was seen to end")]);
        assert!(ran.printed.contains("WAITING up to"), "{}", ran.printed);
        left_clean(&venue, &ran);
    }
}

/// An order nothing ends, neither a cancel nor the timer: Stop names it for the owner.
#[tokio::test(start_paused = true)]
async fn an_order_that_outlives_everything_is_named() {
    let knobs = Knobs {
        cancels: Some((2, Goes::Ignored)),
        timer: Timer::Never,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--long-expiry-s 3600").await;
    ended_in(&ran, "4-cancel", "was not seen to end in 30 s");
    ran.says(&[("stop", "1 order of the run not seen to end")]);
    let owner = ran.owner();
    assert!(
        owner.contains("an order of step 4-cancel on BTC_USDT_Perp"),
        "{owner}"
    );
    assert!(owner.contains("last seen to rest"), "{owner}");
    assert!(owner.contains("cancel it by hand"), "{owner}");
    // Its client id, for the owner to find it by, is on the terminal alone.
    let id = client_id(&venue.state().places[2]);
    assert!(
        ran.printed
            .contains(&format!("OWNER its client id is {id}"))
    );
    assert_eq!(venue.state().resting(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_post_only_that_rests_through_the_touch_ends_the_steps() {
    let knobs = Knobs {
        crosses_rest: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "5-cross", "was accepted and rests");
    left_clean(&venue, &ran);
}

// -- fills

/// A resting order that fills: closed at Stop with --allow-fill, and the owner's to close without.
#[tokio::test(start_paused = true)]
async fn a_fill_not_asked_for_ends_the_steps() {
    let knobs = Knobs {
        places: vec![(1, Place::Trades(Decimal::ONE, Duration::from_secs(8)))],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs.clone()).await;
    let ran = go(&venue, None, FILL).await;
    ended_in(&ran, "2-expiry", "filled, which it was not to");
    ran.says(&[
        ("stop", "the position is closed"),
        ("stop", "shows no position"),
    ]);
    assert_eq!(venue.state().places.len(), 2);
    left_clean(&venue, &ran);

    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "2-expiry", "filled, which it was not to");
    assert_eq!(venue.state().places.len(), 1);
    assert!(
        ran.owner()
            .contains("the position on BTC_USDT_Perp is held (--allow-fill was not given)")
    );
    assert_eq!(venue.state().position(), dec("0.004"));
}

/// A resting order that fills in part: the rest is cancelled first, and what is left is worth less than
/// GRVT's smallest order, so it is the owner's.
#[tokio::test(start_paused = true)]
async fn a_part_too_small_to_close_is_the_owners() {
    let half = dec("0.5");
    for (knobs, step) in [
        (
            Knobs {
                places: vec![(1, Place::Trades(half, Duration::from_secs(8)))],
                ..Knobs::default()
            },
            "2-expiry",
        ),
        (
            Knobs {
                part: half,
                ..Knobs::default()
            },
            "6-fill",
        ),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, FILL).await;
        assert!(!ran.ok);
        ran.says(&[(step, "")]);
        let owner = ran.owner();
        assert!(owner.contains("is held"), "{owner}");
        assert!(
            owner.contains("less than GRVT's smallest order value"),
            "{owner}"
        );
        assert_eq!(venue.state().resting(), 0);
        assert_eq!(venue.state().position(), dec("0.002"));
        let sells = |p: &&Value| p["params"]["order"]["legs"][0]["is_buying_asset"] == false;
        assert_eq!(venue.state().places.iter().filter(sells).count(), 0);
    }
}

/// Closes that trade nothing: three are sent over the whole run, Stop's included, and the position is named.
#[tokio::test(start_paused = true)]
async fn a_position_that_three_closes_leave_is_the_owners() {
    let knobs = Knobs {
        no_bids: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    let why = "three closing orders did not close the position";
    ended_in(&ran, "6-fill", why);
    assert!(ran.owner().contains(why), "{}", ran.owner());
    let sells = |p: &&Value| p["params"]["order"]["legs"][0]["is_buying_asset"] == false;
    assert_eq!(venue.state().places.iter().filter(sells).count(), 3);
    assert_eq!(venue.state().position(), dec("0.004"));
}

/// A price that rose past the owner's cap: the close is refused here, never sent, and the position named.
#[tokio::test(start_paused = true)]
async fn a_cap_that_refuses_the_close_leaves_it_to_the_owner() {
    let knobs = Knobs {
        jump: dec("1.2"),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, "--allow-fill --resting-cap-usd 255").await;
    ended_in(&ran, "6-fill", "beyond a cap of yours");
    assert!(
        ran.owner().contains("is held (an order was not sent"),
        "{}",
        ran.owner()
    );
    assert_eq!(venue.state().position(), dec("0.004"));
}

/// An order that fills while no session is open is the owner's to close, --allow-fill or not.
#[tokio::test(start_paused = true)]
async fn a_fill_with_no_session_open_is_the_owners() {
    // The sixth buy with --allow-fill and the close before it: step 8's.
    let knobs = Knobs {
        places: vec![(8, Place::Trades(Decimal::ONE, Duration::from_secs(40)))],
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    ended_in(
        &ran,
        "8-timer",
        "the order's end is not the timer's: FILLED",
    );
    assert!(
        ran.owner().contains("filled while no session was open"),
        "{}",
        ran.owner()
    );
    assert_eq!(venue.state().position(), dec("0.004"));
    assert_eq!(venue.state().places.len(), 8);
}

// -- what is not the run's

#[tokio::test(start_paused = true)]
async fn an_order_that_is_not_the_runs_ends_the_steps_and_is_named() {
    let knobs = Knobs {
        stranger: Some(3),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "4-cancel", "an order that is not the run's");
    assert!(
        ran.owner()
            .contains("1 order or trade on BTC_USDT_Perp is not the run's")
    );
    // The run's own is gone, and the other is as it was.
    assert_eq!(venue.state().resting(), 1);
    ran.says(&[("stop", "every order of the run was seen to end")]);
}

#[tokio::test(start_paused = true)]
async fn a_position_that_is_not_the_runs_ends_the_steps_and_is_named() {
    let knobs = Knobs {
        elsewhere: Some(1),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(&ran, "2-expiry", "a position that is not the run's");
    let owner = ran.owner();
    assert!(
        owner.contains("a position on ETH_USDT_Perp is not the run's"),
        "{owner}"
    );
    left_clean(&venue, &ran);
}

/// The market is Started only on the position the session's own first reading gave (decision 0201 item 2).
#[tokio::test(start_paused = true)]
async fn a_market_the_session_does_not_read_as_flat_is_not_started() {
    let knobs = Knobs {
        held_in_session: true,
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    ended_in(
        &ran,
        "1-open",
        "the session's first reading does not show the market flat",
    );
    assert!(venue.state().places.is_empty());
}

// -- refusals by region, by rate, and a login host that is down

#[tokio::test(start_paused = true)]
async fn a_451_ends_the_steps_wherever_it_comes() {
    let region = "GRVT serves no one where this runs (451)";
    for (knobs, step) in [
        (
            Knobs {
                logins: Some((1, Login::Status(451))),
                ..Knobs::default()
            },
            "account",
        ),
        (
            Knobs {
                logins: Some((2, Login::Status(451))),
                ..Knobs::default()
            },
            "1-open",
        ),
        (
            Knobs {
                places: vec![(1, Place::Refused(451))],
                ..Knobs::default()
            },
            "2-expiry",
        ),
        (
            Knobs {
                refreshes: Some((1, Goes::Refused(451))),
                ..Knobs::default()
            },
            "1-open",
        ),
        (
            Knobs {
                touches: Some((2, 451)),
                ..Knobs::default()
            },
            "2-expiry",
        ),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, FILL).await;
        ended_in(&ran, step, region);
        assert!(venue.state().places.len() <= 1);
        left_clean(&venue, &ran);
        if step == "account" {
            assert!(ran.owner().contains("unknown"), "{}", ran.report);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_rate_refusal_ends_the_steps() {
    let rate = "GRVT refused a request for its rate";
    for (knobs, step) in [
        (
            Knobs {
                places: vec![(1, Place::Refused(1006))],
                ..Knobs::default()
            },
            "2-expiry",
        ),
        (
            Knobs {
                read: Some((1, 1006)),
                ..Knobs::default()
            },
            "2-expiry",
        ),
        (
            Knobs {
                logins: Some((2, Login::Status(429))),
                ..Knobs::default()
            },
            "1-open",
        ),
    ] {
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, "--short-expiry-s 59").await;
        ended_in(&ran, step, rate);
        left_clean(&venue, &ran);
    }
}

/// A 451 once the run holds a position: nothing more is placed, not even what would close it.
#[tokio::test(start_paused = true)]
async fn no_order_closes_a_position_after_a_451() {
    let knobs = Knobs {
        lists: Some((5, 451)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, FILL).await;
    assert!(!ran.ok);
    assert_eq!(venue.state().places.len(), 5, "{}", ran.printed);
    assert!(!venue.state().position().is_zero());
    let why = "GRVT takes no order from where this runs: a position is left";
    assert!(ran.printed.contains(why), "{}", ran.printed);
    assert!(ran.owner().contains("position"), "{}", ran.report);
}

/// The lists refused from a step on: what the sub-account holds at the end is said to be unknown, never none.
#[tokio::test(start_paused = true)]
async fn lists_that_cannot_be_read_at_the_end_leave_it_unknown() {
    let knobs = Knobs {
        lists: Some((3, 1002)),
        ..Knobs::default()
    };
    let venue = Venue::start(knobs).await;
    let ran = go(&venue, None, NO_FILL).await;
    let owner = ran.owner();
    for unknown in [
        "is unknown: it could not be read",
        "open orders are unknown",
    ] {
        assert!(owner.contains(unknown), "{unknown}: {owner}");
    }
    assert!(
        !ran.printed.contains("shows no position"),
        "{}",
        ran.printed
    );
    ran.says(&[("stop", "every order of the run was seen to end")]);
    assert_eq!(ran.evidence["ok"], false);
    left_clean(&venue, &ran);
}

/// The login host down once the session was dropped: Stop cannot open one of its own, says so, and the timer
/// ends the order.
#[tokio::test(start_paused = true)]
async fn a_login_host_down_at_stop_leaves_the_timer_to_end_the_order() {
    for login in [Login::Status(503), Login::Never] {
        let knobs = Knobs {
            logins: Some((4, login)),
            ..Knobs::default()
        };
        let venue = Venue::start(knobs).await;
        let ran = go(&venue, None, NO_FILL).await;
        ended_in(&ran, "7-drop", "the session was not connected for 30 s");
        assert!(
            ran.printed
                .contains("the session to cancel on did not open"),
            "{}",
            ran.printed
        );
        ran.says(&[("stop", "every order of the run was seen to end")]);
        left_clean(&venue, &ran);
        assert_eq!(venue.state().places.len(), 5);
    }
}
