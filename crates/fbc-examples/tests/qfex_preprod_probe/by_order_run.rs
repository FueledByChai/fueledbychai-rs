//! FBC-cz6w's done line (decision 0164 items 5 and 11): the probe's trades-by-order step, run
//! against the QFEX model ([`super::model`]) on 127.0.0.1 under `production_probe` with loopback
//! origins. Declared by path in `tests/qfex_preprod_probe.rs`, as the place stages' proofs are.
//! No request reaches a venue, and every id, price, size and key is made up.
//!
//! The model answers a `get_user_trades` page asked by `order_id` with that order's rows alone,
//! from its offset, at most its limit, as QFEX's get_user_trades page documents its `order_id`,
//! `offset` and `limit` filters (QFEX production has never been asked one, which is why the
//! step exists); its knobs answer as a venue ignoring `order_id`, ignoring the offset, or
//! listing rows for an id it never placed would. Its history holds two orders of no run, one
//! with three rows and one with one.
//!
//! - `--trades-by-order` is bounded, refused given twice, without `--production`, and beside
//!   `--arm`, `--place-stages` and `--hold-secs`, each naming the flags and never a value
//!   (`the_flag_is_bounded_and_refused_beside_the_other_modes_and_without_production`), and the
//!   run is refused before anything connects as every run is
//!   (`the_step_is_refused_before_anything_connects_as_every_run_is`);
//! - on a model honouring `order_id` and the offset, each named account in turn: the reads
//!   before, one socket that authenticates and sends `get_user_trades` pages alone, the whole
//!   read, each order's reads at the configured page size and at 1, the never-placed id, the
//!   reads after; each frame asked by order byte-equal to `user_trades_by_order_body` for the
//!   same id and page; every count of decision 0164 item 11; no arm, place, cancel or
//!   subscription on any socket; and no id, price or size in the report or the evidence
//!   (`on_a_model_honouring_order_id_each_count_is_reported_and_nothing_arms_or_places`);
//! - each knob's counts: ignoring `order_id`
//!   (`a_venue_ignoring_order_id_shows_rows_of_other_orders`), ignoring the offset, answered in
//!   the documented envelope with a count (`a_venue_ignoring_the_offset_shows_repeated_rows`),
//!   and rows for the never-placed id (`rows_for_the_never_placed_id_are_counted`);
//! - `--trades-by-order` holding the read to that many orders
//!   (`max_orders_holds_the_reads_to_that_many_orders`);
//! - a provider rate refusal stopping the step and the run, on a page asked by order id and on
//!   the whole read (`a_rate_refusal_on_a_page_asked_by_order_id_stops_the_step_and_the_run`,
//!   `a_rate_refusal_on_the_whole_read_stops_the_step_before_any_page_by_order`);
//! - a venue omitting a trade, shown missing at the configured page size and skipped at 1
//!   (`a_venue_omitting_a_trade_shows_it_missing_and_skipped`), and orders in no venue id's form
//!   and rows with no trade id counted, the first never asked
//!   (`orders_in_no_venue_id_form_and_rows_with_no_trade_id_are_counted`);
//! - a refused authentication ending the account's reads
//!   (`a_refused_authentication_ends_the_accounts_reads`), and a position before the step
//!   starting none and one after it stopping the run
//!   (`a_position_before_the_step_starts_none_and_one_after_it_stops_the_run`);
//! - a page the shared limiter has no room for not sent, ending its read alone
//!   (`a_page_the_shared_limiter_has_no_room_for_is_not_sent_and_ends_its_read`), and a whole
//!   read still paging at the patience cut there
//!   (`a_whole_read_still_paging_at_the_patience_is_cut_there`);
//! - a page whose write did not finish, its frame queued on the socket and not flushed (a test
//!   hook, `probe_args::StepHooks::uncertain_step_write`, since on loopback every write finishes
//!   at once), ending the account's reads with no further request written on its socket, only
//!   its close, which carries the queued frame out, and counted apart from the frames written,
//!   on a page asked by order id whose write ran past `--read-wait-ms`
//!   (`a_page_by_order_whose_write_did_not_finish_ends_the_accounts_reads`), on a page of the
//!   whole read the socket refused
//!   (`a_whole_read_page_whose_write_the_socket_refused_ends_the_accounts_reads`), on the
//!   authentication (`an_authentication_whose_write_did_not_finish_ends_the_accounts_reads`), and
//!   on the never-placed id's page, the socket's last request, where it still sets the account's
//!   error (`the_never_placed_ids_page_whose_write_did_not_finish_ends_the_accounts_reads`);
//! - the owner's Ctrl-C while a step socket closes (a test hook,
//!   `probe_args::StepHooks::step_close_wait`, holding the close once its close frame is
//!   written): on the last socket it stops the step and the run, the reads after it still made
//!   (`ctrl_c_while_the_last_step_socket_closes_stops_the_step_and_the_run`), on an earlier one
//!   the step halts before the next socket opens
//!   (`ctrl_c_while_an_earlier_step_socket_closes_halts_before_the_next_one_opens`), and after a
//!   provider rate refusal halted the step it is dropped unrecorded, reaching no `outside`
//!   (`ctrl_c_while_a_step_socket_closes_after_the_step_halted_is_dropped_unrecorded`);
//! - an err ending that read alone (`an_err_ends_that_read_alone_and_the_run_goes_on`), a whole
//!   read cut at a repeated page (`a_whole_read_cut_at_a_repeated_page_is_said_cut`), a page not
//!   answered ending the account's reads
//!   (`a_page_not_answered_ends_the_accounts_reads_and_the_run_goes_on`), an order's read at the
//!   configured page size kept when its read at 1 goes unanswered
//!   (`a_page_at_one_not_answered_keeps_the_orders_read_at_the_configured_size`), an err on the
//!   never-placed id's page said no page and never empty
//!   (`an_err_on_the_never_placed_id_is_said_no_page_and_never_empty`), and the owner's Ctrl-C
//!   stopping the step, the reads after it still made
//!   (`ctrl_c_stops_the_step_and_the_reads_after_it_are_made`).

use super::*;

use by_order::{AT_BY_ORDER, AT_WHOLE, ByOrder, End, Ended, NEVER_UNASKED, Never, One};
use fbc_core::{Namespace, VenueOrderId};
use fbc_venue_qfex::account_reads::{PageAsk, user_trades_by_order_body};
use model::{BeforeTrades, HISTORY_PRICE, HISTORY_SIZE, Limited, QfexModel, Venue};

/// The order the model's history lists with three rows.
const A: &str = "33333333-3333-4333-8333-00000000000a";
/// The order it lists with one.
const B: &str = "33333333-3333-4333-8333-00000000000b";
/// A's trades, in the order the pages list them.
const A_TRADES: [&str; 3] = [
    "77777777-7777-4777-8777-0000000000a1",
    "77777777-7777-4777-8777-0000000000a2",
    "77777777-7777-4777-8777-0000000000a3",
];
/// B's one trade.
const B_TRADE: &str = "77777777-7777-4777-8777-0000000000b1";
/// The trade of a row naming no order.
const UNNAMED_TRADE: &str = "77777777-7777-4777-8777-0000000000c1";
/// An order named in no venue id's form, with its one trade.
const UNFORMED: &str = "ORDER-NOT-A-VENUE-ID";
const UNFORMED_TRADE: &str = "77777777-7777-4777-8777-0000000000d1";
/// An order whose one row carries no trade id.
const E: &str = "33333333-3333-4333-8333-00000000000e";

/// The model's history: A's three rows, then B's one.
fn history() -> QfexModel {
    QfexModel {
        history: vec![
            (A.to_owned(), A_TRADES.map(str::to_owned).to_vec()),
            (B.to_owned(), vec![B_TRADE.to_owned()]),
        ],
        ..QfexModel::default()
    }
}

/// The step's command line on the model's origins, writing under `dir`, asking at most `max`
/// orders at a configured page size of 2, so the whole read and A's read page.
fn argv(dir: &Path, venue: &Venue, max: &str) -> Vec<String> {
    let evidence = dir.join("evidence");
    let all = [
        "--production",
        "--evidence-dir",
        evidence.to_str().unwrap(),
        "--trades-by-order",
        max,
        "--trade-url",
        &venue.trade_url(),
        "--rest-url",
        &venue.rest_url(),
        "--mds-url",
        &venue.mds_url(),
        "--page-size",
        "2",
        "--read-wait-ms",
        "1000",
        "--connect-wait-ms",
        "1000",
    ];
    all.map(str::to_owned).to_vec()
}

/// The step's options and what it asks for, parsed from `argv`.
fn parsed(argv: Vec<String>) -> (Options, ByOrder) {
    match probe_args::parse_with_home(argv, None) {
        Ok(Parsed::ByOrder(opts, by)) => (*opts, by),
        other => panic!("not a trades-by-order run: {other:?}"),
    }
}

/// Runs the step parsed from `argv` against `venue` with `env`, the owner's interrupt being
/// `interrupt`: its outcome or refusal, and what it printed.
async fn step_run(
    venue: &Venue,
    argv: Vec<String>,
    env: &HashMap<&'static str, String>,
    interrupt: stage::Interrupt,
) -> (Result<stage::Outcome, String>, String) {
    step_run_as(venue, argv, env, interrupt, user()).await
}

/// [`step_run`] for the provider user `rate_user`, whose shared limiter the test may fill.
async fn step_run_as(
    venue: &Venue,
    argv: Vec<String>,
    env: &HashMap<&'static str, String>,
    interrupt: stage::Interrupt,
    rate_user: RateUserKey,
) -> (Result<stage::Outcome, String>, String) {
    step_run_hooked(venue, argv, env, interrupt, rate_user, |_| {}).await
}

/// [`step_run_as`] with the test hooks `hooked` sets on the step ([`probe_args::StepHooks`]), for
/// a path no flag and no answer of the model reaches.
async fn step_run_hooked(
    venue: &Venue,
    argv: Vec<String>,
    env: &HashMap<&'static str, String>,
    interrupt: stage::Interrupt,
    rate_user: RateUserKey,
    hooked: impl FnOnce(&mut probe_args::StepHooks),
) -> (Result<stage::Outcome, String>, String) {
    let (mut opts, mut by) = parsed(argv);
    opts.rate_user = rate_user;
    hooked(&mut by.test);
    let printed = venue.printed();
    let lookup = |var: &str| env.get(var).cloned();
    let out: stage::Out = Rc::new(RefCell::new(printed.clone()));
    let ran = stage::run_by_order_until(&opts, by, &lookup, out, interrupt).await;
    (ran, printed.text())
}

/// The step run parsed from `argv` against `venue` with `env`, with no interrupt and the test
/// hooks `hooked` sets: its evidence, which a run of every outcome writes.
async fn ran_hooked(
    venue: &Venue,
    argv: Vec<String>,
    env: &HashMap<&'static str, String>,
    hooked: impl FnOnce(&mut probe_args::StepHooks),
) -> Evidence {
    let pending = Box::pin(std::future::pending());
    let ran = step_run_hooked(venue, argv, env, pending, user(), hooked).await;
    ran.0.unwrap().evidence
}

/// Whether the run's `n`th step socket, from 0, has sent its close frame: the model saw the
/// client's close on it, so the step's reads on it are over.
fn step_closed(venue: &Venue, n: usize) -> bool {
    let conns = venue.trade.connections();
    let trades = |c: &usize| {
        let frames = received(&venue.trade, *c);
        frames.iter().any(|f| f.contains("get_user_trades"))
    };
    let steps: Vec<usize> = (0..conns.len()).filter(trades).collect();
    steps.get(n).is_some_and(|c| conns[*c].client_closed)
}

/// Where the model orders (FBC-ydat), a freeze of a clock paused from the test's start, so it
/// moves only by [`past_the_close`]'s advance: a step socket's close, held by the test hook
/// `step_close_wait`, then ends only after the test pressed Ctrl-C on the stub's record of its
/// close frame. Unordered, none: the paused clock runs ahead whenever the runtime idles.
fn closing_frozen(venue: &Venue) -> Option<std::sync::mpsc::Sender<()>> {
    venue.ordering().ordered.then(freeze)
}

/// Until `done`, a stub's record the drive presses on: where the model orders, as [`until`]
/// waits, the clock frozen by [`closing_frozen`], so the close's hold cannot end meanwhile;
/// unordered, polling the paused clock a millisecond at a time, so it runs ahead whenever the
/// runtime idles, as it would with nothing holding it, while the record comes late (FBC-ydat).
async fn until_closing(venue: &Venue, what: &str, done: impl Fn() -> bool) {
    if venue.ordering().ordered {
        return until(what, done).await;
    }
    let began = std::time::Instant::now();
    while !done() {
        assert!(
            began.elapsed() < Duration::from_secs(60),
            "{what}: not within 60 s"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Moves the clock past the close's hold of 1500 ms, then lets it run on the wall clock.
async fn past_the_close(frozen: Option<std::sync::mpsc::Sender<()>>) {
    tokio::time::advance(Duration::from_millis(1_501)).await;
    tokio::time::resume();
    drop(frozen);
}

/// [`step_run`] with no interrupt, its evidence, and what it printed.
async fn ran(
    venue: &Venue,
    dir: &Path,
    max: &str,
    env: &HashMap<&'static str, String>,
) -> Evidence {
    let pending = Box::pin(std::future::pending());
    let (ran, printed) = step_run(venue, argv(dir, venue, max), env, pending).await;
    let outcome = ran.unwrap();
    let done = if outcome.ok {
        "DONE ok"
    } else {
        "DONE INCOMPLETE"
    };
    assert!(printed.contains(done), "{printed}");
    outcome.evidence
}

/// The text frames each step socket received, in connection order: every connection that was
/// sent a `get_user_trades` page.
fn step_sockets(venue: &Venue) -> Vec<Vec<String>> {
    let conns = venue.trade.connections().len();
    let all = (0..conns).map(|n| received(&venue.trade, n));
    all.filter(|frames| frames.iter().any(|f| f.contains("get_user_trades")))
        .collect()
}

/// Each page a step socket asked by order id, as `(order id, limit, offset)`.
fn asked_by_order(frames: &[String]) -> Vec<(String, u64, u64)> {
    let asked = frames.iter().map(|f| json(f)).filter_map(|v| {
        let order = v["params"]["order_id"].as_str()?.to_owned();
        let (limit, offset) = (
            v["params"]["limit"].as_u64()?,
            v["params"]["offset"].as_u64()?,
        );
        Some((order, limit, offset))
    });
    asked.collect()
}

/// `text` as a venue order id, as the adapter's decoders make one.
fn venue_id(text: &str) -> VenueOrderId {
    let made = fbc_core::dispatch(&probe_caps(), Namespace::new(1), |s| s.venue_order_id(text));
    made.unwrap()
}

/// Asserts every frame `frames` asks by order id is the adapter's own body for that id and page,
/// byte for byte, with no `start_ts` and no `end_ts` (decision 0164 item 5).
fn assert_bodies(frames: &[String]) {
    for frame in frames.iter().filter(|f| f.contains("order_id")) {
        let v = json(frame);
        let order = v["params"]["order_id"].as_str().unwrap();
        let limit = u16::try_from(v["params"]["limit"].as_u64().unwrap()).unwrap();
        let offset = u32::try_from(v["params"]["offset"].as_u64().unwrap()).unwrap();
        let ask = PageAsk::new(limit, offset).unwrap();
        assert_eq!(*frame, user_trades_by_order_body(&venue_id(order), ask));
        assert!(
            !frame.contains("start_ts") && !frame.contains("end_ts"),
            "{frame}"
        );
    }
}

/// Asserts no socket of the run was sent an arm, a place, a cancel or a subscription.
fn assert_nothing_armed_or_placed(venue: &Venue) {
    for n in 0..venue.trade.connections().len() {
        for frame in received(&venue.trade, n) {
            let kind = json(&frame)["type"].as_str().unwrap_or_default().to_owned();
            let barred = [
                "cancel_on_disconnect",
                "add_order",
                "cancel_order",
                "subscribe",
            ];
            assert!(!barred.contains(&kind.as_str()), "{frame}");
        }
    }
}

/// The never-placed id the step asked for on `frames`: the one order id asked that is none of
/// the model's.
fn never_placed(frames: &[String]) -> String {
    let asked = asked_by_order(frames).into_iter().map(|(order, ..)| order);
    let mut others: Vec<String> = asked.filter(|o| ![A, B, E].contains(&o.as_str())).collect();
    others.dedup();
    assert_eq!(others.len(), 1, "{others:?}");
    others.remove(0)
}

/// The report and the evidence under `dir`.
fn outputs(dir: &Path) -> (String, Value) {
    let evidence = dir.join("evidence");
    let report = fs::read_to_string(evidence.join("report.md")).unwrap();
    let json = fs::read_to_string(evidence.join("evidence.json")).unwrap();
    (report, serde_json::from_str(&json).unwrap())
}

/// Asserts no id, price or size the model's history or the step's never-placed id `never` holds
/// is in the report or the evidence, both of which pass the privacy check and hold no credential.
fn assert_no_value(dir: &Path, never: &str) {
    let evidence = dir.join("evidence");
    let (report, json) = outputs(dir);
    let json = json.to_string();
    let values = [
        A,
        B,
        E,
        B_TRADE,
        UNNAMED_TRADE,
        UNFORMED,
        UNFORMED_TRADE,
        HISTORY_PRICE,
        HISTORY_SIZE,
        "0.000913",
        never,
    ];
    for value in values.iter().chain(A_TRADES.iter()) {
        assert!(!report.contains(value), "report.md holds {value}");
        assert!(!json.contains(value), "evidence.json holds {value}");
    }
    assert_report_and_evidence_pass_the_privacy_check(&evidence);
    assert_no_secret(&evidence);
    // No frame slice and no fixture is written (FBC-cz6w).
    assert!(!evidence.join("fixtures").exists());
}

/// The pages each order was asked by order id in, as `(order, limit, offset)`, on a model
/// honouring `order_id` and the offset at a configured page size of 2: A's at 2 then 1, B's at
/// 2 then 1, then the never-placed id's one page.
fn honoured(never: &str) -> Vec<(String, u64, u64)> {
    let pages = [
        (A, 2, 0),
        (A, 2, 2),
        (A, 1, 0),
        (A, 1, 1),
        (A, 1, 2),
        (A, 1, 3),
        (B, 2, 0),
        (B, 1, 0),
        (B, 1, 1),
        (never, 2, 0),
    ];
    pages.map(|(o, l, at)| (o.to_owned(), l, at)).to_vec()
}

// ----- The command line -----

#[test]
fn the_flag_is_bounded_and_refused_beside_the_other_modes_and_without_production() {
    let parse = |args: &[&str]| {
        let args = args.iter().map(|a| (*a).to_owned());
        probe_args::parse_with_home(args, None)
    };
    fn with<'a>(more: &[&'a str]) -> Vec<&'a str> {
        let base = ["--production", "--evidence-dir", "/abs/new/dir"];
        base.into_iter().chain(more.iter().copied()).collect()
    }
    let Ok(Parsed::ByOrder(opts, by)) = parse(&with(&["--trades-by-order", "100"])) else {
        panic!("a trades-by-order run");
    };
    assert_eq!(by.max_orders, 100);
    assert!(opts.production && opts.arms.is_empty() && opts.hold.is_none());
    assert!(opts.ledger.is_none());
    let Ok(Parsed::ByOrder(_, by)) = parse(&with(&["--trades-by-order", "1"])) else {
        panic!("a trades-by-order run");
    };
    assert_eq!(by.max_orders, 1);
    for bad in ["0", "101", "x", "-1"] {
        let err = parse(&with(&["--trades-by-order", bad])).unwrap_err();
        assert_eq!(
            err, "--trades-by-order: not a whole number from 1 to 100 (not shown)",
            "{bad}"
        );
    }
    let twice = parse(&with(&["--trades-by-order", "3", "--trades-by-order", "4"])).unwrap_err();
    assert!(
        twice.starts_with("--trades-by-order is given twice"),
        "{twice}"
    );
    assert!(!twice.contains('3') && !twice.contains('4'), "{twice}");
    let alone = ["--evidence-dir", "/abs/new/dir", "--trades-by-order", "3"];
    let err = parse(&alone).unwrap_err();
    assert!(
        err.starts_with("--trades-by-order runs on QFEX production alone"),
        "{err}"
    );
    assert!(err.contains("give --production"), "{err}");
    for (beside, named) in [
        (&["--arm", "primary"][..], "--arm"),
        (&["--hold-secs", "5"][..], "--hold-secs"),
        (&["--place-stages"][..], "--place-stages"),
    ] {
        let mut args = with(&["--trades-by-order", "3"]);
        args.extend(beside);
        let err = parse(&args).unwrap_err();
        assert!(err.starts_with("--trades-by-order and "), "{err}");
        assert!(err.contains(named), "{err}");
        assert!(err.contains("a run of its own"), "{err}");
    }
    // The ledger's bounds bound the registries --arm and --place-stages build: none here.
    let err = parse(&with(&["--trades-by-order", "3", "--registry-span", "60"])).unwrap_err();
    assert!(
        err.contains("a run with no --arm takes none of them"),
        "{err}"
    );
    let usage = probe_args::usage();
    assert!(usage.contains("--trades-by-order <N>"), "{usage}");
    assert!(usage.contains("decision 0164 item 11"), "{usage}");
}

#[tokio::test]
async fn the_step_is_refused_before_anything_connects_as_every_run_is() {
    let (dir, _removed) = temp_dir("by-order-refused");
    let venue = Venue::start(history()).await;
    // A pre-production origin under --production, which the probe guard refuses.
    let mut args = argv(&dir, &venue, "5");
    let at = args.iter().position(|a| a == "--trade-url").unwrap();
    args[at + 1] = PREPROD_TRADE.to_owned();
    let pending = Box::pin(std::future::pending());
    let (ran, _) = step_run(&venue, args, &primary_only(), pending).await;
    assert!(ran.unwrap_err().starts_with("refused, nothing sent"));
    // A missing credential.
    let mut env = primary_only();
    env.remove(SECRET_VAR);
    let pending = Box::pin(std::future::pending());
    let (ran, _) = step_run(&venue, argv(&dir, &venue, "5"), &env, pending).await;
    assert!(ran.unwrap_err().contains(SECRET_VAR));
    // A proxied loopback origin.
    let (mut opts, by) = parsed(argv(&dir, &venue, "5"));
    opts.proxy = ProxyConfig::Socks5 {
        host: "127.0.0.1".to_owned(),
        port: 1,
    };
    let lookup = |var: &str| primary_only().get(var).cloned();
    let out: stage::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let pending = Box::pin(std::future::pending());
    let ran = stage::run_by_order_until(&opts, by, &lookup, out, pending).await;
    assert!(
        ran.unwrap_err()
            .starts_with("--socks5 with loopback origins")
    );
    assert!(venue.trade.connections().is_empty());
    assert!(venue.trade.http_requests().is_empty());
}

// ----- The step -----

#[tokio::test]
async fn on_a_model_honouring_order_id_each_count_is_reported_and_nothing_arms_or_places() {
    let (dir, _removed) = temp_dir("by-order-honoured");
    let venue = Venue::start(history()).await;
    let ev = ran(&venue, &dir, "100", &environment()).await;
    let by = ev.by_order.as_ref().unwrap();
    assert!(by.ok(), "{by:#?}");
    assert!(ev.ok() && ev.stopped.is_none());
    assert_eq!(by.ended, Ended::Finished);
    assert_eq!((by.max_orders, by.page_size, by.named), (100, 2, 2));
    let accounts: Vec<&str> = by.accounts.iter().map(|a| a.account).collect();
    assert_eq!(accounts, ["primary", "subaccount"]);
    for a in &by.accounts {
        assert!(a.opened && a.authenticated && a.error.is_none(), "{a:#?}");
        assert_eq!((a.sent_auth, a.sent_whole, a.sent_by_order), (1, 3, 10));
        // The whole read: [a1, a2], [a3, b1], then a short, empty page.
        let w = &a.whole;
        assert_eq!(w.end, Some(End::Short));
        assert_eq!(
            (w.pages, w.rows, w.orders, w.kept, w.beyond),
            (3, 4, 2, 2, 0)
        );
        assert_eq!((w.unnamed, w.untraded, w.unformed), (0, 0, 0));
        assert_eq!(a.orders.len(), 2);
        assert_eq!(a.orders[0].whole_rows, 3);
        assert_eq!(a.orders[1].whole_rows, 1);
        assert!(
            a.orders
                .iter()
                .all(|o| o.sized.equal() && o.sized.end == End::Short)
        );
        assert_eq!(
            (a.orders[0].one, a.orders[0].one_end.clone()),
            (One::Fresh, End::Short)
        );
        assert_eq!(
            (a.orders[1].one, a.orders[1].one_end.clone()),
            (One::Fewer, End::Short)
        );
        assert_eq!((a.equal(), a.differing(), a.sized_unjudged()), (2, 0, 0));
        assert_eq!(a.ones(), [1, 0, 0, 0]);
        assert_eq!((a.other_rows, a.unnamed_rows, a.unasked), (0, 0, 0));
        assert_eq!(
            a.never,
            Never::Read {
                end: End::Short,
                rows: 0
            }
        );
        let envelopes: Vec<(&str, [u64; 2])> = a.envelopes.iter().map(|(n, c)| (*n, *c)).collect();
        assert_eq!(envelopes, [("user_trades_response", [10, 0])]);
        let most: Vec<(u16, usize)> = a.most_rows.iter().map(|(l, r)| (*l, *r)).collect();
        assert_eq!(most, [(1, 1), (2, 2)]);
    }
    // Each account's one socket: its authentication, the whole read's three pages from start_ts
    // 0, then each page asked by order id, each the adapter's own body for it.
    let sockets = step_sockets(&venue);
    assert_eq!(sockets.len(), 2);
    let mut nevers = Vec::new();
    for frames in &sockets {
        assert_eq!(frames.len(), 14, "{frames:?}");
        assert_eq!(json(&frames[0])["type"], "auth");
        for (n, frame) in frames[1..4].iter().enumerate() {
            let want = format!(
                r#"{{"type":"get_user_trades","params":{{"start_ts":0,"limit":2,"offset":{}}}}}"#,
                n * 2
            );
            assert_eq!(*frame, want);
        }
        assert_bodies(frames);
        let never = never_placed(frames);
        assert_eq!(asked_by_order(frames), honoured(&never));
        nevers.push(never);
    }
    // The never-placed id is made afresh for each account.
    assert_ne!(nevers[0], nevers[1]);
    assert_nothing_armed_or_placed(&venue);
    // The reads before and after the step, of both named accounts.
    let reads: Vec<(String, &str)> = (ev.reads.iter())
        .map(|r| (refusals::read_when(r.before), r.label.as_str()))
        .collect();
    let before = "before the trades-by-order step".to_owned();
    let after = "after the trades-by-order step".to_owned();
    assert_eq!(
        reads,
        [
            (before.clone(), "primary (by order)"),
            (before, "subaccount"),
            (after.clone(), "primary (by order)"),
            (after, "subaccount"),
        ]
    );
    assert_eq!(by.read_after, None);
    // Each step socket's refusals are reported beside the read sockets before it.
    let on_step: Vec<&str> = (ev.read_sockets.iter())
        .filter(|r| r.label.ends_with("(the step's socket)"))
        .map(|r| r.before)
        .collect();
    assert_eq!(on_step, [by_order::BY_ORDER; 2]);
    let (report, json) = outputs(&dir);
    assert!(
        report.starts_with("# QFEX production trades by order: decision 0164 item 11's"),
        "{report}"
    );
    for said in [
        "## Trades by order (FBC-cz6w, decision 0164 item 11)",
        "### primary",
        "### subaccount",
        "- Frames written: 1 authentication, 3 pages of the whole read, 10 pages asked by \
         order_id",
        "- The whole read: whole; 3 pages, 4 rows, 2 distinct orders named (2 kept, 0 past \
         --trades-by-order, 0 in no venue id's form)",
        "- Rows on a page asked by order_id naming another order: 0; naming no order: 0",
        "- At the configured page size (2): orders whose trade ids equal those the whole read \
         listed 2; differing 0 (rows missing 0, rows extra 0); not judged 0",
        "- At a page size of 1: of 1 orders the whole read listed with two or more rows: each \
         next offset gave a row no page before it gave on 1; a page repeated a row on 0",
        "- The never-placed id: an empty page (a short page)",
        "- Envelopes of the pages asked by order_id: `user_trades_response` on 10 pages, 0 of \
         them with a whole count",
        "- The most rows one page asked by order_id gave, beside the limit asked: limit 1: 1 \
         rows; limit 2: 2 rows",
        "- The whole read's pages: `user_trades_response` on 3 pages, 0 of them with a whole \
         count; the most rows one gave: 2, beside the limit asked, 2",
        "the whole read counts as whole at its first short page",
        "Ended by: every named account's reads ran. Result: complete.",
        by_order::SOLE_CONDITION,
        hold::CONDITIONS[0],
        by_order::NOT_MEASURED,
    ] {
        assert!(report.contains(said), "{said}\n{report}");
    }
    assert_eq!(json["ticket"], "FBC-0hkx");
    assert_eq!(json["asked"]["trades_by_order"], 100);
    let step = &json["trades_by_order"];
    assert_eq!(step["built_by"], "FBC-cz6w");
    assert_eq!(
        (step["ok"].clone(), step["armed"].clone()),
        (true.into(), false.into())
    );
    let primary = &step["accounts"][0];
    assert_eq!(primary["rows_naming_another_order"], 0);
    assert_eq!(primary["configured_page_size"]["equal"], 2);
    assert_eq!(primary["page_size_one"]["each_next_offset_new"], 1);
    assert_eq!(primary["never_placed"]["empty"], true);
    assert_eq!(primary["envelopes"]["user_trades_response"]["pages"], 10);
    assert_eq!(primary["most_rows_by_limit"]["2"], 2);
    assert_eq!(primary["whole_read"]["whole"], true);
    // The whole read's own pages: their envelope and the most rows one gave beside its limit,
    // so a page QFEX cut below its limit shows there too (decision 0164 item 11).
    let whole = &primary["whole_read"];
    assert_eq!(
        (whole["most_rows"].clone(), whole["limit"].clone()),
        (2.into(), 2.into())
    );
    let envelope = &whole["envelopes"]["user_trades_response"];
    assert_eq!(
        (
            envelope["pages"].clone(),
            envelope["with_whole_count"].clone()
        ),
        (3.into(), 0.into())
    );
    // Each comparison is against a whole read.
    for block in ["configured_page_size", "page_size_one"] {
        assert_eq!(primary[block]["against_a_whole_read"], true, "{block}");
    }
    assert_no_value(&dir, &nevers[0]);
    assert_no_value(&dir, &nevers[1]);
    venue.assert_served();
}

#[tokio::test]
async fn a_never_placed_id_the_whole_read_names_is_drawn_again() {
    // FBC-beva: the step's first drawn never-placed id is A, the first order the whole read
    // kept (a test hook, since a random version-4 UUID's colliding with an order id is not
    // expected). The step draws again, so the page asked for the never-placed id names another
    // id, which no row of the whole read names, and it comes back empty, as an unhooked run's
    // does: the report and the evidence give that id's page, never A's rows.
    let (dir, _removed) = temp_dir("by-order-never-listed");
    let venue = Venue::start(history()).await;
    let listed = |t: &mut probe_args::StepHooks| t.never_listed = true;
    let ev = ran_hooked(&venue, argv(&dir, &venue, "100"), &environment(), listed).await;
    let by = ev.by_order.as_ref().unwrap();
    assert!(by.ok() && ev.ok(), "{by:#?}");
    for a in &by.accounts {
        assert_eq!(a.orders[0].whole_rows, 3, "{a:#?}");
        let read = Never::Read {
            end: End::Short,
            rows: 0,
        };
        assert_eq!(a.never, read, "{}", a.account);
    }
    for frames in step_sockets(&venue) {
        assert_bodies(&frames);
        // The one id asked that is none of the model's: A was passed over, not asked again.
        let never = never_placed(&frames);
        assert!(!never.eq_ignore_ascii_case(A), "{never}");
        assert_eq!(asked_by_order(&frames), honoured(&never));
    }
    // The report and the evidence give the redrawn id's empty page, as an unhooked run's.
    let (report, json) = outputs(&dir);
    let (plain_dir, _plain_removed) = temp_dir("by-order-never-plain");
    let plain = Venue::start(history()).await;
    ran(&plain, &plain_dir, "100", &environment()).await;
    let (plain_report, plain_json) = outputs(&plain_dir);
    let never_lines = |r: &str| -> Vec<String> {
        (r.lines())
            .filter(|l| l.starts_with("- The never-placed id: "))
            .map(str::to_owned)
            .collect()
    };
    assert_eq!(never_lines(&report).len(), 2, "{report}");
    assert_eq!(never_lines(&report), never_lines(&plain_report));
    let nevers = |j: &Value| -> Vec<Value> {
        (j["trades_by_order"]["accounts"].as_array().unwrap().iter())
            .map(|a| a["never_placed"].clone())
            .collect()
    };
    assert_eq!(nevers(&json), nevers(&plain_json));
    for never in nevers(&json) {
        assert_eq!(never["rows"], 0, "{never}");
        assert_eq!(never["empty"], true, "{never}");
    }
}

#[tokio::test]
async fn a_venue_ignoring_order_id_shows_rows_of_other_orders() {
    let (dir, _removed) = temp_dir("by-order-ignores-id");
    // A row naming no order after A's and B's.
    let mut model = history();
    model
        .history
        .push((String::new(), vec![UNNAMED_TRADE.to_owned()]));
    let venue = Venue::start(QfexModel {
        by_order_ignores_id: true,
        ..model
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    assert_eq!((a.whole.rows, a.whole.unnamed, a.whole.orders), (5, 1, 2));
    // A's reads give every row, b1 and the unnamed one among them, once at each page size, its
    // read at 1 reaching its bound; B's give A's three rows twice and reach their bounds, so B
    // is not judged at either size.
    assert_eq!((a.other_rows, a.unnamed_rows), (8, 2));
    assert_eq!((a.equal(), a.differing(), a.sized_unjudged()), (1, 0, 1));
    assert_eq!(a.orders[0].one_end, End::Bound);
    assert_eq!(a.orders[1].sized.end, End::Bound);
    assert_eq!(a.orders[1].one_end, End::Bound);
    assert_eq!(a.ones(), [0, 0, 0, 1]);
    assert_eq!(a.sent_by_order, 14);
    assert_eq!(
        a.never,
        Never::Read {
            end: End::Bound,
            rows: 2
        }
    );
    // Every read ended on what it measures: the capture is whole, and its finding is the rows.
    assert!(by.ok(), "{by:#?}");
    let frames = &step_sockets(&venue)[0];
    assert_bodies(frames);
    let (report, json) = outputs(&dir);
    assert!(report.contains(
        "- Rows on a page asked by order_id naming another order: 8; naming no order: 2"
    ));
    assert!(report.contains("each next offset gave a row no page before it gave on 0"));
    assert!(report.contains("not judged 1; their reads ended by: its bound of pages, its last"));
    assert!(report.contains("- The never-placed id: **2 rows** (its bound of pages"));
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["rows_naming_another_order"],
        8
    );
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["never_placed"]["rows"],
        2
    );
    assert_no_value(&dir, &never_placed(frames));
    assert_nothing_armed_or_placed(&venue);
}

#[tokio::test]
async fn a_venue_ignoring_the_offset_shows_repeated_rows() {
    let (dir, _removed) = temp_dir("by-order-ignores-offset");
    let venue = Venue::start(QfexModel {
        by_order_ignores_offset: true,
        documented_envelope: true,
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // A's second page at 2 repeats its first, so A is not judged there; at 1 its second page
    // gives a1 again.
    assert_eq!(a.orders[0].sized.end, End::Repeated);
    assert_eq!(
        (a.orders[0].one, a.orders[0].one_end.clone()),
        (One::Repeated, End::Repeated)
    );
    assert_eq!((a.equal(), a.differing(), a.sized_unjudged()), (1, 0, 1));
    assert_eq!(a.ones(), [0, 1, 0, 0]);
    assert_eq!(a.other_rows, 0);
    let envelopes: Vec<(&str, [u64; 2])> = a.envelopes.iter().map(|(n, c)| (*n, *c)).collect();
    assert_eq!(envelopes, [("user_trades", [8, 8])]);
    assert!(by.ok(), "{by:#?}");
    let (report, _) = outputs(&dir);
    for said in [
        "a page repeated a row on 1",
        "`user_trades` on 8 pages, 8 of them with a whole count",
        "their reads ended by: a full page that gave no new row 1; a short page 1",
    ] {
        assert!(report.contains(said), "{said}\n{report}");
    }
    assert_bodies(&step_sockets(&venue)[0]);
}

#[tokio::test]
async fn rows_for_the_never_placed_id_are_counted() {
    let (dir, _removed) = temp_dir("by-order-never-rows");
    let venue = Venue::start(QfexModel {
        never_placed_rows: true,
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let a = &ev.by_order.as_ref().unwrap().accounts[0];
    assert_eq!(
        a.never,
        Never::Read {
            end: End::Bound,
            rows: 2
        }
    );
    // A's and B's own reads show nothing amiss.
    assert_eq!((a.equal(), a.other_rows), (2, 0));
    let (_, json) = outputs(&dir);
    let never = &json["trades_by_order"]["accounts"][0]["never_placed"];
    assert_eq!(
        (never["empty"].clone(), never["rows"].clone()),
        (false.into(), 2.into())
    );
}

#[tokio::test]
async fn max_orders_holds_the_reads_to_that_many_orders() {
    let (dir, _removed) = temp_dir("by-order-max");
    let venue = Venue::start(history()).await;
    let ev = ran(&venue, &dir, "1", &primary_only()).await;
    let a = &ev.by_order.as_ref().unwrap().accounts[0];
    assert_eq!((a.whole.orders, a.whole.kept, a.whole.beyond), (2, 1, 1));
    assert_eq!(a.orders.len(), 1);
    let frames = &step_sockets(&venue)[0];
    let never = never_placed(frames);
    let mut want = honoured(&never);
    want.retain(|(order, ..)| order != B);
    assert_eq!(asked_by_order(frames), want);
}

#[tokio::test]
async fn a_rate_refusal_on_a_page_asked_by_order_id_stops_the_step_and_the_run() {
    let (dir, _removed) = temp_dir("by-order-refused-page");
    let venue = Venue::start(QfexModel {
        rate_limit: Some(Limited::ByOrderPage(0)),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &environment()).await;
    let by = ev.by_order.as_ref().unwrap();
    assert_eq!(by.ended, Ended::Refused(AT_BY_ORDER));
    let stopped = ev.stopped.as_deref().unwrap();
    assert!(
        stopped.contains("a provider rate refusal on a page asked by order_id"),
        "{stopped}"
    );
    // One page asked by order id, then nothing more on that account, and no other account's
    // step began.
    assert_eq!(by.accounts.len(), 1);
    assert_eq!(by.accounts[0].sent_by_order, 1);
    let sockets = step_sockets(&venue);
    assert_eq!(sockets.len(), 1);
    assert_eq!(asked_by_order(&sockets[0]).len(), 1);
    let step = (ev.read_sockets.iter()).find(|r| r.label.ends_with("(the step's socket)"));
    assert!(step.unwrap().refusals.met() >= 1);
    let (report, json) = outputs(&dir);
    assert!(report.contains("Result: INCOMPLETE"));
    assert!(report.contains("Provider rate-limit evidence to record under FBC-s5ox"));
    let ended = &json["trades_by_order"]["ended"]["provider_rate_refusal"];
    assert_eq!(*ended, AT_BY_ORDER);
    assert_nothing_armed_or_placed(&venue);
}

#[tokio::test]
async fn a_rate_refusal_on_the_whole_read_stops_the_step_before_any_page_by_order() {
    let (dir, _removed) = temp_dir("by-order-refused-whole");
    let venue = Venue::start(QfexModel {
        before_trades: Some(BeforeTrades::Limited),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    assert_eq!(by.ended, Ended::Refused(AT_WHOLE));
    assert!(ev.stopped.as_deref().unwrap().contains("on the whole read"));
    assert_eq!(by.accounts[0].sent_by_order, 0);
    assert!(asked_by_order(&step_sockets(&venue)[0]).is_empty());
}

#[tokio::test]
async fn an_err_ends_that_read_alone_and_the_run_goes_on() {
    let (dir, _removed) = temp_dir("by-order-err");
    let venue = Venue::start(QfexModel {
        by_order_err: Some(0),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    assert!(ev.stopped.is_none());
    let by = ev.by_order.as_ref().unwrap();
    assert_eq!(by.ended, Ended::Finished);
    let a = &by.accounts[0];
    let err = "QFEX answered an err: InvalidParameter".to_owned();
    assert_eq!(a.orders[0].sized.end, End::NotAPage(err));
    // A's read at 1, B's reads and the never-placed id's still ran.
    assert_eq!(a.orders[0].one, One::Fresh);
    assert_eq!(a.equal(), 1);
    assert!(matches!(a.never, Never::Read { .. }));
    assert!(!by.ok());
    let (report, _) = outputs(&dir);
    let said = "an answer that is no page (QFEX answered an err: InvalidParameter) 1";
    assert!(report.contains(said), "{report}");
}

#[tokio::test]
async fn a_whole_read_cut_at_a_repeated_page_is_said_cut() {
    let (dir, _removed) = temp_dir("by-order-cut");
    let venue = Venue::start(QfexModel {
        stuck_trades: true,
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // [a1, a2] twice: the whole read is cut there, B never named, and A's own read shows a3.
    assert_eq!(a.whole.end, Some(End::Repeated));
    assert_eq!((a.whole.orders, a.orders.len()), (1, 1));
    assert_eq!((a.differing(), a.missing_extra()), (1, (0, 1)));
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    assert!(report.contains(
        "- The whole read: CUT, at a full page that gave no new row: each comparison below is of \
         the rows read before the cut alone"
    ));
    let primary = &json["trades_by_order"]["accounts"][0];
    assert_eq!(primary["whole_read"]["whole"], false);
    // The evidence says each comparison is against a cut read, as the report does.
    for block in ["configured_page_size", "page_size_one"] {
        assert_eq!(primary[block]["against_a_whole_read"], false, "{block}");
    }
}

#[tokio::test]
async fn a_page_not_answered_ends_the_accounts_reads_and_the_run_goes_on() {
    let (dir, _removed) = temp_dir("by-order-unanswered");
    let venue = Venue::start(QfexModel {
        hold_by_order: Some(0),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    assert!(ev.stopped.is_none());
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // A's first page at the configured size went unanswered: A was asked, and is counted so,
    // unjudged at both sizes; B was not.
    assert_eq!(a.orders.len(), 1);
    assert!(matches!(a.orders[0].sized.end, End::Unanswered(_)));
    assert!(matches!(a.orders[0].one_end, End::Unanswered(_)));
    assert_eq!(a.orders[0].one, One::Unjudged);
    assert_eq!((a.sized_unjudged(), a.unasked, a.sent_by_order), (1, 1, 1));
    assert_eq!(a.never, Never::NotAsked(NEVER_UNASKED));
    assert!(
        a.error
            .as_deref()
            .unwrap()
            .contains("no answer within 1000 ms")
    );
    assert_eq!(by.read_after, None);
    assert!(!by.ok());
}

#[tokio::test]
async fn a_page_at_one_not_answered_keeps_the_orders_read_at_the_configured_size() {
    let (dir, _removed) = temp_dir("by-order-unanswered-one");
    // A's pages at 2 are answered; its first page at 1, the run's third asked by order id, is
    // held.
    let venue = Venue::start(QfexModel {
        hold_by_order: Some(2),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // A's read at 2 is kept and judged, its read at 1 unanswered; B is not asked.
    assert_eq!(a.orders.len(), 1);
    assert!(a.orders[0].sized.equal(), "{a:#?}");
    assert!(matches!(a.orders[0].one_end, End::Unanswered(_)));
    assert_eq!((a.equal(), a.sized_unjudged(), a.unasked), (1, 0, 1));
    assert_eq!(a.sent_by_order, 3);
    assert_eq!(a.never, Never::NotAsked(NEVER_UNASKED));
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    assert!(
        report.contains(
            "- Orders asked by order_id: 1; kept and not asked, its reads having ended \
             first: 1"
        ),
        "{report}"
    );
    let primary = &json["trades_by_order"]["accounts"][0];
    assert_eq!(
        (
            primary["orders_asked"].clone(),
            primary["orders_kept_not_asked"].clone()
        ),
        (1.into(), 1.into())
    );
    assert_eq!(primary["configured_page_size"]["equal"], 1);
}

#[tokio::test]
async fn an_err_on_the_never_placed_id_is_said_no_page_and_never_empty() {
    let (dir, _removed) = temp_dir("by-order-never-err");
    // The never-placed id's page is the run's tenth asked by order id.
    let venue = Venue::start(QfexModel {
        by_order_err: Some(9),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    let err = End::NotAPage("QFEX answered an err: InvalidParameter".to_owned());
    assert_eq!(a.never, Never::Read { end: err, rows: 0 });
    assert_eq!(a.equal(), 2);
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    assert!(
        report.contains(
            "- The never-placed id: no page read (an answer that is no page (QFEX answered an \
             err: InvalidParameter))"
        ),
        "{report}"
    );
    assert!(!report.contains("an empty page"), "{report}");
    let never = &json["trades_by_order"]["accounts"][0]["never_placed"];
    assert_eq!(
        (
            never["asked"].clone(),
            never["read"].clone(),
            never["empty"].clone()
        ),
        (true.into(), false.into(), Value::Null)
    );
}

#[tokio::test]
async fn ctrl_c_stops_the_step_and_the_reads_after_it_are_made() {
    let (dir, _removed) = temp_dir("by-order-interrupted");
    let venue = Venue::start(QfexModel {
        hold_by_order: Some(0),
        ..history()
    })
    .await;
    let mut args = argv(&dir, &venue, "100");
    let at = args.iter().position(|a| a == "--read-wait-ms").unwrap();
    args[at + 1] = "10000".to_owned();
    let (press, pressed) = tokio::sync::oneshot::channel::<()>();
    let interrupt: stage::Interrupt = Box::pin(async move {
        let _ = pressed.await;
    });
    let env = primary_only();
    let drive = async {
        until("the held page", || venue.holding()).await;
        press.send(()).unwrap();
    };
    let ((ran, printed), ()) = tokio::join!(step_run(&venue, args, &env, interrupt), drive);
    let outcome = ran.unwrap();
    assert!(!outcome.ok, "{printed}");
    let ev = outcome.evidence;
    let by = ev.by_order.as_ref().unwrap();
    assert_eq!(by.ended, Ended::Interrupted);
    assert!(ev.stopped.as_deref().unwrap().contains("Ctrl-C"));
    assert_eq!(by.read_after, None);
    // The step socket was closed by the probe, then each account read again.
    let step = (0..venue.trade.connections().len()).find(|n| received(&venue.trade, *n).len() > 2);
    let step = step.unwrap();
    until("the step socket's close", || {
        venue.trade.connections()[step].client_closed
    })
    .await;
    let after = ev
        .reads
        .iter()
        .filter(|r| r.before == by_order::AFTER_BY_ORDER);
    assert_eq!(after.count(), 1);
}

#[tokio::test]
async fn a_venue_omitting_a_trade_shows_it_missing_and_skipped() {
    let (dir, _removed) = temp_dir("by-order-omits");
    let venue = Venue::start(QfexModel {
        by_order_omits_last: true,
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let a = &ev.by_order.as_ref().unwrap().accounts[0];
    // a3 and b1 never come asked by order id: both orders differ, one row missing each, and A's
    // read at 1 ends short with a3 never given.
    assert_eq!(
        (a.equal(), a.differing(), a.missing_extra()),
        (0, 2, (2, 0))
    );
    assert_eq!(a.ones(), [0, 0, 1, 0]);
    let (report, json) = outputs(&dir);
    assert!(
        report.contains("differing 2 (rows missing 2, rows extra 0)"),
        "{report}"
    );
    assert!(
        report.contains("a trade the whole read listed never came on 1"),
        "{report}"
    );
    let sized = &json["trades_by_order"]["accounts"][0]["configured_page_size"];
    assert_eq!(
        (sized["differing"].clone(), sized["rows_missing"].clone()),
        (2.into(), 2.into())
    );
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["page_size_one"]["skipped"],
        1
    );
}

#[tokio::test]
async fn orders_in_no_venue_id_form_and_rows_with_no_trade_id_are_counted() {
    let (dir, _removed) = temp_dir("by-order-unformed");
    let venue = Venue::start(QfexModel {
        history: vec![
            (A.to_owned(), A_TRADES.map(str::to_owned).to_vec()),
            (UNFORMED.to_owned(), vec![UNFORMED_TRADE.to_owned()]),
            (E.to_owned(), vec![String::new()]),
        ],
        ..QfexModel::default()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let a = &ev.by_order.as_ref().unwrap().accounts[0];
    let w = &a.whole;
    assert_eq!((w.pages, w.rows, w.orders, w.kept), (3, 5, 3, 2));
    assert_eq!((w.unformed, w.untraded, w.unnamed), (1, 1, 0));
    // The order in no venue id's form is never asked; E's row at 1 adds no trade id, a full
    // page that gave no new row.
    let asked: Vec<String> = asked_by_order(&step_sockets(&venue)[0])
        .into_iter()
        .map(|(order, ..)| order)
        .collect();
    assert!(!asked.iter().any(|o| o == UNFORMED), "{asked:?}");
    assert_eq!(a.orders[1].one_end, End::Repeated);
    assert_eq!(a.equal(), 2);
    let (report, _) = outputs(&dir);
    assert!(
        report.contains(
            "- The whole read: whole; 3 pages, 5 rows, 3 distinct orders named (2 kept, 0 past \
             --trades-by-order, 1 in no venue id's form), 0 rows naming no order, 1 rows with no \
             trade id"
        ),
        "{report}"
    );
    assert_no_value(&dir, &never_placed(&step_sockets(&venue)[0]));
}

#[tokio::test]
async fn a_refused_authentication_ends_the_accounts_reads() {
    let (dir, _removed) = temp_dir("by-order-auth");
    // The read before the step authenticates; the step socket's and every later one's fail.
    let venue = Venue::start(QfexModel {
        auth_fails_from: Some(1),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    assert!(a.opened && !a.authenticated);
    let error = a.error.as_deref().unwrap();
    assert!(
        error.contains("QFEX did not authenticate the socket"),
        "{error}"
    );
    assert_eq!((a.sent_whole, a.sent_by_order), (0, 0));
    assert!(by.read_after.is_some());
    assert!(ev.stopped.as_deref().unwrap().contains("after it:"));
}

#[tokio::test]
async fn a_position_before_the_step_starts_none_and_one_after_it_stops_the_run() {
    let (dir, _removed) = temp_dir("by-order-position-before");
    let mut model = history();
    model.positions.insert(None, model::LONG.to_owned());
    let venue = Venue::start(model).await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    assert!(ev.by_order.is_none());
    let stopped = ev.stopped.as_deref().unwrap();
    assert!(
        stopped.contains("the trades-by-order step does not start"),
        "{stopped}"
    );
    assert!(step_sockets(&venue).is_empty());
    let (report, json) = outputs(&dir);
    assert!(report.contains("The run asked for the trades-by-order step, but it did not start"));
    assert_eq!(json["asked"]["trades_by_order"], 100);
    assert!(json["trades_by_order"].is_null());

    let (dir, _removed) = temp_dir("by-order-position-after");
    let venue = Venue::start(QfexModel {
        long_after_by_order: true,
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "100", &primary_only()).await;
    let by = ev.by_order.as_ref().unwrap();
    let Some(why) = &by.read_after else {
        panic!("{:?}", by.read_after);
    };
    assert!(why.contains("read after the trades-by-order step"), "{why}");
    assert!(ev.stopped.as_deref().unwrap().contains("after it:"));
}

#[tokio::test]
async fn a_page_the_shared_limiter_has_no_room_for_is_not_sent_and_ends_its_read() {
    let (dir, _removed) = temp_dir("by-order-no-room");
    // As the first page asked by order id is answered, the run's shared limiter is filled for
    // its provider user, as other traffic of the user would fill it, with no refusal counted.
    let rate_user = user();
    let limiter = shared_limiter(rate_user);
    let fill = move || {
        let weight = std::num::NonZeroU32::new(240_000).unwrap();
        let charge = fbc_core::RateCharge {
            op: fbc_core::OpKind::Query,
            inst: None,
            weight,
        };
        let request = fbc_runtime::Request {
            charge,
            via: fbc_core::Via::Frame,
            class: TrafficClass::Safety,
        };
        limiter.record(tokio::time::Instant::now(), stage::NO_CONN, request);
    };
    let venue = Venue::start(QfexModel {
        on_by_order: Some(Arc::new(fill)),
        ..history()
    })
    .await;
    let pending = Box::pin(std::future::pending());
    let args = argv(&dir, &venue, "100");
    let (ran, _) = step_run_as(&venue, args, &primary_only(), pending, rate_user).await;
    let ev = ran.unwrap().evidence;
    let by = ev.by_order.as_ref().unwrap();
    // No refusal: the step ran its course, each later page not sent and recorded.
    assert_eq!(by.ended, Ended::Finished);
    let a = &by.accounts[0];
    let no_room = End::Failed("not sent: the rate limit has no room".to_owned());
    assert_eq!(a.orders[0].sized.end, no_room);
    assert_eq!(a.orders[0].one_end, no_room);
    assert_eq!(a.sent_by_order, 1);
    assert!(matches!(&a.never, Never::Read { end, .. } if *end == no_room));
    // Nothing was written, so each such page ended its read alone: B and the never-placed id
    // were still asked, and the account's reads ended with no error (Codex's review of PR #319:
    // only a write that may have been queued ends them).
    assert_eq!((a.orders.len(), a.unasked), (2, 0));
    assert_eq!(a.orders[1].sized.end, no_room);
    assert_eq!(a.error, None);
    assert_eq!(a.sent_unfinished, 0);
    assert!(!by.ok());
    let (report, _) = outputs(&dir);
    let said = "a page not sent (not sent: the rate limit has no room)";
    assert!(report.contains(said), "{report}");
    // The never-placed id's page was never sent, so nothing says it was empty.
    assert!(!report.contains("an empty page"), "{report}");
    // Nothing was written of the pages not sent, so none is said a write that did not finish.
    let frames = format!("1 pages asked by order_id; {UNFINISHED}: 0");
    assert!(report.contains(&frames), "{report}");
    let (_, json) = outputs(&dir);
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["frames_write_unfinished"],
        0
    );
    let never = &json["trades_by_order"]["accounts"][0]["never_placed"];
    assert_eq!(
        (never["read"].clone(), never["empty"].clone()),
        (false.into(), Value::Null)
    );
}

#[tokio::test]
async fn a_whole_read_still_paging_at_the_patience_is_cut_there() {
    let (dir, _removed) = temp_dir("by-order-patience");
    // Every page of the whole read full, of rows made up from its own offset, without end, each
    // answered 100 ms after it was asked, so the shared limiter's room outlasts the patience.
    let venue = Venue::start(QfexModel {
        before_trades: Some(BeforeTrades::Slow(Duration::from_millis(100))),
        ..history()
    })
    .await;
    let ev = ran(&venue, &dir, "1", &primary_only()).await;
    let a = &ev.by_order.as_ref().unwrap().accounts[0];
    assert_eq!(a.whole.end, Some(End::Patience));
    assert!(a.whole.pages > 1 && a.whole.kept == 1);
    let (report, _) = outputs(&dir);
    let said = "- The whole read: CUT, at the step's patience of 60 s, its pages not all read";
    assert!(report.contains(said), "{report}");
}

// ----- Writes whose outcome is uncertain, and Ctrl-C as a step socket closes (Codex's review of
// PR #319) -----

/// Each frame of `frames`, one step socket's, as what it was and never an id: `auth`, `whole`
/// with its limit and offset for a page of the whole read, or the order asked (`A`, `B`, or
/// `other` for any other id, the never-placed one among them) with its limit and offset.
fn labelled(frames: &[String]) -> Vec<String> {
    let one = |frame: &String| {
        let v = json(frame);
        let kind = v["type"].as_str().unwrap_or("none").to_owned();
        let p = &v["params"];
        if kind != "get_user_trades" {
            return kind;
        }
        let order = match p["order_id"].as_str() {
            None => "whole",
            Some(A) => "A",
            Some(B) => "B",
            Some(_) => "other",
        };
        format!("{order} {} at {}", p["limit"], p["offset"])
    };
    frames.iter().map(one).collect()
}

/// What the report and the evidence say of a page whose write ran past `--read-wait-ms` (1000
/// ms in [`argv`]).
const HUNG: &str = "a page whose write did not finish (the socket took no frame within 1000 ms)";

/// What they say of a page whose write the socket refused.
const REFUSED: &str = "a page whose write did not finish (the read socket refused a frame)";

/// What the report says, after the frames written, of those whose write did not finish.
const UNFINISHED: &str =
    "besides them, frames whose write did not finish, which may still have reached QFEX";

/// What ends the account's reads after either.
const UNPAIRED: &str = "the socket's later answers could no longer be paired with their \
     requests, so its reads ended there";

#[tokio::test]
async fn a_page_by_order_whose_write_did_not_finish_ends_the_accounts_reads() {
    let (dir, _removed) = temp_dir("by-order-unwritten-page");
    let venue = Venue::start(history()).await;
    // The step socket's fifth frame (its authentication, the whole read's three pages, then A's
    // first page at the configured size) queued on the socket and never flushed, its write then
    // running past --read-wait-ms: a frame that may yet go out with the socket's next write.
    let hooks = |t: &mut probe_args::StepHooks| {
        t.uncertain_step_write = Some((4, probe_args::Uncertain::Hangs));
    };
    let ev = ran_hooked(&venue, argv(&dir, &venue, "100"), &primary_only(), hooks).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // No further request was written on the socket after it, only its close: the model saw A's
    // page at 2 last, which the close carried out, and no later page an answer to it could have
    // been paired with.
    let frames = labelled(&step_sockets(&venue)[0]);
    let want = [
        "auth",
        "whole 2 at 0",
        "whole 2 at 2",
        "whole 2 at 4",
        "A 2 at 0",
    ];
    assert_eq!(frames, want, "{a:#?}");
    // A was asked, and is counted so, unjudged at both sizes; B and the never-placed id were not.
    assert_eq!(a.orders.len(), 1);
    assert_eq!(a.orders[0].sized.end.says(), HUNG);
    assert_eq!(a.orders[0].one_end.says(), HUNG);
    assert_eq!(a.orders[0].one, One::Unjudged);
    assert_eq!((a.sized_unjudged(), a.unasked, a.sent_by_order), (1, 1, 0));
    // The page at 2 is no frame written, but is counted apart, as one that may have reached QFEX.
    assert_eq!(a.sent_unfinished, 1);
    assert_eq!((a.other_rows, a.unnamed_rows), (0, 0));
    assert_eq!(a.never, Never::NotAsked(NEVER_UNASKED));
    let error = format!("{HUNG}: {UNPAIRED}");
    assert_eq!(a.error.as_deref(), Some(error.as_str()));
    // The account's reads ending is no stop: the step ran on, and the reads after it were made.
    assert_eq!(by.ended, Ended::Finished);
    assert!(ev.stopped.is_none());
    assert_eq!(by.read_after, None);
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    for said in [
        format!("- Error: {error}"),
        "- Orders asked by order_id: 1; kept and not asked, its reads having ended first: 1"
            .to_owned(),
        format!("their reads ended by: {HUNG} 1"),
        // The page at 2 is no frame written, but it is said apart, as one that may still have
        // reached QFEX: the model saw it, flushed by the close.
        format!(
            "- Frames written: 1 authentication, 3 pages of the whole read, 0 pages asked by order_id; {UNFINISHED}: 1"
        ),
    ] {
        assert!(report.contains(&said), "{said}\n{report}");
    }
    let primary = &json["trades_by_order"]["accounts"][0];
    assert_eq!(primary["error"], error.as_str());
    assert_eq!(primary["frames_sent"]["by_order_pages"], 0);
    assert_eq!(primary["frames_write_unfinished"], 1);
    assert_eq!(
        (
            primary["orders_asked"].clone(),
            primary["orders_kept_not_asked"].clone(),
            primary["record_whole"].clone()
        ),
        (1.into(), 1.into(), false.into())
    );
    assert_no_value(&dir, A);
}

#[tokio::test]
async fn a_whole_read_page_whose_write_the_socket_refused_ends_the_accounts_reads() {
    let (dir, _removed) = temp_dir("by-order-unwritten-whole");
    let venue = Venue::start(history()).await;
    // The step socket's third frame, the whole read's second page, queued and never flushed,
    // its write then failing as the socket's refusal of a frame does.
    let hooks = |t: &mut probe_args::StepHooks| {
        t.uncertain_step_write = Some((2, probe_args::Uncertain::Fails));
    };
    let ev = ran_hooked(&venue, argv(&dir, &venue, "100"), &primary_only(), hooks).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    // No further request was written after it, only the close: the model saw the authentication
    // and the whole read's two pages, the second carried out by the close, and no page asked by
    // order id.
    let frames = labelled(&step_sockets(&venue)[0]);
    assert_eq!(frames, ["auth", "whole 2 at 0", "whole 2 at 2"], "{a:#?}");
    // The whole read is cut at it; A, the one order its first page named, is kept and not asked.
    assert_eq!(
        a.whole.end.as_ref().map(End::says).as_deref(),
        Some(REFUSED)
    );
    assert_eq!((a.whole.pages, a.whole.kept, a.sent_whole), (1, 1, 1));
    assert_eq!(a.sent_unfinished, 1);
    assert_eq!((a.orders.len(), a.unasked, a.sent_by_order), (0, 1, 0));
    assert_eq!((a.other_rows, a.unnamed_rows), (0, 0));
    assert_eq!(a.never, Never::NotAsked(NEVER_UNASKED));
    let error = format!("{REFUSED}: {UNPAIRED}");
    assert_eq!(a.error.as_deref(), Some(error.as_str()));
    assert_eq!(by.ended, Ended::Finished);
    assert_eq!(by.read_after, None);
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    for said in [
        format!("- The whole read: CUT, at {REFUSED}: each comparison below is of the rows read"),
        format!("- Error: {error}"),
        format!(
            "- Frames written: 1 authentication, 1 pages of the whole read, 0 pages asked by order_id; {UNFINISHED}: 1"
        ),
    ] {
        assert!(report.contains(&said), "{said}\n{report}");
    }
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["frames_write_unfinished"],
        1
    );
    let whole = &json["trades_by_order"]["accounts"][0]["whole_read"];
    assert_eq!(
        (whole["whole"].clone(), whole["ended"].clone()),
        (false.into(), REFUSED.into())
    );
}

#[tokio::test]
async fn an_authentication_whose_write_did_not_finish_ends_the_accounts_reads() {
    let (dir, _removed) = temp_dir("by-order-unwritten-auth");
    let venue = Venue::start(history()).await;
    // The step socket's first frame, its authentication, queued and never flushed, its write
    // failing as the socket's refusal does: an authentication that ends in any way ends the
    // account's reads, so no page is written after it.
    let hooks = |t: &mut probe_args::StepHooks| {
        t.uncertain_step_write = Some((0, probe_args::Uncertain::Fails));
    };
    let ev = ran_hooked(&venue, argv(&dir, &venue, "100"), &primary_only(), hooks).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    assert!(a.opened && !a.authenticated, "{a:#?}");
    assert_eq!((a.sent_auth, a.sent_whole, a.sent_by_order), (0, 0, 0));
    assert_eq!(a.sent_unfinished, 1);
    assert!(step_sockets(&venue).is_empty());
    let error = format!("its authentication ended at {REFUSED}");
    assert_eq!(a.error.as_deref(), Some(error.as_str()));
    assert_eq!(by.read_after, None);
    let (report, json) = outputs(&dir);
    assert!(report.contains(&format!("- Error: {error}")), "{report}");
    let frames = format!(
        "- Frames written: 0 authentication, 0 pages of the whole read, 0 pages asked by order_id; {UNFINISHED}: 1"
    );
    assert!(report.contains(&frames), "{report}");
    assert_eq!(
        json["trades_by_order"]["accounts"][0]["frames_write_unfinished"],
        1
    );
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_while_the_last_step_socket_closes_stops_the_step_and_the_run() {
    let (dir, _removed) = temp_dir("by-order-interrupted-closing");
    let venue = Venue::start(history()).await;
    let frozen = closing_frozen(&venue);
    let (press, pressed) = tokio::sync::oneshot::channel::<()>();
    let interrupt: stage::Interrupt = Box::pin(async move {
        let _ = pressed.await;
    });
    // The second step socket, the subaccount's and the last, held 1500 ms as it closes, its
    // close frame written: Ctrl-C is pressed then, once its reads are over, and only then does
    // the clock move past the hold (FBC-ydat).
    let hooks = |t: &mut probe_args::StepHooks| {
        t.step_close_wait = Some((1, Duration::from_millis(1500)));
    };
    let env = environment();
    let args = argv(&dir, &venue, "100");
    let drive = async {
        until_closing(&venue, "the last step socket's close frame", || {
            step_closed(&venue, 1)
        })
        .await;
        let _ = press.send(());
        past_the_close(frozen).await;
    };
    let run = step_run_hooked(&venue, args, &env, interrupt, user(), hooks);
    let ((ran, printed), ()) = tokio::join!(run, drive);
    let outcome = ran.unwrap();
    let ev = &outcome.evidence;
    let by = ev.by_order.as_ref().unwrap();
    // The press stopped the step and the run, though both accounts' reads had run their course.
    assert_eq!(by.ended, Ended::Interrupted, "{printed}");
    assert!(!outcome.ok, "{printed}");
    assert!(printed.contains("DONE INCOMPLETE"), "{printed}");
    assert!(ev.stopped.as_deref().unwrap().contains("Ctrl-C"));
    assert_eq!(by.accounts.len(), 2);
    assert!(by.accounts.iter().all(by_order::AccountRun::whole_record));
    // The reads after the step were still made, on both named accounts, and were clean.
    assert_eq!(by.read_after, None);
    let after = ev
        .reads
        .iter()
        .filter(|r| r.before == by_order::AFTER_BY_ORDER);
    assert_eq!(after.count(), 2);
    let (report, json) = outputs(&dir);
    let said = "Ended by: the owner's interrupt (Ctrl-C). Result: INCOMPLETE.";
    assert!(report.contains(said), "{report}");
    let step = &json["trades_by_order"];
    assert_eq!(
        (step["ended"].clone(), step["ok"].clone()),
        ("interrupted".into(), false.into())
    );
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_while_an_earlier_step_socket_closes_halts_before_the_next_one_opens() {
    let (dir, _removed) = temp_dir("by-order-interrupted-closing-first");
    let venue = Venue::start(history()).await;
    let frozen = closing_frozen(&venue);
    let (press, pressed) = tokio::sync::oneshot::channel::<()>();
    let interrupt: stage::Interrupt = Box::pin(async move {
        let _ = pressed.await;
    });
    // The first step socket, the primary's, held as it closes; Ctrl-C is pressed then, and only
    // then does the clock move past the hold (FBC-ydat).
    let hooks = |t: &mut probe_args::StepHooks| {
        t.step_close_wait = Some((0, Duration::from_millis(1500)));
    };
    let env = environment();
    let args = argv(&dir, &venue, "100");
    let drive = async {
        until_closing(&venue, "the first step socket's close frame", || {
            step_closed(&venue, 0)
        })
        .await;
        let _ = press.send(());
        past_the_close(frozen).await;
    };
    let run = step_run_hooked(&venue, args, &env, interrupt, user(), hooks);
    let ((ran, printed), ()) = tokio::join!(run, drive);
    let outcome = ran.unwrap();
    let ev = &outcome.evidence;
    let by = ev.by_order.as_ref().unwrap();
    assert_eq!(by.ended, Ended::Interrupted, "{printed}");
    assert!(!outcome.ok);
    // The primary's reads ran their course; the subaccount's step socket never opened.
    assert!(by.accounts[0].whole_record(), "{by:#?}");
    assert!(by.accounts.iter().skip(1).all(|a| !a.opened), "{by:#?}");
    assert_eq!(step_sockets(&venue).len(), 1);
    // The reads after the step were made on both named accounts.
    assert_eq!(by.read_after, None);
    let after = ev
        .reads
        .iter()
        .filter(|r| r.before == by_order::AFTER_BY_ORDER);
    assert_eq!(after.count(), 2);
}

#[tokio::test]
async fn the_never_placed_ids_page_whose_write_did_not_finish_ends_the_accounts_reads() {
    let (dir, _removed) = temp_dir("by-order-unwritten-never");
    let venue = Venue::start(history()).await;
    // The step socket's last frame, the never-placed id's page (after its authentication, the
    // whole read's three pages and A's and B's nine pages), queued and never flushed, its write
    // then failing as the socket's refusal does.
    let hooks = |t: &mut probe_args::StepHooks| {
        t.uncertain_step_write = Some((13, probe_args::Uncertain::Fails));
    };
    let ev = ran_hooked(&venue, argv(&dir, &venue, "100"), &primary_only(), hooks).await;
    let by = ev.by_order.as_ref().unwrap();
    let a = &by.accounts[0];
    let frames = labelled(&step_sockets(&venue)[0]);
    let last = (frames.len(), frames.last().map(String::as_str));
    assert_eq!(last, (14, Some("other 2 at 0")), "{frames:?}");
    // Every order was asked and read to a measured end; the never-placed id's page is no page
    // read, and its write, unfinished, ends the account's reads, so the account's error is set,
    // though nothing was left to ask after it.
    assert_eq!((a.orders.len(), a.unasked, a.sized_unjudged()), (2, 0, 0));
    assert_eq!((a.sent_by_order, a.sent_unfinished), (9, 1));
    let measured = |o: &by_order::OrderRun| o.sized.end.measured() && o.one_end.measured();
    assert!(a.orders.iter().all(measured), "{a:#?}");
    let unwritten = End::Unwritten("the read socket refused a frame".to_owned());
    let never = Never::Read {
        end: unwritten,
        rows: 0,
    };
    assert_eq!(a.never, never);
    assert_eq!((a.never.read(), a.never.empty()), (false, None));
    let error = format!("{REFUSED}: {UNPAIRED}");
    assert_eq!(a.error.as_deref(), Some(error.as_str()));
    assert!(!a.whole_record());
    assert_eq!(by.ended, Ended::Finished);
    assert!(ev.stopped.is_none());
    assert_eq!(by.read_after, None);
    assert!(!by.ok());
    let (report, json) = outputs(&dir);
    for said in [
        format!("- The never-placed id: no page read ({REFUSED})"),
        format!("- Error: {error}"),
    ] {
        assert!(report.contains(&said), "{said}\n{report}");
    }
    assert!(!report.contains("an empty page"), "{report}");
    let primary = &json["trades_by_order"]["accounts"][0];
    assert_eq!(primary["error"], error.as_str());
    let never = &primary["never_placed"];
    assert_eq!(
        (
            never["asked"].clone(),
            never["read"].clone(),
            never["empty"].clone(),
            never["ended"].clone()
        ),
        (true.into(), false.into(), Value::Null, REFUSED.into())
    );
    assert_no_value(&dir, &never_placed(&step_sockets(&venue)[0]));
}

/// Whether the run's `n`th step socket, from 0, has ended on the model's side: the client sent
/// its close frame, or, its close not admitted under a provider hold, dropped it.
fn step_ended(venue: &Venue, n: usize) -> bool {
    let conns = venue.trade.connections();
    let trades = |c: &usize| {
        let frames = received(&venue.trade, *c);
        frames.iter().any(|f| f.contains("get_user_trades"))
    };
    let steps: Vec<usize> = (0..conns.len()).filter(trades).collect();
    steps
        .get(n)
        .is_some_and(|c| conns[*c].client_closed || !conns[*c].open)
}

#[tokio::test(start_paused = true)]
async fn ctrl_c_while_a_step_socket_closes_after_the_step_halted_is_dropped_unrecorded() {
    let (dir, _removed) = temp_dir("by-order-halted-closing");
    // A provider rate refusal on the primary's first page asked by order id halts the step; its
    // socket is held 1500 ms as it closes, and Ctrl-C is pressed then, once the stub's record
    // shows its end, and only then does the clock move past the hold (FBC-ydat).
    let venue = Venue::start(QfexModel {
        rate_limit: Some(Limited::ByOrderPage(0)),
        ..history()
    })
    .await;
    let frozen = closing_frozen(&venue);
    // main.rs's wiring, with presses of the test's own and a count in place of the program's
    // end (status 130, no report).
    let (press, taken, stream) = presses();
    let ended = Arc::new(AtomicU64::new(0));
    let outside = {
        let ended = Arc::clone(&ended);
        move || {
            ended.fetch_add(1, Ordering::SeqCst);
        }
    };
    let (task, interrupt) = interrupt::wire(stream, outside);
    tokio::spawn(task);
    let hooks = |t: &mut probe_args::StepHooks| {
        t.step_close_wait = Some((0, Duration::from_millis(1500)));
    };
    let env = environment();
    let args = argv(&dir, &venue, "100");
    let drive = async {
        until_closing(&venue, "the step socket's end", || step_ended(&venue, 0)).await;
        press.send(()).unwrap();
        until("the press taken", || taken.load(Ordering::SeqCst) == 1).await;
        past_the_close(frozen).await;
    };
    let run = step_run_hooked(&venue, args, &env, interrupt, user(), hooks);
    let ((ran, printed), ()) = tokio::join!(run, drive);
    let outcome = ran.unwrap();
    let ev = &outcome.evidence;
    let by = ev.by_order.as_ref().unwrap();
    // The step's interrupt still listened, so the press did not end the program; but the step
    // had halted already, so the press was dropped unrecorded: the refusal stays what ended the
    // step and the run, and nothing says the owner pressed Ctrl-C.
    assert_eq!(ended.load(Ordering::SeqCst), 0);
    assert_eq!(by.ended, Ended::Refused(AT_BY_ORDER), "{printed}");
    assert!(!outcome.ok, "{printed}");
    assert_eq!(by.accounts.len(), 1);
    let stopped = ev.stopped.as_deref().unwrap();
    assert!(stopped.contains("a provider rate refusal on a page asked by order_id"));
    assert!(!stopped.contains("Ctrl-C"), "{stopped}");
    let (report, json) = outputs(&dir);
    assert!(!report.contains("the owner's interrupt"), "{report}");
    let step = &json["trades_by_order"];
    assert_eq!(step["ended"]["provider_rate_refusal"], AT_BY_ORDER);
}
