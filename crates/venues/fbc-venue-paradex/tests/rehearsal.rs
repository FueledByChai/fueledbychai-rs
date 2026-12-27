//! FBC-8mv's done line: the offline rehearsal (decisions 0005, 0009, 0012, 0013). fbc-oms (the
//! planner, the pre-trade path and its authorizations, market states, leases in a temporary
//! directory), fbc-runtime's order-entry session and this crate's order-entry codec, built by
//! `ParadexFactory` from synthetic credentials, run against fbc-conformance's stub server
//! standing in for Paradex (`rehearsal/venue.rs`), wired as a consumer wires them
//! (`rehearsal/glue.rs`), with everything the stack logs captured at TRACE
//! (`rehearsal/capture.rs`) and everything the session sends and receives journaled (FBC-2pr's
//! journal, credential spans kept only as keyed hashes, decision 0006).
//!
//! **The seed.** Paradex's snapshot source is `Trustworthy` (decision 0094, on FBC-8xr's testnet
//! evidence), so the first resync seeds the market's position and Start is taken after it with no
//! hand seed, by a registry not declared a testnet run: the rehearsal runs as a mainnet session
//! now does. The codec's caps are Paradex's own, unchanged. A hand seed (decision 0067) is used
//! only for the second registry that shows the market lease refused, declared a testnet run.
//!
//! **The view** (decision 0165). The glue reports the account's private stream live at each
//! authentication, each epoch's end at its last envelope (decision 0161), and takes each resync
//! as requested at the authentication before it. Paradex's snapshot may miss an order sent up to
//! 6 s before it was requested (decision 0109), so no resync the session asks views the
//! account's open orders, after the start or after the reconnect's end: the kill switch's
//! cancel everything cancels our orders by venue id in `order.cancel_batch`
//! (`CancelAllRefusal::NotViewed`), and no `order.cancel_all` is written. An order of another
//! engine that no `GET /orders` read lists and no frame shows, which a cancel-all of the market
//! would reach, is still open at the end.
//!
//! **On demand** (decision 0171). A resync the consumer asks mid-epoch reads `GET /orders` and
//! `GET /positions` with the session's token on the epoch's own login; a failed read of it is
//! `ResyncFailed` with the epoch kept, and the glue applies an answered one through
//! `Registry::resync_on_demand` at its asked time.
//!
//! The values are the owner's first test values on BTC-USD-PERP at about 60000 on its 0.00001
//! size step (a lot is about $0.60): $11 resting per side (18 lots) and $50 inventory (83 lots).

#[path = "rehearsal/capture.rs"]
mod capture;
mod common;
#[path = "rehearsal/glue.rs"]
mod glue;
mod md;
#[path = "rehearsal/venue.rs"]
mod venue;

use std::cell::RefCell;
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::Vectors;
use common::secrets::{credential_needles, synthetic};
use fbc_conformance::{Step, WsScript};
use fbc_core::{
    AccountKey, AckLevel, Bps, Channel, CidMint, ClientOrderId, ConnState, InstrumentId, Lots,
    MarketLease, MonoNs, Namespace, NamespaceLease, NewOrder, NonceBlock, NonceSource, OrderCaps,
    OrderKind, Secret, Secrets, Side, SignedLots, SizeStep, SpecTable, SubmitOutcome, Ticks, Tif,
    TradingStatus, VenueConfig, VenueFactory, VenueMode, VenueSymbol, WallNs, encode_cid,
};
use fbc_journal::{
    JournalWriter, NonceSourceId, RedactionKey, SinkConfig, WriterThread, journal_queue,
};
use fbc_oms::{
    AccountView, AmendRefusal, ArmRefusal, Batching, CancelAllRefusal, CancelChoice,
    CancelEverything, CapRefusal, DesiredBook, DesiredQuote, EntryState, ExecutionPlanner,
    ExitKind, ExitRefusal, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig,
    MarketCapsConfig, OmsError, OrdState, PlanRefusal, PlanVenue, PlannerConfig, PositionCheck,
    PreTradeCaps, RateView, ReduceFallback, Registry, Stage, StateRefusal, TestnetRun,
};
use fbc_runtime::{
    Connector, ExecControl, ExecOrders, ExecSession, ExecSessionConfig, IngestClock, Journal,
    OnDemandResync, ProxyConfig, RateLimiter, ReconnectPacing, RpcIds, SafetyReserve, WriteStall,
};
use fbc_venue_paradex::ParadexFactory;
use fbc_venue_paradex::auth::{
    ACCOUNT_ADDRESS, CHAIN_ID, REFRESH, REST_URL, SIGNATURE_LIFETIME, SIGNING_KEY, TIMEOUT,
};
use fbc_venue_paradex::exec::exec_caps;
use fbc_venue_paradex::factory::{EXEC_MODE, EXEC_URL, RPC_TIMEOUT};
use glue::{Glue, GlueHandler, Note, wall_now};
use rust_decimal::Decimal;
use serde_json::Value;
use starknet_crypto::Felt;
use venue::{Book, Fate, MARKET, Order, Shared, Stub, TOKEN, lock};

const INST: InstrumentId = md::BTC;
const ACCT: AccountKey = AccountKey::new(1);
const NS: Namespace = Namespace::new(1);
/// The lease files' names: the venue's id and a label for the account, never its address.
const VENUE: &str = "PARADEX";
const ACCOUNT_LABEL: &str = "rehearsal";
/// The owner's $11 resting per side and $50 inventory, in lots of 0.00001 at about 60000.
const RESTING_CAP: i64 = 18;
const INVENTORY_CAP: i64 = 83;
/// What each test logs first, to show the capture reads its thread.
const LIVE: &str = "the capture is live on this thread";
/// How long any one step may take before the test fails.
const STEP: Duration = Duration::from_secs(10);

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

/// BTC-USD-PERP on its 0.1 tick and 0.00001 size step.
fn specs() -> SpecTable {
    let mut spec = md::spec(INST, MARKET);
    spec.size_step = SizeStep::new(Decimal::from_str("0.00001").unwrap()).unwrap();
    let mut table = SpecTable::new();
    table.insert(spec);
    table
}

fn symbol() -> VenueSymbol {
    specs().get(INST).unwrap().venue_symbol.clone()
}

fn secrets() -> Secrets {
    let (account, key) = synthetic();
    let mut creds = Secrets::new();
    creds.insert(ACCOUNT_ADDRESS, Secret::new(account));
    creds.insert(SIGNING_KEY, Secret::new(key));
    creds
}

/// Paradex's configuration for order entry on the stub.
fn config(stub: &Stub) -> VenueConfig {
    let chain = Vectors::read().header["chain_id"].clone();
    let mut cfg = VenueConfig::new();
    for (key, value) in [
        (EXEC_URL, stub.ws_url().as_str()),
        (EXEC_MODE, "orders"),
        (RPC_TIMEOUT, "5000ms"),
        (REST_URL, stub.rest_url().as_str()),
        (CHAIN_ID, chain.as_str()),
        (SIGNATURE_LIFETIME, "600s"),
        (REFRESH, "60s"),
        (TIMEOUT, "5000ms"),
    ] {
        cfg.insert(key, value);
    }
    cfg
}

/// A directory of the test's own under the system's temporary directory, removed with
/// everything in it when dropped, the test failing or not (Reviewer B RB-8mv-8 on PR #119).
struct TempDir(PathBuf);

impl std::ops::Deref for TempDir {
    type Target = std::path::Path;

    fn deref(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A lease (or journal) directory of the test's own.
fn lease_dir() -> TempDir {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("fbc-paradex-rehearsal-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    TempDir(dir)
}

/// Nonces counted up from 1 (Paradex asks for none).
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

fn order_caps() -> OrderCaps {
    exec_caps().order
}

/// A registry under the owner's caps, its lease names given, not declared a testnet run: a
/// trustworthy resync seeds it (decision 0094).
fn registry() -> Registry {
    let limits = MarketCapsConfig {
        inventory: Some(lots(INVENTORY_CAP)),
        resting: Some(lots(RESTING_CAP)),
    };
    let caps = PreTradeCaps::new().with_market(INST, limits).unwrap();
    let keys = LeaseKeys::new(VENUE, ACCOUNT_LABEL, &order_caps()).with_market(INST, symbol());
    Registry::with_caps(caps).with_lease_keys(keys)
}

/// [`registry`] declared an owner-assisted testnet run (decision 0067), so a hand seed may arm.
fn testnet_registry() -> Registry {
    let limits = MarketCapsConfig {
        inventory: Some(lots(INVENTORY_CAP)),
        resting: Some(lots(RESTING_CAP)),
    };
    let caps = PreTradeCaps::new().with_market(INST, limits).unwrap();
    let keys = LeaseKeys::new(VENUE, ACCOUNT_LABEL, &order_caps()).with_market(INST, symbol());
    Registry::with_caps(caps)
        .for_testnet_run(TestnetRun::owner_assisted())
        .with_lease_keys(keys)
}

/// The market's lease (Paradex signs no nonce, so no account lease is needed).
fn market_lease(dir: &std::path::Path) -> Leases {
    Leases::market(MarketLease::acquire(dir, VENUE, ACCOUNT_LABEL, &symbol()).unwrap())
}

/// A wired session: the glue (registry and ledger), the session, its orders and its control,
/// and its journal: the writer and the directory it writes.
struct Wired {
    glue: Rc<RefCell<Glue>>,
    session: ExecSession<GlueHandler>,
    orders: ExecOrders,
    control: ExecControl,
    writer: WriterThread,
    journal: TempDir,
}

/// The shard whose journal the session writes.
const SHARD: u16 = 0;

/// Every byte the journal under `dir` holds as written, in path order, a closed segment
/// decompressed.
fn journal_bytes(dir: &std::path::Path) -> Vec<u8> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    paths.sort();
    let mut out = Vec::new();
    for path in paths {
        if path.is_dir() {
            out.extend(journal_bytes(&path));
        } else if path.extension().is_some_and(|e| e == "zst") {
            out.extend(zstd::decode_all(std::fs::File::open(&path).unwrap()).unwrap());
        } else {
            out.extend(std::fs::read(&path).unwrap());
        }
    }
    out
}

/// Closes `writer` and reads back the journal under `dir` as text (every credential the
/// rehearsal knows is ASCII, so a lossy read keeps it if it is there): it recorded the auth
/// frame and the order frames, and no token, login signature or key.
fn journal_clean(writer: WriterThread, dir: &std::path::Path, signatures: &[String]) {
    writer.close().unwrap();
    let journal = String::from_utf8_lossy(&journal_bytes(dir)).into_owned();
    assert!(
        journal.contains(r#""method":"auth""#),
        "the auth frame is journaled"
    );
    assert!(journal.contains("order.cancel_on_disconnect"));
    assert!(journal.contains("order.create"));
    // The login's HTTP answer, the other record that carries the session token (Reviewer B
    // RB-8mv-11 on PR #119).
    assert!(
        journal.contains("jwt_token"),
        "the login answer is journaled"
    );
    secrets_absent(&journal, signatures, "the journal");
}

fn wire(stub: &Stub, reg: Registry) -> Wired {
    let ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3_600),
            max_entries: 10_000,
        },
        wall_now(),
    )
    .unwrap();
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let glue = Rc::new(RefCell::new(Glue::new(reg, ledger, order_caps(), ladder)));
    let venue: &'static ParadexFactory = &ParadexFactory;
    let cfg = config(stub);
    let caps = venue.caps(&cfg).unwrap();
    let session_cfg = ExecSessionConfig {
        venue,
        cfg,
        creds: secrets(),
        acct: ACCT,
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: RpcIds::default(),
        ns: NS,
        specs: specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(
            Duration::from_millis(10),
            Duration::from_millis(100),
            20,
            Duration::from_secs(60),
            Duration::from_secs(5),
        )
        .unwrap(),
        clock: IngestClock::new(),
        nonces: Box::new(Counting(1)),
        nonce_source: NonceSourceId(1),
        conn: 0,
        limiter: RateLimiter::new(&caps.limits, SafetyReserve::percent(10).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(10)).unwrap(),
        resync_deadline: fbc_runtime::ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 1 << 20,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: fbc_runtime::ReservedBound::new(64, 64).unwrap(),
        in_flight: fbc_runtime::InFlight::new(fbc_runtime::ReservedBound::new(64, 64).unwrap()),
    };
    let (mut session, control) =
        ExecSession::new(session_cfg, GlueHandler(Rc::clone(&glue))).unwrap();
    // The session journals everything it sends and receives (FBC-2pr), credential spans as
    // keyed hashes.
    let journal = lease_dir();
    let key = Arc::new(RedactionKey::new(&[9; 32]).unwrap());
    let sink_config = SinkConfig {
        budget_bytes: 4 << 20,
        soft_limit_pct: 85,
    };
    let (sink, drain) = journal_queue(sink_config, Arc::clone(&key)).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&*journal, SHARD, key).unwrap())
        .unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(sink))));
    let orders = session.orders();
    glue.borrow_mut().watch(orders.clone());
    Wired {
        glue,
        session,
        orders,
        control,
        writer,
        journal,
    }
}

/// Runs `session` beside `driver` until the driver is done; the session ending first fails the
/// test.
async fn drive<T>(session: &mut ExecSession<GlueHandler>, driver: impl Future<Output = T>) -> T {
    let running = session.run();
    tokio::pin!(running);
    tokio::pin!(driver);
    tokio::select! {
        ended = &mut running => panic!("the session ended before the rehearsal: {ended:?}"),
        out = &mut driver => out,
    }
}

/// Waits, letting the session run, until `done` holds of the glue: checked again each time the
/// session hands the handler something, never on a clock; [`STEP`] only bounds the wait.
async fn until(glue: &Rc<RefCell<Glue>>, what: &str, done: impl Fn(&Glue) -> bool) {
    let deadline = tokio::time::Instant::now() + STEP;
    let changed = Rc::clone(&glue.borrow().changed);
    loop {
        // Registered before the check, so a change between the two is not missed.
        let next = changed.notified();
        tokio::pin!(next);
        next.as_mut().enable();
        if done(&glue.borrow()) {
            return;
        }
        if tokio::time::timeout_at(deadline, next).await.is_err() {
            panic!(
                "timed out waiting for {what}; notes: {:#?}",
                glue.borrow().notes
            );
        }
    }
}

fn resyncs(g: &Glue) -> usize {
    g.notes
        .iter()
        .filter(|n| matches!(n, Note::Resynced { .. }))
        .count()
}

/// Whether `n` is the venue's final acceptance of the session's cancel-on-disconnect arm: the
/// session's own request (no other it sends is reported as an `Outcome`; the codec answers the
/// auth and subscribe frames otherwise).
fn arm_accepted(n: &Note) -> bool {
    matches!(
        n,
        Note::Outcome {
            ours: false,
            outcome: SubmitOutcome::Accepted {
                ack: AckLevel::Final
            },
            ..
        }
    )
}

/// The index in `g.notes` of the `nth` (from 1) note `is` holds of.
fn nth(g: &Glue, nth: usize, is: impl Fn(&Note) -> bool) -> Option<usize> {
    g.notes
        .iter()
        .enumerate()
        .filter(|(_, n)| is(n))
        .nth(nth - 1)
        .map(|(i, _)| i)
}

/// Waits, letting the session run, until it takes places for the `epoch`th time (from 1), then
/// checks the order of what opened it: the session took places only once that epoch had
/// authenticated, the venue had finally accepted its arm and its resync had been applied, and
/// from the moment it was handed whichever of those two came last. The resync may end before the
/// arm is answered (as on PR #119's first CI run), so nothing here assumes which comes first.
async fn until_ready(glue: &Rc<RefCell<Glue>>, orders: &ExecOrders, epoch: usize) {
    let ready = |n: &Note| matches!(n, Note::Placing(true));
    until(glue, &format!("epoch {epoch} taking places"), |g| {
        nth(g, epoch, ready).is_some()
    })
    .await;
    assert!(orders.may_place());
    let g = glue.borrow();
    let opened = nth(&g, epoch, ready).unwrap();
    let authenticated = nth(&g, epoch, |n| {
        matches!(n, Note::Conn(ConnState::Authenticated))
    })
    .unwrap();
    let since = &g.notes[authenticated..opened];
    let armed = since.iter().filter(|n| arm_accepted(n)).count();
    let resynced = since
        .iter()
        .filter(|n| matches!(n, Note::Resynced { .. }))
        .count();
    assert_eq!((armed, resynced), (1, 1), "{:#?}", g.notes);
    let last = &g.notes[opened - 1];
    assert!(
        arm_accepted(last) || matches!(last, Note::Resynced { .. }),
        "{:#?}",
        g.notes
    );
}

fn state_of(g: &Glue, cid: ClientOrderId) -> Option<OrdState> {
    g.reg.get(cid).map(|r| r.state())
}

fn is_open(g: &Glue, cid: ClientOrderId) -> bool {
    matches!(
        state_of(g, cid),
        Some(OrdState::Open | OrdState::PartiallyFilled)
    )
}

fn is_terminal(g: &Glue, cid: ClientOrderId) -> bool {
    state_of(g, cid).is_some_and(|s| s.is_terminal())
}

fn problems(g: &Glue) -> Vec<String> {
    g.notes
        .iter()
        .filter_map(|n| match n {
            Note::Problem(p) => Some(p.clone()),
            _ => None,
        })
        .collect()
}

/// A post-only buy of `qty` lots at `px` ticks, minted now.
fn buy(mint: &mut CidMint, px: i64, qty: i64) -> NewOrder {
    NewOrder {
        cid: mint.mint().unwrap(),
        inst: INST,
        side: Side::Buy,
        kind: OrderKind::Limit { px: Ticks(px) },
        qty: lots(qty),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// A post-only quote of `qty` lots at `px` ticks, reduce-only and classified reducing as
/// `reducing` says.
fn quote(px: i64, qty: i64, reducing: bool) -> DesiredQuote {
    DesiredQuote {
        px: Ticks(px),
        qty: lots(qty),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: reducing,
        reducing,
        tag: 0,
        reduce_fallback: ReduceFallback::KeepReduceOnly,
    }
}

fn planner() -> ExecutionPlanner {
    ExecutionPlanner::new(PlannerConfig::new(Bps(1.0), lots(1), Duration::ZERO).unwrap())
}

/// A pass on `caps` with the account and the market in Normal mode, trading, no rate scope
/// tracked and one order per command (decision 0111): the rehearsal judges none of them.
fn one_by_one(caps: &OrderCaps) -> PlanVenue<'_> {
    PlanVenue {
        caps,
        account_mode: VenueMode::Normal,
        market_mode: VenueMode::Normal,
        status: TradingStatus::Trading,
        rates: RateView::new(Vec::new()),
        batching: Batching::One,
    }
}

/// The order-affecting methods among `methods`.
fn order_methods(methods: &[String]) -> Vec<String> {
    methods
        .iter()
        .filter(|m| m.starts_with("order.") && *m != "order.cancel_on_disconnect")
        .cloned()
        .collect()
}

/// What a fresh connection writes before any order method, in some order: the auth frame, the
/// four private subscriptions and the cancel-on-disconnect arm.
fn opening(methods: &[String]) {
    let mut sorted = methods.to_vec();
    sorted.sort();
    assert_eq!(
        sorted,
        [
            "auth",
            "order.cancel_on_disconnect",
            "subscribe",
            "subscribe",
            "subscribe",
            "subscribe"
        ],
        "{methods:?}"
    );
}

/// No credential, the stub's session token or a login signature in `text` (the shared secret
/// search, `common/secrets.rs`).
fn secrets_absent(text: &str, signatures: &[String], what: &str) {
    common::secrets::secrets_absent(text, TOKEN, signatures, what);
}

/// Every record this thread logged, one per line.
fn trace_output() -> String {
    capture::of_this_thread()
        .iter()
        .map(|l| format!("{} {} {}", l.level, l.target, l.text))
        .collect::<Vec<_>>()
        .join("\n")
}

/// A field element is how the account, the key and a signature's numbers would most likely reach
/// a log: printed by starknet's `Felt`, in hex without the leading zeros the fixture keeps, or in
/// decimal (Reviewer B RB-8mv-2 on PR #119). [`secrets_absent`] has to see every such form.
#[test]
fn the_secret_search_sees_a_field_element_in_every_form_it_prints() {
    let (account, key) = synthetic();
    let needles = credential_needles(TOKEN, &[]);
    for value in [account, key] {
        let felt = Felt::from_hex(&value).unwrap();
        for printed in [
            format!("{felt}"),
            format!("{felt:?}"),
            format!("{felt:x}"),
            format!("{felt:#x}"),
            format!("{felt:#064x}"),
        ] {
            let printed = printed.to_ascii_lowercase();
            let hex: String = printed.bytes().map(|b| format!("{b:02x}")).collect();
            for shown in [&printed, &hex] {
                assert!(
                    needles.iter().any(|n| shown.contains(n.as_str())),
                    "the search misses {value} printed as {printed}"
                );
            }
        }
    }
}

/// The owner's first testnet run (FBC-3f8z): the order socket's connection ended five times and
/// the run stopped with nothing saying why. A login the venue refuses now reaches the consumer
/// as an event naming the HTTP status and Paradex's error code and message, the venue's echo of
/// the account and the login signature withheld; the connection then closes and the session
/// reconnects and logs in again as before, the second login authenticating and the opening six
/// written on the second connection. No token, login signature or key in what the consumer was
/// shown or in the TRACE output.
#[tokio::test]
async fn a_refused_login_reaches_the_consumer_with_its_status_and_paradexs_error_then_the_session_logs_in_again()
 {
    capture::install();
    log::debug!(target: "rehearsal", "{LIVE}");
    let book: Shared = Arc::new(Mutex::new(Book::default()));
    let refusal = r#"{"error":"INVALID_STARKNET_SIGNATURE","message":"Invalid signature {signature} for account {account}","data":null}"#;
    lock(&book)
        .refused_logins
        .push_back((401, refusal.to_owned()));
    // Connection 0: accepted, then closed by the session once its login is refused, with nothing
    // written on it. Connection 1: the opening six.
    let with = venue::responder(book.clone());
    let mut steps = vec![Step::Accept, Step::Accept];
    steps.extend((0..6).map(|_| Step::Respond {
        conn: 1,
        with: with.clone(),
    }));
    let stub = Stub::start_with(&book, WsScript::new(steps));
    let Wired {
        glue,
        mut session,
        control,
        writer,
        ..
    } = wire(&stub, registry());

    let g = Rc::clone(&glue);
    let script = async move {
        let glue = g;
        until(&glue, "the second connection authenticated", |g| {
            g.notes
                .iter()
                .any(|n| matches!(n, Note::Conn(ConnState::Authenticated)))
        })
        .await;
        // The session keeps running until the stub has answered the opening six.
        tokio::time::timeout(STEP, stub.finished())
            .await
            .expect("the opening six within the step")
            .unwrap();
        drop(control);
        stub
    };
    let stub = drive(&mut session, script).await;
    writer.close().unwrap();

    let g = glue.borrow();
    let shown = problems(&g);
    let [refused] = shown.as_slice() else {
        panic!("{shown:?}")
    };
    let expected = "venue error naming no request: Other INVALID_STARKNET_SIGNATURE: the Paradex \
                    login was refused: HTTP 401, INVALID_STARKNET_SIGNATURE: Invalid signature ";
    assert!(refused.starts_with(expected), "{refused}");
    assert!(refused.ends_with(" for account <withheld>"), "{refused}");
    // Reported before the first connection closed, and that before the second authenticated.
    let at = |is: &dyn Fn(&Note) -> bool| g.notes.iter().position(is).unwrap();
    let reported = at(&|n| matches!(n, Note::Problem(_)));
    let closed = at(&|n| matches!(n, Note::Conn(ConnState::Closed)));
    let authenticated = at(&|n| matches!(n, Note::Conn(ConnState::Authenticated)));
    assert!(
        reported < closed && closed < authenticated,
        "{:#?}",
        g.notes
    );
    // Two connections, two logins, nothing written on the first; the opening six on the second.
    assert_eq!(stub.connections().len(), 2);
    assert!(stub.methods(0).is_empty(), "{:?}", stub.methods(0));
    opening(&stub.methods(1));
    let signatures = lock(&book).login_signatures.clone();
    assert_eq!(signatures.len(), 2);
    // The venue echoed the first login's account and signature; the consumer was shown neither.
    secrets_absent(refused, &signatures, "the refusal the consumer was shown");
    let traced = trace_output();
    assert!(
        traced.contains(LIVE),
        "the capture missed this thread's records"
    );
    secrets_absent(&traced, &signatures, "the TRACE output");
}

/// Why connection 0's first epoch ended, in each form a consumer may log it: the one end told,
/// since the run is let go with the second connection still open.
fn first_end(g: &Glue) -> String {
    let [(key, why)] = g.causes.as_slice() else {
        panic!("{:?}", g.causes)
    };
    assert_eq!(key.epoch, 0);
    why.clone()
}

/// FBC-dmlw: the venue answers the first connection's auth frame, then closes it with a reason
/// that quotes the session token. The consumer is told the venue closed it, with the code and
/// the reason's length alone, so no form of the cause shows the token; the session reconnects
/// and the opening six are written on the second connection. Nor does the journal show it, nor
/// anything logged but tungstenite's own two DEBUG records of a close frame it reads: decision 0079
/// takes them to hold no payload, yet they hold the reason as the venue wrote it, which is
/// FBC-q63j's to fix.
#[tokio::test]
async fn a_venues_close_reason_that_quotes_the_token_is_not_in_why_the_connection_ended() {
    capture::install();
    log::debug!(target: "rehearsal", "{LIVE}");
    let book: Shared = Arc::new(Mutex::new(Book::default()));
    let with = venue::responder(book.clone());
    let reason = format!("token {TOKEN} expired");
    let bytes = reason.len();
    let answer = |conn| Step::Respond {
        conn,
        with: with.clone(),
    };
    let close = Step::CloseWith {
        conn: 0,
        code: 1008,
        reason,
    };
    let mut steps = vec![Step::Accept, answer(0), close, Step::Accept];
    steps.extend((0..6).map(|_| answer(1)));
    let stub = Stub::start_with(&book, WsScript::new(steps));
    let Wired {
        glue,
        mut session,
        orders,
        control,
        writer,
        journal,
    } = wire(&stub, registry());

    let g = Rc::clone(&glue);
    let script = async move {
        // The second connection placing: its opening six are answered, and its resync applied.
        until(&g, "the second connection taking places", |g| {
            nth(g, 1, |n| matches!(n, Note::Placing(true))).is_some()
        })
        .await;
        assert!(orders.may_place());
        tokio::time::timeout(STEP, stub.finished())
            .await
            .expect("the opening six within the step")
            .unwrap();
        drop(control);
        stub
    };
    let stub = drive(&mut session, script).await;
    writer.close().unwrap();

    assert_eq!(stub.connections().len(), 2);
    opening(&stub.methods(1));
    // One login: the second connection authenticated with the first one's token.
    let signatures = lock(&book).login_signatures.clone();
    assert_eq!(signatures.len(), 1);
    let why = first_end(&glue.borrow());
    let expected = format!("the venue closed it (code 1008, a reason of {bytes} bytes not shown)");
    assert!(why.starts_with(&expected), "{why}");
    secrets_absent(&why, &signatures, "why the connection ended");
    let journaled = String::from_utf8_lossy(&journal_bytes(&journal)).into_owned();
    assert!(
        journaled.contains("jwt_token"),
        "the login answer is journaled"
    );
    secrets_absent(&journaled, &signatures, "the journal");
    // Left out of the search until FBC-q63j, whose fix removes this filter.
    let of_tungstenite = |l: &capture::Line| {
        l.target.starts_with("tungstenite::")
            && (l.text.starts_with("Received close frame: ")
                || l.text.starts_with("Replying to close with "))
    };
    let logged: Vec<String> = capture::of_this_thread()
        .into_iter()
        .filter(|l| !of_tungstenite(l))
        .map(|l| format!("{} {} {}", l.level, l.target, l.text))
        .collect();
    let logged = logged.join("\n");
    assert!(
        logged.contains(LIVE),
        "the capture missed this thread's records"
    );
    secrets_absent(&logged, &signatures, "the TRACE output");
}

/// The on-demand resyncs the glue was told were asked, and those that failed, in order.
fn on_demand(g: &Glue) -> (Vec<OnDemandResync>, Vec<WallNs>) {
    let asked = g.notes.iter().filter_map(|n| match n {
        Note::OnDemand(report) => Some(*report),
        _ => None,
    });
    let failed = g.notes.iter().filter_map(|n| match n {
        Note::ResyncFailed(watermark) => Some(*watermark),
        _ => None,
    });
    (asked.collect(), failed.collect())
}

/// Decision 0171 on Paradex's own caps against the stub: once the epoch places, the consumer asks
/// two resyncs mid-epoch. Each reads `GET /orders` and `GET /positions` with the session's token,
/// with no second login, connection or authentication, nothing written on the socket and no
/// `order.cancel_all`. The first, its `GET /orders` answered 500, is `ResyncFailed` under its
/// watermark, the epoch kept and placing; the second is applied by fbc-oms's
/// `Registry::resync_on_demand` at its asked time and agrees with the inventory at its watermark.
/// No token, login signature or key in the TRACE output or the journal.
#[tokio::test]
async fn on_demand_resyncs_read_with_the_sessions_token_and_a_failed_one_keeps_the_epoch() {
    capture::install();
    log::debug!(target: "rehearsal", "{LIVE}");
    let book: Shared = Arc::new(Mutex::new(Book::default()));
    // One connection: the opening six, and nothing else written on it.
    let stub = Stub::start(&book, &[6]);
    let Wired {
        glue,
        mut session,
        orders,
        control,
        writer,
        journal,
    } = wire(&stub, registry());

    let (g, asking) = (Rc::clone(&glue), orders.clone());
    let script = async move {
        let glue = g;
        until_ready(&glue, &asking, 1).await;
        assert_eq!(lock(&book).reads.len(), 2);
        // The first, its orders read refused by the venue.
        lock(&book).failing_order_reads = 1;
        assert_eq!(asking.resync(), Ok(()));
        until(&glue, "the first on-demand resync failed", |g| {
            !on_demand(g).1.is_empty()
        })
        .await;
        assert!(asking.may_place());
        // Both of its reads reached the venue before the next is asked.
        let deadline = tokio::time::Instant::now() + STEP;
        while lock(&book).reads.len() < 4 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the reads within the step"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The second, answered and applied.
        assert_eq!(asking.resync(), Ok(()));
        until(&glue, "the second on-demand resync applied", |g| {
            resyncs(g) == 2
        })
        .await;
        assert!(asking.may_place());
        tokio::time::timeout(STEP, stub.finished())
            .await
            .expect("the opening six within the step")
            .unwrap();
        drop(control);
        (stub, book)
    };
    let (stub, book) = drive(&mut session, script).await;
    let signatures = lock(&book).login_signatures.clone();
    // The journal holds the resyncs' reads and the login's answer, and no credential.
    writer.close().unwrap();
    let journaled = String::from_utf8_lossy(&journal_bytes(&journal)).into_owned();
    assert!(
        journaled.contains("jwt_token"),
        "the login answer is journaled"
    );
    assert!(
        journaled.contains("/v1/positions"),
        "the reads are journaled"
    );
    secrets_absent(&journaled, &signatures, "the journal");

    let g = glue.borrow();
    assert!(problems(&g).is_empty(), "{:?}", problems(&g));
    // Asked twice, each told with the watermark its snapshot or its failure carries.
    let (asked, failed) = on_demand(&g);
    let walls: Vec<(MonoNs, WallNs)> = asked
        .iter()
        .map(|r| match r {
            OnDemandResync::Asked { at, wall } => (*at, *wall),
            other => panic!("{other:?}"),
        })
        .collect();
    let [(_, first), (at, second)] = walls[..] else {
        panic!("{asked:?}")
    };
    assert_eq!(failed, [first]);
    let applied: Vec<_> = g
        .notes
        .iter()
        .filter_map(|n| match n {
            Note::Resynced { report, snapshot } => Some((report, snapshot)),
            _ => None,
        })
        .collect();
    let [(own, _), (report, snapshot)] = applied[..] else {
        panic!("{applied:?}")
    };
    assert!(!own.on_demand);
    assert!(report.on_demand);
    assert_eq!((snapshot.watermark, snapshot.requested_at), (second, at));
    let agrees = PositionCheck::Agrees {
        inst: INST,
        position: SignedLots(0),
    };
    assert_eq!(report.checks, [agrees]);
    // No connection ended, one login, the opening six alone on the socket.
    assert!(!g.notes.iter().any(|n| matches!(n, Note::EpochEnd(_))));
    assert_eq!(stub.connections().len(), 1);
    assert_eq!(signatures.len(), 1);
    opening(&stub.methods(0));
    assert!(!stub.methods(0).iter().any(|m| m == "order.cancel_all"));
    // Three resyncs, two reads each, every one with the session's token.
    let reads = lock(&book).reads.clone();
    let of = |path: &str| reads.iter().filter(|(p, _)| p == path).count();
    assert_eq!((of("/v1/orders"), of("/v1/positions")), (3, 3));
    let token = format!("Bearer {TOKEN}");
    assert!(reads.iter().all(|(_, header)| *header == token));
    let traced = trace_output();
    assert!(
        traced.contains(LIVE),
        "the capture missed this thread's records"
    );
    secrets_absent(&traced, &signatures, "the TRACE output");
}

/// From a fresh start: no place or amend frame until Start; Start refused until the first
/// resync has ended, which seeds the market (the snapshot source trustworthy, 0094); the
/// arm accepted before the first order frame; an earlier run's order cancelled on the disarmed
/// market before Start; a placed order acknowledged and filled moving the inventory once, its
/// fill repeated; a place over the resting cap, a place or amend while Killed and any ordinary
/// order once the switch is lifted never written while a cancel is; a reconnect while an order
/// rests on a Quoting market re-authenticating, re-arming and resyncing with nothing re-placed; a
/// second holder of the market lease unable to arm; the first connection's end told with its
/// cause (FBC-dmlw); and no token, login signature or key in that cause, the TRACE output or the
/// journal.
#[tokio::test]
async fn from_a_fresh_start_every_safety_rule_holds_against_the_stub() {
    capture::install();
    log::debug!(target: "rehearsal", "{LIVE}");
    let dir = lease_dir();
    let book: Shared = Arc::new(Mutex::new(Book::default()));
    // Connection 0: the opening six, the orphan's cancel, A's place, B's place, B's cancel and
    // C's place; then the stub closes it, C resting on a Quoting market. Connection 1: the
    // opening six and the kill switch's cancel of C.
    let stub = Stub::start(&book, &[11, 7]);
    let mut mint = CidMint::new(
        NamespaceLease::acquire(&dir, ACCT, NS).unwrap(),
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        wall_now(),
    );
    // An order of ours an earlier run left resting.
    let orphan = mint.mint().unwrap();
    let orphan_wire = encode_cid(&order_caps().client_id, orphan).unwrap();
    lock(&book).orders.insert(
        "1759500000000000901".to_owned(),
        Order {
            vid: "1759500000000000901".to_owned(),
            cid: orphan_wire.as_str().to_owned(),
            side: "BUY",
            price: "59000".to_owned(),
            size: "0.00005".to_owned(),
            reduce_only: false,
            open: true,
        },
    );

    // An order of another engine on the account, sent too shortly before each resync's read for
    // `GET /orders` to list it and shown by no frame: only an instrument cancel-all of the market
    // would reach it (decision 0165).
    lock(&book).unseen_not_ours.insert(
        "1759500000000000951".to_owned(),
        Order {
            vid: "1759500000000000951".to_owned(),
            cid: "another-engine-0001".to_owned(),
            side: "SELL",
            price: "61000".to_owned(),
            size: "0.00005".to_owned(),
            reduce_only: false,
            open: true,
        },
    );

    let mut reg = registry();
    // Before anything is read from the venue, the position is unknown: Start is refused, and
    // nothing can be built to place.
    assert_eq!(
        reg.start(INST, market_lease(&dir)),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    assert_eq!(
        reg.place(buy(&mut mint, 599_900, 1)).err(),
        Some(OmsError::State(StateRefusal::CancelOnly(INST)))
    );
    let Wired {
        glue,
        mut session,
        orders,
        control,
        writer,
        journal,
    } = wire(&stub, reg);
    let mut planner = planner();
    let caps = order_caps();

    let g = Rc::clone(&glue);
    let kept = Arc::clone(&book);
    let script = async move {
        let glue = g;
        // The session takes no place or amend until its epoch's arm is accepted and its
        // resync has ended.
        assert!(!orders.may_place());
        // The first epoch: login, auth, subscriptions, the arm and the resync, the arm's answer
        // and the resync's end in either order.
        until_ready(&glue, &orders, 1).await;
        {
            let mut g = glue.borrow_mut();
            let (report, snapshot) =
                match g.notes.iter().find(|n| matches!(n, Note::Resynced { .. })) {
                    Some(Note::Resynced { report, snapshot }) => (report.clone(), snapshot.clone()),
                    _ => unreachable!(),
                };
            // The snapshot source is trustworthy (0094): the resync seeded the market flat
            // from REST, with no hand seed; the market stays disarmed until Start, so the
            // planner builds nothing.
            assert!(!report.untrustworthy, "{report:?}");
            assert_eq!(report.seeded, [(INST, SignedLots(0))], "{report:?}");
            assert!(g.reg.position_known(INST));
            assert!(!g.reg.entry(INST).armed());
            // After the start, the resync was requested at the first authentication, the live
            // report: on Paradex's 6 s lag bound it does not view the account's open orders,
            // and only one requested 6 s after the report would (decision 0165 items 2 and 7).
            let live = g.authenticated_at().unwrap();
            assert_eq!(snapshot.requested_at, live);
            assert_eq!(
                g.reg.account_view(&caps),
                AccountView::From(live + caps.snapshot_lag_bound)
            );
            let (now, _) = g.now();
            let want = DesiredBook::new(INST).with(Side::Buy, 0, quote(599_900, 10, false));
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
            // The earlier run's order is ours and resting: it is cancelled before Start, on the
            // disarmed market in Cancel-only (0012).
            assert_eq!(snapshot.orders.len(), 1);
            assert!(!g.reg.entry(INST).armed());
            let permit = g.reg.cancellable(orphan).unwrap();
            let CancelChoice::Send(cmd) = permit.cancel(&caps) else {
                panic!("the orphan's cancel is sent");
            };
            let auth = g.reg.authorize(ACCT, cmd).unwrap();
            g.submit(&orders, auth);
        }
        until(&glue, "the orphan's cancel", |g| is_terminal(g, orphan)).await;
        let before_start = stub.methods(0);
        assert_eq!(
            order_methods(&before_start),
            ["order.cancel"],
            "{before_start:?}"
        );

        // Start, on the resync's seed: no hand seed, in a registry not declared a testnet run.
        {
            let mut g = glue.borrow_mut();
            assert_eq!(g.reg.inventory(INST), SignedLots(0));
            let entry = g.reg.start(INST, market_lease(&dir)).unwrap();
            assert_eq!(entry.state(), EntryState::Quoting);
        }

        // A, planned at level 0 and filled whole: its fill comes twice, the inventory moves
        // once.
        lock(&book).fates.push_back(Fate::Fill);
        let a = {
            let mut g = glue.borrow_mut();
            let (now, _) = g.now();
            let want = DesiredBook::new(INST).with(Side::Buy, 0, quote(599_900, 10, false));
            let mut plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.refused.is_empty(), "{plan:?}");
            assert_eq!(plan.commands.len(), 1, "{plan:?}");
            let planned = plan.commands.remove(0);
            assert_eq!(planned.stage, Stage::Add);
            g.submit(&orders, planned.auth);
            planned.cid
        };
        until(&glue, "A filled", |g| is_terminal(g, a)).await;
        until(&glue, "both fills seen", |g| {
            g.notes
                .iter()
                .filter(|n| matches!(n, Note::Fill { .. }))
                .count()
                == 2
        })
        .await;
        {
            let g = glue.borrow();
            let fills: Vec<_> = g
                .notes
                .iter()
                .filter_map(|n| match n {
                    Note::Fill { applied, what } => Some((*applied, what.clone())),
                    _ => None,
                })
                .collect();
            assert!(fills[0].0, "{fills:?}");
            assert!(!fills[1].0 && fills[1].1 == "Duplicate", "{fills:?}");
            assert_eq!(g.reg.inventory(INST), SignedLots(10));
            assert_eq!(
                state_of(&g, a),
                Some(OrdState::Terminal(fbc_oms::TerminalKind::Filled))
            );
        }

        // B rests; a place that would take the side's resting orders past the cap is refused,
        // directly and through the planner, and only B's cancel is written.
        lock(&book).fates.push_back(Fate::Rest);
        let b = {
            let mut g = glue.borrow_mut();
            let cmd = g.reg.place(buy(&mut mint, 599_800, 5)).unwrap();
            let auth = g.reg.authorize(ACCT, cmd).unwrap();
            let order = auth.command().clone();
            g.submit(&orders, auth);
            match order {
                fbc_core::VenueCommand::Place(o) => o.cid,
                other => panic!("{other:?}"),
            }
        };
        until(&glue, "B open", |g| is_open(g, b)).await;
        {
            let mut g = glue.borrow_mut();
            let over = g.reg.place(buy(&mut mint, 599_700, RESTING_CAP - 5 + 1));
            assert!(
                matches!(over, Err(OmsError::Capped(CapRefusal::RestingCap { .. }))),
                "{over:?}"
            );
            let (now, _) = g.now();
            let want = DesiredBook::new(INST).with(
                Side::Buy,
                0,
                quote(599_700, RESTING_CAP - 5 + 1, false),
            );
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
            assert!(
                matches!(
                    plan.refused.as_slice(),
                    [r] if matches!(r.why, PlanRefusal::Place(OmsError::Capped(CapRefusal::RestingCap { .. })))
                ),
                "{plan:?}"
            );
            let CancelChoice::Send(cmd) = g.reg.cancellable(b).unwrap().cancel(&caps) else {
                panic!("B's cancel is sent");
            };
            let auth = g.reg.authorize(ACCT, cmd).unwrap();
            g.submit(&orders, auth);
        }
        until(&glue, "B cancelled", |g| is_terminal(g, b)).await;

        // C rests, and the stub closes the connection once C's place is answered.
        lock(&book).fates.push_back(Fate::Rest);
        let c = {
            let mut g = glue.borrow_mut();
            let cmd = g.reg.place(buy(&mut mint, 599_800, 5)).unwrap();
            let auth = g.reg.authorize(ACCT, cmd).unwrap();
            let cid = match auth.command() {
                fbc_core::VenueCommand::Place(o) => o.cid,
                other => panic!("{other:?}"),
            };
            g.submit(&orders, auth);
            cid
        };
        until(&glue, "C open", |g| is_open(g, c)).await;
        // On the wire: the opening six, then the orphan's cancel, A, B, B's cancel and C; the
        // arm accepted before the first order frame.
        let conn0 = stub.methods(0);
        opening(&conn0[..6]);
        assert_eq!(
            order_methods(&conn0),
            [
                "order.cancel",
                "order.create",
                "order.create",
                "order.cancel",
                "order.create"
            ],
            "{conn0:?}"
        );
        {
            let g = glue.borrow();
            // The arm is the session's own request (see `arm_accepted`; Reviewer A on PR #119).
            let armed = g.notes.iter().position(arm_accepted);
            let first_order = g.notes.iter().position(
                |n| matches!(n, Note::Submitted { rpc, sent: Ok(()) } if g.is_ours(*rpc)),
            );
            assert!(armed.unwrap() < first_order.unwrap(), "{:#?}", g.notes);
        }

        // The stub closes the connection with C resting and the market Quoting (Reviewer B
        // RB-8mv-5 on PR #119): the session reconnects, authenticates again, re-arms and
        // resyncs, and writes nothing else, neither C again nor anything for it. The stub does
        // not model cancel-on-disconnect, so the resync finds C still resting.
        until_ready(&glue, &orders, 2).await;
        assert_eq!(resyncs(&glue.borrow()), 2);
        // Re-armed and resynced: the opening six are written and answered, and nothing else.
        // Anything written later still shows in the kill switch's check below.
        let conn1 = stub.methods(1);
        opening(&conn1);
        {
            let g = glue.borrow();
            let Some(Note::Resynced { report, snapshot }) = g
                .notes
                .iter()
                .rev()
                .find(|n| matches!(n, Note::Resynced { .. }))
            else {
                unreachable!()
            };
            // The venue's position agrees with the inventory, which moved once, and C is the one
            // order the venue holds, still open in the registry.
            assert_eq!(g.reg.inventory(INST), SignedLots(10));
            assert_eq!(
                report.checks,
                [PositionCheck::Agrees {
                    inst: INST,
                    position: SignedLots(10)
                }],
                "{report:?}"
            );
            assert_eq!(snapshot.orders.len(), 1, "{snapshot:?}");
            assert!(is_open(&g, c));
            assert_eq!(g.reg.entry(INST).state(), EntryState::Quoting);
            assert_eq!(
                g.notes
                    .iter()
                    .filter(|n| matches!(n, Note::Conn(ConnState::Authenticated)))
                    .count(),
                2
            );
        }
        // One login: the reconnect authenticates with the token it already holds.
        assert_eq!(lock(&book).login_signatures.len(), 1);

        // The kill switch: no place, no amend, no planned order; its cancel everything is
        // written. Lifted: Cancel-only, so still no ordinary order.
        {
            let mut g = glue.borrow_mut();
            g.reg.kill(INST);
            assert_eq!(
                g.reg.place(buy(&mut mint, 599_800, 1)).err(),
                Some(OmsError::State(StateRefusal::Killed(INST)))
            );
            let amend = g
                .reg
                .live(c)
                .map(|live| live.amend(&caps, Ticks(599_700), lots(5), false).err());
            assert_eq!(
                amend,
                Ok(Some(AmendRefusal::State(StateRefusal::Killed(INST))))
            );
            let (now, _) = g.now();
            let want = DesiredBook::new(INST).with(Side::Buy, 1, quote(599_600, 1, false));
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
            // The account's open orders are not viewed: the first connection's end, reported
            // at its last envelope, cleared the live report; Paradex's snapshot may miss an
            // order sent up to 6 s before it was requested, and the resync was requested at the
            // second connection's authentication, its live report, so only one requested 6 s
            // after it would view them (decision 0165 items 1 and 7). The cancel everything is
            // our orders by venue id, C alone, and no instrument cancel-all.
            assert_eq!(caps.snapshot_lag_bound, Duration::from_secs(6));
            let live = g.authenticated_at().unwrap();
            assert_eq!(
                g.reg.account_view(&caps),
                AccountView::From(live + caps.snapshot_lag_bound)
            );
            let CancelEverything::Explicit { plan, why } = g.reg.cancel_everything(INST, &caps)
            else {
                panic!("explicit cancels while the account is not viewed (decision 0165)");
            };
            assert_eq!(why, CancelAllRefusal::NotViewed);
            assert!(
                plan.awaiting_ack.is_empty() && plan.refused.is_empty(),
                "{plan:?}"
            );
            assert_eq!(plan.commands.len(), 1, "{plan:?}");
            for command in plan.commands {
                let auth = g.reg.authorize(ACCT, command).unwrap();
                g.submit(&orders, auth);
            }
        }
        until(&glue, "C cancelled", |g| is_terminal(g, c)).await;
        {
            let mut g = glue.borrow_mut();
            let entry = g.reg.lift_kill(INST);
            assert_eq!(entry.state(), EntryState::CancelOnly);
            assert!(entry.armed());
            assert_eq!(
                g.reg.place(buy(&mut mint, 599_800, 1)).err(),
                Some(OmsError::State(StateRefusal::CancelOnly(INST)))
            );
            let (now, _) = g.now();
            let want = DesiredBook::new(INST).with(Side::Buy, 1, quote(599_600, 1, false));
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
        }
        // On the second connection: the opening six, then only the kill switch's cancel of C, by
        // venue id.
        let conn1 = stub.methods(1);
        opening(&conn1[..6]);
        assert_eq!(order_methods(&conn1), ["order.cancel_batch"], "{conn1:?}");
        {
            let g = glue.borrow();
            assert!(problems(&g).is_empty(), "{:?}", problems(&g));
        }

        // A second holder of the market lease cannot arm: the lease is held, and a registry
        // without it is refused.
        assert!(MarketLease::acquire(&dir, VENUE, ACCOUNT_LABEL, &symbol()).is_err());
        let mut second = testnet_registry();
        second.seed_position(INST, SignedLots(10)).unwrap();
        assert_eq!(
            second.start(INST, Leases::none()),
            Err(ArmRefusal::NoMarketLease(INST))
        );
        assert!(!second.entry(INST).armed());

        drop(control);
        stub
    };
    let stub = drive(&mut session, script).await;
    stub.finished().await.unwrap();

    // No `order.cancel_all` on either connection: the other engine's order no source showed is
    // still open (decision 0165).
    for conn in [0, 1] {
        let methods = stub.methods(conn);
        assert!(
            !methods.iter().any(|m| m == "order.cancel_all"),
            "{methods:?}"
        );
    }
    assert!(lock(&kept).unseen_not_ours.values().all(|o| o.open));

    // No token, login signature or key in what the session's thread logged at TRACE, nor in the
    // frames it wrote (the session token goes in the auth frame, which the stub read; only
    // there).
    let signatures = lock(&kept).login_signatures.clone();
    // Nor in why the first connection ended.
    let why = first_end(&glue.borrow());
    assert!(
        why.starts_with("the venue closed it, giving no code"),
        "{why}"
    );
    secrets_absent(&why, &signatures, "why the connection ended");
    let traced = trace_output();
    assert!(
        traced.contains(LIVE),
        "the capture missed this thread's records"
    );
    secrets_absent(&traced, &signatures, "the TRACE output");
    journal_clean(writer, &journal, &signatures);
    let auth_frames: Vec<String> = stub
        .texts()
        .into_iter()
        .filter(|t| t.contains(r#""method":"auth""#))
        .collect();
    assert_eq!(auth_frames.len(), 2);
    let others: String = stub
        .texts()
        .into_iter()
        .filter(|t| !t.contains(r#""method":"auth""#))
        .collect();
    secrets_absent(&others, &signatures, "a frame other than the auth frame");
}

/// After a restart: the venue shows a long position and nothing resting. Flatten is refused
/// until the first resync has ended, which seeds the position (0094); then it arms the market straight into
/// Exit, and only reduce-only sells that never take the position past zero are written, even
/// when the desired book asks for more.
#[tokio::test]
async fn after_a_restart_flatten_writes_only_reduce_only_exits_that_never_cross_zero() {
    capture::install();
    log::debug!(target: "rehearsal", "{LIVE}");
    let dir = lease_dir();
    let book: Shared = Arc::new(Mutex::new(Book::default()));
    // Long 0.0001: 10 lots, left by an earlier run.
    lock(&book).position = Decimal::from_str("0.0001").unwrap();
    // The opening six, then one exit order.
    let stub = Stub::start(&book, &[7]);
    let mut mint = CidMint::new(
        NamespaceLease::acquire(&dir, ACCT, NS).unwrap(),
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        wall_now(),
    );
    let mut reg = registry();
    assert_eq!(
        reg.flatten(INST, market_lease(&dir)),
        Err(ArmRefusal::PositionUnknown(INST))
    );
    let Wired {
        glue,
        mut session,
        orders,
        control,
        writer,
        journal,
    } = wire(&stub, reg);
    let mut planner = planner();
    let caps = order_caps();

    let g = Rc::clone(&glue);
    let kept = Arc::clone(&book);
    let script = async move {
        let glue = g;
        until_ready(&glue, &orders, 1).await;
        let exit = {
            let mut g = glue.borrow_mut();
            let pos = match g.notes.iter().find(|n| matches!(n, Note::Resynced { .. })) {
                Some(Note::Resynced { report, snapshot }) => {
                    assert!(!report.untrustworthy, "{report:?}");
                    assert_eq!(report.seeded, [(INST, SignedLots(10))], "{report:?}");
                    snapshot
                        .positions
                        .iter()
                        .find(|(i, _)| *i == INST)
                        .unwrap()
                        .1
                }
                _ => unreachable!(),
            };
            assert_eq!(pos, SignedLots(10));
            // Seeded by the resync: Flatten is taken with no hand seed.
            assert_eq!(g.reg.inventory(INST), SignedLots(10));
            let entry = g.reg.flatten(INST, market_lease(&dir)).unwrap();
            assert_eq!(entry.state(), EntryState::Exit(ExitKind::Flatten));

            // The quoting book: a buy that would add to the position, an ordinary sell, and a
            // reduce-only sell larger than the position. Only exits are built, none past zero.
            let (now, _) = g.now();
            let want = DesiredBook::new(INST)
                .with(Side::Buy, 0, quote(599_900, 5, false))
                .with(Side::Sell, 0, quote(600_100, 15, true))
                .with(Side::Sell, 1, quote(600_200, 5, false));
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
            assert_eq!(plan.refused.len(), 3, "{plan:?}");
            for r in &plan.refused {
                let PlanRefusal::Place(OmsError::State(StateRefusal::Exit(why))) = &r.why else {
                    panic!("{plan:?}");
                };
                match (r.side, r.level) {
                    (Side::Buy, 0) => assert!(matches!(why, ExitRefusal::Increasing { .. })),
                    (Side::Sell, 1) => assert!(matches!(why, ExitRefusal::Ordinary { .. })),
                    // Reduce-only, but past zero (Reviewer B RB-8mv-6 on PR #119).
                    (Side::Sell, 0) => assert!(matches!(why, ExitRefusal::CrossesZero { .. })),
                    other => panic!("an unexpected refusal at {other:?}: {plan:?}"),
                }
            }

            // The reduce-only sell of the position: built, a reducing order, and written.
            lock(&book).fates.push_back(Fate::Rest);
            let want = DesiredBook::new(INST).with(Side::Sell, 0, quote(600_100, 10, true));
            let mut plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.refused.is_empty(), "{plan:?}");
            assert_eq!(plan.commands.len(), 1, "{plan:?}");
            let planned = plan.commands.remove(0);
            assert_eq!((planned.stage, planned.side), (Stage::Reducing, Side::Sell));
            g.submit(&orders, planned.auth);
            planned.cid
        };
        until(&glue, "the exit resting", |g| is_open(g, exit)).await;
        {
            // With the whole position resting to exit, one more lot would cross zero.
            let mut g = glue.borrow_mut();
            let (now, _) = g.now();
            let want = DesiredBook::new(INST)
                .with(Side::Sell, 0, quote(600_100, 10, true))
                .with(Side::Sell, 1, quote(600_200, 1, true));
            let plan = planner
                .plan(&want, &mut g.reg, &one_by_one(&caps), ACCT, &mut mint, now)
                .unwrap();
            assert!(plan.commands.is_empty(), "{plan:?}");
            assert!(
                matches!(
                    plan.refused.as_slice(),
                    [r] if (r.side, r.level) == (Side::Sell, 1) && matches!(
                        r.why,
                        PlanRefusal::Place(OmsError::State(StateRefusal::Exit(
                            ExitRefusal::CrossesZero { .. }
                        )))
                    )
                ),
                "{plan:?}"
            );
            assert!(problems(&g).is_empty(), "{:?}", problems(&g));
        }
        let conn0 = stub.methods(0);
        opening(&conn0[..6]);
        assert_eq!(order_methods(&conn0), ["order.create"], "{conn0:?}");
        let create: Value = stub
            .requests(0)
            .into_iter()
            .find(|r| r["method"] == "order.create")
            .unwrap();
        assert_eq!(create["params"]["side"], "SELL");
        assert_eq!(
            create["params"]["flags"],
            serde_json::json!(["REDUCE_ONLY"])
        );
        assert_eq!(create["params"]["size"], "0.0001");
        drop(control);
        stub
    };
    let stub = drive(&mut session, script).await;
    stub.finished().await.unwrap();
    let signatures = lock(&kept).login_signatures.clone();
    let traced = trace_output();
    assert!(
        traced.contains(LIVE),
        "the capture missed this thread's records"
    );
    secrets_absent(&traced, &signatures, "the TRACE output");
    journal_clean(writer, &journal, &signatures);
}
