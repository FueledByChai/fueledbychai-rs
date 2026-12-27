//! The Exit path (FBC-aaeu, decision 0172): `exit::build_unheld` and `exit::cancel_unheld` on the
//! conformance toy's order entry, an fbc-runtime `ExecSession` against the conformance stub's
//! serving script, a toy venue of the test's own, on a paused runtime whose clock moves only when
//! the test moves it, every command through an fbc-oms authorization and the session's
//! `ExecOrders`. It shows an order of ours the planner does not hold ended in Exit, one a resync
//! registered and one the consumer placed itself, while an order Exit admits as it rests is left,
//! and the planner's level, and a crossing intent, placed again once they ended; each reason an
//! order is left out, in the list it lands in, beside a refused order the same call cancels; a
//! cancel counted in flight while it may still end its order and no longer; nothing built while
//! the session does not place or outside Exit; a call that ends at its first cancel not handed
//! over; and no order not ours, no other market's order and no cancel-all ever named. The link's
//! own read of what is in flight is also held on its own in `paths.rs`, and the path on the shard
//! host's ladder in `shard_ladder.rs`.
//!
//! The toy declares the reduce-only flag, so in Exit an order placed without it is refused as it
//! rests (decision 0170), and one carrying it within the position is admitted. But where a test
//! says so, the venue is the toy declaring an arm that covers the orders already open, so the link
//! sends no Safety cancel (decision 0080) of what a resync shows.

use std::cell::RefCell;
use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use fbc_conformance::toy::{
    EXEC_URL_KEY, INST_A, INST_B, OWN_NS, RPC_TIMEOUT, SYMBOL_A, SYMBOL_B, TOY_TOKEN, ToyFactory,
};
use fbc_conformance::{Frame, HttpRouter, Pusher, Responded, Responder, StubServer, WsScript};
use fbc_core::{
    AccountKey, AccountLease, AccountSummary, AssetKey, AssetSym, Bps, CancelOnDisconnect, Channel,
    CidMint, ClientOrderId, ConfigError, ConnKey, EndpointPlan, Envelope, ExchNs, ExchTsKind,
    ExecCodec, ExecEndpoint, ExecEvent, FieldSpec, FillEvent, FillIdent, FillOrigin, HttpPlan,
    InstrumentId, InstrumentSpecDraft, Liquidity3, Lots, MarketLease, MdCodec, MonoNs, Namespace,
    NamespaceLease, NewOrder, NonceBlock, NonceSource, OrderCaps, OrderKind, PxExact, RpcId,
    Secrets, Side, SignedLots, SpecTable, Stamp, Subscription, Support, SymbolError, Ticks, Tif,
    TradingStatus, VenueCaps, VenueCommand, VenueConfig, VenueError, VenueFactory, VenueFillKind,
    VenueMode, WallNs, dispatch_market_data, encode_cid,
};
use fbc_live::exit::{ExitBuild, ExitCall, ExitJudged, ExitRound, build_unheld, cancel_unheld};
use fbc_live::link::{Link, LinkHandler, Note, OnDemand};
use fbc_live::sweep::{RateHold, SendError};
use fbc_oms::{
    Batching, CancelEverything, CrossingIntent, DesiredBook, DesiredQuote, ExecutionPlanner,
    ExitRefusal, FillLedger, Intent, LadderConfig, LeaseKeys, Leases, LedgerConfig,
    MarketCapsConfig, OmsError, OrdState, PermittedCommand, PlanRefusal, PlanVenue, PlannerConfig,
    PreTradeCaps, RateView, ReduceFallback, Registry, Stage, StateRefusal,
};
use fbc_runtime::{
    Connector, DrainBound, ExecControl, ExecHandler, ExecOrders, ExecSession, ExecSessionConfig,
    InFlight, IngestClock, ProxyConfig, RateLimiter, ReconnectPacing, ReservedBound,
    ResyncDeadline, RpcIds, SafetyReserve, WriteStall,
};

static TOY: ToyFactory = ToyFactory;

/// The toy declaring that its arm covers the orders already open, so the link sends no Safety
/// cancel of what a resync shows (decision 0080).
static COVERING: Covering = Covering;

/// The account the session trades and the registry authorizes for.
const ACCT: AccountKey = AccountKey::new(1);

/// How long, by the wall clock, a wait lasts before the test fails: far longer than a loaded
/// host takes, so only a stub the session never answers fails it.
const WATCHDOG: Duration = Duration::from_secs(60);

/// The consumer's wait for a refusal for its rate whose venue states no retry time, as the toy's
/// refusal (code 1006) states none.
const WAIT: Duration = Duration::from_secs(2);

/// The link's intent timeout, past the toy's deadline for an answer, so a cancel-all gone Unknown
/// and one whose timeout passed are told apart.
const INTENT: Duration = Duration::from_secs(20);

/// The session's pacing: one connection attempt in this long.
const RECONNECT: Duration = Duration::from_secs(60);

/// The toy's order caps, its arm covering the orders already open.
fn covering(caps: OrderCaps) -> OrderCaps {
    OrderCaps {
        cancel_on_disconnect: CancelOnDisconnect::PerConnection {
            rearm_on_reconnect: true,
            covers_open_orders: true,
            offers_disarm: true,
        },
        ..caps
    }
}

/// The toy's order caps, as it declares them.
fn toy_caps() -> OrderCaps {
    fbc_conformance::toy::caps().exec.unwrap().order
}

/// [`COVERING`]'s order caps, a test's but where it says otherwise.
fn order_caps() -> OrderCaps {
    covering(toy_caps())
}

/// [`order_caps`] with no batch cancel: each cancel names one order.
fn single_caps() -> OrderCaps {
    OrderCaps {
        batch_cancel: None,
        ..order_caps()
    }
}

/// [`order_caps`] with no cancel before an order's acknowledgement and a batch cancel naming an
/// order by the venue's id alone, so no cancel can name an order the venue has not acknowledged.
fn awaiting_caps() -> OrderCaps {
    let caps = order_caps();
    OrderCaps {
        cancel_before_ack: false,
        batch_cancel: caps.batch_cancel.map(|batch| fbc_core::CancelBatch {
            refs: fbc_core::TagSet::of(&[fbc_core::RefKind::Venue]),
            ..batch
        }),
        ..caps
    }
}

struct Covering;

impl VenueFactory for Covering {
    fn id(&self) -> &'static str {
        TOY.id()
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        TOY.config_schema()
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mut caps = TOY.caps(cfg)?;
        let exec = caps.exec.as_mut().unwrap();
        exec.order = covering(exec.order.clone());
        Ok(caps)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        TOY.parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        TOY.discover(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        TOY.plan_md(cfg, specs, subs)
    }

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        TOY.md_codec(cfg, ep)
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        TOY.plan_exec(cfg)
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        TOY.exec_codec(cfg, creds)
    }

    fn test_connection(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        TOY.test_connection(cfg, creds)
    }
}

/// A directory of the test's own for its leases, removed when it is dropped.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fbc-live-exit-test-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Nonces counted up from the one it holds.
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

/// `n` client ids of an earlier run in namespace `ns`, each below every one a test mints.
fn earlier_in(ns: Namespace, n: usize) -> Vec<ClientOrderId> {
    let dir = Dir::new();
    let lease = NamespaceLease::acquire(&dir.0, ACCT, ns).unwrap();
    let mut mint = CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(500_000_000));
    (0..n).map(|_| mint.mint().unwrap()).collect()
}

/// The value of `key` in the toy record `line` (`kind|key=value|...`), if it has it.
fn find(line: &str, key: &str) -> Option<String> {
    let mut fields = line.split('|').skip(1).filter_map(|kv| kv.split_once('='));
    fields.find_map(|(k, v)| (k == key).then(|| v.to_owned()))
}

/// The value of `key` in the toy record `line`, which has it.
fn field(line: &str, key: &str) -> String {
    find(line, key).unwrap_or_else(|| panic!("no {key} in {line}"))
}

/// How the test's venue answers a cancel-all, or one cancel (each item of a batch alike).
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Accepted, then each order it names (a cancel-all: each order of the market resting)
    /// ended `canceled` by the request.
    Cancel,
    /// Accepted, each order it names left resting.
    Accept,
    /// Refused with the toy's reject `code`, the order left as it was.
    Refuse(&'static str),
    /// Nothing.
    Silent,
}

/// An order the test's venue holds.
struct Order {
    cid: String,
    vid: String,
    sym: String,
    side: String,
    px: String,
    qty: String,
    ro: String,
    /// The place's request id.
    rpc: String,
    resting: bool,
}

impl Order {
    /// Our, or another's, sell of `qty` lots at 110 on `SYMBOL_A`, client id `cid`, resting as
    /// venue order `vid` and placed before the test began; reduce-only when `ro` holds.
    fn sell(cid: ClientOrderId, vid: &str, qty: i64, ro: bool) -> Order {
        Order {
            cid: encode_cid(&toy_caps().client_id, cid)
                .unwrap()
                .as_str()
                .to_owned(),
            vid: vid.to_owned(),
            sym: SYMBOL_A.to_owned(),
            side: "S".to_owned(),
            px: "110".to_owned(),
            qty: qty.to_string(),
            ro: u8::from(ro).to_string(),
            rpc: String::new(),
            resting: true,
        }
    }

    /// Its order event's fields, all but its state.
    fn event(&self, seq: u64, state: &str) -> String {
        format!(
            "order|cid={}|vid={}|sym={}|side={}|st={state}|cum=0|px={}|qty={}|po=1|ro={}|seq={seq}",
            self.cid, self.vid, self.sym, self.side, self.px, self.qty, self.ro
        )
    }
}

/// The test's toy venue, shared with the stub's responder.
#[derive(Default)]
struct Venue {
    seq: u64,
    orders: Vec<Order>,
    /// The position each resync shows on every market, in lots.
    position: i64,
    /// How each cancel-all, and each cancel item, is answered, in order; once used up, `Cancel`.
    cancel_alls: VecDeque<Answer>,
    cancels: VecDeque<Answer>,
    /// Places are acknowledged only when the test pushes it ([`Run::ack`]).
    hold_acks: bool,
    /// The arm is accepted only when the test pushes it ([`Run::arm`]): its answer.
    hold_arm: bool,
    arm: Option<String>,
    /// Each order command read, in order: its kind, then each order it places or names, by its
    /// index in `orders`, or a cancel-all's market.
    log: Vec<String>,
    /// The toy as it declares itself, its arm covering no open order, in place of [`COVERING`].
    uncovered: bool,
    /// The session's bound on the commands waiting for its next turn, Normal and reserve; 64
    /// and 64 when unset.
    outbound: Option<(u32, u32)>,
    /// The registry trades `INST_B` beside `INST_A`, and each resync shows both.
    two_markets: bool,
}

type Shared = Arc<Mutex<Venue>>;

fn lock(venue: &Shared) -> MutexGuard<'_, Venue> {
    venue.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Venue {
    /// A long position of `position` lots with `orders` resting.
    fn long(position: i64, orders: Vec<Order>) -> Venue {
        Venue {
            position,
            orders,
            ..Venue::default()
        }
    }

    /// The order a cancel's record `line` names, by its venue id or its client id.
    fn named(&self, line: &str) -> Result<usize, String> {
        let (vid, cid) = (find(line, "vid"), find(line, "cid"));
        let by = |o: &Order| vid.as_ref() == Some(&o.vid) || cid.as_ref() == Some(&o.cid);
        let found = self.orders.iter().position(by);
        found.ok_or_else(|| format!("no order named in {line}"))
    }

    /// The answers to request `rpc`'s items, each `(how, the orders it names)`, then the order
    /// events of the orders they end.
    fn answer(&mut self, rpc: &str, items: &[(Answer, Vec<usize>)]) -> Vec<String> {
        let (mut frames, mut ends) = (Vec::new(), Vec::<usize>::new());
        for (i, (answer, orders)) in items.iter().enumerate() {
            match answer {
                Answer::Cancel => ends.extend(orders),
                Answer::Accept => {}
                Answer::Refuse(code) => {
                    frames.push(format!("item|rpc={rpc}|i={i}|res=rej|code={code}"));
                    continue;
                }
                Answer::Silent => continue,
            }
            frames.push(format!("item|rpc={rpc}|i={i}|res=ok"));
        }
        for idx in ends {
            self.seq += 1;
            self.orders[idx].resting = false;
            frames.push(self.orders[idx].event(self.seq, "canceled|why=requested"));
        }
        frames
    }

    /// A resync at watermark `ts`: each order resting, and the position on each market.
    fn resync(&self, ts: &str) -> Vec<String> {
        let mut records = vec![format!("rsbegin|wm={ts}")];
        for o in self.orders.iter().filter(|o| o.resting) {
            records.push(format!(
                "rsorder|cid={}|vid={}|sym={}|side={}|st=open|px={}|qty={}|cum=0|po=1|ro={}",
                o.cid, o.vid, o.sym, o.side, o.px, o.qty, o.ro
            ));
        }
        let markets = if self.two_markets { 2 } else { 1 };
        for sym in [SYMBOL_A, SYMBOL_B].iter().take(markets) {
            records.push(format!("rspos|sym={sym}|qty={}", self.position));
        }
        records.push("rsend".to_owned());
        records
    }

    /// Logs an order command of `kind` on `what`.
    fn read(&mut self, kind: &str, what: &[usize]) {
        let what: String = what.iter().map(|idx| format!(" {idx}")).collect();
        self.log.push(format!("{kind}{what}"));
    }
}

/// The test's venue's answer to `frame`.
fn respond(venue: &Shared, frame: &Frame) -> Responded {
    let Frame::Text(text) = frame else {
        return Err("the toy sends text frames only".to_owned());
    };
    let mut lines = text.lines();
    let head = lines.next().unwrap_or_default();
    let mut v = lock(venue);
    let frames = match head.split('|').next().unwrap_or_default() {
        "auth" => vec![format!("auth|ok=1|token={TOY_TOKEN}")],
        "cod" => {
            let accepted = format!("item|rpc={}|i=0|res=ok", field(head, "rpc"));
            if v.hold_arm {
                v.arm = Some(accepted);
                Vec::new()
            } else {
                vec![accepted]
            }
        }
        "resync" => v.resync(&field(head, "ts")),
        "place" => {
            let idx = v.orders.len();
            let (rpc, vid) = (field(head, "rpc"), format!("V-{idx}"));
            let resting = !v.hold_acks;
            let ack = format!("item|rpc={rpc}|i=0|res=ok|vid={vid}");
            v.orders.push(Order {
                cid: field(head, "cid"),
                vid,
                sym: field(head, "sym"),
                side: field(head, "side"),
                px: field(head, "px"),
                qty: field(head, "qty"),
                ro: field(head, "ro"),
                rpc,
                resting,
            });
            v.read("place", &[idx]);
            if resting { vec![ack] } else { Vec::new() }
        }
        "cancelall" => {
            let sym = field(head, "sym");
            v.log.push(format!("cancelall {sym}"));
            let answer = v.cancel_alls.pop_front().unwrap_or(Answer::Cancel);
            let on = |o: &Order| o.resting && o.sym == sym;
            let resting = (0..v.orders.len()).filter(|i| on(&v.orders[*i])).collect();
            v.answer(&field(head, "rpc"), &[(answer, resting)])
        }
        kind @ ("cancel" | "cancels") => {
            let items: Vec<&str> = if kind == "cancel" {
                vec![head]
            } else {
                lines.collect()
            };
            let (mut named, mut answers) = (Vec::new(), Vec::new());
            for line in items {
                let idx = v.named(line)?;
                named.push(idx);
                let how = v.cancels.pop_front().unwrap_or(Answer::Cancel);
                answers.push((how, vec![idx]));
            }
            v.read("cancel", &named);
            v.answer(&field(head, "rpc"), &answers)
        }
        // An amend is never answered.
        "amend" => Vec::new(),
        "ping" => Vec::new(),
        other => return Err(format!("the test's venue reads no {other}")),
    };
    Ok(frames.into_iter().map(Frame::Text).collect())
}

/// How a test's session is built.
struct Setup<'a> {
    url: &'a str,
    clock: &'a IngestClock,
    venue: &'static dyn VenueFactory,
    outbound: (u32, u32),
    /// Its connection number, and its request ids, shared by an account's sessions.
    conn: u16,
    rpc_ids: RpcIds,
}

/// The toy's order entry for `ACCT` as `setup` says, handing its events to `handler`: one
/// connection attempt in [`RECONNECT`], and deadlines no test here reaches but the codec's own.
fn session<H: ExecHandler>(setup: Setup<'_>, handler: H) -> (ExecSession<H>, ExecControl) {
    let mut cfg = VenueConfig::new();
    cfg.insert(EXEC_URL_KEY, setup.url);
    let limits = TOY.caps(&cfg).unwrap().limits;
    let (ms, long) = (Duration::from_millis, Duration::from_secs(3_600));
    let config = ExecSessionConfig {
        venue: setup.venue,
        cfg,
        creds: Secrets::new(),
        acct: ACCT,
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: setup.rpc_ids,
        ns: OWN_NS,
        specs: fbc_conformance::toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(ms(10), ms(100), 1, RECONNECT, ms(5_000)).unwrap(),
        clock: setup.clock.clone(),
        nonces: Box::new(Counting(1 + 1_000 * u64::from(setup.conn))),
        nonce_source: fbc_journal::NonceSourceId(1),
        conn: setup.conn,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(long).unwrap(),
        resync_deadline: ResyncDeadline::new(long).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, ms(1)).unwrap(),
        http_max_body: 1 << 20,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: ReservedBound::new(setup.outbound.0, setup.outbound.1).unwrap(),
        in_flight: InFlight::new(ReservedBound::new(64, 64).unwrap()),
    };
    ExecSession::new(config, handler).unwrap()
}

/// A link under `caps` over a registry for `ACCT` on the toy, `INST_A` its market, and `INST_B`
/// beside it when `two` holds, each under caps of 20 lots, its lease names "toy".
fn link_over(caps: OrderCaps, two: bool) -> Link {
    let markets = if two { 2 } else { 1 };
    let mut keys = LeaseKeys::new("toy", "test-acct", &caps);
    let mut market = PreTradeCaps::new();
    for (inst, sym) in [(INST_A, SYMBOL_A), (INST_B, SYMBOL_B)]
        .into_iter()
        .take(markets)
    {
        let twenty = MarketCapsConfig {
            inventory: Lots::new(20),
            resting: Lots::new(20),
        };
        keys = keys.with_market(inst, symbol(sym));
        market = market.with_market(inst, twenty).unwrap();
    }
    let ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap();
    let ladder =
        LadderConfig::new(INTENT, Duration::from_secs(1), Duration::from_secs(60), 2).unwrap();
    let reg = Registry::with_caps(market).with_lease_keys(keys);
    Link::new(reg, ledger, caps, ladder)
}

/// The toy's venue symbol `sym`.
fn symbol(sym: &str) -> fbc_core::VenueSymbol {
    let toy = fbc_conformance::toy::caps();
    dispatch_market_data(&toy, |s| s.venue_symbol(sym)).unwrap()
}

/// What a scenario drives: the link, the session's orders, the stub's venue and pusher, the
/// client-id mint, the consumer's rate hold and the session's control.
struct Run<'a> {
    link: Rc<RefCell<Link>>,
    orders: ExecOrders,
    pusher: Pusher,
    venue: Shared,
    mint: CidMint,
    dir: &'a Dir,
    hold: RateHold,
    control: Option<ExecControl>,
    /// The pusher's connection number of the session's current epoch.
    epoch: usize,
}

impl<'a> Run<'a> {
    /// What a scenario drives, its session's orders and control `of`, the session's connection
    /// the stub's first.
    fn new(
        dir: &'a Dir,
        link: &Rc<RefCell<Link>>,
        of: (ExecOrders, ExecControl),
        pusher: Pusher,
        venue: &Shared,
    ) -> Run<'a> {
        let lease = NamespaceLease::acquire(&dir.0, ACCT, OWN_NS).unwrap();
        Run {
            link: Rc::clone(link),
            orders: of.0,
            pusher,
            venue: Arc::clone(venue),
            mint: CidMint::new(lease, order_caps().client_id, 0, 0, WallNs(1_000_000_000)),
            dir,
            hold: RateHold::new(WAIT).unwrap(),
            control: Some(of.1),
            epoch: 0,
        }
    }
}

impl Run<'_> {
    /// Lets the session and the stub run, the paused clock unmoved, until `done` holds; the test
    /// fails, naming `what`, once the watchdog's wall-clock time has passed.
    #[expect(
        clippy::disallowed_methods,
        reason = "the test's watchdog reads the wall clock; nothing the path times does"
    )]
    async fn until(&self, what: &str, done: impl Fn(&Run<'_>) -> bool) {
        let give_up = std::time::Instant::now() + WATCHDOG;
        while !done(self) {
            assert!(std::time::Instant::now() < give_up, "never {what}");
            tokio::task::yield_now().await;
        }
    }

    /// How many notes of the link `of` takes.
    fn noted(&self, of: impl Fn(&Note) -> bool) -> usize {
        self.link.borrow().notes().iter().filter(|n| of(n)).count()
    }

    /// Waits until the link applied `n` resyncs.
    async fn resynced(&self, n: usize) {
        let resynced = |r: &Run<'_>| r.noted(|n| matches!(n, Note::Resynced { .. })) == n;
        self.until("the resync applied", resynced).await;
    }

    /// Waits until the session places, its epoch's resync the link's `n`th.
    async fn ready(&self, n: usize) {
        self.resynced(n).await;
        self.until("ready", |r| r.orders.may_place()).await;
    }

    /// The leases of the market of symbol `sym`, the account's with them when `account` holds.
    fn leases(&self, sym: &str, account: bool) -> Leases {
        let market = MarketLease::acquire(&self.dir.0, "toy", "test-acct", &symbol(sym)).unwrap();
        let leases = Leases::market(market);
        if !account {
            return leases;
        }
        leases.with_account(AccountLease::acquire(&self.dir.0, "toy", "test-acct").unwrap())
    }

    /// Waits until the session places, then gives the owner's Start on `INST_A`.
    async fn started(&self) {
        self.ready(1).await;
        let leases = self.leases(SYMBOL_A, true);
        self.link.borrow_mut().reg().start(INST_A, leases).unwrap();
    }

    /// The owner's Flatten of `inst`, armed already.
    fn flatten(&self, inst: InstrumentId) {
        let mut link = self.link.borrow_mut();
        link.reg().flatten(inst, Leases::none()).unwrap();
    }

    /// The owner's Flatten of `INST_A` with no Start before it, as after a restart, once the link
    /// applied the epoch's resync.
    async fn flattened_fresh(&self) {
        self.resynced(1).await;
        let leases = self.leases(SYMBOL_A, true);
        self.link
            .borrow_mut()
            .reg()
            .flatten(INST_A, leases)
            .unwrap();
    }

    /// The command `build` builds through the link's registry, authorized for `ACCT` and
    /// submitted through the link: its request id.
    fn submit(&self, build: impl FnOnce(&mut Registry) -> PermittedCommand) -> RpcId {
        let mut link = self.link.borrow_mut();
        let cmd = build(link.reg());
        let auth = link.reg().authorize(ACCT, cmd).unwrap();
        link.submit(&self.orders, auth).unwrap()
    }

    /// A consumer's own post-only sell of `qty` lots at 110 on `INST_A`, reduce-only when `ro`
    /// holds, submitted through the link, once the venue read it and, unless it holds
    /// acknowledgements, the registry holds it open.
    async fn place(&mut self, qty: i64, ro: bool) -> ClientOrderId {
        self.place_on(INST_A, qty, ro).await
    }

    /// [`Run::place`] on `inst`.
    async fn place_on(&mut self, inst: InstrumentId, qty: i64, ro: bool) -> ClientOrderId {
        let cid = self.mint.mint().unwrap();
        let placed = lock(&self.venue).orders.len() + 1;
        let rpc = self.submit(|reg| reg.place(sell(inst, cid, qty, ro)).unwrap());
        self.reported(rpc).await;
        self.until("the place read", |r| lock(&r.venue).orders.len() == placed)
            .await;
        if !lock(&self.venue).hold_acks {
            self.open(cid).await;
        }
        cid
    }

    /// [`Run::place`] of an unmarked sell of `qty` lots the consumer hands the session itself, so
    /// the link never learns the order and a cancel-all of ours does not cover it; the venue's
    /// order event shows it open.
    async fn place_unlearnt(&mut self, qty: i64) -> ClientOrderId {
        let cid = self.mint.mint().unwrap();
        let idx = lock(&self.venue).orders.len();
        {
            let mut link = self.link.borrow_mut();
            let cmd = link.reg().place(sell(INST_A, cid, qty, false)).unwrap();
            let auth = link.reg().authorize(ACCT, cmd).unwrap();
            self.orders.submit(auth).unwrap();
        }
        self.until("the place read", |r| lock(&r.venue).orders.len() == idx + 1)
            .await;
        let shown = {
            let mut v = lock(&self.venue);
            v.seq += 1;
            v.orders[idx].event(v.seq, "open")
        };
        self.push(shown).await;
        self.open(cid).await;
        cid
    }

    /// Waits until the registry holds `cid` open.
    async fn open(&self, cid: ClientOrderId) {
        self.until("the order open", |r| r.state(cid) == OrdState::Open)
            .await;
    }

    /// Waits until the registry holds each of `cids` ended.
    async fn ended(&self, cids: &[ClientOrderId]) {
        self.until("the orders ended", |r| {
            cids.iter().all(|cid| r.state(*cid).is_terminal())
        })
        .await;
    }

    /// Waits until the session reported request `rpc`.
    async fn reported(&self, rpc: RpcId) {
        let of = |n: &Note| matches!(n, Note::Submitted { rpc: r, .. } if *r == rpc);
        self.until("the request reported", |r| r.noted(of) == 1)
            .await;
    }

    /// Waits until request `rpc` was answered `n` times, whoever's the link notes it as.
    async fn answered(&self, rpc: RpcId, n: usize) {
        let of = |note: &Note| matches!(note, Note::Outcome { rpc: r, .. } if *r == rpc);
        self.until("the request answered", |r| r.noted(of) == n)
            .await;
    }

    /// A single cancel of our order `cid`, the consumer's own, submitted through the link.
    fn cancel(&self, cid: ClientOrderId) -> RpcId {
        self.submit(|reg| reg.cancel_many(&[cid], &single_caps()).commands.remove(0))
    }

    /// The consumer's own instrument cancel-all of `INST_A`, submitted through the link.
    fn cancel_all(&self) -> RpcId {
        self.submit(|reg| match reg.cancel_everything(INST_A, &order_caps()) {
            CancelEverything::CancelAll { command, .. } => command,
            explicit => panic!("no cancel-all: {explicit:?}"),
        })
    }

    /// The registry's state of our order `cid`.
    fn state(&self, cid: ClientOrderId) -> OrdState {
        self.link.borrow().registry().get(cid).unwrap().state()
    }

    /// Whether the link says a cancel of `cid` may still end it now.
    fn in_flight(&self, cid: ClientOrderId) -> bool {
        self.link.borrow().cancel_in_flight(cid, self.now())
    }

    /// Sends `text` on the session's connection, as the venue would.
    async fn push(&self, text: String) {
        self.pusher
            .push(self.epoch, Frame::Text(text))
            .await
            .unwrap();
    }

    /// The venue acknowledges the place of its order `idx`, held until now.
    async fn ack(&self, idx: usize) {
        let frame = {
            let mut v = lock(&self.venue);
            v.orders[idx].resting = true;
            let o = &v.orders[idx];
            format!("item|rpc={}|i=0|res=ok|vid={}", o.rpc, o.vid)
        };
        self.push(frame).await;
    }

    /// The venue accepts the arm it held.
    async fn arm(&self) {
        let accepted = lock(&self.venue).arm.take().unwrap();
        self.push(accepted).await;
    }

    /// The venue closes the connection, and the link is told its epoch ended.
    async fn close(&mut self) {
        self.pusher.close(self.epoch).await.unwrap();
        self.epoch += 1;
        self.until("the connection's end", |r| {
            r.noted(|n| matches!(n, Note::EpochEnd { .. })) == r.epoch
        })
        .await;
    }

    /// An on-demand resync through the link, once its snapshot was applied.
    async fn on_demand(&self) {
        // A resync's order rows are read against the watermark of the one before: later than it.
        tokio::time::advance(Duration::from_millis(1)).await;
        self.link.borrow_mut().resync(&self.orders).unwrap();
        let answered = |r: &Run<'_>| {
            let state = r.link.borrow().on_demand();
            matches!(state, Some(OnDemand::Answered { .. }))
        };
        self.until("the on-demand resync answered", answered).await;
    }

    /// The order commands the venue read, in order ([`Venue::log`]).
    fn log(&self) -> Vec<String> {
        lock(&self.venue).log.clone()
    }

    /// The session's shard clock's now, as the link reads it.
    fn now(&self) -> MonoNs {
        self.link.borrow().now().unwrap().0
    }

    /// The venue's own sell of `qty` lots on `INST_A`, a liquidation, received now: the toy's wire
    /// has no fill of the venue's own, so the link is fed it as the session would hand it.
    fn liquidation(&self, qty: i64) -> Envelope<ExecEvent> {
        let toy = fbc_conformance::toy::caps();
        let usdc = AssetSym::new("USDC").unwrap();
        let body = ExecEvent::Fill(FillEvent {
            ident: FillIdent::Venue {
                fill: dispatch_market_data(&toy, |s| s.fill_id("l-1")).unwrap(),
                vid: None,
                cum_after: None,
            },
            origin: FillOrigin::Venue {
                kind: VenueFillKind::Liquidation,
                px: PxExact::new(110, 0),
            },
            inst: INST_A,
            side: Side::Sell,
            qty: Lots::new(qty).unwrap(),
            liquidity: Liquidity3::Unknown,
            fee: dispatch_market_data(&toy, |s| s.fee(0, usdc)).unwrap(),
            realized_pnl: None,
            realized_funding: None,
            replay: false,
        });
        let (recv_mono, recv_wall) = self.link.borrow().now().unwrap();
        Envelope {
            stamp: Stamp {
                ingest_seq: u64::MAX,
                kernel_rx: None,
                recv_mono,
                recv_wall,
                conn: ConnKey { conn: 0, epoch: 1 },
            },
            exch_ts: Some(ExchNs(recv_wall.0)),
            exch_ts_kind: ExchTsKind::Unknown,
            venue_seq: None,
            body,
        }
    }

    /// A call of the path on `INST_A` for `ACCT` now, under the consumer's hold, with `skip`.
    fn call<'s>(&self, skip: &'s [ClientOrderId]) -> ExitCall<'s> {
        ExitCall {
            acct: ACCT,
            inst: INST_A,
            hold: self.hold,
            now: self.now(),
            skip,
        }
    }

    /// What the path builds on `INST_A`, none of it submitted.
    fn build(&self, planner: Option<&ExecutionPlanner>, skip: &[ClientOrderId]) -> ExitBuild {
        let call = self.call(skip);
        build_unheld(&mut self.link.borrow_mut(), &self.orders, planner, &call)
    }

    /// The path run on `INST_A`, off the shard host: what it sent.
    fn exit(&self, planner: Option<&ExecutionPlanner>, skip: &[ClientOrderId]) -> ExitRound {
        let call = self.call(skip);
        cancel_unheld(&mut self.link.borrow_mut(), &self.orders, planner, &call)
    }

    /// A pass of `planner` wanting `book`, its commands submitted through the link: each one's
    /// stage and order, and what it refused.
    fn pass(
        &mut self,
        planner: &mut ExecutionPlanner,
        book: &DesiredBook,
    ) -> (Vec<(Stage, ClientOrderId)>, Vec<PlanRefusal>) {
        let (caps, now) = (order_caps(), self.now());
        let venue = PlanVenue {
            caps: &caps,
            account_mode: VenueMode::Normal,
            market_mode: VenueMode::Normal,
            status: TradingStatus::Trading,
            rates: RateView::new(Vec::new()),
            batching: Batching::One,
        };
        let mut link = self.link.borrow_mut();
        let plan = planner
            .plan(book, link.reg(), &venue, ACCT, &mut self.mint, now)
            .unwrap();
        let mut built = Vec::new();
        for planned in plan.commands {
            built.push((planned.stage, planned.cid));
            link.submit(&self.orders, planned.auth).unwrap();
        }
        let refused = plan.refused.into_iter().map(|r| r.why).collect();
        (built, refused)
    }
}

/// A post-only sell of `qty` lots at 110 on `inst`, our client id `cid`, reduce-only when `ro`
/// holds.
fn sell(inst: InstrumentId, cid: ClientOrderId, qty: i64, ro: bool) -> NewOrder {
    NewOrder {
        cid,
        inst,
        side: Side::Sell,
        kind: OrderKind::Limit { px: Ticks(110) },
        qty: Lots::new(qty).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: ro,
        reducing: ro,
    }
}

/// A planner that replaces nothing here, and a book of one reduce-only sell of `qty` at 110.
fn level(qty: i64) -> (ExecutionPlanner, DesiredBook) {
    let config = PlannerConfig::new(Bps(0.0), Lots::ZERO, Duration::ZERO).unwrap();
    let quote = DesiredQuote {
        px: Ticks(110),
        qty: Lots::new(qty).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: true,
        reducing: true,
        tag: 0,
        reduce_fallback: ReduceFallback::KeepReduceOnly,
    };
    let book = DesiredBook::new(INST_A).with(Side::Sell, 0, quote);
    (ExecutionPlanner::new(config), book)
}

/// The orders `round` says to end, in its order.
fn refused(round: &ExitRound) -> Vec<ClientOrderId> {
    round.refused.iter().map(|j| j.cid).collect()
}

/// The orders each request `round` sent names.
fn sent(round: &ExitRound) -> Vec<Vec<ClientOrderId>> {
    round.sent.iter().map(|s| s.names.clone()).collect()
}

/// What `round` left out, each list that names an order by its name.
fn left(round: &ExitRound) -> Vec<(&'static str, Vec<ClientOrderId>)> {
    let lists = [
        ("in flight", &round.in_flight),
        ("skipped", &round.skipped),
        ("unsent", &round.unsent),
        ("unnamed", &round.unnamed),
        ("held", &round.held),
    ];
    let named = lists.into_iter().filter(|(_, cids)| !cids.is_empty());
    named.map(|(name, cids)| (name, cids.clone())).collect()
}

/// Asserts `round` sent nothing, left nothing out and failed at nothing.
fn idle(round: &ExitRound) {
    assert!(round.sent.is_empty() && round.failed.is_none(), "{round:?}");
    assert_eq!(left(round), []);
    assert_eq!(round.held_until, None);
}

/// A paused runtime, its clock kept from moving on its own by a blocked thread, for `scenario`.
fn on_paused<T>(scenario: impl Future<Output = T>) -> T {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        let (thaw, frozen) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || frozen.recv());
        let ran = scenario.await;
        drop(thaw);
        ran
    })
}

/// The stub serving `venue`, with its pusher.
async fn serve(venue: &Shared) -> (StubServer, Pusher) {
    let served = Arc::clone(venue);
    let (script, pusher) = WsScript::serving(move |_conn| {
        let venue = Arc::clone(&served);
        Responder::new(move |frame| respond(&venue, frame))
    });
    let server = StubServer::start(script, HttpRouter::new()).await;
    (server.unwrap(), pusher)
}

/// The link's handler, with nothing to wake.
fn handler(link: &Rc<RefCell<Link>>) -> LinkHandler {
    LinkHandler {
        link: Rc::clone(link),
        wake: Box::new(|| {}),
    }
}

/// Runs `scenario` against the toy's order entry and the stub serving `venue`, the link and the
/// registry under `caps`, on a paused runtime nothing moves but the scenario.
fn play(caps: OrderCaps, venue: Venue, scenario: impl AsyncFnOnce(&mut Run<'_>)) {
    let dir = Dir::new();
    on_paused(async {
        let clock = IngestClock::new();
        let link = Rc::new(RefCell::new(link_over(caps, venue.two_markets)));
        let factory: &'static dyn VenueFactory = if venue.uncovered { &TOY } else { &COVERING };
        let outbound = venue.outbound.unwrap_or((64, 64));
        let venue: Shared = Arc::new(Mutex::new(venue));
        let (server, pusher) = serve(&venue).await;
        let setup = Setup {
            url: &server.ws_url("/exec"),
            clock: &clock,
            venue: factory,
            outbound,
            conn: 0,
            rpc_ids: RpcIds::default(),
        };
        let (mut session, control) = session(setup, handler(&link));
        link.borrow_mut().attach(session.orders(), ACCT);
        let of = (session.orders(), control);
        let mut run = Run::new(&dir, &link, of, pusher, &venue);
        let driven = async {
            scenario(&mut run).await;
            drop(run.control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), driven);
        ran.unwrap();
        assert!(server.failures().is_empty(), "{:?}", server.failures());
    });
}

/// The done line: long 5, in Exit, R (an earlier run's order the epoch's resync registered) and C
/// (the consumer's own), both placed without the venue's reduce-only flag, rest beside K, the
/// consumer's reduce-only order, the side's total within the position. The path cancels R and C in
/// one cancel-many and leaves K, whose rest Exit admits; a second call finds both cancels in
/// flight and sends nothing; once they ended nothing is refused and K still rests.
#[test]
fn a_resynced_and_a_consumers_unmarked_order_are_cancelled_and_an_admitted_one_is_left() {
    let [r] = <[_; 1]>::try_from(earlier_in(OWN_NS, 1)).unwrap();
    let venue = Venue::long(5, vec![Order::sell(r, "R-1", 1, false)]);
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let k = run.place(3, true).await;
        run.flatten(INST_A);

        let first = run.exit(None, &[]);
        assert!(first.placed);
        let ordinary = ExitRefusal::Ordinary {
            inst: INST_A,
            side: Side::Sell,
        };
        let judged = |cid| ExitJudged {
            cid,
            refusal: ordinary,
        };
        assert_eq!(first.refused, [judged(r), judged(c)]);
        assert_eq!(sent(&first), [vec![r, c]]);
        assert_eq!(left(&first), []);
        assert!(first.failed.is_none());

        let second = run.exit(None, &[]);
        assert_eq!(refused(&second), [r, c]);
        assert_eq!(left(&second), [("in flight", vec![r, c])]);
        assert!(second.sent.is_empty());

        run.ended(&[r, c]).await;
        let third = run.exit(None, &[]);
        assert_eq!(refused(&third), []);
        idle(&third);
        assert_eq!(run.state(k), OrdState::Open);
        assert_eq!(run.log(), ["place 1", "place 2", "cancel 0 1"]);
    });
}

/// The done line: long 5, the planner's reduce-only level of 4 rests beside R and C, two
/// unmarked orders it does not hold, so in Exit the side passes the position and all three are
/// refused. In one turn, whichever runs first, the path names R and C alone and the planner's
/// pass cancels its own order alone, each order once; once all three ended, the next pass places
/// the level again, with nothing refused.
#[test]
fn the_planners_level_is_placed_again_once_the_unheld_orders_end() {
    for path_first in [true, false] {
        let [r] = <[_; 1]>::try_from(earlier_in(OWN_NS, 1)).unwrap();
        let venue = Venue::long(5, vec![Order::sell(r, "R-1", 1, false)]);
        play(order_caps(), venue, async |run: &mut Run<'_>| {
            run.started().await;
            let c = run.place(1, false).await;
            let (mut planner, book) = level(4);
            let (built, _) = run.pass(&mut planner, &book);
            let [(Stage::Reducing, l)] = built[..] else {
                panic!("{built:?}")
            };
            run.open(l).await;
            run.flatten(INST_A);

            let (round, pass) = if path_first {
                let round = run.exit(Some(&planner), &[]);
                (round, run.pass(&mut planner, &book))
            } else {
                let pass = run.pass(&mut planner, &book);
                (run.exit(Some(&planner), &[]), pass)
            };
            assert_eq!(refused(&round), [r, c]);
            assert_eq!(sent(&round), [vec![r, c]]);
            assert_eq!(left(&round), []);
            assert_eq!(pass, (vec![(Stage::Cancel, l)], vec![]));

            run.ended(&[r, c, l]).await;
            let (built, refusals) = run.pass(&mut planner, &book);
            let [(Stage::Reducing, again)] = built[..] else {
                panic!("{built:?}")
            };
            assert_eq!(refusals, []);
            let after = run.exit(Some(&planner), &[]);
            assert_eq!(refused(&after), []);
            idle(&after);
            run.open(again).await;

            let cancels = |idx: &str| {
                let log = run.log();
                let names = |l: &&String| l.starts_with("cancel") && l.ends_with(idx);
                log.iter().filter(names).count()
            };
            assert_eq!((cancels(" 0 1"), cancels(" 2")), (1, 1), "{:?}", run.log());
            assert_eq!(run.log().len(), 5, "{:?}", run.log());
        });
    }
}

/// Decision 0172 item 6: a crossing intent of the whole position, refused because the side's
/// total with the consumer's order would cross zero, is built for the same attempt once the
/// path's cancel ended that order.
#[test]
fn a_crossing_intent_refused_crosses_zero_is_built_after_the_paths_cancel_ended_the_order() {
    let venue = Venue::long(5, Vec::new());
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(2, false).await;
        run.flatten(INST_A);
        let (mut planner, _) = level(1);
        let intent = CrossingIntent {
            cap: Ticks(90),
            qty: Lots::new(5).unwrap(),
            tag: 0,
            attempt: 1,
        };
        let book = DesiredBook::new(INST_A).with_crossing(Side::Sell, intent);

        let (built, refusals) = run.pass(&mut planner, &book);
        assert_eq!(built, []);
        let [PlanRefusal::Place(OmsError::State(StateRefusal::Exit(why)))] = &refusals[..] else {
            panic!("{refusals:?}")
        };
        assert!(matches!(why, ExitRefusal::CrossesZero { .. }), "{why:?}");
        let round = run.exit(Some(&planner), &[]);
        assert_eq!(sent(&round), [vec![c]]);

        run.ended(&[c]).await;
        let (built, refusals) = run.pass(&mut planner, &book);
        assert!(matches!(built[..], [(Stage::Reducing, _)]), "{built:?}");
        assert_eq!(refusals, []);
    });
}

/// Decision 0172 item 3 (b): an order whose cancel is in flight is left out, beside one the same
/// call cancels: (i) a cancel the session has not reported, (ii) one it reported sent, and (iv)
/// an explicit cancel that went `Unknown`, which the registry still holds pending and the link no
/// longer counts.
#[test]
fn an_order_with_a_cancel_in_flight_is_left_out() {
    let venue = Venue {
        cancels: VecDeque::from([Answer::Silent]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let [d, e, f] = [
            run.place(1, false).await,
            run.place(1, false).await,
            run.place(1, false).await,
        ];
        run.flatten(INST_A);

        let rpc = run.cancel(c);
        let pending = run.exit(None, &[e, f]);
        assert_eq!(pending.in_flight, [c]);
        assert_eq!(pending.skipped, [e, f]);
        assert_eq!(sent(&pending), [vec![d]]);

        run.reported(rpc).await;
        run.ended(&[d]).await;
        assert!(run.in_flight(c));
        let reported = run.exit(None, &[f]);
        assert_eq!(
            left(&reported),
            [("in flight", vec![c]), ("skipped", vec![f])]
        );
        assert_eq!(sent(&reported), [vec![e]]);

        run.ended(&[e]).await;
        tokio::time::advance(RPC_TIMEOUT).await;
        run.answered(rpc, 1).await;
        assert!(!run.in_flight(c));
        let intent = run.link.borrow().registry().get(c).unwrap().intent();
        assert!(matches!(intent, Intent::PendingCancel { .. }), "{intent:?}");
        let unknown = run.exit(None, &[]);
        assert_eq!(left(&unknown), [("in flight", vec![c])]);
        assert_eq!(sent(&unknown), [vec![f]]);
        run.ended(&[f]).await;
        assert_eq!(
            run.log()[4..],
            ["cancel 0", "cancel 1", "cancel 2", "cancel 3"]
        );
    });
}

/// Decision 0172 item 3 (b), (iii): the orders a cancel-all of ours covered are left out, from
/// its submit, before its session reported it, and once reported; an order it did not cover, one
/// the consumer handed the session itself, is cancelled beside them.
#[test]
fn an_order_under_a_cancel_all_in_flight_is_left_out() {
    let venue = Venue {
        cancel_alls: VecDeque::from([Answer::Silent]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [a, b] = [run.place(1, false).await, run.place(1, false).await];
        let [u, w] = [run.place_unlearnt(1).await, run.place_unlearnt(1).await];
        run.flatten(INST_A);

        let rpc = run.cancel_all();
        let counted = [a, b, u, w].map(|cid| run.in_flight(cid));
        assert_eq!(counted, [true, true, false, false]);
        let pending = run.exit(None, &[w]);
        assert_eq!(
            left(&pending),
            [("in flight", vec![a, b]), ("skipped", vec![w])]
        );
        assert_eq!(sent(&pending), [vec![u]]);

        run.reported(rpc).await;
        run.ended(&[u]).await;
        let reported = run.exit(None, &[]);
        assert_eq!(left(&reported), [("in flight", vec![a, b])]);
        assert_eq!(sent(&reported), [vec![w]]);
        run.ended(&[w]).await;
        let sym = format!("cancelall {SYMBOL_A}");
        assert_eq!(run.log()[4..], [sym.as_str(), "cancel 2", "cancel 3"]);
    });
}

/// Decision 0172 item 3 (b): an order in `skip` is left out by both forms, which judge alike, and
/// one whose cancel is in flight is listed so whether or not it is in `skip`; with every order of
/// ours on the market in `skip`, as an instrument cancel-all still on the ladder has the consumer
/// give them, nothing is built.
#[test]
fn an_order_in_skip_is_left_out() {
    let venue = Venue::long(9, Vec::new());
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [c, d] = [run.place(1, false).await, run.place(1, false).await];
        run.flatten(INST_A);

        let all = run.link.borrow().live_on(INST_A);
        let covered = run.exit(None, &all);
        assert_eq!(refused(&covered), [c, d]);
        assert_eq!(left(&covered), [("skipped", vec![c, d])]);
        assert!(covered.sent.is_empty() && covered.failed.is_none());

        let built = run.build(None, &[c]);
        assert!(built.placed && built.failed.is_none());
        assert_eq!(
            built.refused.iter().map(|j| j.cid).collect::<Vec<_>>(),
            [c, d]
        );
        assert_eq!(built.skipped, [c]);
        let others = [&built.in_flight, &built.unsent, &built.unnamed, &built.held];
        assert!(others.iter().all(|list| list.is_empty()), "{built:?}");
        assert_eq!(built.held_until, None);
        let [auth] = &built.auths[..] else {
            panic!("{built:?}")
        };
        let VenueCommand::CancelMany(items) = auth.command() else {
            panic!("{:?}", auth.command())
        };
        let names: Vec<_> = items.iter().filter_map(|i| i.target.client()).collect();
        assert_eq!(names, [d]);
        drop(built);

        let round = run.exit(None, &[c]);
        assert_eq!(left(&round), [("skipped", vec![c])]);
        assert_eq!(sent(&round), [vec![d]]);
        let again = run.exit(None, &[c, d]);
        assert_eq!(left(&again), [("in flight", vec![d]), ("skipped", vec![c])]);
        run.ended(&[d]).await;
        assert_eq!(run.log()[2..], ["cancel 1"]);
    });
}

/// The owner's choice (c1), decision 0172 items 3 (c), 4 and 7: the venue refuses C's cancel for
/// its rate and the consumer records it in its hold. While that holds, C's resend is held, with
/// when the hold ends, and D's first cancel goes out; once it ended, C is cancelled again.
#[test]
fn an_order_is_cancelled_again_after_its_cancel_was_refused_and_the_hold_delays_only_that_resend() {
    let venue = Venue {
        cancels: VecDeque::from([Answer::Refuse("1006")]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [c, d] = [run.place(1, false).await, run.place(1, false).await];
        run.flatten(INST_A);
        let round = run.exit(None, &[d]);
        let [first] = &round.sent[..] else {
            panic!("{round:?}")
        };
        assert_eq!(first.names, [c]);
        run.answered(first.rpc, 1).await;
        run.hold.refused(None, run.now());

        let held = run.exit(None, &[]);
        assert_eq!(refused(&held), [c, d]);
        assert_eq!(left(&held), [("held", vec![c])]);
        assert_eq!(held.held_until, run.hold.until());
        assert!(held.held_until.is_some());
        assert_eq!(sent(&held), [vec![d]]);
        run.ended(&[d]).await;

        tokio::time::advance(WAIT).await;
        let resent = run.exit(None, &[]);
        assert_eq!(left(&resent), []);
        assert_eq!(resent.held_until, None);
        assert_eq!(sent(&resent), [vec![c]]);
        run.ended(&[c]).await;
        assert_eq!(run.log()[2..], ["cancel 0", "cancel 1", "cancel 0"]);
    });
}

/// Decision 0172 item 3 (b): the cancel of an order whose place the session has not reported sent
/// is built at the first call after that report, before its acknowledgement, and the venue reads
/// the place first; an order never sent is never cancelled.
#[test]
fn a_place_not_reported_sent_is_left_out_and_cancelled_at_the_first_call_after() {
    let venue = Venue::long(5, Vec::new());
    play(single_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        run.flatten(INST_A);
        lock(&run.venue).hold_acks = true;

        // Built in Exit, which admits it; another order of ours then takes the side past the
        // position, so Exit refuses both as they rest.
        let a = run.mint.mint().unwrap();
        let rpc = run.submit(|reg| reg.place(sell(INST_A, a, 4, true)).unwrap());
        let never = run.mint.mint().unwrap();
        let inserted = sell(INST_A, never, 3, true);
        run.link.borrow_mut().reg().insert(inserted).unwrap();

        let first = run.exit(None, &[]);
        assert_eq!(refused(&first), [c, a, never]);
        assert_eq!(left(&first), [("unsent", vec![a, never])]);
        assert_eq!(sent(&first), [vec![c]]);

        run.reported(rpc).await;
        run.ended(&[c]).await;
        assert_eq!(run.state(a), OrdState::PendingNew);
        let sent_at = run.link.borrow().registry().get(a).unwrap().sent_at();
        assert!(sent_at.is_some());
        let second = run.exit(None, &[]);
        assert_eq!(left(&second), [("unsent", vec![never])]);
        assert_eq!(sent(&second), [vec![a]]);
        run.ended(&[a]).await;
        let log = run.log();
        let at = |entry: &str| log.iter().position(|read| read == entry).unwrap();
        assert!(at("place 1") < at("cancel 1"), "{log:?}");
        assert_eq!(log.len(), 4, "{log:?}");
    });
}

/// Decision 0172 item 3 (b): on a venue that takes no cancel before the acknowledgement, orders
/// no cancel can name yet are left out and not marked, beside one it cancels. Once acknowledged,
/// Q, which Exit still refuses, is cancelled; P, which fits the position again since the other
/// ended, is left and never cancelled.
#[test]
fn an_order_no_cancel_can_name_is_left_out_unmarked() {
    let venue = Venue::long(5, Vec::new());
    play(awaiting_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(2, false).await;
        lock(&run.venue).hold_acks = true;
        let [p, q] = [run.place(4, true).await, run.place(1, false).await];
        run.flatten(INST_A);

        let first = run.exit(None, &[]);
        assert_eq!(refused(&first), [c, p, q]);
        assert_eq!(left(&first), [("unnamed", vec![p, q])]);
        assert_eq!(sent(&first), [vec![c]]);
        let marked = |cid| {
            let link = run.link.borrow();
            link.registry().get(cid).unwrap().cancel_awaits_ack()
        };
        assert_eq!([p, q].map(marked), [false, false]);

        run.ended(&[c]).await;
        run.ack(1).await;
        run.ack(2).await;
        run.open(p).await;
        run.open(q).await;
        let acked = run.exit(None, &[]);
        assert_eq!(refused(&acked), [q]);
        assert_eq!(sent(&acked), [vec![q]]);
        run.ended(&[q]).await;
        assert_eq!(refused(&run.exit(None, &[])), []);
        assert_eq!(run.state(p), OrdState::Open);
        assert_eq!(run.log()[3..], ["cancel 0", "cancel 2"]);
    });
}

/// An order that fits several of [`ExitBuild`]'s lists is in the first of them. On a venue whose
/// cancels name an order by its venue id alone, no cancel can name S or N, whose places were never
/// sent, and S is in `skip`; nor A, whose cancel the venue refused for its rate, the consumer's
/// hold holding, and whose amend since, not answered, may have moved its venue id.
#[test]
fn an_order_that_fits_several_lists_is_left_out_in_the_first() {
    let caps = OrderCaps {
        cancel_refs: fbc_core::TagSet::of(&[fbc_core::RefKind::Venue]),
        ..awaiting_caps()
    };
    let venue = Venue {
        cancels: VecDeque::from([Answer::Refuse("1006")]),
        ..Venue::long(9, Vec::new())
    };
    play(caps.clone(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [c, a] = [run.place(1, false).await, run.place(1, false).await];
        let cancel = run.cancel(a);
        run.answered(cancel, 1).await;
        run.hold.refused(None, run.now());
        let one = Lots::new(1).unwrap();
        let amend = run.submit(|reg| {
            let live = reg.live(a).unwrap();
            live.amend(&caps, Ticks(111), one, false).unwrap()
        });
        run.reported(amend).await;
        run.flatten(INST_A);
        let [s, n] = [(); 2].map(|()| {
            let cid = run.mint.mint().unwrap();
            let mut link = run.link.borrow_mut();
            link.reg().insert(sell(INST_A, cid, 1, false)).unwrap();
            cid
        });

        assert!(run.hold.held(run.now()));
        let round = run.exit(None, &[s]);
        assert_eq!(refused(&round), [c, a, s, n]);
        let lists = [
            ("skipped", vec![s]),
            ("unsent", vec![n]),
            ("unnamed", vec![a]),
        ];
        assert_eq!(left(&round), lists);
        assert_eq!(round.held_until, None);
        assert_eq!(sent(&round), [vec![c]]);
        run.ended(&[c]).await;
    });
}

/// Decision 0172 item 2: a cancel-all the venue accepted and the consumer released keeps the
/// order it covered out of the call until the link's intent timeout has passed since the session
/// reported it sent; from then the order, still resting, is cancelled by reference.
#[test]
fn an_accepted_and_released_cancel_all_counts_until_the_intent_timeout() {
    let venue = Venue {
        cancel_alls: VecDeque::from([Answer::Accept]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let rpc = run.cancel_all();
        run.answered(rpc, 1).await;
        run.link.borrow_mut().release(rpc);
        let d = run.place(1, false).await;
        run.flatten(INST_A);

        let second = Duration::from_secs(1);
        tokio::time::advance(INTENT - second).await;
        let counted = run.exit(None, &[]);
        assert_eq!(left(&counted), [("in flight", vec![c])]);
        assert_eq!(sent(&counted), [vec![d]]);
        run.ended(&[d]).await;
        tokio::time::advance(second).await;
        let lapsed = run.exit(None, &[]);
        assert_eq!(left(&lapsed), []);
        assert_eq!(sent(&lapsed), [vec![c]]);
        run.ended(&[c]).await;
    });
}

/// Decision 0172 item 2: a cancel-all gone `Unknown`, which nothing settles, no longer counts for
/// the order it covered, which the next call cancels by reference.
#[test]
fn a_cancel_all_answered_unknown_no_longer_counts() {
    let venue = Venue {
        cancel_alls: VecDeque::from([Answer::Silent]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let rpc = run.cancel_all();
        run.reported(rpc).await;
        let d = run.place(1, false).await;
        run.flatten(INST_A);
        let counted = run.exit(None, &[]);
        assert_eq!(left(&counted), [("in flight", vec![c])]);
        assert_eq!(sent(&counted), [vec![d]]);
        run.ended(&[d]).await;

        tokio::time::advance(RPC_TIMEOUT).await;
        run.answered(rpc, 1).await;
        let after = run.exit(None, &[]);
        assert_eq!(left(&after), []);
        assert_eq!(sent(&after), [vec![c]]);
        run.ended(&[c]).await;
    });
}

/// Decision 0172 item 2: a cancel-all the consumer released before the venue refused it for its
/// rate no longer counts, and since the registry records no cancel sent for the order it covered,
/// the hold the refusal began delays nothing: the order is cancelled by reference at once.
#[test]
fn a_cancel_all_released_before_its_refusal_no_longer_counts() {
    let venue = Venue {
        cancel_alls: VecDeque::from([Answer::Refuse("1006")]),
        ..Venue::long(9, Vec::new())
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let rpc = run.cancel_all();
        run.reported(rpc).await;
        assert_eq!(run.link.borrow().outcome_of(rpc), None);
        run.link.borrow_mut().release(rpc);
        run.answered(rpc, 1).await;
        run.hold.refused(None, run.now());
        run.flatten(INST_A);

        assert!(run.hold.held(run.now()));
        let round = run.exit(None, &[]);
        assert_eq!(refused(&round), [c]);
        assert_eq!(left(&round), []);
        assert_eq!(round.held_until, None);
        assert_eq!(sent(&round), [vec![c]]);
        run.ended(&[c]).await;
    });
}

/// Decision 0172 item 2: a cancel still queued in a session whose run is dropped never reached the
/// venue, so it no longer counts, and the next session of the account, once it places, has the
/// order cancelled.
#[test]
fn a_cancel_a_dropped_run_never_took_is_built_again_on_the_next_session() {
    let dir = Dir::new();
    on_paused(async {
        let clock = IngestClock::new();
        let rpc_ids = RpcIds::default();
        let link = Rc::new(RefCell::new(link_over(order_caps(), false)));
        let venue: Shared = Arc::new(Mutex::new(Venue::long(5, Vec::new())));
        let (server, pusher) = serve(&venue).await;
        let url = server.ws_url("/exec");
        let setup = |conn| Setup {
            url: &url,
            clock: &clock,
            venue: &COVERING,
            outbound: (64, 64),
            conn,
            rpc_ids: rpc_ids.clone(),
        };
        let (mut first, control) = session(setup(0), handler(&link));
        link.borrow_mut().attach(first.orders(), ACCT);
        let orders = first.orders();
        let mut run = Run::new(&dir, &link, (orders, control), pusher, &venue);

        let (c, abandoned) = tokio::select! {
            biased;
            ran = first.run() => panic!("the first run ended: {ran:?}"),
            queued = async {
                run.started().await;
                let c = run.place(1, false).await;
                run.flatten(INST_A);
                let round = run.exit(None, &[]);
                assert_eq!(sent(&round), [vec![c]]);
                assert!(run.in_flight(c));
                (c, round.sent[0].rpc)
            } => queued,
        };
        assert!(run.orders.ended());
        assert!(!run.in_flight(c));
        let still = run.exit(None, &[]);
        assert!(!still.placed && still.sent.is_empty(), "{still:?}");
        assert_eq!(refused(&still), [c]);
        drop(first);

        let (mut second, control) = session(setup(1), handler(&link));
        link.borrow_mut().attach(second.orders(), ACCT);
        (run.orders, run.control, run.epoch) = (second.orders(), Some(control), 1);
        let driven = async {
            run.ready(2).await;
            let round = run.exit(None, &[]);
            assert_eq!(left(&round), []);
            assert_eq!(sent(&round), [vec![c]]);
            assert_ne!(round.sent[0].rpc, abandoned);
            run.ended(&[c]).await;
            drop(run.control.take());
        };
        let (ran, ()) = tokio::join!(second.run(), driven);
        ran.unwrap();
        assert_eq!(run.log(), ["place 0", "cancel 0"]);
        assert!(server.failures().is_empty(), "{:?}", server.failures());
    });
}

/// Decision 0172 item 3: while the session does not place, a call lists the orders to end, those
/// the planner holds left out, and builds nothing: before its first epoch places, its arm not
/// accepted; while it reconnects; and once its drain has begun. Once it places again the call
/// cancels them.
#[test]
fn nothing_is_built_while_the_session_does_not_place() {
    let [r, q] = <[_; 2]>::try_from(earlier_in(OWN_NS, 2)).unwrap();
    let orders = vec![
        Order::sell(r, "R-1", 1, false),
        Order::sell(q, "Q-1", 1, false),
    ];
    let venue = Venue {
        hold_arm: true,
        ..Venue::long(5, orders)
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        let stopped = |run: &Run<'_>, planner: &ExecutionPlanner, names: &[ClientOrderId]| {
            assert!(!run.orders.may_place());
            let round = run.exit(Some(planner), &[]);
            assert!(!round.placed);
            assert_eq!(refused(&round), names);
            idle(&round);
        };
        let (mut planner, book) = level(5);
        run.flattened_fresh().await;
        stopped(run, &planner, &[r, q]);

        lock(&run.venue).hold_arm = false;
        run.arm().await;
        run.ready(1).await;
        {
            let mut link = run.link.borrow_mut();
            link.reg().start(INST_A, Leases::none()).unwrap();
        }
        // The planner's own level, refused in Exit beside the two: never the path's to name.
        let (built, _) = run.pass(&mut planner, &book);
        let [(Stage::Reducing, l)] = built[..] else {
            panic!("{built:?}")
        };
        run.open(l).await;
        run.flatten(INST_A);

        run.close().await;
        stopped(run, &planner, &[r, q]);
        tokio::time::advance(RECONNECT).await;
        run.ready(2).await;
        assert_eq!(run.log(), ["place 2"]);
        let round = run.exit(Some(&planner), &[q]);
        assert!(round.placed);
        assert_eq!(left(&round), [("skipped", vec![q])]);
        assert_eq!(sent(&round), [vec![r]]);
        run.ended(&[r]).await;

        let bound = DrainBound::new(Duration::from_secs(1)).unwrap();
        run.control.as_ref().unwrap().drain_then_stop(bound);
        run.until("draining", |r| !r.orders.may_place()).await;
        stopped(run, &planner, &[q]);
        assert_eq!(run.log(), ["place 2", "cancel 0"]);
    });
}

/// Decision 0172 items 3 and 5, on a venue whose arm does not cover the orders already open: while
/// the arm is not accepted a call builds nothing, the session's Safety cancel of R (decision 0080)
/// going out in the call that lets the epoch place; from then on it is in flight and the path
/// leaves R out, beside an orphan an on-demand resync shows, which no Safety cancel names. One
/// cancel names each.
#[test]
fn no_path_cancel_before_the_safety_cancels() {
    let [r, o] = <[_; 2]>::try_from(earlier_in(OWN_NS, 2)).unwrap();
    let venue = Venue {
        uncovered: true,
        hold_arm: true,
        cancels: VecDeque::from([Answer::Silent]),
        ..Venue::long(5, vec![Order::sell(r, "R-1", 1, false)])
    };
    play(toy_caps(), venue, async |run: &mut Run<'_>| {
        run.flattened_fresh().await;
        let before = run.exit(None, &[]);
        assert!(!before.placed);
        assert_eq!(refused(&before), [r]);
        idle(&before);
        assert_eq!(run.link.borrow().safety_cancel_of(r), None);

        run.arm().await;
        run.ready(1).await;
        assert!(run.link.borrow().safety_cancel_of(r).is_some());
        let first = run.exit(None, &[]);
        assert!(first.placed && first.sent.is_empty(), "{first:?}");
        assert_eq!(left(&first), [("in flight", vec![r])]);

        lock(&run.venue)
            .orders
            .push(Order::sell(o, "O-1", 1, false));
        run.on_demand().await;
        assert!(run.orders.may_place());
        let round = run.exit(None, &[]);
        assert_eq!(refused(&round), [r, o]);
        assert_eq!(left(&round), [("in flight", vec![r])]);
        assert_eq!(sent(&round), [vec![o]]);
        run.ended(&[o]).await;
        assert_eq!(run.log(), ["cancel 0", "cancel 1"]);
    });
}

/// Decision 0172 item 1: a call on one market names no other market's order, though Exit refuses
/// it there, and never an order not ours shown resting on its own.
#[test]
fn another_markets_refused_order_and_an_order_not_ours_are_never_named() {
    let [foreign] = <[_; 1]>::try_from(earlier_in(Namespace::new(9), 1)).unwrap();
    let venue = Venue {
        two_markets: true,
        ..Venue::long(5, vec![Order::sell(foreign, "F-1", 1, false)])
    };
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let leases = run.leases(SYMBOL_B, false);
        run.link.borrow_mut().reg().start(INST_B, leases).unwrap();
        let a = run.place(1, false).await;
        let b = run.place_on(INST_B, 1, false).await;
        run.flatten(INST_A);
        run.flatten(INST_B);
        let shown = run.link.borrow().registry().not_ours_shown(INST_A);
        assert_eq!(shown.ids.len(), 1, "{shown:?}");
        assert_eq!(run.link.borrow_mut().reg().exit_refused_on(INST_B).len(), 1);

        let round = run.exit(None, &[]);
        assert_eq!(refused(&round), [a]);
        assert_eq!(left(&round), []);
        assert_eq!(sent(&round), [vec![a]]);
        run.ended(&[a]).await;
        idle(&run.exit(None, &[]));
        assert_eq!(run.state(b), OrdState::Open);
        assert_eq!(run.log(), ["place 1", "place 2", "cancel 1"]);
    });
}

/// Decision 0172 item 3 (d): where the venue takes an instrument cancel-all and an account
/// cancel-all, and fbc-oms's cancel everything would be the first, the path still names each
/// order.
#[test]
fn no_cancel_all_is_ever_built() {
    let caps = OrderCaps {
        cancel_all_instrument: Support::Native,
        cancel_all_account: Support::Native,
        ..order_caps()
    };
    let venue = Venue::long(9, Vec::new());
    play(caps.clone(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [a, b] = [run.place(1, false).await, run.place(1, false).await];
        run.flatten(INST_A);
        let everything = {
            let mut link = run.link.borrow_mut();
            link.reg().cancel_everything(INST_A, &caps)
        };
        assert!(
            matches!(everything, CancelEverything::CancelAll { .. }),
            "{everything:?}"
        );
        drop(everything);
        assert_eq!(sent(&run.exit(None, &[])), [vec![a, b]]);
        run.ended(&[a, b]).await;
        assert_eq!(run.log()[2..], ["cancel 0 1"]);
    });
}

/// Decision 0172 item 1: in Quoting nothing is refused, an unmarked order resting included; the
/// owner's Flatten has the next call cancel it; and in Exit a market whose only order is one it
/// admits has nothing to end.
#[test]
fn nothing_is_named_outside_exit_or_when_nothing_is_refused() {
    let venue = Venue::long(5, Vec::new());
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let [c, k] = [run.place(1, false).await, run.place(4, true).await];
        let quoting = run.exit(None, &[]);
        assert!(quoting.placed);
        assert_eq!(refused(&quoting), []);
        idle(&quoting);

        run.flatten(INST_A);
        assert_eq!(sent(&run.exit(None, &[])), [vec![c]]);
        run.ended(&[c]).await;
        let admitted = run.exit(None, &[]);
        assert!(admitted.placed);
        assert_eq!(refused(&admitted), []);
        idle(&admitted);
        assert_eq!(run.state(k), OrdState::Open);
    });
}

/// Decision 0172 item 3 (e): at its first cancel not authorized, by either form, or not
/// submitted, a call hands nothing more over and says which orders that one names and why; the
/// rest are built again, and go out at the next calls. A refused push is given a request id (0105),
/// so the ids show the call tried nothing after it.
#[test]
fn a_command_not_authorized_or_not_submitted_ends_the_call() {
    let venue = Venue {
        outbound: Some((1, 0)),
        ..Venue::long(9, Vec::new())
    };
    play(single_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let cids = [
            run.place(1, false).await,
            run.place(1, false).await,
            run.place(1, false).await,
        ];
        run.flatten(INST_A);
        let unauthorized = |failed: &Option<(Vec<ClientOrderId>, SendError)>| {
            let Some((names, SendError::Unauthorized(_))) = failed else {
                panic!("{failed:?}")
            };
            assert_eq!(names[..], cids[..1]);
        };
        let call = ExitCall {
            acct: AccountKey::new(2),
            ..run.call(&[])
        };
        let built = build_unheld(&mut run.link.borrow_mut(), &run.orders, None, &call);
        assert!(built.auths.is_empty(), "{built:?}");
        unauthorized(&built.failed);
        let other = cancel_unheld(&mut run.link.borrow_mut(), &run.orders, None, &call);
        assert!(other.sent.is_empty(), "{other:?}");
        unauthorized(&other.failed);

        let first = run.exit(None, &[]);
        assert_eq!(refused(&first), cids);
        assert_eq!(sent(&first), [vec![cids[0]]]);
        let Some((names, SendError::Unsubmitted(why))) = &first.failed else {
            panic!("{first:?}")
        };
        assert_eq!(names[..], cids[1..2]);
        assert!(why.starts_with("Backpressure"), "{why}");
        run.ended(&cids[..1]).await;

        let second = run.exit(None, &[]);
        assert_eq!(sent(&second), [vec![cids[1]]]);
        assert_eq!(second.sent[0].rpc, RpcId(first.sent[0].rpc.0 + 2));
        run.ended(&cids[1..2]).await;
        let third = run.exit(None, &[]);
        assert_eq!(sent(&third), [vec![cids[2]]]);
        assert!(third.failed.is_none());
        run.ended(&cids[2..]).await;
        assert_eq!(run.log()[3..], ["cancel 0", "cancel 1", "cancel 2"]);
    });
}

/// Decision 0172 item 3: given no planner, every order Exit refuses is unheld, the planner's own
/// included.
#[test]
fn with_no_planner_every_refused_order_is_cancelled() {
    let venue = Venue::long(5, Vec::new());
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let c = run.place(1, false).await;
        let (mut planner, book) = level(5);
        let (built, _) = run.pass(&mut planner, &book);
        let l = built[0].1;
        run.open(l).await;
        run.flatten(INST_A);
        let held = run.build(Some(&planner), &[]);
        assert_eq!(held.refused.iter().map(|j| j.cid).collect::<Vec<_>>(), [c]);
        drop(held);

        let round = run.exit(None, &[]);
        assert_eq!(refused(&round), [c, l]);
        assert_eq!(sent(&round), [vec![c, l]]);
        run.ended(&[c, l]).await;
    });
}

/// Decision 0172 item 5: each call judges the registry as it is then. A liquidation leaves the
/// consumer's reduce-only order of 4 past the long 3 left, the market handed by
/// `Link::take_markets_filled`, where the planner, holding none, cancels nothing and the path
/// cancels it; an orphan an on-demand resync registers is cancelled at the next call.
#[test]
fn a_venue_fill_and_an_on_demand_orphan_are_acted_on_at_the_next_call() {
    let venue = Venue::long(5, Vec::new());
    play(order_caps(), venue, async |run: &mut Run<'_>| {
        run.started().await;
        let k = run.place(4, true).await;
        run.flatten(INST_A);
        assert_eq!(refused(&run.exit(None, &[])), []);

        // Later than the seed's snapshot, which would otherwise hold the fill already.
        tokio::time::advance(Duration::from_millis(1)).await;
        let liquidation = run.liquidation(2);
        run.link.borrow_mut().on_exec(liquidation);
        assert_eq!(
            run.link.borrow().registry().position(INST_A),
            Some(SignedLots(3))
        );
        let handed = run.link.borrow_mut().take_markets_filled();
        assert_eq!(handed, [INST_A]);
        let (mut planner, _) = level(1);
        let plan = {
            let mut link = run.link.borrow_mut();
            planner.on_fill(link.reg(), &order_caps(), ACCT, INST_A)
        };
        assert!(plan.unwrap().commands.is_empty());
        let round = run.exit(Some(&planner), &[]);
        let [judged] = &round.refused[..] else {
            panic!("{round:?}")
        };
        assert_eq!(judged.cid, k);
        assert!(
            matches!(judged.refusal, ExitRefusal::CrossesZero { .. }),
            "{judged:?}"
        );
        assert_eq!(sent(&round), [vec![k]]);
        run.ended(&[k]).await;

        let [o] = <[_; 1]>::try_from(earlier_in(OWN_NS, 1)).unwrap();
        {
            let mut v = lock(&run.venue);
            v.position = 3;
            v.orders.push(Order::sell(o, "O-1", 1, false));
        }
        run.on_demand().await;
        let orphan = run.exit(Some(&planner), &[]);
        assert_eq!(refused(&orphan), [o]);
        assert_eq!(sent(&orphan), [vec![o]]);
        run.ended(&[o]).await;
    });
}
