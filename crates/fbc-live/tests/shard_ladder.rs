//! The link records a shard host's ladder command as `Link::submit` records one it sends
//! (FBC-0vjl, decisions 0002, 0057, 0100, 0155 and 0167): the conformance toy's order entry on
//! an fbc-runtime `ExecSession` against the conformance stub's serving script, run as the one
//! member of a `ShardHost` on a paused runtime whose clock moves only when the test moves it.
//! The consumer's decide pass pushes fbc-oms authorizations onto the host's ladder; its
//! `Decide::submitted` hands each command the host submits to `Link::host_submitted`, with the
//! request id the host was given (0167 items 1 and 2), and its `Decide::withdrawn` each one the
//! host takes back to `Link::host_withdrew` (0167 items 5 and 6).
//!
//! A place and a cancel submitted through the ladder have their outcomes routed as ours, the
//! place's send time and placement nonce are recorded at the session's report, the time on its
//! shard clock (0155 item 3, as 0167's Consequences read it), the place is among `live_on`'s
//! orders, and the cancel covers the order it ends, so no cancel not ours is noted. A protective
//! cancel the handler submits through `Link::submit` as the session reports the ladder's place goes
//! out right after that place, ahead of the ladder's next command: it waits for at most one command
//! in progress (0002, 0100 item 5). Submitted from the decide pass through `Link::submit` instead,
//! the same two commands go out in one turn and the protective cancel waits behind both, as 0155
//! says. A ladder place the session reports not sent, a handler having turned on the kill switch,
//! ends not sent in the registry. A control command and another account's command are left
//! unrecorded, the other account's request under an id the link holds for one of its own (0057). A
//! command the host takes back is undone: a place of ours ends not sent (0152), and a control
//! command or another account's command changes nothing in the link, which hands it back whole for
//! the consumer to pass to `Decide::unsubmitted`, as `withdrawn`'s default would.
//!
//! The Exit path on the ladder (FBC-aaeu, decision 0172): the cancels `exit::build_unheld` gives,
//! pushed on the ladder, count in flight in the link from the host's submission of each, so the
//! next pass leaves their orders out and cancels the one the pass before was given in `skip`.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use fbc_conformance::toy::{EXEC_URL_KEY, INST_A, OWN_NS, SYMBOL_A, TOY_TOKEN, ToyFactory};
use fbc_conformance::{Frame, HttpRouter, Pusher, Responded, Responder, StubServer, WsScript};
use fbc_core::{
    AccountKey, AccountLease, Channel, CidMint, ClientOrderId, ConnKey, DeadManTimer, Envelope,
    ExecEvent, InstrumentId, Lots, MarketLease, MonoNs, NamespaceLease, NewOrder, NonceBlock,
    NonceSource, NotSentReason, OrderCaps, OrderKind, RpcId, Secrets, Side, SignedLots,
    SubmitHandle, SubmitOutcome, Ticks, Tif, VenueCommand, VenueConfig, VenueFactory,
    VenueOrderSnapshot, WallNs, dispatch_market_data,
};
use fbc_live::exit::{ExitBuild, ExitCall, build_unheld};
use fbc_live::link::{Link, LinkHandler, Note};
use fbc_live::sweep::RateHold;
use fbc_oms::{
    Authorization, CancelChoice, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig,
    MarketCapsConfig, OrdState, OrderKey, PreTradeCaps, Registry, ResyncSnapshot, TerminalKind,
};
use fbc_runtime::{
    Connector, Decide, EndCause, ExecControl, ExecHandler, ExecOrders, ExecSession,
    ExecSessionConfig, InFlight, IngestClock, Ladder, LadderSubmission, LadderWithdrawal, Liveness,
    Member, ProxyConfig, RateLimiter, ReconnectPacing, ReservedBound, ResyncDeadline, RpcIds,
    SafetyReserve, ShardHost, WriteStall,
};

static TOY: ToyFactory = ToyFactory;

/// The account the member session trades and the link's registry authorizes for.
const ACCT: AccountKey = AccountKey::new(1);

/// Another account, with a registry and a session of its own.
const OTHER: AccountKey = AccountKey::new(2);

/// How long, by the wall clock, a wait lasts before the test fails: far longer than a loaded
/// host takes, so only a stub the session never answers fails it.
const WATCHDOG: Duration = Duration::from_secs(60);

/// How far the paused clock moves on before the venue acknowledges the second place, which
/// calls for pass 2: within the toy's request deadline.
const LATER: Duration = Duration::from_secs(2);

/// The toy's order caps.
fn order_caps() -> OrderCaps {
    fbc_conformance::toy::caps().exec.unwrap().order
}

/// A directory of the test's own for its leases, removed when it is dropped.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "fbc-live-shard-ladder-test-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Nonces counted up from 1.
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

/// The value of `key` in the toy record `line` (`kind|key=value|...`).
fn field(line: &str, key: &str) -> String {
    let mut fields = line.split('|').skip(1).filter_map(|kv| kv.split_once('='));
    let found = fields.find_map(|(k, v)| (k == key).then(|| v.to_owned()));
    found.unwrap_or_else(|| panic!("no {key} in {line}"))
}

/// An order the test's venue holds, as its place named it.
struct Order {
    cid: String,
    vid: String,
    side: String,
    qty: String,
}

/// The test's toy venue, shared with the stub's responder: it acknowledges each place with a
/// venue id, but holds the second's acknowledgement for the test to push, and accepts each
/// cancel, then ends its order by the request, unless it answers none.
#[derive(Default)]
struct Venue {
    seq: u64,
    orders: Vec<Order>,
    /// Each place and cancel read, in order: its kind and request id.
    read: Vec<(&'static str, RpcId)>,
    /// The second place's acknowledgement, held.
    held: Option<String>,
    /// No cancel is answered.
    hold_cancels: bool,
}

type Shared = Arc<Mutex<Venue>>;

fn lock(venue: &Shared) -> MutexGuard<'_, Venue> {
    venue.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The request id the toy record `line` names.
fn rpc_of(line: &str) -> RpcId {
    RpcId(field(line, "rpc").parse().unwrap())
}

/// The test's venue's answer to `frame`.
fn respond(venue: &Shared, frame: &Frame) -> Responded {
    let Frame::Text(text) = frame else {
        return Err("the toy sends text frames only".to_owned());
    };
    let head = text.lines().next().unwrap_or_default();
    let kind = head.split('|').next().unwrap_or_default();
    let mut v = lock(venue);
    let frames = match kind {
        "auth" => vec![format!("auth|ok=1|token={TOY_TOKEN}")],
        "cod" => vec![format!("item|rpc={}|i=0|res=ok", field(head, "rpc"))],
        "resync" => vec![
            format!("rsbegin|wm={}", field(head, "ts")),
            format!("rspos|sym={SYMBOL_A}|qty=0"),
            "rsend".to_owned(),
        ],
        "place" => {
            v.read.push(("place", rpc_of(head)));
            let vid = format!("V-{}", v.orders.len() + 1);
            let ack = format!("item|rpc={}|i=0|res=ok|vid={vid}", field(head, "rpc"));
            v.orders.push(Order {
                cid: field(head, "cid"),
                vid,
                side: field(head, "side"),
                qty: field(head, "qty"),
            });
            if v.orders.len() == 2 {
                v.held = Some(ack);
                Vec::new()
            } else {
                vec![ack]
            }
        }
        "cancel" => {
            v.read.push(("cancel", rpc_of(head)));
            let by = |o: &Order| {
                head.split('|')
                    .any(|kv| kv == format!("vid={}", o.vid) || kv == format!("cid={}", o.cid))
            };
            let Some(idx) = v.orders.iter().position(by) else {
                return Err(format!("no order named in {head}"));
            };
            v.seq += 1;
            let o = &v.orders[idx];
            let answer = vec![
                format!("item|rpc={}|i=0|res=ok", field(head, "rpc")),
                format!(
                    "order|cid={}|vid={}|sym={SYMBOL_A}|side={}|st=canceled|why=requested|cum=0|\
                     qty={}|po=1|ro=0|seq={}",
                    o.cid, o.vid, o.side, o.qty, v.seq
                ),
            ];
            if v.hold_cancels { Vec::new() } else { answer }
        }
        "ping" => Vec::new(),
        other => return Err(format!("the test's venue reads no {other}")),
    };
    Ok(frames.into_iter().map(Frame::Text).collect())
}

/// The toy's order entry for `acct` at `url`, stamping on `clock` and giving request ids from
/// `rpc_ids`, handing its events to `handler`: one connection attempt, and deadlines no test here
/// reaches.
fn session<H: ExecHandler>(
    url: &str,
    clock: &IngestClock,
    rpc_ids: RpcIds,
    acct: AccountKey,
    handler: H,
) -> (ExecSession<H>, ExecControl) {
    let mut cfg = VenueConfig::new();
    cfg.insert(EXEC_URL_KEY, url);
    let limits = TOY.caps(&cfg).unwrap().limits;
    let ms = Duration::from_millis;
    let config = ExecSessionConfig {
        venue: &TOY,
        cfg,
        creds: Secrets::new(),
        acct,
        account_wide_cod_authority: None,
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids,
        ns: OWN_NS,
        specs: fbc_conformance::toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(ms(10), ms(100), 1, Duration::from_secs(60), ms(5_000))
            .unwrap(),
        clock: clock.clone(),
        nonces: Box::new(Counting(1)),
        nonce_source: fbc_journal::NonceSourceId(1),
        conn: 0,
        limiter: RateLimiter::new(&limits, SafetyReserve::percent(0).unwrap()).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
        resync_deadline: ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 1 << 20,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: ReservedBound::new(64, 64).unwrap(),
        in_flight: InFlight::new(ReservedBound::new(64, 64).unwrap()),
    };
    ExecSession::new(config, handler).unwrap()
}

/// The ladder configuration every registry here applies its resyncs under.
fn ladder_config() -> LadderConfig {
    LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap()
}

/// A link over `reg` under `caps`.
fn link_over(reg: Registry, caps: OrderCaps) -> Link {
    let ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(3600),
            max_entries: 1_000,
        },
        WallNs(0),
    )
    .unwrap();
    Link::new(reg, ledger, caps, ladder_config())
}

/// The toy's venue symbol of `INST_A`.
fn symbol_a() -> fbc_core::VenueSymbol {
    let toy = fbc_conformance::toy::caps();
    dispatch_market_data(&toy, |s| s.venue_symbol(SYMBOL_A)).unwrap()
}

/// A registry on the toy, `INST_A` its one market under caps of 10 lots, its market and
/// account lease names "toy" and `account`.
fn registry(account: &str) -> Registry {
    let keys = LeaseKeys::new("toy", account, &order_caps()).with_market(INST_A, symbol_a());
    let config = MarketCapsConfig {
        inventory: Lots::new(10),
        resting: Lots::new(10),
    };
    let market = PreTradeCaps::new().with_market(INST_A, config).unwrap();
    Registry::with_caps(market).with_lease_keys(keys)
}

/// The owner's Start on `INST_A` for `reg`, under its market and account leases for `account`
/// in `dir`.
fn start(reg: &mut Registry, dir: &Path, account: &str) {
    let market = MarketLease::acquire(dir, "toy", account, &symbol_a()).unwrap();
    let acct = AccountLease::acquire(dir, "toy", account).unwrap();
    reg.start(INST_A, Leases::market(market).with_account(acct))
        .unwrap();
}

/// A post-only order of a lot on `side` at `px` ticks on `INST_A`, as our client id `cid`.
fn new_order(cid: ClientOrderId, side: Side, px: i64) -> NewOrder {
    NewOrder {
        cid,
        inst: INST_A,
        side,
        kind: OrderKind::Limit { px: Ticks(px) },
        qty: Lots::new(1).unwrap(),
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// Which scenario a run plays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Plan {
    /// Pass 2 pushes place C, then a cancel of A, onto the ladder; at C's report the handler
    /// sends the protective cancel of B through `Link::submit`. Pass 3 pushes place F to a
    /// session of the link's account that never runs, which the run's end takes back. The link
    /// is attached to no session, so the clock it times its sends on is the one
    /// `Link::host_submitted` takes from the session the host submitted through.
    Ladder,
    /// Pass 2 submits place C, then the cancel of A, through `Link::submit`, the ladder empty;
    /// the protective cancel as in `Ladder`. Pass 3 pushes a dead-man refresh to the member,
    /// then the other account's place to a session of its own that never runs.
    Direct,
    /// Pass 2 pushes places D and E onto the ladder; at D's report the handler turns on the kill
    /// switch. Pass 3 pushes a dead-man refresh to a session of the link's account that never
    /// runs.
    Kill,
    /// Pass 1 places C beside A and B. Once all three rest, pass 2 is the owner's Flatten, the
    /// position flat, and pushes the cancels `exit::build_unheld` gives with C in `skip`, which
    /// the venue leaves unanswered; pass 3 pushes what a second call gives. The link's caps take
    /// no batch cancel, so each cancel names one order, and the link is attached to another
    /// session of the account, which has ended.
    Exit,
}

/// A ladder command the host handed over ([`Decide::submitted`]): what it was, its account and
/// request id, what `Link::host_submitted` returned, and the link's requests held, live orders
/// on `INST_A` and clock (`Link::now`, whether it has one) before and after the call; for a
/// cancel, whether the link counted a cancel of its order in flight before and after.
#[derive(Debug)]
struct Handed {
    what: String,
    account: AccountKey,
    rpc: RpcId,
    result: Result<bool, String>,
    held: (usize, usize),
    live: (Vec<ClientOrderId>, Vec<ClientOrderId>),
    clock: (bool, bool),
    in_flight: Option<(bool, bool)>,
}

/// A ladder command the host took back ([`Decide::withdrawn`]): its account and request id,
/// whether `Link::host_withdrew` handed it back as not the link's (the consumer then passes it to
/// `Decide::unsubmitted`, as `withdrawn`'s default would), and the link's requests held, live
/// orders on `INST_A` and notes before and after the call.
#[derive(Debug)]
struct Withdrew {
    account: AccountKey,
    rpc: RpcId,
    handed_back: bool,
    held: (usize, usize),
    live: (Vec<ClientOrderId>, Vec<ClientOrderId>),
    notes: (usize, usize),
}

/// What the consumer saw and did, shared by its decide pass, its handler and the test.
#[derive(Default)]
struct Script {
    /// Each order minted, by name.
    cids: Vec<(&'static str, ClientOrderId)>,
    /// Each ladder command handed over, in order.
    handed: Vec<Handed>,
    /// Each command the decide pass sent through `Link::submit` itself, by what it was.
    direct: Vec<(String, RpcId)>,
    /// Each ladder command taken back, in order.
    withdrawn: Vec<Withdrew>,
    /// The ladder commands handed to `Decide::unsubmitted`: never submitted, or taken back and
    /// handed back by the link as not its own.
    unsubmitted: usize,
    /// The request ids the session reported, in order.
    reported: Vec<RpcId>,
    /// At C's report: the session's now before the link was handed it, the wall time after,
    /// and `live_on(INST_A)` then.
    at_c: Option<((MonoNs, WallNs), WallNs, Vec<ClientOrderId>)>,
    /// The protective cancel of B, sent at C's report.
    protective: Option<RpcId>,
    /// How many commands will have been handed over once pass 3's are.
    tail: Option<usize>,
    /// What each call of the Exit path built, its authorizations pushed on the ladder.
    exits: Vec<ExitBuild>,
}

impl Script {
    /// Our order named `name`.
    fn cid(&self, name: &str) -> ClientOrderId {
        let found = self.cids.iter().find(|(n, _)| *n == name);
        found.unwrap_or_else(|| panic!("no order {name}")).1
    }

    /// The name of our order `cid`.
    fn name(&self, cid: ClientOrderId) -> &'static str {
        let found = self.cids.iter().find(|(_, c)| *c == cid);
        found.unwrap_or_else(|| panic!("no name for {cid:?}")).0
    }

    /// The ladder command handed over as `what`.
    fn handed(&self, what: &str) -> &Handed {
        let found = self.handed.iter().find(|h| h.what == what);
        found.unwrap_or_else(|| panic!("{what} was never handed over: {:?}", self.handed))
    }

    /// The request id of `what`, handed over or sent through `Link::submit`.
    fn rpc(&self, what: &str) -> RpcId {
        let direct = self.direct.iter().find(|(w, _)| w == what).map(|(_, r)| *r);
        direct.unwrap_or_else(|| self.handed(what).rpc)
    }
}

/// The member session's handler: each call handed to the link through `LinkHandler`, the
/// session's reports logged; at C's report the protective cancel of B, and at D's the kill
/// switch.
struct Handler {
    inner: LinkHandler,
    plan: Plan,
    orders: Rc<RefCell<Option<ExecOrders>>>,
    script: Rc<RefCell<Script>>,
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.inner.on_exec(env);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.inner.on_epoch_cause(key, cause);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.inner.on_epoch_end(key);
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.inner.on_unprotected(orders);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.inner.on_decode_error(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let rpc = handle.rpc;
        let orders = self.orders.borrow().clone().expect("set before the run");
        let names = self.inner.link.borrow().cids_of(rpc);
        let before = orders.now();
        self.inner.on_submitted(handle);
        let after = orders.now().1;
        let mut script = self.script.borrow_mut();
        script.reported.push(rpc);
        let named = |name| script.cids.iter().any(|(n, c)| *n == name && names == [*c]);
        let (is_c, is_d) = (named("C"), named("D"));
        let mut link = self.inner.link.borrow_mut();
        if is_c && matches!(self.plan, Plan::Ladder | Plan::Direct) {
            script.at_c = Some((before, after, link.live_on(INST_A)));
            let b = script.cid("B");
            let choice = link.reg().cancellable(b).unwrap().cancel(&order_caps());
            let CancelChoice::Send(cmd) = choice else {
                panic!("the toy cancels B at once: {choice:?}");
            };
            let auth = link.reg().authorize(ACCT, cmd).unwrap();
            script.protective = Some(link.submit(&orders, auth).unwrap());
        }
        if is_d && self.plan == Plan::Kill {
            link.reg().kill(INST_A);
        }
    }
}

/// The other account's registry, a session of its own that never runs, and its client ids.
struct Other {
    reg: Registry,
    orders: ExecOrders,
    mint: CidMint,
}

/// The consumer's decide pass, which hands every ladder command the host submits to the link
/// and every one it takes back.
struct Consumer {
    plan: Plan,
    /// The passes that pushed or sent something so far.
    step: u8,
    link: Rc<RefCell<Link>>,
    script: Rc<RefCell<Script>>,
    /// The member session's orders.
    orders: ExecOrders,
    /// The orders of a session for `ACCT` that never runs, on the member's clock and request
    /// ids (decision 0057): what is submitted to it stays there until the run takes it back.
    unrun: ExecOrders,
    other: Other,
    mint: CidMint,
    dir: PathBuf,
}

impl Consumer {
    /// The registry's state of our order `name`.
    fn state(&self, name: &str) -> OrdState {
        let cid = self.script.borrow().cid(name);
        self.link.borrow().registry().get(cid).unwrap().state()
    }

    /// Whether our order `name` has ended.
    fn ended(&self, name: &str) -> bool {
        self.state(name).is_terminal()
    }

    /// A post-only order of a lot on `side` at `px` ticks, minted as `name`, built and
    /// authorized for `ACCT` by the link's registry.
    fn place(&mut self, name: &'static str, side: Side, px: i64) -> Authorization {
        let cid = self.mint.mint().unwrap();
        self.script.borrow_mut().cids.push((name, cid));
        let mut link = self.link.borrow_mut();
        let cmd = link.reg().place(new_order(cid, side, px)).unwrap();
        link.reg().authorize(ACCT, cmd).unwrap()
    }

    /// The cancel of our order `name` through its cancel permit, authorized for `ACCT`.
    fn cancel(&mut self, name: &str) -> Authorization {
        let cid = self.script.borrow().cid(name);
        let mut link = self.link.borrow_mut();
        let choice = link.reg().cancellable(cid).unwrap().cancel(&order_caps());
        let CancelChoice::Send(cmd) = choice else {
            panic!("the toy cancels {name} at once: {choice:?}");
        };
        link.reg().authorize(ACCT, cmd).unwrap()
    }

    /// `auth`, `what`, sent through `Link::submit` from the decide pass.
    fn send(&mut self, what: &str, auth: Authorization) {
        let rpc = self.link.borrow_mut().submit(&self.orders, auth).unwrap();
        self.script.borrow_mut().direct.push((what.to_owned(), rpc));
    }

    /// Pass 3 pushes `n` commands.
    fn tail(&mut self, n: usize) {
        let mut script = self.script.borrow_mut();
        script.tail = Some(script.handed.len() + n);
    }

    /// The order `cmd`, a single cancel, names.
    fn cancels(&self, cmd: &VenueCommand) -> Option<ClientOrderId> {
        let VenueCommand::Cancel(c) = cmd else {
            return None;
        };
        let link = self.link.borrow();
        let by_vid = || c.target.venue().and_then(|v| link.registry().cid_of(v));
        Some(c.target.client().or_else(by_vid).unwrap())
    }

    /// What `cmd` is, by the names of the orders it names.
    fn what(&self, cmd: &VenueCommand) -> String {
        let script = self.script.borrow();
        match cmd {
            VenueCommand::Place(o) => format!("place {}", script.name(o.cid)),
            VenueCommand::Cancel(_) => {
                format!("cancel {}", script.name(self.cancels(cmd).unwrap()))
            }
            VenueCommand::RefreshDeadMan { .. } => "dead-man refresh".to_owned(),
            other => panic!("the test pushes no {other:?}"),
        }
    }

    /// A call of the Exit path on `INST_A`, no planner holding an order there, with the orders
    /// named `skip` in its `skip`: each cancel it builds pushed on `ladder`, and what it gave
    /// kept.
    fn exit(&mut self, ladder: &mut Ladder, skip: &[&str]) {
        let skip: Vec<ClientOrderId> = skip.iter().map(|n| self.script.borrow().cid(n)).collect();
        let call = ExitCall {
            acct: ACCT,
            inst: INST_A,
            hold: RateHold::new(LATER).unwrap(),
            now: self.orders.now().0,
            skip: &skip,
        };
        let mut built = build_unheld(&mut self.link.borrow_mut(), &self.orders, None, &call);
        for auth in built.auths.drain(..) {
            ladder.push(&self.orders, auth).unwrap();
        }
        self.script.borrow_mut().exits.push(built);
    }
}

impl Decide for Consumer {
    fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
        match self.step {
            0 => {
                let resynced = |n: &Note| matches!(n, Note::Resynced { .. });
                let ready = self.link.borrow().notes().iter().any(resynced);
                if !(ready && self.orders.may_place_on(INST_A)) {
                    return;
                }
                start(self.link.borrow_mut().reg(), &self.dir, "test-acct");
                let a = self.place("A", Side::Buy, 100);
                let b = self.place("B", Side::Sell, 110);
                ladder.push(&self.orders, a).unwrap();
                ladder.push(&self.orders, b).unwrap();
                if self.plan == Plan::Exit {
                    let c = self.place("C", Side::Buy, 99);
                    ladder.push(&self.orders, c).unwrap();
                }
            }
            1 => {
                let placed = self.script.borrow().cids.clone();
                let open = |name| self.state(name) == OrdState::Open;
                if !placed.into_iter().all(|(name, _)| open(name)) {
                    return;
                }
                match self.plan {
                    Plan::Ladder => {
                        let c = self.place("C", Side::Buy, 99);
                        let cancel = self.cancel("A");
                        ladder.push(&self.orders, c).unwrap();
                        ladder.push(&self.orders, cancel).unwrap();
                    }
                    Plan::Direct => {
                        let c = self.place("C", Side::Buy, 99);
                        self.send("place C", c);
                        let cancel = self.cancel("A");
                        self.send("cancel A", cancel);
                    }
                    Plan::Kill => {
                        let d = self.place("D", Side::Buy, 98);
                        let e = self.place("E", Side::Buy, 97);
                        ladder.push(&self.orders, d).unwrap();
                        ladder.push(&self.orders, e).unwrap();
                    }
                    Plan::Exit => {
                        let mut link = self.link.borrow_mut();
                        link.reg().flatten(INST_A, Leases::none()).unwrap();
                        drop(link);
                        self.exit(ladder, &["C"]);
                    }
                }
            }
            2 => match self.plan {
                Plan::Ladder | Plan::Direct => {
                    let c_open = self.state("C") == OrdState::Open;
                    if !(c_open && self.ended("A") && self.ended("B")) {
                        return;
                    }
                    if self.plan == Plan::Ladder {
                        let f = self.place("F", Side::Buy, 98);
                        ladder.push(&self.unrun, f).unwrap();
                        self.tail(1);
                    } else {
                        ladder.push_control(
                            &self.orders,
                            fbc_oms::ControlCommand::RefreshDeadMan {
                                timer: DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
                                ttl: std::time::Duration::from_secs(30),
                            },
                        );
                        let cid = self.other.mint.mint().unwrap();
                        self.script.borrow_mut().cids.push(("other", cid));
                        let reg = &mut self.other.reg;
                        let cmd = reg.place(new_order(cid, Side::Buy, 100)).unwrap();
                        let auth = reg.authorize(OTHER, cmd).unwrap();
                        ladder.push(&self.other.orders, auth).unwrap();
                        self.tail(2);
                    }
                }
                Plan::Kill => {
                    if !(self.ended("E") && self.state("D") == OrdState::Open) {
                        return;
                    }
                    ladder.push_control(
                        &self.unrun,
                        fbc_oms::ControlCommand::RefreshDeadMan {
                            timer: DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
                            ttl: std::time::Duration::from_secs(30),
                        },
                    );
                    self.tail(1);
                }
                Plan::Exit => {
                    self.exit(ladder, &[]);
                    self.tail(1);
                }
            },
            _ => return,
        }
        self.step += 1;
    }

    fn unsubmitted(&mut self, _: fbc_runtime::Unsubmitted) {
        self.script.borrow_mut().unsubmitted += 1;
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let what = self.what(submission.command());
        let cancels = self.cancels(submission.command());
        let mut link = self.link.borrow_mut();
        let now = submission.orders().now().0;
        let flying = |l: &Link| cancels.map(|cid| l.cancel_in_flight(cid, now));
        let flew = flying(&link);
        let read = |l: &Link| (l.requests_held(), l.live_on(INST_A), l.now().is_some());
        let before = read(&link);
        let result = link.host_submitted(&submission);
        let after = read(&link);
        let in_flight = flew.zip(flying(&link));
        drop(link);
        self.script.borrow_mut().handed.push(Handed {
            what,
            account: submission.account(),
            rpc: submission.rpc(),
            result,
            held: (before.0, after.0),
            live: (before.1, after.1),
            clock: (before.2, after.2),
            in_flight,
        });
    }

    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        let (account, rpc) = (withdrawal.account(), withdrawal.rpc());
        let mut link = self.link.borrow_mut();
        let read = |l: &Link| (l.requests_held(), l.live_on(INST_A), l.notes().len());
        let before = read(&link);
        let back = link.host_withdrew(withdrawal);
        let after = read(&link);
        drop(link);
        self.script.borrow_mut().withdrawn.push(Withdrew {
            account,
            rpc,
            handed_back: back.is_some(),
            held: (before.0, after.0),
            live: (before.1, after.1),
            notes: (before.2, after.2),
        });
        if let Some(back) = back {
            assert_eq!(
                (back.account(), back.rpc()),
                (account, rpc),
                "handed back whole"
            );
            self.unsubmitted(back.into_command());
        }
    }
}

/// What a run left, for the test to read.
struct Played {
    link: Rc<RefCell<Link>>,
    script: Rc<RefCell<Script>>,
    venue: Shared,
    /// The ladder commands the host handed back ([`ShardHost::unsubmitted`]).
    unsubmitted: u64,
}

impl Played {
    /// Our order named `name`.
    fn cid(&self, name: &str) -> ClientOrderId {
        self.script.borrow().cid(name)
    }

    /// The request id of `what`.
    fn rpc(&self, what: &str) -> RpcId {
        self.script.borrow().rpc(what)
    }

    /// The registry's state of our order `name`.
    fn state(&self, name: &str) -> OrdState {
        let link = self.link.borrow();
        link.registry().get(self.cid(name)).unwrap().state()
    }

    /// The orders of ours the link holds live on `INST_A`, by name.
    fn live(&self) -> Vec<&'static str> {
        let script = self.script.borrow();
        let live = self.link.borrow().live_on(INST_A);
        live.into_iter().map(|cid| script.name(cid)).collect()
    }

    /// The problems the link noted.
    fn problems(&self) -> Vec<String> {
        let link = self.link.borrow();
        let problems = link.notes().iter().filter_map(|n| match n {
            Note::Problem(what) => Some(what.clone()),
            _ => None,
        });
        problems.collect()
    }

    /// Checks that `what`, request `rpc`, was reported sent and answered as ours, accepted.
    fn routed(&self, what: &str) {
        let rpc = self.rpc(what);
        let link = self.link.borrow();
        let notes = link.notes();
        let sent = |n: &Note| matches!(n, Note::Submitted { rpc: r, sent: Ok(()) } if *r == rpc);
        assert!(notes.iter().any(sent), "{what} reported sent");
        let ours = |n: &Note| matches!(n, Note::Outcome { rpc: r, ours: true, .. } if *r == rpc);
        assert!(notes.iter().any(ours), "{what} answered as ours");
        let outcome = link.outcome_of(rpc);
        assert!(
            matches!(outcome, Some(SubmitOutcome::Accepted { .. })),
            "{what}: {outcome:?}"
        );
    }

    /// The places and cancels the venue read, in order, by what they were.
    fn read(&self) -> Vec<String> {
        let script = self.script.borrow();
        let named = |rpc: RpcId| {
            let handed = script
                .handed
                .iter()
                .find(|h| h.rpc == rpc)
                .map(|h| h.what.clone());
            let direct = || {
                script
                    .direct
                    .iter()
                    .find(|(_, r)| *r == rpc)
                    .map(|d| d.0.clone())
            };
            let protective = || (script.protective == Some(rpc)).then(|| "protective".to_owned());
            handed.or_else(direct).or_else(protective).unwrap()
        };
        let read = lock(&self.venue).read.clone();
        read.into_iter().map(|(_, rpc)| named(rpc)).collect()
    }

    /// The requests the session reported that the consumer named, in order, by what they were.
    fn reported(&self) -> Vec<String> {
        let script = self.script.borrow();
        let named = |rpc: &RpcId| {
            let handed = script
                .handed
                .iter()
                .find(|h| h.rpc == *rpc)
                .map(|h| h.what.clone());
            let direct = || {
                script
                    .direct
                    .iter()
                    .find(|(_, r)| r == rpc)
                    .map(|d| d.0.clone())
            };
            let protective = || (script.protective == Some(*rpc)).then(|| "protective".to_owned());
            handed.or_else(direct).or_else(protective)
        };
        script.reported.iter().filter_map(named).collect()
    }
}

/// Lets the session, the host and the stub run, the paused clock unmoved, until `done` holds;
/// the test fails, naming `what`, once the watchdog's wall-clock time has passed.
#[expect(
    clippy::disallowed_methods,
    reason = "the test's watchdog reads the wall clock; nothing the link times does"
)]
async fn until(what: &str, done: impl Fn() -> bool) {
    let give_up = std::time::Instant::now() + WATCHDOG;
    while !done() {
        assert!(std::time::Instant::now() < give_up, "never {what}");
        tokio::task::yield_now().await;
    }
}

/// Runs `plan` against the toy's order entry and the stub serving the test's venue, the toy's
/// session the one member of a shard host, on a paused runtime nothing moves but the test: once
/// the venue has read two places and acknowledged the first, the clock moves on [`LATER`] and
/// the venue acknowledges the second; once pass 3's commands have been handed over, the
/// member's control is dropped, so its run ends and the host takes back what waits.
fn play(plan: Plan) -> Played {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let dir = Dir::new();
    rt.block_on(async {
        // A blocked thread keeps the paused clock from moving on its own.
        let (thaw, frozen) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || frozen.recv());
        let clock = IngestClock::new();
        let venue: Shared = Arc::default();
        lock(&venue).hold_cancels = plan == Plan::Exit;
        let served = Arc::clone(&venue);
        let (script, pusher) = WsScript::serving(move |_conn| {
            let venue = Arc::clone(&served);
            Responder::new(move |frame| respond(&venue, frame))
        });
        let server = StubServer::start(script, HttpRouter::new()).await.unwrap();
        let caps = OrderCaps {
            batch_cancel: order_caps().batch_cancel.filter(|_| plan != Plan::Exit),
            ..order_caps()
        };
        let link = Rc::new(RefCell::new(link_over(registry("test-acct"), caps)));
        let script = Rc::new(RefCell::new(Script::default()));
        let shared_orders = Rc::new(RefCell::new(None));
        let handler = Handler {
            inner: LinkHandler {
                link: Rc::clone(&link),
                wake: Box::new(|| {}),
            },
            plan,
            orders: Rc::clone(&shared_orders),
            script: Rc::clone(&script),
        };
        let rpc_ids = RpcIds::default();
        let url = server.ws_url("/exec");
        let (mut member, control) = session(&url, &clock, rpc_ids.clone(), ACCT, handler);
        *shared_orders.borrow_mut() = Some(member.orders());
        // The ladder run leaves the link unattached, so the clock it times its sends on is the
        // one `Link::host_submitted` takes. The Exit run attaches it to a session that has ended,
        // so a cancel counts in flight only by the session the host submitted it to.
        let attached = match plan {
            Plan::Ladder => None,
            Plan::Direct | Plan::Kill => Some(member.orders()),
            Plan::Exit => {
                let idle = |_: Envelope<ExecEvent>| {};
                let (ended, _) = session(&url, &clock, RpcIds::default(), ACCT, idle);
                Some(ended.orders())
            }
        };
        if let Some(orders) = attached {
            assert_eq!(orders.ended(), plan == Plan::Exit);
            link.borrow_mut().attach(orders, ACCT);
        }
        // A session for the link's account on the member's clock and request ids, and one for
        // another account with ids of its own, neither ever run. The other account's first id
        // is 2, the id of place A, which the member's cancel-on-disconnect arm follows: request
        // ids are unique only per account (decision 0057), so the link must keep that account's
        // request apart from A's.
        let (unrun, _unrun_control) =
            session(&url, &clock, rpc_ids, ACCT, |_: Envelope<ExecEvent>| {});
        let (other, _other_control) = session(
            &url,
            &clock,
            RpcIds::after(RpcId(1)),
            OTHER,
            |_: Envelope<ExecEvent>| {},
        );
        let mut other_reg = registry("test-acct-other");
        let flat = ResyncSnapshot {
            watermark: WallNs(1_000),
            requested_at: MonoNs(0),
            orders: Vec::new(),
            positions: vec![(INST_A, SignedLots(0))],
        };
        let key = OrderKey {
            venue: None,
            ingest: 1,
        };
        other_reg
            .resync(&ladder_config(), &order_caps(), &flat, key)
            .unwrap();
        start(&mut other_reg, &dir.0, "test-acct-other");
        let ours = NamespaceLease::acquire(&dir.0, ACCT, OWN_NS).unwrap();
        let theirs = NamespaceLease::acquire(&dir.0, OTHER, OWN_NS).unwrap();
        let mut decide = Consumer {
            plan,
            step: 0,
            link: Rc::clone(&link),
            script: Rc::clone(&script),
            orders: member.orders(),
            unrun: unrun.orders(),
            other: Other {
                reg: other_reg,
                orders: other.orders(),
                // From a later floor, so no client id of theirs is one of ours.
                mint: CidMint::new(theirs, order_caps().client_id, 0, 0, WallNs(2_000_000_000)),
            },
            mint: CidMint::new(ours, order_caps().client_id, 0, 0, WallNs(1_000_000_000)),
            dir: dir.0.clone(),
        };
        let mut host = ShardHost::new(clock.clone());
        let driven = drive(plan, &link, &script, &venue, &pusher, control);
        let members = vec![Member::exec(&mut member)];
        let (ran, ()) = tokio::join!(host.run(members, &mut decide), driven);
        drop(thaw);
        ran.unwrap();
        assert!(server.failures().is_empty(), "{:?}", server.failures());
        Played {
            link,
            script,
            venue,
            unsubmitted: host.unsubmitted(),
        }
    })
}

/// What the test does while the host runs ([`play`]). In the Exit plan, once the venue read pass
/// 2's two cancels, it shows C still resting, which calls for pass 3, and waits for pass 3's
/// cancel to be read too.
async fn drive(
    plan: Plan,
    link: &Rc<RefCell<Link>>,
    script: &Rc<RefCell<Script>>,
    venue: &Shared,
    pusher: &Pusher,
    control: ExecControl,
) {
    until("two places read, the first acknowledged", || {
        let first = script.borrow().cids.first().map(|(_, cid)| *cid);
        let open = |cid| link.borrow().registry().get(cid).map(|r| r.state());
        lock(venue).held.is_some() && first.and_then(open) == Some(OrdState::Open)
    })
    .await;
    tokio::time::advance(LATER).await;
    let ack = lock(venue).held.take().unwrap();
    pusher.push(0, Frame::Text(ack)).await.unwrap();
    let cancels = || {
        let venue = lock(venue);
        let read = venue.read.iter().filter(|(kind, _)| *kind == "cancel");
        read.count()
    };
    if plan == Plan::Exit {
        until("pass 2's cancels read", || cancels() == 2).await;
        let shown = {
            let mut v = lock(venue);
            v.seq += 1;
            let c = &v.orders[2];
            format!(
                "order|cid={}|vid={}|sym={SYMBOL_A}|side={}|st=open|cum=0|px=99|qty={}|po=1|ro=0|\
                 seq={}",
                c.cid, c.vid, c.side, c.qty, v.seq
            )
        };
        pusher.push(0, Frame::Text(shown)).await.unwrap();
        until("pass 3's cancel read", || cancels() == 3).await;
    }
    until("pass 3's commands handed over", || {
        let script = script.borrow();
        script.tail.is_some_and(|n| script.handed.len() >= n)
    })
    .await;
    drop(control);
}

/// A place and a cancel through the shard host's ladder are recorded under the request ids the
/// host hands over, as `Link::submit` records its own: their outcomes routed as ours, the
/// place's send time taken at the session's report on its clock, the place among `live_on`'s
/// orders, and the cancel covering its order. The protective cancel the handler sends as the
/// session reports the place goes out right after it, before the ladder's cancel (0002). A
/// place of ours the run's end takes back from a session that never ran is undone: no longer
/// held, not live, and ended not sent (0152).
#[test]
fn a_ladder_place_and_cancel_are_recorded_as_link_submit_records_its_own() {
    let played = play(Plan::Ladder);
    let script = played.script.borrow();
    for what in ["place A", "place B", "place C", "cancel A", "place F"] {
        let handed = script.handed(what);
        assert_eq!(handed.result, Ok(true), "{what}");
        assert_eq!(handed.account, ACCT, "{what}");
    }
    let what: Vec<&str> = script.handed.iter().map(|h| h.what.as_str()).collect();
    assert_eq!(
        what,
        ["place A", "place B", "place C", "cancel A", "place F"]
    );
    // The link, attached to no session, took its clock from the session the host submitted A
    // through (0155 item 3): F's session shares it, so nothing is noted.
    assert_eq!(script.handed("place A").clock, (false, true));
    assert_eq!(script.handed("place F").clock, (true, true));

    // Outcomes routed as ours, each reported sent: the places and the cancel the ladder took,
    // and the protective cancel sent through `Link::submit`.
    drop(script);
    for what in ["place A", "place B", "place C", "cancel A"] {
        played.routed(what);
    }
    let protective = played.script.borrow().protective.unwrap();
    assert!(matches!(
        played.link.borrow().outcome_of(protective),
        Some(SubmitOutcome::Accepted { .. })
    ));
    assert_eq!(played.link.borrow().sent_counts(), (3, 2));

    // C's send time is the session's now as it reported C, LATER after A's.
    let script = played.script.borrow();
    let ((mono, wall), after, live_at_c) = script.at_c.clone().unwrap();
    let link = played.link.borrow();
    let sent = |name| link.registry().get(script.cid(name)).unwrap().sent_at();
    let (sent_mono, sent_wall) = sent("C").unwrap();
    assert_eq!(
        sent_mono, mono,
        "the send time is the session's now as it reports"
    );
    assert!(
        wall <= sent_wall && sent_wall <= after,
        "and so is its wall time"
    );
    // Its placement nonce, from the send receipt, as for a place `Link::submit` sends.
    for name in ["A", "B", "C"] {
        let nonce = link
            .registry()
            .get(script.cid(name))
            .unwrap()
            .placement_nonce();
        assert!(nonce.is_some(), "{name}'s placement nonce recorded");
    }
    let a_mono = sent("A").unwrap().0;
    let later = u64::try_from(LATER.as_nanos()).unwrap();
    assert!(
        sent_mono.0 >= a_mono.0 + later,
        "{sent_mono:?} after {a_mono:?}"
    );

    // `live_on`: A, B and C as C was reported, in the order learnt; C alone once the cancels
    // ended A and B and F was taken back.
    let names = |cids: &[ClientOrderId]| -> Vec<&str> {
        cids.iter().map(|cid| script.name(*cid)).collect()
    };
    assert_eq!(names(&live_at_c), ["A", "B", "C"]);
    drop(link);
    drop(script);
    assert_eq!(played.live(), ["C"]);
    let link = played.link.borrow();
    assert!(link.is_cancel_on(played.rpc("cancel A"), INST_A));
    assert!(link.is_cancel_on(protective, INST_A));
    assert!(
        !link.cancels_not_ours_seen(),
        "the ladder's cancel covered A"
    );
    drop(link);
    assert_eq!(played.problems(), Vec::<String>::new());

    // The bound: the protective cancel went out right after C, ahead of the ladder's cancel.
    assert_eq!(
        played.read(),
        ["place A", "place B", "place C", "protective", "cancel A"]
    );
    // The session reported them in that order; F, taken back, it never reported.
    assert_eq!(
        played.reported(),
        ["place A", "place B", "place C", "protective", "cancel A"]
    );

    // F, handed over for a session that never ran: recorded, then undone when taken back.
    let script = played.script.borrow();
    let f = script.handed("place F");
    assert_eq!(f.held.1, f.held.0 + 1, "F's request held");
    assert_eq!(names_of(&script, &f.live.1), ["C", "F"]);
    let [withdrew] = &script.withdrawn[..] else {
        panic!("{:?}", script.withdrawn);
    };
    assert_eq!((withdrew.account, withdrew.rpc), (ACCT, f.rpc));
    assert!(!withdrew.handed_back, "F is the link's, undone");
    assert_eq!(
        withdrew.held,
        (f.held.1, f.held.0),
        "F's request no longer held"
    );
    assert_eq!(names_of(&script, &withdrew.live.1), ["C"]);
    assert_eq!(script.unsubmitted, 0);
    drop(script);
    assert_eq!(
        played.state("F"),
        OrdState::Terminal(TerminalKind::NotSent(NotSentReason::StaleAuthorization))
    );
    assert_eq!(played.link.borrow().outcome_of(played.rpc("place F")), None);
    assert_eq!(played.unsubmitted, 1);
    assert_eq!(played.problems(), Vec::<String>::new());
}

/// The names of `cids`.
fn names_of(script: &Script, cids: &[ClientOrderId]) -> Vec<&'static str> {
    cids.iter().map(|cid| script.name(*cid)).collect()
}

/// The same place and cancel sent through `Link::submit` from the decide pass, the ladder
/// empty, are recorded alike, but go out in one turn, so the protective cancel waits behind
/// both (0155's trade-off). A control command the host submits and another account's place are
/// left unrecorded, and taking back the other account's place changes nothing in the link.
#[test]
fn sent_through_link_submit_they_are_recorded_alike_but_the_protective_cancel_waits_behind_both() {
    let played = play(Plan::Direct);
    for what in ["place A", "place B", "place C", "cancel A"] {
        played.routed(what);
    }
    let protective = played.script.borrow().protective.unwrap();
    assert!(matches!(
        played.link.borrow().outcome_of(protective),
        Some(SubmitOutcome::Accepted { .. })
    ));
    assert_eq!(played.link.borrow().sent_counts(), (3, 2));

    let script = played.script.borrow();
    let ((mono, wall), after, live_at_c) = script.at_c.clone().unwrap();
    let link = played.link.borrow();
    let (sent_mono, sent_wall) = link
        .registry()
        .get(script.cid("C"))
        .unwrap()
        .sent_at()
        .unwrap();
    assert_eq!(sent_mono, mono);
    assert!(wall <= sent_wall && sent_wall <= after);
    assert_eq!(names_of(&script, &live_at_c), ["A", "B", "C"]);
    assert!(link.is_cancel_on(script.rpc("cancel A"), INST_A));
    assert!(link.is_cancel_on(protective, INST_A));
    assert!(!link.cancels_not_ours_seen());
    drop(link);
    drop(script);
    assert_eq!(played.live(), ["C"]);

    // 0155's cost: C and the cancel of A went in one turn, the protective cancel after both.
    assert_eq!(
        played.read(),
        ["place A", "place B", "place C", "cancel A", "protective"]
    );
    // The session reported them in that order, then the dead-man refresh, not sent.
    let reported = ["place A", "place B", "place C", "cancel A", "protective"];
    assert_eq!(
        played.reported(),
        [&reported[..], &["dead-man refresh"]].concat()
    );

    // The control command and the other account's place: handed over, left unrecorded.
    let script = played.script.borrow();
    for what in ["dead-man refresh", "place other"] {
        let handed = script.handed(what);
        assert_eq!(handed.result, Ok(false), "{what}");
        assert_eq!(handed.held.0, handed.held.1, "{what}");
        assert_eq!(handed.live.0, handed.live.1, "{what}");
    }
    assert_eq!(script.handed("dead-man refresh").account, ACCT);
    let other = script.handed("place other");
    assert_eq!(other.account, OTHER);
    assert_eq!(
        other.rpc,
        script.rpc("place A"),
        "the other account's request has the id of place A, which the link still holds"
    );
    // Taken back, it changes nothing in the link.
    let [withdrew] = &script.withdrawn[..] else {
        panic!("{:?}", script.withdrawn);
    };
    assert_eq!((withdrew.account, withdrew.rpc), (OTHER, other.rpc));
    assert!(withdrew.handed_back, "another account's, handed back whole");
    assert_eq!(script.unsubmitted, 1, "and passed on to `unsubmitted`");
    assert_eq!(withdrew.held.0, withdrew.held.1);
    assert_eq!(withdrew.live.0, withdrew.live.1);
    assert_eq!(withdrew.notes.0, withdrew.notes.1);
    // The dead-man refresh the member took was reported not sent: the toy has none.
    let refresh = script.handed("dead-man refresh").rpc;
    drop(script);
    let link = played.link.borrow();
    let unsupported = |n: &Note| {
        matches!(
            n,
            Note::Submitted { rpc, sent: Err(NotSentReason::Unsupported) } if *rpc == refresh
        )
    };
    assert!(link.notes().iter().any(unsupported));
    assert_eq!(link.outcome_of(refresh), None, "not the link's request");
    drop(link);
    // A's request, of the same id as the other account's place taken back, is still held.
    played.routed("place A");
    assert_eq!(played.unsubmitted, 1);
    assert_eq!(played.problems(), Vec::<String>::new());
}

/// A ladder place the session reports not sent, a handler having turned on the kill switch at
/// the report of the place before it, ends not sent in the registry and leaves `live_on`: the
/// session re-checks it at its encode (0060), and the link records the report. A control
/// command taken back from a session of the link's account that never ran changes nothing.
#[test]
fn a_ladder_place_reported_not_sent_after_a_kill_switch_ends_not_sent() {
    let played = play(Plan::Kill);
    let script = played.script.borrow();
    for what in ["place A", "place B", "place D", "place E"] {
        assert_eq!(script.handed(what).result, Ok(true), "{what}");
    }
    let e = script.handed("place E").rpc;
    drop(script);
    for what in ["place A", "place B", "place D"] {
        played.routed(what);
    }
    let link = played.link.borrow();
    let stale = Err(NotSentReason::StaleAuthorization);
    let unsent =
        |n: &Note| matches!(n, Note::Submitted { rpc, sent } if *rpc == e && *sent == stale);
    assert!(link.notes().iter().any(unsent));
    assert_eq!(
        link.outcome_of(e),
        Some(SubmitOutcome::NotSent(NotSentReason::StaleAuthorization))
    );
    assert_eq!(link.sent_counts(), (3, 0));
    drop(link);
    assert_eq!(
        played.state("E"),
        OrdState::Terminal(TerminalKind::NotSent(NotSentReason::StaleAuthorization))
    );
    assert_eq!(played.live(), ["A", "B", "D"]);
    // Only the places the venue read went out.
    assert_eq!(played.read(), ["place A", "place B", "place D"]);

    // The control command for the session that never ran: unrecorded, and taken back with
    // nothing to undo.
    let script = played.script.borrow();
    let refresh = script.handed("dead-man refresh");
    assert_eq!((refresh.account, refresh.result.clone()), (ACCT, Ok(false)));
    assert_eq!(refresh.held.0, refresh.held.1);
    let [withdrew] = &script.withdrawn[..] else {
        panic!("{:?}", script.withdrawn);
    };
    assert_eq!((withdrew.account, withdrew.rpc), (ACCT, refresh.rpc));
    assert!(withdrew.handed_back, "a control command, handed back whole");
    assert_eq!(script.unsubmitted, 1, "and passed on to `unsubmitted`");
    assert_eq!(withdrew.held.0, withdrew.held.1);
    assert_eq!(withdrew.live.0, withdrew.live.1);
    assert_eq!(withdrew.notes.0, withdrew.notes.1);
    drop(script);
    assert_eq!(played.unsubmitted, 1);
    assert_eq!(played.problems(), Vec::<String>::new());
}

/// Decision 0172 items 2, 3, 5 and 8 on the shard host: `exit::build_unheld` gives the cancels of
/// the orders Exit refuses but the one in `skip`, and the link counts each in flight from its
/// `host_submitted`, not before. The next pass, the venue having answered neither, leaves both
/// orders out and cancels the third; one cancel goes out for each order.
#[test]
fn the_paths_cancels_go_through_the_ladder_and_are_left_out_while_in_flight() {
    let played = play(Plan::Exit);
    let script = played.script.borrow();
    let cancels = ["cancel A", "cancel B", "cancel C"];
    for what in cancels {
        let handed = script.handed(what);
        assert_eq!(handed.result, Ok(true), "{what}");
        assert_eq!(handed.in_flight, Some((false, true)), "{what}");
    }
    let [first, second] = &script.exits[..] else {
        panic!("{:?}", script.exits)
    };
    for built in [first, second] {
        let refused: Vec<ClientOrderId> = built.refused.iter().map(|j| j.cid).collect();
        assert_eq!(names_of(&script, &refused), ["A", "B", "C"]);
        assert!(built.placed && built.failed.is_none(), "{built:?}");
        let others = [&built.unsent, &built.unnamed, &built.held];
        assert!(others.iter().all(|list| list.is_empty()), "{built:?}");
    }
    let left = |built: &ExitBuild| {
        let names = |cids| names_of(&script, cids);
        (names(&built.in_flight), names(&built.skipped))
    };
    assert_eq!(left(first), (vec![], vec!["C"]));
    assert_eq!(left(second), (vec!["A", "B"], vec![]));
    drop(script);
    let read = played.read();
    assert_eq!(read[..3], ["place A", "place B", "place C"]);
    assert_eq!(read[3..], cancels);
    assert_eq!(played.problems(), Vec::<String>::new());
    assert_eq!(played.unsubmitted, 0);
}
