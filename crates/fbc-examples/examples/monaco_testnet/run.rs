//! monaco_testnet's run: the steps in order, then Stop, whatever came before it, then the files.
//!
//! **Sessions.** The order-entry session is fbc-runtime's `ExecSession` on the adapter's codec,
//! its events routed into an fbc-oms registry by fbc-live's [`Link`]. Dropping its run drops its
//! socket with no close frame and stops its timer's refreshes, as when a process dies; opening
//! again is a new session, on the same link and registry (`reconnect`, the timer steps) or on
//! fresh ones that know nothing (`restart`).
//!
//! **Orders.** Every order goes through an fbc-oms authorization under both caps and is minted
//! under the namespace lease. One never answered is never sent again (decision 0005): the step
//! fails and the run Stops.
//!
//! **Doubt.** Monaco's lists may lag, so an order missing from one is never taken for an ended
//! one. An order is over when its own events, or its row read by its id, say so. For one whose id
//! was never learnt, the run waits until the timer's time has passed and only then believes a list
//! that does not show it.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use fbc_core::{
    Channel, CidMint, ClientOrderId, ConnState, HttpTag, InstrumentSpec, Lots, MarketLease,
    Namespace, NamespaceLease, NewOrder, OrderCaps, OrderKind, RejectKind, RpcId, Secrets, Side,
    SignedLots, SpecTable, SubmitOutcome, Ticks, Tif, TrafficClass, VenueConfig, VenueFactory,
    WallNs, encode_cid,
};
use fbc_journal::{
    JournalSink, JournalWriter, NonceSourceId, Record, RecordRef, Recorded, RedactionKey,
    SinkConfig, journal_queue,
};
use fbc_live::sweep::{RateHold, Sweep, SweepEnd, SweepState};
use fbc_oms::{
    CancelChoice, CodProbeRun, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig,
    MarketCapsConfig, OrdState, OrderRecord, PermittedCommand, PreTradeCaps, Registry,
    TerminalKind, TestnetRun,
};
use fbc_runtime::{
    Connector, DeadManAuthority, DeadManSettings, DrainBound, ExecControl, ExecOrders, ExecSession,
    ExecSessionConfig, HttpKeep, InFlight, IngestClock, Journal, Liveness, RateLimiter,
    ReconnectPacing, ReservedBound, ResyncDeadline, RpcIds, SafetyReserve, WriteStall,
};
use fbc_venue_monaco::Monaco;
use fbc_venue_monaco::auth::{REFRESH_LEAD, SIGN_IN_WAIT};
use fbc_venue_monaco::exec::{
    KEY_EXEC_MODE, KEY_LEVERAGE, KEY_MARGIN_MODE, KEY_RECHECK_WAIT, MODE_ORDERS,
    MODE_PRODUCTION_PROBE,
};
use rust_decimal::prelude::ToPrimitive;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::args::Options;
use crate::auth_monaco::{self, ChallengeText, Reader};
use crate::link::{Link, LinkHandler, Note, shown};
use crate::monaco;
use crate::reads::{Market, Stands, Touch, Watch, code};
use crate::report::{Came, Report};
use crate::testnet::{ACCT, Counting, HighWater, INST, Lines, Out, latest_resync, wall_now};
use crate::testnet::{cap_lots, snapshot_max};

/// The venue's label in the lease files.
const VENUE: &str = "MONACO";
/// The status Monaco refuses a write with from a place it does not serve.
const REGION_REFUSED: u16 = 451;
/// The journal's shard number.
const SHARD: u16 = 0;
/// The pause between two reads of a list or an order.
const POLL: Duration = Duration::from_millis(250);
/// The pause between two on-demand resyncs.
const RESYNC_AGAIN: Duration = Duration::from_secs(2);
/// How long Monaco's order snapshot may lag, as the adapter's caps declare it.
const SNAPSHOT_LAG: Duration = Duration::from_secs(10);
/// The wait before a failed read of the order book is made again.
const READ_AGAIN: Duration = Duration::from_millis(500);
/// How long a socket just opened is listened to for what Monaco replays.
const REPLAY: Duration = Duration::from_secs(2);
/// The wait between two sign-ins, and before a refresh is tried again.
const SIGN_IN_AGAIN: Duration = Duration::from_secs(2);
/// How far through the far touch the post-only that would cross is priced: far enough that a
/// quote moved away while it is under way still leaves it crossing.
const CROSS_BPS: u32 = 25;
/// How many IOCs the flatten may take.
const FLATTENS: u32 = 3;
/// A reader's session with less than this left is refreshed before it is read with.
const RENEW: Duration = Duration::from_secs(60);

/// What the environment holds, by name.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// How the run ended.
#[derive(Debug)]
pub struct Outcome {
    /// Whether every step ran and ended well.
    pub ok: bool,
    /// Where the report is (the tests read it; the program prints it).
    #[allow(dead_code)]
    pub report: PathBuf,
}

/// Why the steps end before their last.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Halt {
    /// The owner, or the time `--duration-s` gives.
    Asked(String),
    /// The step failed in a way the next cannot start from.
    Broken(String),
}

impl From<String> for Halt {
    fn from(why: String) -> Halt {
        Halt::Broken(why)
    }
}

impl From<&str> for Halt {
    fn from(why: &str) -> Halt {
        Halt::Broken(why.to_owned())
    }
}

type Did<T = ()> = Result<T, Halt>;

/// When the timer was set, as the journal is offered each request that sets it.
#[derive(Clone, Copy, Debug, Default)]
struct Timer {
    /// When the latest request that sets it was made.
    set: Option<Instant>,
    /// That request, until it is answered.
    waiting: Option<HttpTag>,
    /// Whether the latest one answered was accepted.
    accepted: bool,
    /// How many were accepted.
    count: u32,
    /// Whether Monaco refused a request of the session's for where it came from.
    region: bool,
}

/// The run's journal sink, which notes when the timer is set and passes every record on.
struct TimerSink<S> {
    inner: S,
    timer: Rc<Cell<Timer>>,
    wake: Rc<Notify>,
}

impl<S> TimerSink<S> {
    fn note(&self, record: RecordRef<'_>) {
        let mut timer = self.timer.get();
        let answered = |timer: &mut Timer, tag: HttpTag, ok: bool| {
            if timer.waiting == Some(tag) {
                timer.waiting = None;
                timer.accepted = ok;
                timer.count += u32::from(ok);
            }
        };
        match record {
            RecordRef::HttpRequest { tag, req, .. }
                if req.url.as_str().ends_with("/orders/cancel-all-after") =>
            {
                timer.set = Some(Instant::now());
                timer.waiting = Some(tag);
            }
            RecordRef::HttpResult { tag, result, .. } => {
                let status = result.ok().map(|r| r.status);
                timer.region |= status == Some(REGION_REFUSED);
                answered(&mut timer, tag, status == Some(200));
            }
            RecordRef::Owned(Record::HttpResult { tag, result, .. }) => {
                let status = result.as_ref().ok().map(|r| r.status);
                timer.region |= status == Some(REGION_REFUSED);
                answered(&mut timer, *tag, status == Some(200));
            }
            _ => return,
        }
        self.timer.set(timer);
        self.wake.notify_waiters();
    }
}

impl<S: JournalSink> JournalSink for TimerSink<S> {
    fn record(&mut self, class: TrafficClass, now: WallNs, record: &Record) -> Recorded {
        self.note(RecordRef::Owned(record));
        self.inner.record(class, now, record)
    }

    fn record_ref(&mut self, class: TrafficClass, now: WallNs, record: RecordRef<'_>) -> Recorded {
        self.note(record);
        self.inner.record_ref(class, now, record)
    }

    fn omit(&mut self, class: TrafficClass, now: WallNs) -> Recorded {
        self.inner.omit(class, now)
    }

    fn open_gap(&self) -> Option<u64> {
        self.inner.open_gap()
    }
}

/// An open order-entry session.
struct Live {
    orders: ExecOrders,
    control: ExecControl,
    task: tokio::task::JoinHandle<()>,
    /// Whether it has authenticated, resynced and had its timer accepted: it can cancel.
    up: bool,
    /// Why its run ended, once it did.
    ended: Rc<RefCell<Option<String>>>,
}

/// An order placed and answered.
struct Placed {
    cid: ClientOrderId,
    /// Its id, once Monaco gave it.
    vid: Option<String>,
    outcome: SubmitOutcome,
    took: Duration,
}

/// Runs the program: refusals first, before anything connects, then the steps, Stop and the
/// files. An error is a refusal before any order was sent.
pub async fn run(
    opts: &Options,
    lookup: Lookup<'_>,
    out: Out,
    interrupt: impl Future<Output = ()> + 'static,
) -> Result<Outcome, String> {
    let steps = async {
        let mut run = Run::prepare(opts, lookup, out).await?;
        let (asked, wake) = (Rc::clone(&run.asked), Rc::clone(&run.wake));
        let duration = opts.duration;
        let watching = tokio::task::spawn_local(async move {
            let why = tokio::select! {
                _ = interrupt => "Ctrl-C",
                _ = tokio::time::sleep(duration) => "--duration-s has passed",
            };
            *asked.borrow_mut() = Some(why.to_owned());
            wake.notify_waiters();
        });
        run.steps().await;
        run.stop().await;
        run.key_again().await;
        watching.abort();
        run.finish()
    };
    tokio::task::LocalSet::new().run_until(steps).await
}

struct Run<'a> {
    opts: &'a Options,
    lookup: Lookup<'a>,
    report: Report,
    cfg: VenueConfig,
    order_caps: OrderCaps,
    spec: InstrumentSpec,
    /// The size of every order.
    qty: Lots,
    caps: MarketCapsConfig,
    keys: LeaseKeys,
    connector: Connector,
    limiter: RateLimiter,
    clock: IngestClock,
    rpc_ids: RpcIds,
    journal: Option<Journal>,
    writing: Option<fbc_journal::WriterThread>,
    timer: Rc<Cell<Timer>>,
    reader: Reader,
    ns_lease: Option<NamespaceLease>,
    persisted: u64,
    hwm: HighWater,
    mint: Option<CidMint>,
    /// Woken by everything a wait may wait for.
    wake: Rc<Notify>,
    /// Why the owner or the clock asked for Stop.
    asked: Rc<RefCell<Option<String>>>,
    /// Whether the waits go on when asked to Stop: at Stop, and while a position is held.
    steady: bool,
    /// Whether Stop has begun.
    stopping: bool,
    link: Rc<RefCell<Link>>,
    /// The far touch last read, which the caps are judged at.
    mark: Ticks,
    live: Option<Live>,
    /// How many sessions were opened.
    opened: u16,
    /// The orders placed on the current link.
    placed: Vec<ClientOrderId>,
    /// Our orders' client ids and ids, as Monaco writes them, for the reads to tell ours.
    cids: BTreeSet<String>,
    vids: BTreeSet<String>,
    /// Those of `vids` read ended by their id, and what each filled, in lots: more than zero
    /// bought.
    over: BTreeMap<String, i64>,
    /// How many things the links already forgotten could not read or place.
    noted: usize,
    /// What the orders of links already forgotten filled.
    filled_before: Lots,
    /// The orders sent whose end or id is not known: their absence from a list says nothing.
    doubt: bool,
    /// The order resting that a restart forgot, until a reading shows it.
    sought: Option<ClientOrderId>,
    /// When the last thing the lists must show was answered, for [`Run::compare`] to time from.
    since: Option<Instant>,
    /// Orders of the run read ended while no session was open to tell the registry.
    gone: BTreeSet<String>,
    /// The link forgotten, kept for the market's lease its registry holds until the next session
    /// takes it.
    former: Option<Rc<RefCell<Link>>>,
    /// The order the owner placed by hand.
    by_hand: Option<String>,
}

fn ms(of: Duration) -> String {
    format!("{}ms", of.as_millis())
}

/// This run's journal key: 32 bytes from the operating system's random source, never written.
fn run_key() -> Result<Vec<u8>, String> {
    use std::io::Read as _;
    let mut key = vec![0u8; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut key))
        .map_err(|e| format!("no journal key from /dev/urandom: {e}"))?;
    Ok(key)
}

/// `px` moved by `bps` of itself, up or down.
fn moved(px: Ticks, bps: u32, up: bool) -> Ticks {
    let by = px.0 / 10_000 * i64::from(bps) + px.0 % 10_000 * i64::from(bps) / 10_000;
    Ticks(if up { px.0 + by } else { px.0 - by })
}

impl<'a> Run<'a> {
    /// Checks what can be checked, reads the pair and the touch, and builds what the run keeps.
    async fn prepare(opts: &'a Options, lookup: Lookup<'a>, out: Out) -> Result<Run<'a>, String> {
        // The origins first: with order entry on, the adapter's caps refuse any origin but the
        // mode's own or a loopback one, naming its key. Nothing has connected.
        let mut cfg = monaco::config(&opts.pair());
        auth_monaco::account(lookup, &mut cfg)?;
        let mode = if opts.production {
            MODE_PRODUCTION_PROBE
        } else {
            MODE_ORDERS
        };
        for (key, value) in [
            (KEY_EXEC_MODE, mode.to_owned()),
            (KEY_RECHECK_WAIT, ms(Duration::from_secs(1))),
            (KEY_LEVERAGE, opts.leverage.clone()),
            (KEY_MARGIN_MODE, opts.margin_mode.clone()),
            (fbc_venue_monaco::KEY_REST_TIMEOUT, ms(opts.rest_timeout())),
            (SIGN_IN_WAIT, ms(SIGN_IN_AGAIN)),
            (REFRESH_LEAD, ms(Duration::from_secs(120))),
        ] {
            cfg.insert(key, &value);
        }
        let caps = Monaco.caps(&cfg).map_err(|e| e.to_string())?;
        let exec = caps.exec.as_ref().ok_or("the adapter declares no orders")?;
        let order_caps = exec.order.clone();
        // The secrets are read before anything is written or connects.
        let creds = auth_monaco::secrets(lookup)?;

        let dir = &opts.evidence_dir;
        fs::create_dir(dir).map_err(|e| format!("--evidence-dir: {e}"))?;
        fs::create_dir_all(&opts.lease_dir).map_err(|e| format!("--lease-dir: {e}"))?;
        let ns = Namespace::new(opts.namespace);
        let ns_lease = NamespaceLease::acquire(&opts.lease_dir, ACCT, ns)
            .map_err(|e| format!("the client-id namespace's lease is held (another run?): {e}"))?;
        let hwm = HighWater::at(&opts.lease_dir, ns);
        let persisted = hwm.read()?;

        let report = Report::new(Lines {
            out,
            t0: std::time::Instant::now(),
        });
        let what = whose(opts);
        if opts.production {
            report.line(format_args!("PRODUCTION {what}: {}", opts.symbol));
            // On the terminal alone, never in the report (decision 0113).
            report.line(format_args!(
                "CAPS yours, in REAL MONEY: at most {} USD resting a side and {} USD held",
                opts.resting_cap_usd, opts.inventory_cap_usd
            ));
        } else {
            report.line(format_args!("TESTNET {what}: {}", opts.symbol));
        }
        report.line(format_args!("{}", warning(opts)));

        let connector = Connector::new(opts.proxy.clone());
        let limits = caps.exec_limits.as_deref().unwrap_or(&caps.limits);
        let reserve = SafetyReserve::percent(10).expect("a valid reserve");
        let limiter = RateLimiter::new(limits, reserve).map_err(|e| format!("{e:?}"))?;
        // The timer's length bounds an order's request, not this list's.
        let mut listing = cfg.clone();
        let within = opts.rest_timeout().max(Duration::from_secs(5));
        listing.insert(fbc_venue_monaco::KEY_REST_TIMEOUT, &ms(within));
        let factory = (&Monaco as &dyn VenueFactory, &listing, &caps);
        let spec = monaco::read_pair(factory, &opts.pair(), INST, &connector, &limiter).await?;

        let size = opts.size.checked_div(spec.size_step.get());
        let size = size.filter(|lots| lots.is_integer());
        let size = size.and_then(|lots| lots.to_i64()).and_then(Lots::new);
        let qty = size.ok_or("--size: not a whole number of the pair's size steps")?;
        if qty < spec.min_size || spec.max_order_size.is_some_and(|max| qty > max) {
            return Err("--size: outside the smallest and largest order of the pair".to_owned());
        }
        if opts.production && qty != spec.min_size {
            return Err(
                "--size: with --production, only the pair's smallest order (decision 0193)"
                    .to_owned(),
            );
        }

        // The reader's own refresh falls due as soon as the cycle lets it, so that the run sees
        // one accepted.
        let mut reading = cfg.clone();
        reading.insert(REFRESH_LEAD, &ms(Duration::from_secs(365 * 24 * 3_600)));
        let reader = Reader::new(
            &reading,
            creds,
            connector.clone(),
            limiter.clone(),
            &opts.rest_url,
            opts.rest_timeout().max(Duration::from_secs(2)),
        )?;

        let key = Arc::new(RedactionKey::new(&run_key()?).map_err(|e| format!("journal: {e}"))?);
        let bounds = SinkConfig {
            budget_bytes: 64 << 20,
            soft_limit_pct: 90,
        };
        let (sink, drain) =
            journal_queue(bounds, Arc::clone(&key)).map_err(|e| format!("journal: {e}"))?;
        let writer = JournalWriter::create(dir.join("journal"), SHARD, key)
            .map_err(|e| format!("journal: {e}"))?;
        let writing = drain.spawn(writer).map_err(|e| format!("journal: {e}"))?;
        let timer = Rc::new(Cell::new(Timer::default()));
        let wake = Rc::new(Notify::new());
        let journal = Journal::new(Rc::new(RefCell::new(TimerSink {
            inner: sink,
            timer: Rc::clone(&timer),
            wake: Rc::clone(&wake),
        })));

        let keys = LeaseKeys::new(VENUE, account_label(opts), &order_caps)
            .with_market(INST, spec.venue_symbol.clone());
        // Zero caps until the touch is read ([`Run::sign_in`]).
        let caps = MarketCapsConfig {
            inventory: Some(Lots::ZERO),
            resting: Some(Lots::ZERO),
        };
        let link = link(caps, &keys, &order_caps, opts)?;
        Ok(Run {
            opts,
            lookup,
            report,
            cfg,
            order_caps,
            spec,
            qty,
            caps,
            keys,
            connector,
            limiter,
            clock: IngestClock::new(),
            rpc_ids: RpcIds::default(),
            journal: Some(journal),
            writing: Some(writing),
            timer,
            reader,
            ns_lease: Some(ns_lease),
            persisted,
            hwm,
            mint: None,
            wake,
            asked: Rc::default(),
            steady: false,
            stopping: false,
            link,
            mark: Ticks(0),
            live: None,
            opened: 0,
            placed: Vec::new(),
            cids: BTreeSet::new(),
            vids: BTreeSet::new(),
            over: BTreeMap::new(),
            noted: 0,
            filled_before: Lots::ZERO,
            doubt: false,
            sought: None,
            since: None,
            gone: BTreeSet::new(),
            former: None,
            by_hand: None,
        })
    }

    fn market(&self) -> Market<'_> {
        Market {
            reader: &self.reader,
            spec: &self.spec,
        }
    }

    // -- waiting

    /// Why the run was asked to Stop, or that Monaco takes no order from here, unless the waits go
    /// on regardless.
    fn halted(&self) -> Did {
        if self.timer.get().region && !self.steady {
            return Err(
                "Monaco refuses orders from where this runs (451): nothing more is sent \
                        but what Stop needs"
                    .into(),
            );
        }
        match self.asked.borrow().as_ref() {
            Some(why) if !self.steady => Err(Halt::Asked(why.clone())),
            _ => Ok(()),
        }
    }

    /// Waits until `found` finds what it looks for, or `within` passes (`None`). Ends early when
    /// the run is asked to Stop or its session ended by itself.
    async fn wait<T>(
        &self,
        within: Duration,
        mut found: impl FnMut(&mut Link) -> Option<T>,
    ) -> Did<Option<T>> {
        let until = Instant::now() + within;
        loop {
            let woken = self.wake.notified();
            tokio::pin!(woken);
            // Registered before the look, so nothing between the two is missed.
            woken.as_mut().enable();
            if let Some(t) = found(&mut self.link.borrow_mut()) {
                return Ok(Some(t));
            }
            self.halted()?;
            if let Some(why) = self.live.as_ref().and_then(|l| l.ended.borrow().clone()) {
                return Err(Halt::Broken(format!("the session ended by itself: {why}")));
            }
            tokio::select! {
                _ = woken => {}
                _ = tokio::time::sleep_until(until) => return Ok(None),
            }
        }
    }

    /// [`Run::wait`] within `--wait-s`, failing as `what` says.
    async fn need<T>(&self, what: &str, found: impl FnMut(&mut Link) -> Option<T>) -> Did<T> {
        let got = self.wait(self.opts.wait, found).await?;
        got.ok_or_else(|| Halt::Broken(format!("{what} within {} s", self.opts.wait.as_secs())))
    }

    /// Sleeps `within`, ending early when the run is asked to Stop.
    async fn pause(&self, within: Duration) -> Did {
        self.wait(within, |_| None::<()>).await.map(|_| ())
    }

    fn orders(&self) -> Did<&ExecOrders> {
        let live = self.live.as_ref();
        live.map(|l| &l.orders)
            .ok_or_else(|| "no session is open".into())
    }

    fn state(&self, cid: ClientOrderId) -> Option<OrdState> {
        self.link.borrow().registry().get(cid).map(|r| r.state())
    }

    // -- sessions

    /// Opens a session on the current link: signed in, its timer set and its resync applied, the
    /// market seeded and Started. One that does not read flat is not, and the steps end there. At
    /// Stop the session only cancels: nothing is read, seeded or Started first, so nothing of the
    /// kind can keep a cancel back.
    async fn open(&mut self) -> Did {
        self.since = None;
        let from = self.link.borrow().notes().len();
        let began = Instant::now();
        let cfg = self.session_config(auth_monaco::secrets(self.lookup)?);
        self.opened += 1;
        let handler = LinkHandler {
            link: Rc::clone(&self.link),
            wake: Box::new({
                let wake = Rc::clone(&self.wake);
                move || wake.notify_waiters()
            }),
        };
        let (mut session, control) =
            ExecSession::new(cfg, handler).map_err(|e| format!("the session: {e}"))?;
        if let Some(journal) = &self.journal {
            // At the journal's soft limit a Started market goes to Cancel-only (decision 0139).
            let trip = self.link.borrow_mut().reg().cancel_only_trip();
            journal.cancel_only_at_soft_limit(trip);
            session.set_journal(journal.clone());
        }
        let orders = session.orders();
        self.link.borrow_mut().attach(session.orders(), ACCT);
        let ended = Rc::new(RefCell::new(None));
        let task = tokio::task::spawn_local({
            let (ended, wake) = (Rc::clone(&ended), Rc::clone(&self.wake));
            async move {
                let why = match session.run().await {
                    Ok(()) => "it stopped".to_owned(),
                    Err(e) => e.to_string(),
                };
                *ended.borrow_mut() = Some(why);
                wake.notify_waiters();
            }
        });
        self.live = Some(Live {
            orders: orders.clone(),
            control,
            task,
            up: false,
            ended,
        });

        let up = |l: &mut Link| {
            let authenticated = |n: &Note| matches!(n, Note::Conn(ConnState::Authenticated));
            l.notes()[from..].iter().any(authenticated).then_some(())
        };
        // A sign-in is several rounds, and may be made twice.
        let within = self.opts.wait + self.opts.rest_timeout() * 4;
        if self.wait(within, up).await?.is_none() {
            return Err("the session did not sign in and authenticate its socket in time".into());
        }
        // Placing begins once the resync has ended and the timer was accepted.
        let resynced = self.need("no resync and no timer accepted", |l| {
            if !orders.may_place() {
                return None;
            }
            let applied = latest_resync(&l.notes()[from..])?;
            Some(applied.map(|(_, s)| s.clone()).map_err(str::to_owned))
        });
        let snapshot = resynced.await?.map_err(|e| format!("the resync: {e}"))?;
        let took = began.elapsed().as_millis();
        self.report.fact(format_args!(
            "a session opened, its timer set and its first reading applied, in {took} ms"
        ));

        if let Some(live) = &mut self.live {
            live.up = true;
        }
        if self.stopping {
            return Ok(());
        }

        if let Some(lease) = self.ns_lease.take() {
            let seen = snapshot_max(&snapshot);
            self.mint = Some(CidMint::new(
                lease,
                self.order_caps.client_id,
                self.persisted,
                seen,
                wall_now(),
            ));
        }
        let known = self.link.borrow().registry().position_known(INST);
        if !known {
            self.reader.renew(RENEW).await?;
            self.reads_flat().await?;
        }
        let mut link = self.link.borrow_mut();
        let reg = link.reg();
        if !known {
            // By hand, as a declared testnet run (decision 0067) or a declared probe (0193) may:
            // the position was read flat just now.
            reg.seed_position(INST, SignedLots(0))
                .map_err(|e| format!("the market could not be seeded: {e:?}"))?;
            if let Some(former) = self.former.take() {
                former.borrow_mut().reg().disarm(INST);
            }
            let lease = MarketLease::acquire(
                &self.opts.lease_dir,
                VENUE,
                account_label(self.opts),
                &self.spec.venue_symbol,
            );
            let lease = lease.map_err(|e| format!("the market's lease is held: {e}"))?;
            reg.start(INST, Leases::market(lease))
                .map_err(|e| format!("the market could not be Started: {e:?}"))?;
        }
        Ok(())
    }

    fn session_config(&self, creds: Secrets) -> ExecSessionConfig {
        let quarter = self.opts.quarter();
        let mut specs = SpecTable::new();
        specs.insert(self.spec.clone());
        let bound = || ReservedBound::new(16, 16).expect("a valid bound");
        let secs = Duration::from_secs;
        ExecSessionConfig {
            venue: &Monaco,
            cfg: self.cfg.clone(),
            creds,
            acct: ACCT,
            account_wide_cod_authority: None,
            dead_man: Some(DeadManSettings {
                length: self.opts.timer,
                interval: quarter,
                margin: quarter,
            }),
            // --sole-trader and the warning printed first: the timer cancels the market's orders
            // for the whole account.
            dead_man_authority: Some(DeadManAuthority::new(ACCT, [INST])),
            dead_man_lease: None,
            rpc_ids: self.rpc_ids.clone(),
            ns: Namespace::new(self.opts.namespace),
            specs,
            connector: self.connector.clone(),
            pacing: ReconnectPacing::new(
                Duration::from_millis(250),
                secs(5),
                5,
                secs(60),
                secs(10),
            )
            .expect("valid pacing"),
            clock: self.clock.clone(),
            nonces: Box::new(Counting(1)),
            nonce_source: NonceSourceId(1),
            // Each session its own connection number in the run's one journal.
            conn: self.opened,
            limiter: self.limiter.clone(),
            write_stall: WriteStall::new(secs(10)).expect("a window"),
            resync_deadline: ResyncDeadline::new(secs(60)).expect("a minute"),
            liveness: Liveness::new(monaco::SILENCE, secs(1)).expect("a window and a margin"),
            http_max_body: 4 << 20,
            http_keep: HttpKeep::new(4, secs(20)).expect("a count and an idle time"),
            outbound: bound(),
            in_flight: InFlight::new(bound()),
        }
    }

    /// Drops the session's socket with no close frame, as a dead process does, once the timer's
    /// latest setting is answered: when that setting was made.
    async fn drop_session(&mut self) -> Did<Instant> {
        let timer = Rc::clone(&self.timer);
        let set = self.need("the timer's setting was not answered", |_| {
            let timer = timer.get();
            let answered = timer.waiting.is_none() && timer.accepted;
            timer.set.filter(|_| answered)
        });
        let set = set.await?;
        self.end_session().await;
        Ok(set)
    }

    /// Ends the session at once, if one is open.
    async fn end_session(&mut self) {
        if let Some(live) = self.live.take() {
            live.task.abort();
            let _ = live.task.await;
            drop(live.control);
        }
    }

    /// Forgets everything known of the orders, as a restart does: a fresh registry, ledger and
    /// link, with the caps as they are.
    fn forget(&mut self) -> Did {
        self.filled_before = self.filled();
        self.noted += self.problems();
        self.placed.clear();
        let fresh = link(self.caps, &self.keys, &self.order_caps, self.opts)?;
        let old = std::mem::replace(&mut self.link, fresh);
        self.former.get_or_insert(old);
        Ok(())
    }

    /// Whether the run holds nothing, as it does whenever it places an order that opens: a fill of
    /// an order that was to rest ends the steps.
    fn is_flat(&self) -> Did {
        match self.link.borrow().registry().inventory(INST) {
            SignedLots(0) => Ok(()),
            _ => Err("an order that was to rest filled: nothing more is placed".into()),
        }
    }

    /// Whether the position list shows nothing held, by an order of the owner's say, which no
    /// registry here holds: it may be behind, so it has `--wait-s` to come round.
    async fn reads_flat(&self) -> Did {
        let until = Instant::now() + self.opts.wait;
        loop {
            let why = match self.market().position().await {
                Ok(SignedLots(0)) => return Ok(()),
                Ok(_) => "the position list shows a position, held or since closed: nothing more \
                          is placed"
                    .to_owned(),
                Err(why) => why,
            };
            if Instant::now() >= until {
                return Err(why.into());
            }
            self.pause(POLL).await?;
        }
    }

    /// What the orders of this run have filled, as the stream said.
    fn filled(&self) -> Lots {
        let link = self.link.borrow();
        let filled = |cid: &ClientOrderId| link.registry().get(*cid).map(|r| r.cum_fills());
        let held = self.placed.iter().filter_map(filled);
        held.fold(self.filled_before, |a, b| a.checked_add(b).unwrap_or(a))
    }

    // -- orders

    /// A client id, its mark kept on disk before it is used.
    async fn mint(&mut self) -> Did<ClientOrderId> {
        let mut mint = self.mint.take().ok_or("no client-id mint")?;
        let cid = mint.mint();
        let mark = mint.high_water();
        let kept = self.hwm.keep(mark, self.opts.wait, mint).await;
        let (wrote, mint) = kept.ok_or("the client-id mark's write did not finish in time")?;
        self.mint = Some(mint);
        wrote?;
        let cid = cid.map_err(|e| format!("no client id: {e:?}"))?;
        let wire = encode_cid(&self.order_caps.client_id, cid).map_err(|e| format!("{e:?}"))?;
        self.cids.insert(wire.to_string());
        self.placed.push(cid);
        Ok(cid)
    }

    fn submit(&self, cmd: PermittedCommand) -> Did<RpcId> {
        let orders = self.orders()?;
        let mut link = self.link.borrow_mut();
        let auth = link.reg().authorize(ACCT, cmd);
        let auth = auth.map_err(|e| format!("not authorized: {e:?}"))?;
        Ok(link.submit(orders, auth)?)
    }

    /// Places one order of the run's size at `px` and waits for its answer. One never answered
    /// ends the steps: it may rest, and is not sent again.
    async fn place(&mut self, side: Side, px: Ticks, how: How, qty: Lots) -> Did<Placed> {
        self.admitted(side, px, qty)?;
        let cid = self.mint().await?;
        // Nothing waits from here to the send. A position is not left half way because the owner
        // pressed Ctrl-C, but none is opened after they did.
        self.halted()?;
        if how != How::Reduce {
            self.is_flat()?;
        }
        if how == How::Take {
            self.steady = true;
        }
        let taking = how != How::PostOnly;
        let order = NewOrder {
            cid,
            inst: INST,
            side,
            kind: OrderKind::Limit { px },
            qty,
            tif: if taking { Tif::Ioc } else { Tif::Gtc },
            channel: Channel::Public,
            post_only: !taking,
            reduce_only: how == How::Reduce,
            reducing: how == How::Reduce,
        };
        let built = self.link.borrow_mut().reg().place(order);
        let cmd = built.map_err(|e| format!("the order was refused before it was sent: {e:?}"))?;
        let sent = Instant::now();
        let rpc = self.submit(cmd)?;
        self.doubt = true;
        // Past the request's own deadline, when its outcome is Unknown.
        let within = self.opts.rest_timeout() + self.opts.wait;
        let outcome = self.wait(within, |l| l.outcome_of(rpc)).await?;
        let took = sent.elapsed();
        self.since = Some(Instant::now());
        let outcome = outcome.ok_or("a place had no outcome in time: it may rest")?;
        let vid = {
            let link = self.link.borrow();
            let record = link.registry().get(cid);
            record.and_then(|r| r.vid().map(|v| v.as_str().to_owned()))
        };
        self.vids.extend(vid.clone());
        match outcome {
            SubmitOutcome::Unknown => Err(Halt::Broken(format!(
                "a place was not answered ({} ms): it may rest, and is not sent again",
                took.as_millis()
            ))),
            SubmitOutcome::NotSent(why) => {
                self.doubt = false;
                Err(Halt::Broken(format!("a place was not sent: {why:?}")))
            }
            _ => {
                self.doubt = false;
                Ok(Placed {
                    cid,
                    vid,
                    outcome,
                    took,
                })
            }
        }
    }

    /// Places a post-only order `--away-bps` behind a touch read now, which must rest: its id.
    async fn rest_one(&mut self) -> Did<(Placed, String)> {
        self.is_flat()?;
        self.reads_flat().await?;
        let touch = self.touch().await?;
        let side = self.opts.side;
        let px = match side {
            Side::Buy => self.snap(moved(touch.bid, self.opts.away_bps, false), false),
            Side::Sell => self.snap(moved(touch.ask, self.opts.away_bps, true), true),
        }?;
        let placed = self.place(side, px, How::PostOnly, self.qty).await?;
        if let SubmitOutcome::Rejected(r) = &placed.outcome {
            return Err(Halt::Broken(format!("the order was refused: {:?}", r.kind)));
        }
        let cid = placed.cid;
        let open = |l: &mut Link| l.registry().get(cid).map(|r| r.state());
        let open = self.wait(Duration::ZERO, open).await?;
        if !matches!(open, Some(OrdState::Open)) {
            return Err(Halt::Broken(format!("the order does not rest: {open:?}")));
        }
        let vid = placed.vid.clone().ok_or("the accepted order has no id")?;
        self.report.fact(format_args!(
            "a post-only order rests, answered in {} ms",
            placed.took.as_millis()
        ));
        // Said once the order is known to rest: the point from which only a cancel ends it.
        self.report.line(format_args!("RESTING"));
        Ok((placed, vid))
    }

    /// Cancels `cid` and waits for its end on the stream.
    async fn cancel(&mut self, cid: ClientOrderId) -> Did {
        let built = {
            let mut link = self.link.borrow_mut();
            let caps = link.caps().clone();
            let permit = link.reg().cancellable(cid);
            permit
                .map(|p| p.cancel(&caps))
                .map_err(|e| format!("{e:?}"))?
        };
        let CancelChoice::Send(cmd) = built else {
            return Err("the order's id is not known: it cannot be cancelled yet".into());
        };
        let sent = Instant::now();
        let rpc = self.submit(cmd)?;
        let answered = self.need("a cancel had no outcome", |l| l.outcome_of(rpc));
        let outcome = answered.await?;
        let answer = sent.elapsed().as_millis();
        self.since = Some(Instant::now());
        if !matches!(outcome, SubmitOutcome::Accepted { .. }) {
            return Err(Halt::Broken(format!("the cancel: {outcome:?}")));
        }
        self.ended(cid, "the cancelled order's end was not on the stream")
            .await?;
        let end = sent.elapsed().as_millis();
        self.report.fact(format_args!(
            "a cancel was answered in {answer} ms, the order's end on the stream after {end} ms"
        ));
        Ok(())
    }

    /// Waits for the end of `cid`, every fill Monaco's count states heard.
    async fn ended(&self, cid: ClientOrderId, what: &str) -> Did<OrdState> {
        self.need(what, |l| {
            let record = l.registry().get(cid)?;
            let whole = record.cum_fills() >= record.cum_venue();
            (record.state().is_terminal() && whole).then(|| record.state())
        })
        .await
    }

    /// The touch read now. A read that fails, for want of room in the run's own rate limits say,
    /// is made again for `--wait-s`: a position may be waiting on it to be closed.
    async fn touch(&mut self) -> Did<Touch> {
        let until = Instant::now() + self.opts.wait;
        loop {
            let why = match self.touch_now().await {
                Ok(touch) => {
                    self.mark = touch.ask;
                    return Ok(touch);
                }
                Err(why) => why,
            };
            if Instant::now() >= until {
                return Err(why.into());
            }
            self.pause(READ_AGAIN).await?;
        }
    }

    async fn touch_now(&mut self) -> Result<Touch, String> {
        self.reader.renew(RENEW).await?;
        self.market().touch().await
    }

    /// Whether both USD caps admit an order of `qty` on `side` at `px` now. The registry holds
    /// them in lots, converted once at the first touch, so a price that rose since is judged here
    /// before every order: one beyond a cap is not sent, and never made smaller.
    fn admitted(&self, side: Side, px: Ticks, qty: Lots) -> Did {
        let price = self.spec.price_grid.px_of(px.max(self.mark));
        let price = price.and_then(|px| px.to_decimal());
        let price = price.ok_or("the price is off the grid")?;
        let step = self.spec.size_step.get() * self.spec.multiplier;
        let held = self.link.borrow().registry().inventory(INST).0;
        let by = if side == Side::Buy {
            qty.get()
        } else {
            -qty.get()
        };
        let after = SignedLots(held.saturating_add(by)).abs_lots();
        let within =
            |usd, lots: Option<Lots>| lots.is_some_and(|lots| lots <= cap_lots(usd, price, step));
        if within(self.opts.resting_cap_usd, Some(qty))
            && within(self.opts.inventory_cap_usd, after)
        {
            return Ok(());
        }
        Err("an order was not sent: at the price now it is beyond a cap".into())
    }

    /// `px` on the pair's grid, `up` or down.
    fn snap(&self, px: Ticks, up: bool) -> Did<Ticks> {
        let grid = &self.spec.price_grid;
        let px = if up {
            grid.ceil_valid(px)
        } else {
            grid.floor_valid(px)
        };
        Ok(px
            .filter(|px| px.0 > 0)
            .ok_or("no price on the pair's grid")?)
    }

    /// `bps` through the touch a `side` order takes from.
    fn through(&self, touch: Touch, side: Side, bps: u32) -> Did<Ticks> {
        match side {
            Side::Buy => self.snap(moved(touch.ask, bps, true), false),
            Side::Sell => self.snap(moved(touch.bid, bps, false), true),
        }
    }

    /// Cancels every order of ours on the market and waits for the ends, before anything is placed
    /// on a new connection.
    async fn sweep(&mut self) -> Did {
        let began = Instant::now();
        let done = self.swept(SweepEnd::BeforePlaces, self.opts.wait + SNAPSHOT_LAG);
        if !done.await? {
            return Err("an order of ours was not settled on the new connection".into());
        }
        self.report.fact(format_args!(
            "every order of ours settled on the new connection after {} ms",
            began.elapsed().as_millis()
        ));
        Ok(())
    }

    /// Runs fbc-live's sweep to its end, asking for a new reading while an order is not settled:
    /// whether it ended within `within`.
    async fn swept(&mut self, end: SweepEnd, within: Duration) -> Did<bool> {
        let orders = self.orders()?.clone();
        let mut hold = RateHold::new(Duration::from_secs(1)).expect("a wait");
        let mut read = self.link.borrow().notes().len();
        let until = Instant::now() + within;
        let mut resync_at = Instant::now() + RESYNC_AGAIN;
        let (mut sweep, first) = {
            let mut link = self.link.borrow_mut();
            Sweep::start(&mut link, &orders, ACCT, INST, end)
        };
        if let Some(e) = first.failed {
            // The sweep builds it again.
            self.report
                .line(format_args!("NOTE a cancel was not handed over: {e:?}"));
        }
        loop {
            let polled = {
                let mut link = self.link.borrow_mut();
                let now = orders.now().0;
                for note in &link.notes()[read..] {
                    if let Note::Outcome {
                        rpc,
                        outcome: SubmitOutcome::Accepted { .. },
                        ..
                    } = note
                        && link.is_cancel_on(*rpc, INST)
                    {
                        // An order whose end came first ends the sweep there and then.
                        self.since = Some(Instant::now());
                    }
                    if let Note::Outcome {
                        outcome: SubmitOutcome::Rejected(r),
                        ..
                    } = note
                        && let RejectKind::RateLimited { retry_after, .. } = r.kind
                    {
                        hold.refused(retry_after, now);
                    }
                    sweep.observe(&link, note);
                }
                read = link.notes().len();
                link.ladder(&orders, now);
                sweep.poll(&mut link, &orders, &hold, now)
            };
            if polled.state == SweepState::Ended {
                return Ok(true);
            }
            if Instant::now() >= until {
                return Ok(false);
            }
            // An order whose id or end was not heard is found by reading the account again.
            if Instant::now() >= resync_at {
                let _ = self.link.borrow_mut().resync(&orders);
                resync_at = Instant::now() + RESYNC_AGAIN;
            }
            self.wait(POLL, |l| (l.notes().len() > read).then_some(()))
                .await?;
        }
    }

    // -- comparing

    /// Reads the account's open orders, position and trades until each agrees with what the
    /// stream said, or the wait ends, timed from the last answer that changed them. A list that does
    /// not agree fails the step and nothing else: it ends no order.
    ///
    /// A list counts as behind only when a reading showed it so: one not made, for want of room in
    /// the run's own rate limits say, tells nothing of Monaco's lists.
    async fn compare(&mut self) -> Did {
        self.compare_for(self.opts.wait).await.map(|_| ())
    }

    /// As [`Self::compare`], reading for up to `longest`, `--wait-s` or more: one that agrees only
    /// after `--wait-s` is missed all the same. The lists that never agreed, each with whether a
    /// reading was made of it.
    async fn compare_for(&mut self, longest: Duration) -> Did<BTreeMap<&'static str, bool>> {
        // A renewal that fails ends nothing here, where a position may be held: the reads say.
        let renewed = self.reader.renew(RENEW).await;
        let began = self.since.take().unwrap_or_else(Instant::now);
        let mut behind = BTreeMap::new();
        let until = Instant::now() + longest;
        let mut left = vec!["open orders", "position", "trades"];
        let why = renewed.err().map(|e| format!(" ({e})"));
        let mut why = why.unwrap_or_default();
        while !left.is_empty() && Instant::now() < until {
            let mut still = Vec::new();
            for list in left {
                let agrees = match self.agrees(list).await {
                    Ok(agrees) => {
                        if !agrees {
                            behind.insert(list, began.elapsed());
                        }
                        agrees
                    }
                    Err(e) => {
                        why = format!(" ({e})");
                        false
                    }
                };
                if agrees {
                    let took = began.elapsed();
                    let first = !behind.contains_key(list);
                    if first || took <= self.opts.wait {
                        let lag = if first { Duration::ZERO } else { took };
                        self.report.lag(list, Some(lag));
                    } else {
                        self.report.missed(list, took);
                        self.report.fail(format!(
                            "the {list} read did not agree with the stream within {} s",
                            self.opts.wait.as_secs()
                        ));
                    }
                    self.report.fact(format_args!(
                        "the {list} read agreed with the stream {} {} ms",
                        if first {
                            "at the first reading,"
                        } else {
                            "after being behind for"
                        },
                        took.as_millis()
                    ));
                } else {
                    still.push(list);
                }
            }
            left = still;
            if !left.is_empty() {
                self.pause(POLL).await?;
            }
        }
        for list in &left {
            match behind.get(list) {
                Some(took) => self.report.missed(list, *took),
                // No reading was made: nothing is known of how far behind it is.
                None => self.report.lag(list, None),
            }
            self.report.fail(format!(
                "the {list} read did not agree with the stream within {} s{why}",
                longest.as_secs()
            ));
        }
        let read = |list| (list, behind.contains_key(list));
        Ok(left.into_iter().map(read).collect())
    }

    async fn agrees(&self, list: &str) -> Result<bool, String> {
        let market = self.market();
        match list {
            "open orders" => {
                let rows = market.open_orders().await?;
                let read: BTreeSet<String> = rows.into_iter().map(|o| o.vid).collect();
                let link = self.link.borrow();
                let vid = |cid: &ClientOrderId| {
                    let vid = link.registry().get(*cid)?.vid()?;
                    Some(vid.as_str().to_owned())
                };
                let mut held: BTreeSet<String> =
                    link.live_on(INST).iter().filter_map(vid).collect();
                held.retain(|vid| !self.gone.contains(vid));
                held.extend(self.by_hand.clone());
                Ok(read == held)
            }
            "position" => {
                let read = market.position().await?;
                Ok(read == self.link.borrow().registry().inventory(INST))
            }
            _ => {
                let (_, read) = market.traded(&self.vids).await?;
                Ok(read == self.filled())
            }
        }
    }

    // -- the steps

    async fn steps(&mut self) {
        let did = async {
            self.report.begin("sign-in");
            self.sign_in().await?;
            self.report.end(Came::Ok);

            self.report.begin("arm");
            self.open().await?;
            self.compare().await?;
            self.report.end(Came::Ok);

            self.report.begin("rest");
            let (placed, _) = self.rest_one().await?;
            self.compare().await?;
            self.cancel(placed.cid).await?;
            self.compare().await?;
            self.report.end(Came::Ok);

            self.report.begin("cross");
            self.cross().await?;
            self.compare().await?;
            self.report.end(Came::Ok);

            self.report.begin("fill");
            match self.opts.allow_fill {
                Some(bps) => {
                    let filled = self.fill(bps).await;
                    self.steady = false;
                    filled?;
                    self.compare().await?;
                    self.report.end(Came::Ok);
                }
                None => {
                    let why = "--allow-fill was not given".to_owned();
                    self.report.end(Came::NotRun(why));
                }
            }

            self.report.begin("reconnect");
            self.reconnect().await?;
            self.report.end(Came::Ok);

            self.report.begin("timer-1");
            self.timer_fires(self.opts.by_hand).await?;
            self.report.end(Came::Ok);

            self.report.begin("timer-2");
            self.open().await?;
            self.sweep().await?;
            self.timer_fires(None).await?;
            self.report.end(Came::Ok);

            self.report.begin("restart");
            self.open().await?;
            self.sweep().await?;
            self.restart().await?;
            self.report.end(Came::Ok);
            Did::Ok(())
        };
        match did.await {
            Ok(()) => {}
            Err(Halt::Broken(why)) => self.report.end(Came::Failed(why)),
            Err(Halt::Asked(why)) => {
                self.report.end(Came::NotRun(format!("ended early: {why}")));
                self.report.early = Some(why);
            }
        }
        if self.timer.get().region {
            self.report.owner(format_args!(
                "Monaco refuses what is sent from where this runs (451): run it only from a place \
                 it serves"
            ));
        }
    }

    /// The sample's own session, the text its wallet signed, one refresh, and an account with
    /// nothing on the market.
    async fn sign_in(&mut self) -> Did {
        let signed_in = self.reader.sign_in().await;
        // Told first: it says why a text the adapter will not sign was refused.
        if let Some(text) = self.reader.text() {
            self.report.fact(format_args!("{}", told(text)));
        }
        signed_in?;
        let lives = self.reader.refresh().await;
        let lives = lives.map_err(|e| format!("the session's refresh: {e}"))?;
        self.report.fact(format_args!(
            "a refresh of the session was accepted; it ends {} s from now",
            lives.as_secs()
        ));

        let open = self.market().open_orders().await?.len();
        let flat = self.market().position().await? == SignedLots(0);
        if open > 0 || !flat {
            return Err(Halt::Broken(format!(
                "the market is not empty ({open} open orders, a position: {}): cancel and close \
                 what is there first",
                if flat { "no" } else { "yes" }
            )));
        }
        // The caps in lots, at the highest price any order here may have.
        let touch = self.market().touch().await?;
        let most = moved(touch.ask, self.opts.away_bps.max(CROSS_BPS).max(100), true);
        let price = self.spec.price_grid.px_of(self.snap(most, true)?);
        let price = price.and_then(|px| px.to_decimal());
        let price = price.ok_or("the price is off the grid")?;
        let step = self.spec.size_step.get() * self.spec.multiplier;
        self.caps = MarketCapsConfig {
            resting: Some(cap_lots(self.opts.resting_cap_usd, price, step)),
            inventory: Some(cap_lots(self.opts.inventory_cap_usd, price, step)),
        };
        let fits = |cap: Option<Lots>| cap.is_some_and(|cap| self.qty <= cap);
        if !fits(self.caps.resting) || !fits(self.caps.inventory) {
            return Err("--size is above a cap at the price now".into());
        }
        self.link = link(self.caps, &self.keys, &self.order_caps, self.opts)?;
        Ok(())
    }

    async fn cross(&mut self) -> Did {
        let side = self.opts.side;
        let touch = self.touch().await?;
        let px = self.through(touch, side, CROSS_BPS)?;
        let placed = self.place(side, px, How::PostOnly, self.qty).await?;
        let took = placed.took.as_millis();
        if let SubmitOutcome::Rejected(r) = &placed.outcome {
            let as_said = r.kind == RejectKind::PostOnlyWouldCross;
            self.report.fact(format_args!(
                "a post-only order that would cross was refused in {took} ms: {:?}",
                r.kind
            ));
            if !as_said {
                let why = "it was not refused as one that would cross".to_owned();
                self.report.fail(why);
            }
            return Ok(());
        }
        // Accepted: it may have been ended at once, may rest if the touch moved, or have traded.
        self.report.fact(format_args!(
            "a post-only order that would cross was accepted in {took} ms"
        ));
        self.report.fail("it was not refused".to_owned());
        self.pause(POLL).await?;
        if self.state(placed.cid).is_some_and(|s| !s.is_terminal()) {
            self.cancel(placed.cid).await?;
        }
        // Nothing more is placed until every fill Monaco's count states is known.
        let what = "the end and the fills of the order that crossed were not heard";
        self.ended(placed.cid, what).await?;
        let link = self.link.borrow();
        let filled = link.registry().get(placed.cid).map(|r| r.cum_fills());
        if filled != Some(Lots::ZERO) {
            return Err("a post-only order traded as it crossed".into());
        }
        Ok(())
    }

    /// An IOC that takes, then reduce-only IOCs until the position is flat.
    async fn fill(&mut self, bps: u32) -> Did {
        let side = self.opts.side;
        // It tells what the stream alone says of an order that takes.
        let watch = self.watch().await?;
        let taken = self.take(&watch, side, bps, How::Take, self.qty).await?;
        if taken == Lots::ZERO {
            self.report
                .fail("the order that takes filled nothing".to_owned());
            return Ok(());
        }
        self.compare().await?;
        for _ in 0..FLATTENS {
            let held = self.link.borrow().registry().inventory(INST);
            let Some(size) = held.abs_lots().filter(|size| *size > Lots::ZERO) else {
                self.report.fact(format_args!("flat again"));
                return Ok(());
            };
            let out = if held.0 > 0 { Side::Sell } else { Side::Buy };
            self.take(&watch, out, bps, How::Reduce, size).await?;
        }
        match self.link.borrow().registry().inventory(INST) {
            SignedLots(0) => Ok(()),
            _ => Err("the position was not flattened".into()),
        }
    }

    /// One IOC `bps` through the touch: how much it filled.
    async fn take(
        &mut self,
        watch: &Watch,
        side: Side,
        bps: u32,
        how: How,
        qty: Lots,
    ) -> Did<Lots> {
        let touch = self.touch().await?;
        let px = self.through(touch, side, bps)?;
        let from = self.link.borrow().notes().len();
        let placed = self.place(side, px, how, qty).await?;
        if let SubmitOutcome::Rejected(r) = &placed.outcome {
            return Err(Halt::Broken(format!("the IOC was refused: {:?}", r.kind)));
        }
        let ours: BTreeSet<String> = placed.vid.iter().cloned().collect();
        let listed = self.follow(&placed, &ours).await?;
        let end = self.ended(placed.cid, "the IOC's end and its fills were not heard");
        let end = end.await?;
        let (filled, fills) = {
            let link = self.link.borrow();
            let filled = link.registry().get(placed.cid).map(|r| r.cum_fills());
            let fills = link.notes()[from..].iter();
            let fills = fills.filter(|n| matches!(n, Note::Fill { .. })).count();
            (filled, fills)
        };
        let what = match how {
            How::Reduce => "a reduce-only IOC",
            _ => "an IOC",
        };
        let whole = if filled == Some(qty) {
            "filled whole"
        } else {
            "not filled whole"
        };
        self.report.fact(format_args!(
            "{what}, answered in {} ms, ended {}, {whole}, its trades known as {fills} fills, from \
             the stream and the trade list together",
            placed.took.as_millis(),
            ending(end)
        ));
        self.report
            .fact(format_args!("the trade list shows it as {listed} trades"));
        let vid = placed.vid.as_deref().unwrap_or_default();
        let until = Instant::now() + self.opts.wait;
        while watch.end_of(vid).is_none() && !watch.cut() && Instant::now() < until {
            self.pause(POLL).await?;
        }
        self.report.fact(format_args!(
            "live, the stream alone told it as: {}",
            watch.told(vid)
        ));
        self.watched_whole(watch);
        Ok(filled.unwrap_or(Lots::ZERO))
    }

    /// Reads the position and the trades of `ours` from the answer to `placed` until both show
    /// what the stream came to say of it, or the wait ends, and records how long each took: how
    /// many trades the list shows. The stream's own fills may wait for that list, so the readings
    /// are kept and judged once it has said all.
    async fn follow(&mut self, placed: &Placed, ours: &BTreeSet<String>) -> Did<usize> {
        let answered = self.since.take().unwrap_or_else(Instant::now);
        let until = Instant::now() + self.opts.wait;
        let (mut positions, mut sums, mut listed) = (Vec::new(), Vec::new(), 0);
        loop {
            if let Ok(position) = self.market().position().await {
                positions.push((answered.elapsed(), position));
            }
            if let Ok((count, sum)) = self.market().traded(ours).await {
                sums.push((answered.elapsed(), sum));
                listed = count;
            }
            let (held, filled, whole) = {
                let link = self.link.borrow();
                let record = link.registry().get(placed.cid);
                let whole =
                    |r: &OrderRecord| r.state().is_terminal() && r.cum_fills() >= r.cum_venue();
                (
                    link.registry().inventory(INST),
                    record.map_or(Lots::ZERO, |r| r.cum_fills()),
                    record.is_some_and(whole),
                )
            };
            let position = right_since(&positions, held);
            let trades = right_since(&sums, filled);
            let shown = whole && position.is_some() && trades.is_some();
            // The stream may come to say what the order filled only after the wait: the lists are
            // judged once it has, on every reading made from the answer on.
            let now = Instant::now();
            if !whole && now >= until + self.opts.wait * 2 {
                self.untold(placed.cid, positions.last(), sums.last());
                return Err("the IOC's end and its fills were not heard".into());
            }
            if shown || (whole && now >= until) {
                let lists = [
                    ("position", position, positions.last().map(|(at, _)| *at)),
                    ("trades", trades, sums.last().map(|(at, _)| *at)),
                ];
                for (list, took, last) in lists {
                    match took {
                        Some(took) if took <= self.opts.wait => {
                            self.report.lag(list, Some(took));
                            continue;
                        }
                        Some(took) => self.report.missed(list, took),
                        // The comparison after this goes on timing it from the same answer.
                        None => {
                            self.report.missed(list, last.unwrap_or_default());
                            self.since = Some(answered);
                        }
                    }
                    self.report.fail(format!(
                        "the {list} read did not agree with the stream within {} s",
                        self.opts.wait.as_secs()
                    ));
                }
                return Ok(listed);
            }
            self.pause(POLL).await?;
        }
    }

    /// Counts the lists still behind what Monaco's own count says the order `cid` filled, by the
    /// last reading of each: its fills were never told, so no reading is right by them.
    fn untold(
        &mut self,
        cid: ClientOrderId,
        position: Option<&(Duration, SignedLots)>,
        trades: Option<&(Duration, Lots)>,
    ) {
        let (held, filled) = {
            let link = self.link.borrow();
            let Some(record) = link.registry().get(cid) else {
                return;
            };
            let filled = record.cum_venue();
            let owed = filled.checked_sub(record.cum_fills()).unwrap_or(Lots::ZERO);
            let owed = SignedLots::of(record.placed().side, owed);
            (link.registry().inventory(INST).checked_add(owed), filled)
        };
        if let Some((at, _)) = position.filter(|(_, read)| Some(*read) != held) {
            self.report.missed("position", *at);
        }
        if let Some((at, _)) = trades.filter(|(_, read)| *read != filled) {
            self.report.missed("trades", *at);
        }
    }

    async fn reconnect(&mut self) -> Did {
        self.rest_one().await?;
        self.drop_session().await?;
        self.report.fact(format_args!(
            "the socket was dropped with the order resting"
        ));
        let from = self.link.borrow().notes().len();
        self.open().await?;
        let (fills, unexplained, orders) = {
            let link = self.link.borrow();
            let notes = &link.notes()[from..];
            let count = |f: fn(&Note) -> bool| notes.iter().filter(|n| f(n)).count();
            (
                count(|n| matches!(n, Note::Fill { .. })),
                count(|n| {
                    matches!(
                        n,
                        Note::Fill {
                            unexplained: true,
                            ..
                        }
                    )
                }),
                count(|n| matches!(n, Note::Order(_) | Note::Orphan { .. })),
            )
        };
        self.report.fact(format_args!(
            "the new session came to {fills} fills ({unexplained} unexplained) and {orders} order \
             events, from the stream and its REST readings together"
        ));
        self.compare().await?;
        self.sweep().await?;
        self.compare().await?;
        // Orders were placed and ended just before this socket opens, and nothing happens while it
        // is listened to, so each event it hears is one replayed.
        let watch = self.watch().await?;
        self.pause(REPLAY).await?;
        self.report.fact(format_args!(
            "a socket opened after {} orders of this run was sent {} order events from before it, in \
             {} ms",
            self.vids.len(),
            watch.heard(),
            REPLAY.as_millis()
        ));
        self.watched_whole(&watch);
        Ok(())
    }

    /// What `watch` told is not all when it missed something: the step's measurement failed.
    fn watched_whole(&mut self, watch: &Watch) {
        if let Some(why) = watch.missing() {
            self.report.fail(format!(
                "the watching socket {why}: what the stream alone told is not known whole"
            ));
        }
    }

    /// A socket of the sample's own on the orders channel.
    async fn watch(&mut self) -> Did<Watch> {
        self.reader.renew(RENEW).await?;
        let (ws, wait) = (&self.opts.ws_url, self.opts.wait);
        Ok(Watch::open(&self.connector, ws, &self.reader, wait).await?)
    }

    /// An order resting, the session dropped so that nothing sets the timer again, and the time
    /// until the order ends.
    async fn timer_fires(&mut self, by_hand: Option<Duration>) -> Did {
        self.reader.renew(RENEW).await?;
        let (_, vid) = self.rest_one().await?;
        if let Some(within) = by_hand {
            self.hand_order(within).await?;
        }
        let watch = self.watch().await?;
        let set = self.drop_session().await?;
        self.report.line(format_args!("WAITING for the timer"));
        let length = self.opts.timer;
        let until = set + length + self.opts.wait;
        let (mut heard, mut read) = (None, None);
        while Instant::now() < until && (heard.is_none() || read.is_none()) {
            heard = heard.or_else(|| watch.end_of(&vid));
            if read.is_none()
                && let Ok(Some(stands)) = self.market().order(&vid).await
                && stands.ended()
            {
                read = Some((Instant::now(), stands));
            }
            self.pause(POLL).await?;
        }
        let after = |at: Instant| at.saturating_duration_since(set).as_millis();
        let length_ms = length.as_millis();
        match &heard {
            Some(end) => self.report.fact(format_args!(
                "the stream showed the order's end {} ms after the timer was last set (length \
                 {length_ms} ms), its reason {}",
                after(end.at),
                code(end.reason.as_deref())
            )),
            None if let Some(why) = watch.missing() => self.report.fact(format_args!(
                "the watching socket {why}: the stream was not watched to the order's end"
            )),
            None => self.report.fact(format_args!(
                "the stream did not show the order's end by {} s after the timer's time",
                self.opts.wait.as_secs()
            )),
        }
        let Some((at, stands)) = read else {
            return Err(Halt::Broken(format!(
                "THE TIMER DID NOT CANCEL THE ORDER: it is not shown ended {} s after the timer's \
                 time",
                self.opts.wait.as_secs()
            )));
        };
        self.report.fact(format_args!(
            "read by its id, the order was {} (reason {}) {} ms after the timer was last set",
            code(Some(&stands.status)),
            code(stands.reason.as_deref()),
            after(at)
        ));
        let first = heard.as_ref().map_or(at, |end| end.at.min(at));
        if first < set + length {
            let why = "the order ended before the timer's time".to_owned();
            self.report.fail(why);
        }
        if heard.is_none() {
            let why = if watch.missing().is_some() {
                "whether the timer's cancel reaches the stream is not known"
            } else {
                "the timer's cancel did not reach the stream"
            };
            self.report.fail(why.to_owned());
        }
        if !stands.by_timer() {
            let why = "something other than the timer ended the order".to_owned();
            self.report.fail(why);
        }
        if stands.filled != 0 {
            // No session heard it: the registry does not hold it.
            return Err("the order that was to rest filled: nothing more is placed".into());
        }
        // From here the lists are timed from the order's end, which no session heard.
        self.since = Some(first);
        self.gone.insert(vid);
        if let Some(hand) = self.by_hand.take() {
            let until = Instant::now() + self.opts.wait;
            let ended = loop {
                let read = self.market().order(&hand).await.ok().flatten();
                let ended = read.filter(Stands::ended);
                if ended.is_some() || Instant::now() >= until {
                    break ended;
                }
                self.pause(POLL).await?;
            };
            let (said, by_timer) = match &ended {
                Some(stands) if stands.by_timer() => ("was cancelled by the timer too", true),
                Some(_) => ("was ended by something other than the timer", false),
                None => ("is not shown ended", false),
            };
            self.report
                .fact(format_args!("the order placed by hand {said}"));
            if !by_timer {
                let why = "the timer is not shown to cancel an order placed by hand".to_owned();
                self.report.fail(why);
            }
            if ended.is_none() {
                self.report
                    .owner(format_args!("cancel the order you placed by hand"));
            }
            // The next registry begins flat: what the owner's order filled would be in no cap.
            match &ended {
                Some(stands) if stands.filled == 0 => {}
                Some(_) => {
                    self.report.owner(format_args!(
                        "the order you placed by hand filled: look at your position on {} in \
                         Monaco's app and close it by hand",
                        self.opts.symbol
                    ));
                    return Err("the order placed by hand filled: nothing more is placed".into());
                }
                None => {
                    let why = "what the order placed by hand filled is not known: nothing more is \
                               placed";
                    return Err(why.into());
                }
            }
            // fbc-oms places nothing beside an order not ours it saw resting and did not see end:
            // both orders were read ended, so the next session starts with a registry of its own.
            // The next session's first reading must not show the owner's order either: the lists
            // have as long as they are known to lag.
            let left = self.compare_for(self.opts.wait + SNAPSHOT_LAG).await?;
            match left.get("open orders") {
                None => {}
                Some(true) => {
                    let why = "the open orders read still shows an order that has ended, ours or \
                               the one placed by hand";
                    return Err(why.into());
                }
                Some(false) => {
                    let why = "the open orders could not be read after the order by hand ended";
                    return Err(why.into());
                }
            }
            return self.forget();
        }
        self.compare().await
    }

    /// Asks the owner for one order by hand and waits for it to be listed.
    async fn hand_order(&mut self, within: Duration) -> Did {
        self.report.line(format_args!(
            "OWNER now: place one order by hand on {} in Monaco's app, far from the touch, within \
             {} s",
            self.opts.symbol,
            within.as_secs()
        ));
        let until = Instant::now() + within;
        while Instant::now() < until {
            if let Ok(open) = self.market().open_orders().await {
                let hand = open.into_iter().find(|o| !self.vids.contains(&o.vid));
                if let Some(hand) = hand {
                    self.by_hand = Some(hand.vid);
                    self.report
                        .fact(format_args!("an order placed by hand rests beside ours"));
                    return Ok(());
                }
            }
            self.pause(POLL * 4).await?;
        }
        self.report
            .fact(format_args!("no order placed by hand was seen"));
        Ok(())
    }

    /// Everything known of the orders forgotten with one resting: the next session must find it.
    async fn restart(&mut self) -> Did {
        let (placed, _) = self.rest_one().await?;
        self.drop_session().await?;
        self.forget()?;
        // Nothing here knows of the order now but the account itself.
        self.doubt = true;
        self.sought = Some(placed.cid);
        self.report.fact(format_args!(
            "everything known of the order resting was forgotten"
        ));
        let began = Instant::now();
        self.open().await?;
        let readings = self.find(placed.cid).await?;
        self.report.fact(format_args!(
            "after the restart the order was found {} ms after the start, on reading {readings}",
            began.elapsed().as_millis()
        ));
        self.sweep().await?;
        self.doubt = false;
        self.compare().await
    }

    /// Reads the account again until it shows the order `cid`, which the link knew nothing of:
    /// how many readings it took. Any other order shown says nothing of it, since a list that
    /// lags still holds orders that ended.
    async fn find(&mut self, cid: ClientOrderId) -> Did<u32> {
        let until = Instant::now() + self.opts.wait + SNAPSHOT_LAG;
        let orders = self.orders()?.clone();
        let mut readings = 1;
        while self.state(cid).is_none() {
            if Instant::now() >= until {
                return Err("the order resting was not found after the restart".into());
            }
            if self.link.borrow_mut().resync(&orders).is_ok() {
                readings += 1;
            }
            let found = |l: &mut Link| l.registry().get(cid).map(|_| ());
            self.wait(RESYNC_AGAIN, found).await?;
        }
        self.sought = None;
        Ok(readings)
    }

    // -- Stop

    /// Always: nothing more is placed, every order of ours is cancelled, and the account is read
    /// until it shows nothing of ours, waiting the timer out when a list could be wrong.
    async fn stop(&mut self) {
        self.steady = true;
        self.stopping = true;
        self.report.begin("stop");
        if self.opened > 0 {
            if let Err(Halt::Broken(why) | Halt::Asked(why)) = self.settle().await {
                self.report.line(format_args!("NOTE {why}"));
                self.doubt = true;
            }
            self.close().await;
            self.last_look().await;
            // Only now does the market's lease go: until the last read, and while the timer may
            // still end an order in doubt, no other program of ours may quote here.
            for link in self.former.take().iter().chain([&self.link]) {
                link.borrow_mut().reg().disarm(INST);
            }
        } else {
            self.report.fact(format_args!(
                "no order-entry session was opened: nothing was placed"
            ));
        }
        let problems = self.noted + self.problems();
        if problems > 0 {
            self.report.fail(format!(
                "{problems} things the session could not read or place (the NOTE lines on the \
                 terminal)"
            ));
        }
        self.report.end(Came::Ok);
        if self.timer.get().set.is_none() {
            return;
        }
        self.report.owner(format_args!(
            "wait {} s before you place an order by hand on {}: until then the timer may still \
             fire, and it cancels every order the account has on the market",
            self.opts.timer.as_secs(),
            self.opts.symbol
        ));
    }

    /// Cancels what is ours on the open session, opening one when none is.
    async fn settle(&mut self) -> Did {
        let ended = self
            .live
            .as_ref()
            .is_some_and(|l| l.ended.borrow().is_some() || !l.up);
        // One the run was stopped in the middle of opening is opened again. One that is up cancels
        // at once, whether or not its market was seeded.
        if ended {
            self.end_session().await;
        }
        let resting = self.doubt || !self.link.borrow().live_on(INST).is_empty();
        if self.live.is_none() && !resting {
            return Ok(());
        }
        if self.live.is_none() {
            self.open().await?;
        }
        self.link.borrow_mut().reg().kill(INST);
        if let Some(cid) = self.sought {
            self.find(cid).await?;
            // What was in doubt is found: the sweep sees it end.
            self.doubt = false;
        }
        let within = self.opts.wait + SNAPSHOT_LAG;
        let ended = self.swept(SweepEnd::AtStop, within).await?;
        self.report.fact(format_args!(
            "the kill switch is on and every order of ours was cancelled or shown ended: {}",
            if ended { "yes" } else { "no" }
        ));
        self.doubt |= !ended;
        Ok(())
    }

    /// Closes the session once what it was sent has been read.
    async fn close(&mut self) {
        let Some(live) = self.live.take() else { return };
        let bound = DrainBound::new(Duration::from_secs(3)).expect("a bound");
        live.control.drain_then_stop(bound);
        let mut task = live.task;
        if tokio::time::timeout(Duration::from_secs(10), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }

    /// How many orders of ours whose id is known are not shown ended when read by it. This, not
    /// a list, says that an order no longer rests.
    async fn not_ended(&mut self) -> usize {
        {
            let link = self.link.borrow();
            let record = |cid: &ClientOrderId| link.registry().get(*cid);
            let vids = self.placed.iter().filter_map(record);
            let vids = vids.filter_map(|r| r.vid().map(|v| v.as_str().to_owned()));
            self.vids.extend(vids);
        }
        let mut left = 0;
        for vid in self.vids.clone() {
            if self.over.contains_key(&vid) {
                continue;
            }
            match self.market().order(&vid).await {
                Ok(Some(stands)) if stands.ended() => {
                    self.over.insert(vid, stands.filled);
                }
                _ => left += 1,
            }
        }
        left
    }

    /// Reads the account until it shows no order and no position, and says what is left.
    async fn last_look(&mut self) {
        // A list may lag, so one that does not show an order in doubt is believed only once the
        // timer would have ended it.
        let timer = self.timer.get().set.map(|set| set + self.opts.timer);
        let believed = if self.doubt { timer } else { None };
        let now = Instant::now();
        let until = believed.unwrap_or(now).max(now) + self.opts.wait;
        if let Some(at) = believed.filter(|at| *at > now) {
            self.report.line(format_args!(
                "WAITING {} s for the timer: an order of ours may still rest",
                at.saturating_duration_since(now).as_secs() + 1
            ));
        }
        let mut seen;
        loop {
            let _ = self.reader.renew(RENEW).await;
            let resting = self.not_ended().await;
            // Only the last reading counts: an earlier one says nothing of now.
            seen = None;
            if let Ok(open) = self.market().open_orders().await {
                let ours = |o: &crate::reads::OpenOrder| {
                    self.vids.contains(&o.vid)
                        || o.cid.as_ref().is_some_and(|c| self.cids.contains(c))
                };
                let (mine, theirs): (Vec<_>, Vec<_>) = open.into_iter().partition(ours);
                let left = mine.len().max(resting);
                let done = left == 0 && believed.is_none_or(|at| Instant::now() >= at);
                seen = Some((left, theirs.len()));
                if done {
                    break;
                }
            }
            if Instant::now() >= until {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
        match seen {
            Some((0, _)) => self.report.fact(format_args!(
                "the last read lists no order of ours, and each one read by its id has ended"
            )),
            Some((mine, _)) => {
                self.report.fail(format!(
                    "{mine} orders of ours are still listed, or not shown ended"
                ));
                self.report.owner(format_args!(
                    "cancel every order on {} by hand in Monaco's app",
                    self.opts.symbol
                ));
            }
            None => {
                self.report
                    .fail("the account's open orders could not be read at the end".to_owned());
                self.report.owner(format_args!(
                    "look at {} in Monaco's app: an order of ours may still rest",
                    self.opts.symbol
                ));
            }
        }
        if let Some((_, theirs)) = seen
            && theirs > 0
        {
            self.report.owner(format_args!(
                "{theirs} orders this program did not place are on {}",
                self.opts.symbol
            ));
        }
        // The run began flat, so what its orders filled is its position, whatever a list that may
        // lag shows. An order whose id is not known may have filled too: a flat list is then
        // believed only once Monaco's longest lag has passed.
        let filled: i64 = self.over.values().sum();
        let held = self.link.borrow().registry().inventory(INST);
        let lag = if self.doubt {
            SNAPSHOT_LAG
        } else {
            Duration::ZERO
        };
        let flat = if filled != 0 || held != SignedLots(0) {
            Some(false)
        } else {
            self.flat(Instant::now() + lag).await
        };
        match flat {
            Some(true) => self.report.fact(format_args!(
                "the last read shows no position, {}",
                if self.doubt || self.over.len() < self.vids.len() {
                    "though not every order of ours could be read by its id"
                } else {
                    "and what this run's orders filled comes to none"
                }
            )),
            _ => {
                self.report.fail(match flat {
                    Some(_) => "a position is left".to_owned(),
                    None => "the position could not be read at the end".to_owned(),
                });
                self.report.owner(format_args!(
                    "look at your position on {} in Monaco's app and close it by hand",
                    self.opts.symbol
                ));
            }
        }
    }

    /// Whether the position reads flat, at `believed` or up to `--wait-s` after it: `None` when it
    /// could not be read.
    async fn flat(&self, believed: Instant) -> Option<bool> {
        let until = believed + self.opts.wait;
        loop {
            let now = Instant::now();
            let read = self.market().position().await.ok();
            let flat = read.map(|position| position == SignedLots(0));
            if (flat == Some(true) && now >= believed) || now >= until {
                return flat;
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Prints what the link could not read or place, and counts it.
    fn problems(&self) -> usize {
        let link = self.link.borrow();
        let mut count = 0;
        for note in link.notes() {
            let what = match note {
                Note::Problem(why) | Note::ResyncRefused(why) => shown(why),
                Note::Fill {
                    seen,
                    unexplained: true,
                    ..
                } => shown(seen),
                _ => continue,
            };
            count += 1;
            self.report.line(format_args!("NOTE {what}"));
        }
        count
    }

    // -- the end

    /// Whether Monaco registers a session key twice. It is asked last, since the session the
    /// reads were made with may not outlive it.
    async fn key_again(&mut self) {
        self.report.begin("key-again");
        if self.reader.text().is_none() {
            let why = "the sample never signed in".to_owned();
            return self.report.end(Came::NotRun(why));
        }
        if self.timer.get().region {
            let why = "Monaco refuses what is sent from where this runs".to_owned();
            return self.report.end(Came::NotRun(why));
        }
        let again = match auth_monaco::secrets(self.lookup) {
            Ok(creds) => self.reader.register_again(creds).await,
            Err(e) => Err(e),
        };
        match again {
            Ok(()) => self
                .report
                .fact(format_args!("the same session keys were registered again")),
            Err(why) => self.report.fact(format_args!(
                "the same session keys were not registered again: {why}"
            )),
        }
        self.report.end(Came::Ok);
    }

    fn finish(mut self) -> Result<Outcome, String> {
        let head = vec![
            if self.opts.production {
                "network: Monaco's PRODUCTION, real money, every order of the pair's smallest size; \
                 a declared probe's registry, seeded flat by hand (decision 0193)"
            } else {
                "network: Monaco's testnet; a declared testnet run's registry, seeded flat by hand \
                 (decision 0067)"
            }
            .to_owned(),
            format!("market: {}", self.opts.symbol),
            format!(
                "timer: {} s, set again every {} ms; it was accepted {} times",
                self.opts.timer.as_secs(),
                self.opts.quarter().as_millis(),
                self.timer.get().count
            ),
            format!("order-entry sessions opened: {}", self.opened),
            "the journal beside this file holds account data and stays with the owner".to_owned(),
        ];
        // Every handle on the journal goes, so that its writer ends.
        drop(self.journal.take());
        drop(self.link);
        if let Some(Err(e)) = self.writing.take().map(|w| w.close()) {
            self.report.fail(format!("the journal's writer: {e}"));
        }
        let path = self.opts.evidence_dir.join("report.md");
        fs::write(&path, self.report.markdown("monaco_testnet", &head))
            .map_err(|e| format!("report.md: {e}"))?;
        let ok = self.report.ok();
        self.report.line(format_args!(
            "DONE {} report {}",
            if ok { "ok" } else { "failed" },
            path.display()
        ));
        Ok(Outcome { ok, report: path })
    }
}

/// What an order is for.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum How {
    PostOnly,
    Take,
    Reduce,
}

/// How long the readings took to be `right` for good: nothing when none was otherwise, `None` when
/// the last still is.
fn right_since<T: PartialEq>(readings: &[(Duration, T)], right: T) -> Option<Duration> {
    let kept = readings.iter().rev().take_while(|(_, read)| *read == right);
    let kept = kept.count();
    let first = readings.len() - kept;
    match (kept, first) {
        (0, _) => None,
        (_, 0) => Some(Duration::ZERO),
        _ => Some(readings[first].0),
    }
}

/// How an order ended, in a word.
fn ending(state: OrdState) -> &'static str {
    match state {
        OrdState::Terminal(TerminalKind::Filled) => "filled",
        OrdState::Terminal(TerminalKind::Canceled(_)) => "cancelled",
        OrdState::Terminal(TerminalKind::Expired) => "expired",
        OrdState::Terminal(TerminalKind::Rejected(_)) => "rejected",
        _ => "otherwise",
    }
}

/// What the text the wallet signed is like, in words.
fn told(text: &ChallengeText) -> String {
    let lines: Vec<&str> = text
        .lines
        .iter()
        .map(|l| l.as_deref().unwrap_or("(unnamed)"))
        .collect();
    format!(
        "the text the wallet signs {}: the session key in it {:?}, {} bytes, its lines: {}",
        if text.fits() {
            "is as the adapter requires"
        } else {
            "IS NOT as the adapter requires"
        },
        text.key,
        text.length,
        lines.join(", ")
    )
}

/// What the timer does to the account, said before anything is sent.
fn warning(opts: &Options) -> String {
    format!(
        "WARNING the timer cancels EVERY order this account has on {} when it fires, one you \
         placed by hand included. It fires {} s after it was last set: place nothing by hand there \
         until {} s after this program ends",
        opts.symbol,
        opts.timer.as_secs(),
        opts.timer.as_secs()
    )
}

/// The account's label in the lease files: never an id of the account's.
fn account_label(opts: &Options) -> &'static str {
    if opts.production {
        "production"
    } else {
        "testnet"
    }
}

/// Whose the origins are, however they are spelled: the adapter admitted them, so they are this
/// machine's or those of the network asked for.
pub(crate) fn whose(opts: &Options) -> &'static str {
    let host = opts.rest_url.split_once("://").map_or("", |(_, rest)| rest);
    let local = ["localhost", "127.", "[::1]"];
    if local.iter().any(|name| host.starts_with(name)) {
        "a loopback test stub, not Monaco"
    } else if opts.production {
        "Monaco's production"
    } else {
        "Monaco's testnet"
    }
}

/// `reg` declared so that its market may be seeded flat by hand: an owner-assisted testnet run
/// (decision 0067), or on production a probe's place stages on this one market, which never arms any
/// other seed (0148, 0193).
pub(crate) fn declared(reg: Registry, production: bool) -> Registry {
    if production {
        reg.for_cod_probe(CodProbeRun::owner_supervised_places(INST))
    } else {
        reg.for_testnet_run(TestnetRun::owner_assisted())
    }
}

/// A registry so declared, its ledger and its link.
fn link(
    caps: MarketCapsConfig,
    keys: &LeaseKeys,
    order_caps: &OrderCaps,
    opts: &Options,
) -> Result<Rc<RefCell<Link>>, String> {
    let caps = PreTradeCaps::new()
        .with_market(INST, caps)
        .map_err(|e| format!("the caps: {e:?}"))?;
    let reg = Registry::with_caps(caps).with_lease_keys(keys.clone());
    let reg = declared(reg, opts.production);
    let bounds = LedgerConfig {
        max_age: Duration::from_secs(2 * 3_600),
        max_entries: 10_000,
    };
    let ledger = FillLedger::new(bounds, wall_now()).map_err(|e| e.to_string())?;
    let intent = opts.rest_timeout() + Duration::from_secs(1);
    let ladder = LadderConfig::new(intent, SNAPSHOT_LAG, Duration::from_secs(60), 2)
        .map_err(|e| format!("{e:?}"))?;
    let link = Link::new(reg, ledger, order_caps.clone(), ladder);
    Ok(Rc::new(RefCell::new(link)))
}
