//! grvt_session's run: the sub-account read, the session, then Stop, whatever came before it, then the report.
//!
//! **Two connections.** The [`Session`] places and cancels. The [`Reader`] is grvt_production's own socket,
//! which only reads: GRVT's position is compared with the one the fills add up to on it, every
//! [`CHECK`] and soon after each fill, and so is the account after Stop.
//!
//! **A position that disagrees** (decision 0201 item 3). Nothing is placed from the first reading that
//! disagrees; it is read once more [`REREAD`] later, and one that still disagrees, or that could not be read
//! either time, Stops the session.
//!
//! **Stop** turns the kill switch on, cancels every order of the session, waits until each ended, closes the
//! session, and then reads: each order not known to have ended by its id, since one missing from a list may
//! rest all the same (0201 item 2), the open orders, and the position. An order that will not go is left to
//! the timer, which nothing sets any more; what is still there after its time is named for the owner.
//!
//! **The report** holds no size, cap, price or id. An error may hold any of them, so it goes there by its
//! name alone, and whole to the terminal.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use fbc_core::{
    AccountLease, CidMint, ClientOrderId, Lots, MarketLease, Namespace, NamespaceLease, OrderCaps,
    SignedLots, SpecTable, TradingStatus, VenueCaps, VenueConfig, VenueFactory, encode_cid,
};
use fbc_journal::{JournalWriter, NonceSourceId, RedactionKey, SinkConfig, journal_queue};
use fbc_live::link::{Link, LinkHandler};
use fbc_live::positions::Reading;
use fbc_live::sizing::{LotCaps, UsdCaps, caps_in_lots};
use fbc_oms::{
    ExecutionPlanner, FillLedger, LeaseKeys, LedgerConfig, MarketCapsConfig, PlannerConfig,
    PreTradeCaps, Registry,
};
use fbc_runtime::{
    Connector, DeadManAuthority, DeadManSettings, ExecSession, ExecSessionConfig, HttpKeep,
    InFlight, IngestClock, Journal, Liveness, RandomNonces, RateLimiter, ReconnectPacing,
    ReservedBound, ResyncDeadline, RpcIds, SafetyReserve, WriteStall,
};
use fbc_venue_grvt::auth::EDGE_URL;
use fbc_venue_grvt::exec::{KEY_ORDER_EXPIRY, KEY_RPC_TIMEOUT};
use fbc_venue_grvt::{Grvt, KEY_EXEC_MODE, KEY_TRADE_WS_URL, MODE_ORDERS};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::args::Options;
use crate::auth_grvt::{self, Ask, Door, Refused};
use crate::grvt;
use crate::grvt_samples::{
    ACCOUNT, Lookup, RPC, VENUE, Wall, WallOf, in_words, ladder, millis, plural, run_key, whose,
};
use crate::reads::{Barred, Heard, Miss, OrderRow, PositionRow, Reader, Same, Told, Touch, touch};
use crate::report::{Came, Report};
use crate::session::{PATIENCE, POSITIONS, Parts, Quoting, REREAD, Session};
use crate::testnet::{ACCT, HighWater, INST, Lines, Out};

/// How often the touch is read and the quotes are planned.
const PASS: Duration = Duration::from_secs(1);
/// How often GRVT's position is compared with the one the fills add up to.
const CHECK: Duration = Duration::from_secs(15);
/// The wait between two tries to open the reading socket again.
const REOPEN: Duration = Duration::from_secs(4);
/// How long after the timer's time an order may still show before it is named for the owner.
const OVERDUE: Duration = Duration::from_secs(30);

/// How the run ended.
#[derive(Debug)]
pub struct Outcome {
    pub ok: bool,
    /// Where the report is (the tests read it; the program prints it).
    #[allow(dead_code)]
    pub report: PathBuf,
}

/// Runs the program: refusals first, before anything connects, then the session, Stop and the report. An
/// error is a refusal before any order-entry session.
pub async fn run(
    opts: &Options,
    lookup: Lookup<'_>,
    out: Out,
    wall: Wall,
    interrupt: impl Future<Output = ()>,
) -> Result<Outcome, String> {
    let all = async {
        let mut run = Run::prepare(opts, lookup, out, wall).await?;
        let mut session = None;
        // Dropped at any of its waits: what it holds across one is in `run` and `session`.
        let asked = tokio::select! {
            why = run.trade(&mut session) => Err(why),
            () = interrupt => Ok("you pressed Ctrl-C"),
            () = tokio::time::sleep(opts.duration) => Ok("--duration-s has passed"),
        };
        // What came with it, or was heard and not read yet, is a reason to Stop all the same.
        let ended = match (asked, &mut session) {
            (Ok(asked), Some(session)) => {
                run.absorb(session);
                run.trouble(session).map_or(Ok(asked), Err)
            }
            (ended, _) => ended,
        };
        match ended {
            Ok(why) => {
                run.report.fact(format_args!("it Stopped as asked: {why}"));
                run.report.end(Came::Ok);
            }
            Err(why) => {
                run.report.early = Some(why.clone());
                run.report.end(Came::Failed(why));
            }
        }
        if let Some(mut session) = session {
            run.stop(&mut session).await;
        }
        run.finish()
    };
    tokio::task::LocalSet::new().run_until(all).await
}

struct Run<'a> {
    opts: &'a Options,
    lookup: Lookup<'a>,
    wall: Wall,
    report: Report,
    cfg: VenueConfig,
    order_caps: OrderCaps,
    quoting: Quoting,
    connector: Connector,
    /// The order entry's limits, and the public reads'.
    limiter: RateLimiter,
    public: RateLimiter,
    journal: Option<Journal>,
    writing: Option<fbc_journal::WriterThread>,
    reader: Reader,
    /// When the reading socket was last tried again.
    tried: Option<Instant>,
    ns_lease: Option<NamespaceLease>,
    hwm: HighWater,
    /// Woken by whatever arrives.
    wake: Rc<Notify>,
    /// Since when the touch could not be read.
    blind: Option<Instant>,
    /// The market's position by GRVT's list as it was read last, or why it is not known.
    listed: Result<SignedLots, String>,
}

impl<'a> Run<'a> {
    /// Checks what can be checked, reads the market, and builds what the run keeps.
    async fn prepare(
        opts: &'a Options,
        lookup: Lookup<'a>,
        out: Out,
        wall: Wall,
    ) -> Result<Run<'a>, String> {
        // The origins first: the adapter's caps refuse any but GRVT's production ones or four loopback ones,
        // naming the key. Nothing has connected.
        let mut cfg = grvt::config(&opts.market());
        for (key, value) in [
            (KEY_EXEC_MODE, MODE_ORDERS.to_owned()),
            (EDGE_URL, opts.edge.clone()),
            (KEY_TRADE_WS_URL, opts.trade.clone()),
            (KEY_ORDER_EXPIRY, millis(opts.expiry())),
            (KEY_RPC_TIMEOUT, millis(RPC)),
        ] {
            cfg.insert(key, &value);
        }
        let caps: VenueCaps = Grvt.caps(&cfg).map_err(|e| e.to_string())?;
        let exec = caps.exec.as_ref().ok_or("the adapter declares no orders")?;
        let order_caps = exec.order.clone();
        let usd = UsdCaps::new(opts.resting_cap_usd, opts.inventory_cap_usd)
            .map_err(|e| e.to_string())?;
        // The credentials are read before anything is written or connects.
        let creds = auth_grvt::secrets(lookup)?;
        let limits = |limits| {
            let reserve = SafetyReserve::percent(10).expect("a valid reserve");
            RateLimiter::new(limits, reserve).map_err(|e| format!("{e:?}"))
        };
        let public = limits(&caps.limits)?;
        let limiter = limits(caps.exec_limits.as_deref().unwrap_or(&caps.limits))?;
        let connector = Connector::new(opts.proxy.clone());
        let door = Door::new(
            &cfg,
            creds,
            caps.clone(),
            connector.clone(),
            limiter.clone(),
        )?;

        let dir = &opts.evidence_dir;
        fs::create_dir(dir).map_err(|e| format!("--evidence-dir: {e}"))?;
        fs::create_dir_all(&opts.lease_dir).map_err(|e| format!("--lease-dir: {e}"))?;
        let ns = Namespace::new(opts.namespace);
        let ns_lease = NamespaceLease::acquire(&opts.lease_dir, ACCT, ns)
            .map_err(|e| format!("the client-id namespace's lease is held (another run?): {e}"))?;

        let report = Report::new(Lines {
            out,
            t0: std::time::Instant::now(),
        });
        report.line(format_args!(
            "THE MONEY IS REAL: {}, {}. Its orders are there to be filled, and a position is yours to close",
            whose(&opts.trade),
            opts.symbol
        ));
        report.line(format_args!(
            "WARNING the timer cancels EVERY order of the sub-account when it runs out, on every market, \
             one you placed by hand included. It runs out {} s after it was last set: place nothing there \
             until {} s after this program ends",
            opts.timer.as_secs(),
            opts.timer.as_secs()
        ));
        // On the terminal alone, never in a file (decision 0113).
        report.line(format_args!(
            "CAPS yours, in REAL MONEY: at most {} USD resting a side and {} USD held",
            opts.resting_cap_usd, opts.inventory_cap_usd
        ));

        let factory = (&Grvt as &dyn VenueFactory, &cfg, &caps);
        let spec = grvt::read_market(factory, &opts.market(), INST, &connector, &public).await?;
        if spec.status != TradingStatus::Trading {
            return Err(format!("the market is not trading: {:?}", spec.status));
        }
        let size = opts.size.checked_div(spec.size_step.get());
        let size = size.filter(|lots| lots.is_integer());
        let size = size.and_then(|lots| lots.to_i64()).and_then(Lots::new);
        let qty = size.ok_or("--size: not a whole number of the market's size steps")?;

        let key = Arc::new(RedactionKey::new(&run_key()?).map_err(|e| format!("journal: {e}"))?);
        let bounds = SinkConfig {
            budget_bytes: 64 << 20,
            soft_limit_pct: 90,
        };
        let (sink, drain) =
            journal_queue(bounds, Arc::clone(&key)).map_err(|e| format!("journal: {e}"))?;
        let writer = JournalWriter::create(dir.join("journal"), 0, key)
            .map_err(|e| format!("journal: {e}"))?;
        let writing = drain.spawn(writer).map_err(|e| format!("journal: {e}"))?;
        let wake = Rc::new(Notify::new());
        Ok(Run {
            hwm: HighWater::at(&opts.lease_dir, ns),
            quoting: Quoting {
                spec,
                qty,
                usd,
                away_bps: opts.away_bps,
            },
            opts,
            lookup,
            wall,
            report,
            cfg,
            order_caps,
            connector,
            limiter,
            public,
            journal: Some(Journal::new(Rc::new(RefCell::new(sink)))),
            writing: Some(writing),
            reader: Reader::new(door, Rc::clone(&wake)),
            tried: None,
            ns_lease: Some(ns_lease),
            wake,
            blind: None,
            listed: Err("it was never read".to_owned()),
        })
    }

    /// Everything before Stop: ends with why the session Stops.
    async fn trade(&mut self, session: &mut Option<Session>) -> String {
        self.report.begin("account");
        let caps = match self.account().await {
            Ok(caps) => caps,
            Err(why) => return why,
        };
        self.report.end(Came::Ok);
        self.report.begin("session");
        match self.open(caps) {
            Ok(opened) => self.quote(session.insert(opened)).await,
            Err(why) => why,
        }
    }

    /// `what` went wrong: the error by its name for the report, and whole on the terminal alone.
    fn says(&self, what: &str, e: &str) -> String {
        self.report.line(format_args!("NOTE {what}: {e}"));
        in_words(what, e)
    }

    /// The sub-account read, and empty, and the size admitted on both sides at the touch now: the caps in
    /// lots.
    async fn account(&mut self) -> Result<LotCaps, String> {
        self.reader.open().await?;
        let read = |list: &str, miss: Miss| format!("the {list}: {miss}");
        let orders = self.reader.open_orders().await;
        let orders = orders.map_err(|miss| read("open orders", miss))?.len();
        let positions = self.reader.positions().await;
        let positions = positions.map_err(|miss| read(POSITIONS, miss))?.len();
        if orders + positions > 0 {
            return Err(format!(
                "the sub-account is not empty: {orders} open order{} and {positions} position{}. No \
                 order-entry session is opened and no timer is set",
                plural(orders),
                plural(positions)
            ));
        }
        self.report.fact(format_args!(
            "the sub-account holds no open order and no position"
        ));
        let touch = self.touch().await.map_err(|why| match why {
            Refused::Other(why) => why,
            why => barred(&why).why().unwrap_or_default().to_owned(),
        })?;
        let wanted = self.quoting.wanted(touch, SignedLots(0));
        if let Some((side, why)) = wanted.left_out.first() {
            return Err(format!("--size: at the touch now no {side:?}: {why}"));
        }
        self.report.fact(format_args!(
            "the size fits both your caps on both sides at the touch now"
        ));
        let (_, ask) = self.quoting.behind(touch);
        let highest = ask.and_then(|px| self.quoting.price(px));
        let highest = highest.ok_or("no price on the market's grid")?;
        let step = self.quoting.step();
        Ok(caps_in_lots(&self.quoting.usd, highest, highest, step))
    }

    async fn touch(&self) -> Result<Touch, Refused> {
        touch(
            &self.connector,
            &self.public,
            &self.opts.data_rest,
            &self.quoting.spec,
        )
        .await
    }

    /// Opens the session. It places nothing until the timer is set and its first reading is applied.
    fn open(&mut self, caps: LotCaps) -> Result<Session, String> {
        let (opts, ns) = (self.opts, Namespace::new(self.opts.namespace));
        // The ids of the whole session, their mark kept on disk before any is used: two a pass.
        let persisted = self.hwm.read();
        let persisted =
            persisted.map_err(|e| self.says("the client ids' mark could not be read", &e))?;
        let lease = self.ns_lease.take().ok_or("no namespace lease")?;
        let mint = CidMint::new(
            lease,
            self.order_caps.client_id,
            persisted,
            0,
            (self.wall)(),
        );
        let reserved = mint.high_water() + 2 * (opts.duration.as_secs() + 60);
        let kept = self.hwm.write(reserved);
        kept.map_err(|e| self.says("the client ids' mark could not be kept on disk", &e))?;

        let symbol = &self.quoting.spec.venue_symbol;
        let caps = PreTradeCaps::new()
            .with_market(
                INST,
                MarketCapsConfig {
                    inventory: Some(caps.inventory),
                    resting: Some(caps.resting),
                },
            )
            .map_err(|e| self.says("the caps", &format!("{e:?}")))?;
        let keys =
            LeaseKeys::new(VENUE, ACCOUNT, &self.order_caps).with_market(INST, symbol.clone());
        let reg = Registry::with_caps(caps).with_lease_keys(keys);
        let bounds = LedgerConfig {
            max_age: Duration::from_secs(4 * 3_600),
            max_entries: 100_000,
        };
        let ledger = FillLedger::new(bounds, (self.wall)())
            .map_err(|e| self.says("the fill ledger", &format!("{e:?}")))?;
        let ladder = ladder().map_err(|e| self.says("the Unknown ladder", &format!("{e:?}")))?;
        let link = Link::new(reg, ledger, self.order_caps.clone(), ladder);
        let link = Rc::new(RefCell::new(link));
        let held = |e: String| self.says("a lease is not to be had (another run?)", &e);
        let account = AccountLease::acquire(&opts.lease_dir, VENUE, ACCOUNT)
            .map_err(|e| held(format!("{e:?}")))?;
        let market = MarketLease::acquire(&opts.lease_dir, VENUE, ACCOUNT, symbol)
            .map_err(|e| held(format!("{e:?}")))?;
        let bps = fbc_core::Bps(f64::from(opts.requote_bps));
        let planner = PlannerConfig::new(bps, Lots::ZERO, Duration::ZERO)
            .map_err(|e| self.says("the planner", &format!("{e:?}")))?;

        let mut specs = SpecTable::new();
        specs.insert(self.quoting.spec.clone());
        let quarter = opts.quarter();
        let secs = Duration::from_secs;
        let bound = || ReservedBound::new(16, 16).expect("a valid bound");
        let cfg = ExecSessionConfig {
            venue: &Grvt,
            cfg: self.cfg.clone(),
            creds: auth_grvt::secrets(self.lookup)?,
            acct: ACCT,
            account_wide_cod_authority: None,
            dead_man: Some(DeadManSettings {
                length: opts.timer,
                interval: quarter,
                margin: quarter,
            }),
            // --sole-trader, and the warning printed first: the timer cancels every order of the
            // sub-account.
            dead_man_authority: Some(DeadManAuthority::for_account(ACCT, VENUE, ACCOUNT, [INST])),
            dead_man_lease: Some(account),
            rpc_ids: RpcIds::default(),
            ns,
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
            clock: IngestClock::with_wall(WallOf(Arc::clone(&self.wall))),
            nonces: Box::new(RandomNonces::os()),
            nonce_source: NonceSourceId(1),
            conn: 1,
            limiter: self.limiter.clone(),
            write_stall: WriteStall::new(secs(10)).expect("a window"),
            resync_deadline: ResyncDeadline::new(secs(60)).expect("a minute"),
            // The timer's answers alone come every quarter of it.
            liveness: Liveness::new((quarter * 2).max(secs(60)), secs(1))
                .expect("a window and a margin"),
            http_max_body: 1 << 20,
            http_keep: HttpKeep::none(),
            outbound: bound(),
            in_flight: InFlight::new(bound()),
        };
        let handler = LinkHandler {
            link: Rc::clone(&link),
            wake: Box::new({
                let wake = Rc::clone(&self.wake);
                move || wake.notify_waiters()
            }),
        };
        let (mut session, control) = ExecSession::new(cfg, handler)
            .map_err(|e| self.says("the order-entry session", &format!("{e:?}")))?;
        if let Some(journal) = &self.journal {
            // At the journal's soft limit the market goes to Cancel-only (decision 0139).
            journal.cancel_only_at_soft_limit(link.borrow_mut().reg().cancel_only_trip());
            session.set_journal(journal.clone());
        }
        let orders = session.orders();
        link.borrow_mut().attach(session.orders(), ACCT);
        let ended = Rc::new(RefCell::new(None));
        let task = tokio::task::spawn_local({
            let (ended, wake) = (Rc::clone(&ended), Rc::clone(&self.wake));
            async move {
                let why = match session.run().await {
                    Ok(()) => "it stopped".to_owned(),
                    Err(e) => format!("{e:?}"),
                };
                *ended.borrow_mut() = Some(why);
                wake.notify_waiters();
            }
        });
        Ok(Session::new(Parts {
            link,
            orders,
            control,
            task,
            ended,
            planner: ExecutionPlanner::new(planner),
            caps: self.order_caps.clone(),
            mint,
            reserved,
            lease: market,
        }))
    }

    /// The session's loop, one pass after another. Ends with why it Stops.
    async fn quote(&mut self, session: &mut Session) -> String {
        let mut pass = Instant::now();
        loop {
            self.absorb(session);
            if let Some(why) = self.trouble(session) {
                return why;
            }
            let was = session.started;
            session.start();
            if session.started && !was {
                self.report.fact(format_args!(
                    "the timer was set, the first reading showed the market flat, and it was Started"
                ));
                self.report.line(format_args!("STARTED"));
            }
            self.tend().await;
            session.clear();
            if Instant::now() >= pass {
                pass = Instant::now() + PASS;
                session.ladder();
                if session.started && self.reader.up() && Instant::now() >= session.check_at {
                    self.compare(session).await;
                }
                if self.may_plan(session) {
                    self.requote(session).await;
                }
            }
            self.rest(pass).await;
        }
    }

    /// Waits until something arrives, `until`, or a moment has passed.
    async fn rest(&self, until: Instant) {
        let moment = Instant::now() + Duration::from_millis(200);
        let _ = tokio::time::timeout_at(until.min(moment), self.wake.notified()).await;
    }

    fn absorb(&mut self, session: &mut Session) {
        session.absorb(&mut self.report);
        let symbol = self.quoting.spec.venue_symbol.as_wire();
        for heard in self.reader.heard() {
            match heard {
                // The session's own socket tells of its market alone. A stream begins with the past, of which
                // only what is still open matters.
                Heard::Order(row, _, told) if row.inst != symbol => {
                    if told == Told::Live || !row.over() {
                        session.elsewhere();
                    }
                }
                Heard::Fill(row, _, Told::Live) if row.inst != symbol => session.elsewhere(),
                Heard::Order(..) | Heard::Fill(..) => {}
                Heard::Lost(why) => self
                    .report
                    .line(format_args!("NOTE on the reading socket: {why}")),
            }
        }
    }

    /// Why the session Stops, if it does.
    fn trouble(&self, session: &Session) -> Option<String> {
        if let Some(why) = session.trouble() {
            return Some(why);
        }
        if let Some(why) = self.reader.barred().why() {
            return Some(why.to_owned());
        }
        let blind = self.blind.is_some_and(|since| since.elapsed() >= PATIENCE);
        if blind {
            return Some("the touch could not be read for 30 s".to_owned());
        }
        let down = self.reader.down_for();
        down.is_some_and(|down| down >= PATIENCE)
            .then(|| "the reading socket was lost, and not back in 30 s".to_owned())
    }

    /// Opens the reading socket again, if it was lost, no more often than [`REOPEN`].
    async fn tend(&mut self) {
        let lately = self.tried.is_some_and(|at| at.elapsed() < REOPEN);
        if self.reader.up() || lately || self.reader.barred().region {
            return;
        }
        self.tried = Some(Instant::now());
        let opened = match self.reader.open().await {
            Ok(()) => "was opened again".to_owned(),
            Err(why) => format!("did not open again: {why}"),
        };
        self.report
            .line(format_args!("NOTE the reading socket {opened}"));
    }

    /// Whether orders may be placed or moved now: nothing is that the positions could not be compared after.
    fn may_plan(&self, session: &mut Session) -> bool {
        self.reader.up() && session.may_plan()
    }

    /// Reads the touch and plans behind it, unless something came meanwhile that forbids it.
    async fn requote(&mut self, session: &mut Session) {
        let read = self.touch().await;
        self.absorb(session);
        let touch = match read {
            Ok(touch) => touch,
            Err(why) => {
                match barred(&why).why() {
                    Some(why) => session.stops(why),
                    None if self.blind.is_none() => {
                        self.report
                            .line(format_args!("NOTE the touch cannot be read: {why:?}"));
                        self.blind = Some(Instant::now());
                    }
                    None => {}
                }
                return;
            }
        };
        self.blind = None;
        if self.trouble(session).is_none() && self.may_plan(session) {
            session.plan(&self.quoting, touch, &self.report);
        }
    }

    /// Compares GRVT's position with the one the fills add up to: read once, and once more [`REREAD`] later
    /// when the first reading disagrees.
    async fn compare(&mut self, session: &mut Session) {
        // A fill heard while it is read asks for the next one sooner.
        session.check_at = Instant::now() + CHECK;
        let (before, second) = (session.inventory(), session.watch.is_some());
        let read = self.reader.positions().await;
        self.absorb(session);
        if session.watch.is_some() && !second {
            // A resync disagreed meanwhile. This reading was asked for before that, so it is not the second
            // one, which stays due.
            return;
        }
        let after = session.inventory();
        let venue = match read {
            Ok(rows) => self.on_market(&rows),
            Err(miss) => Err(miss.to_string()),
        };
        self.listed = venue.clone();
        // A fill heard while the list was read may be in it or not.
        let registry = match venue {
            Ok(listed) if listed == before => before,
            _ => after,
        };
        let reading = Reading {
            at: session.now(),
            venue,
            registry,
            fills: session.fills as usize,
        };
        session.judge(reading, &mut self.report);
    }

    /// The market's position among `rows`, flat when none is there.
    fn on_market(&self, rows: &[PositionRow]) -> Result<SignedLots, String> {
        let symbol = self.quoting.spec.venue_symbol.as_wire();
        if rows.iter().any(|row| row.inst != symbol) {
            return Err("a position on another market is there".to_owned());
        }
        let size: Decimal = rows.iter().map(|row| row.size).sum();
        let lots = size.checked_div(self.quoting.spec.size_step.get());
        let lots = lots.filter(|lots| lots.is_integer());
        let lots = lots.and_then(|lots| lots.to_i64()).map(SignedLots);
        lots.ok_or_else(|| "it is no whole number of lots".to_owned())
    }

    // -- Stop

    async fn stop(&mut self, session: &mut Session) {
        self.report.begin("stop");
        self.report.line(format_args!("STOPPING"));
        // What Stopped it is told already.
        session.take_trouble();
        session.kill();
        let until = Instant::now() + PATIENCE;
        loop {
            self.absorb(session);
            session.ladder();
            // A connection lost meanwhile comes back within this wait, and is swept again.
            session.clear();
            let over = session.cleared() || session.ended.borrow().is_some();
            if over || Instant::now() >= until {
                break;
            }
            self.rest(until).await;
        }
        session.close().await;
        self.absorb(session);
        let closed = Instant::now();
        if session.live().is_empty() {
            self.report.fact(format_args!(
                "the kill switch is on, every order of the session was seen to end, and the session is closed"
            ));
        } else {
            self.report
                .fail("not every order was seen to end by its cancel".to_owned());
        }
        if let Some(why) = session.take_trouble() {
            self.report.fail(why);
        }
        self.look(session, closed + self.opts.timer + OVERDUE).await;
        self.look_at_position(session).await;
        session.link.borrow_mut().reg().disarm(INST);
        self.report.end(Came::Ok);
    }

    /// Reads until no order of the session rests, for as long as the timer may take to cancel one, and names
    /// what is left.
    async fn look(&mut self, session: &Session, until: Instant) {
        let mut over = BTreeSet::new();
        let mut waiting = false;
        loop {
            self.tend().await;
            for cid in session.live() {
                if !over.contains(&cid.seq()) && self.is_over(session, cid).await {
                    over.insert(cid.seq());
                }
            }
            let left = session.live().len() - over.len();
            let listed = self.reader.open_orders().await;
            if left == 0 && listed.as_ref().is_ok_and(Vec::is_empty) {
                self.report.fact(format_args!(
                    "read after it: every order of the session ended, and no order is open on the sub-account"
                ));
                return;
            }
            if Instant::now() >= until {
                return self.name_left(left, listed.map(|rows| rows.len()));
            }
            if !std::mem::replace(&mut waiting, true) {
                self.report.line(format_args!(
                    "WAITING up to {} s for the timer: an order may still rest",
                    (until - Instant::now()).as_secs() + 1
                ));
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// Whether GRVT's own row of the order says that it is over.
    async fn is_over(&mut self, session: &Session, cid: ClientOrderId) -> bool {
        let ask = {
            let link = session.link.borrow();
            let vid = link.registry().get(cid).and_then(|order| order.vid());
            match (vid, encode_cid(&self.order_caps.client_id, cid)) {
                (Some(vid), _) => Ask::ById(vid.as_str().to_owned()),
                (None, Ok(wire)) => Ask::ByOurId(wire.as_str().to_owned()),
                (None, Err(_)) => return false,
            }
        };
        // A row of another order says nothing of this one.
        let is_it = |row: &OrderRow| match &ask {
            Ask::ById(vid) => row.vid.as_ref() == Some(vid),
            Ask::ByOurId(wire) => row.is_of(wire) == Same::Yes,
            _ => false,
        };
        let row = self.reader.order(&ask).await;
        row.is_ok_and(|row| row.is_some_and(|row| is_it(&row) && row.over()))
    }

    fn name_left(&mut self, left: usize, listed: Result<usize, Miss>) {
        self.report
            .fail("not every order was seen to end".to_owned());
        if left > 0 {
            self.report.owner(format_args!(
                "{left} order{} of the session's not seen to end. None can rest longer than {} s after it was \
                 placed, when what it was signed with expires: look on GRVT's site and cancel what is there",
                plural(left),
                self.opts.expiry().as_secs()
            ));
        }
        match listed {
            Ok(0) => {}
            Ok(open) => self.report.owner(format_args!(
                "{open} open order{} on the sub-account: look on GRVT's site and cancel what is there",
                plural(open)
            )),
            Err(miss) => self.report.owner(format_args!(
                "whether an order is open is not known ({miss}): look on GRVT's site"
            )),
        }
    }

    /// Compares the position after Stop, and names one that is left.
    async fn look_at_position(&mut self, session: &mut Session) {
        session.watch = None;
        self.compare(session).await;
        if session.watch.is_some() {
            tokio::time::sleep(REREAD).await;
            self.tend().await;
            self.compare(session).await;
        }
        if let Some(why) = session.take_trouble() {
            self.report.fail(why);
        }
        match &self.listed {
            Ok(SignedLots(0)) => self
                .report
                .fact(format_args!("read after it: the market's position is flat")),
            Ok(_) => self.report.owner(format_args!(
                "a position on {} is left: it is yours to close on GRVT's site",
                self.opts.symbol
            )),
            Err(why) => self.report.owner(format_args!(
                "what position is left is not known ({why}): look on GRVT's site"
            )),
        }
        let (places, cancels) = session.link.borrow().sent_counts();
        self.report.fact(format_args!(
            "{places} order{} and {cancels} cancel request{} were sent, {} fill{} came, and the session connected \
             {} time{}",
            plural(places),
            plural(cancels),
            session.fills,
            plural(session.fills as usize),
            session.opens,
            plural(session.opens as usize)
        ));
    }

    // -- the report

    fn finish(mut self) -> Result<Outcome, String> {
        // Every handle on the journal goes, so that its writer ends.
        drop(self.journal.take());
        if let Some(Err(e)) = self.writing.take().map(|w| w.close()) {
            self.report
                .line(format_args!("NOTE the journal's writer: {e}"));
            self.report
                .fail("the journal was not written whole".to_owned());
        }
        let ok = self.report.ok();
        let head = [
            format!(
                "network: {}, under the adapter's orders mode (decision 0201)",
                whose(&self.opts.trade)
            ),
            format!("market: {}", self.opts.symbol),
            format!(
                "timer: {} s, set again every {} ms; the session was to last {} s",
                self.opts.timer.as_secs(),
                self.opts.quarter().as_millis(),
                self.opts.duration.as_secs()
            ),
            "you confirmed with --sole-trader what this program cannot check: nothing else trades the \
             sub-account or sets its timer, it holds no trigger order, no other sub-account spends the main \
             account's rate limits, and the API key may only trade"
                .to_owned(),
            "a plumbing test, not a strategy: nothing here says whether quoting on GRVT pays".to_owned(),
            "the journal beside this file holds account data, sizes and prices among it, and stays with the \
             owner"
                .to_owned(),
        ];
        let path = self.opts.evidence_dir.join("report.md");
        fs::write(&path, self.report.markdown("grvt_session", &head))
            .map_err(|e| format!("report.md: {e}"))?;
        self.report.line(format_args!(
            "DONE {} report {}",
            if ok { "ok" } else { "failed" },
            path.display()
        ));
        Ok(Outcome { ok, report: path })
    }
}

/// What a refused read of the touch says of everything after it.
fn barred(why: &Refused) -> Barred {
    Barred {
        region: *why == Refused::Region,
        rate: *why == Refused::Rate,
    }
}
