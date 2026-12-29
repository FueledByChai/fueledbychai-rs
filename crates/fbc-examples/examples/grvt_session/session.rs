//! The session's order side: one fbc-runtime `ExecSession` on GRVT's adapter, its events routed into an
//! fbc-oms registry by fbc-live's [`Link`], and what is read of them.
//!
//! [`Session::absorb`] reads each of the link's notes once. Whatever it does not expect becomes the
//! session's [`Session::trouble`], which Stops the run: nothing here tries to trade on through a doubt
//! (decision 0201 item 3).

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use crate::link::{Link, Note};
use fbc_core::{
    CancelReason, Channel, CidMatch, CidMint, ClientOrderId, ConnState, InstrumentSpec,
    LoginRefusal, Lots, MarketLease, MonoNs, NotSentReason, OpKind, OrderCaps, Reject, RejectKind,
    Side, SignedLots, SubmitOutcome, Ticks, Tif, TradingStatus, VenueMode,
};
use fbc_live::positions::{Next, PositionWatch, Reading, Verdict, resync_reading};
use fbc_live::reconcile::{fills_behind, unreconciled};
use fbc_live::sizing::{LeftOut, Market, SideQuote, UsdCaps, admit_side};
use fbc_live::sweep::{RateHold, Sweep, SweepEnd, SweepState};
use fbc_oms::{
    Batching, DesiredBook, DesiredQuote, ExecutionPlanner, Leases, OrdState, PlanVenue,
    PositionCheck, RateView, ReduceFallback, Routed, TerminalKind,
};
use fbc_runtime::{DrainBound, ExecControl, ExecOrders};
use rust_decimal::Decimal;
use tokio::time::Instant;

use crate::grvt_samples::{in_words, moved};
use crate::reads::{Barred, Touch};
use crate::report::Report;
use crate::testnet::{ACCT, INST};

/// How long a connection, a cancel or a disagreement between GRVT's streams may take to come right.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// How long an order may be in doubt before the session Stops.
const DOUBT: Duration = Duration::from_secs(60);
/// How long a request refused for its rate holds everything back when GRVT gives no time.
const RATE_HOLD: Duration = Duration::from_secs(5);
/// The least time between two resyncs asked for: they share GRVT's budget of 25 lists in 10 s with the
/// account's other reads.
const RESYNC_PACE: Duration = Duration::from_secs(10);
/// How soon after a fill or a new connection the positions are compared.
const SOON: Duration = Duration::from_secs(2);

/// How long after a reading of the position that disagrees it is read once more.
pub const REREAD: Duration = Duration::from_secs(10);
/// The report's name for GRVT's list of positions.
pub const POSITIONS: &str = "positions";
const STRANGER: &str = "an order that is not the session's is on the sub-account";

/// What is quoted, and under what.
pub struct Quoting {
    pub spec: InstrumentSpec,
    pub qty: Lots,
    pub usd: UsdCaps,
    pub away_bps: u32,
}

/// The two quotes a touch asks for, and why a side has none.
pub struct Wanted {
    pub book: DesiredBook,
    pub left_out: Vec<(Side, &'static str)>,
}

impl Quoting {
    /// The size of one lot.
    pub fn step(&self) -> Decimal {
        self.spec.size_step.get() * self.spec.multiplier
    }

    pub fn price(&self, px: Ticks) -> Option<Decimal> {
        self.spec.price_grid.px_of(px)?.to_decimal()
    }

    /// The bid and the ask `--away-bps` behind `touch`, to a tick, on the market's grid.
    pub fn behind(&self, touch: Touch) -> (Option<Ticks>, Option<Ticks>) {
        let grid = &self.spec.price_grid;
        let bid = grid.floor_valid(moved(touch.bid, self.away_bps, false));
        let ask = grid.ceil_valid(moved(touch.ask, self.away_bps, true));
        (bid.filter(|px| px.0 > 0), ask)
    }

    /// The desired book at `touch` with the position at `position`. A side whose order either cap or GRVT's
    /// smallest order value does not admit at the price now has none.
    pub fn wanted(&self, touch: Touch, position: SignedLots) -> Wanted {
        let mut wanted = Wanted {
            book: DesiredBook::new(INST),
            left_out: Vec::new(),
        };
        let (bid, ask) = self.behind(touch);
        for (side, px) in [(Side::Buy, bid), (Side::Sell, ask)] {
            match self.admitted(side, px, touch, ask, position) {
                Ok(px) => wanted.book.set(
                    side,
                    0,
                    DesiredQuote {
                        px,
                        qty: self.qty,
                        tif: Tif::Gtc,
                        channel: Channel::Public,
                        post_only: true,
                        reduce_only: false,
                        reducing: false,
                        tag: 0,
                        reduce_fallback: ReduceFallback::KeepReduceOnly,
                    },
                ),
                Err(why) => wanted.left_out.push((side, why)),
            }
        }
        wanted
    }

    fn admitted(
        &self,
        side: Side,
        px: Option<Ticks>,
        touch: Touch,
        highest: Option<Ticks>,
        position: SignedLots,
    ) -> Result<Ticks, &'static str> {
        const OFF: &str = "there is no price for it on the market's grid";
        let ticks = px.ok_or(OFF)?;
        let px = self.price(ticks).ok_or(OFF)?;
        let mark = self.price(touch.ask).ok_or(OFF)?;
        let market = Market {
            step: self.step(),
            mark,
            // A position is judged at the highest price in sight.
            inventory_at: highest.and_then(|px| self.price(px)).unwrap_or(mark),
            min_notional: self
                .spec
                .min_notional
                .map(|min| Decimal::from_i128_with_scale(min.nanos, 9)),
        };
        let quote = SideQuote {
            side,
            qty: self.qty,
            px,
        };
        match admit_side(&self.usd, &market, quote, position) {
            Ok(()) => Ok(ticks),
            Err(LeftOut::AboveRestingCap) => Err("its order would be past your resting cap"),
            Err(LeftOut::PastInventoryCap) => Err("a fill of it would pass your inventory cap"),
            Err(LeftOut::BelowMinimum | LeftOut::BelowMinimumAtMark) => {
                Err("its order would be under GRVT's smallest order value")
            }
        }
    }
}

/// An open order-entry session and what was heard on it.
pub struct Session {
    pub link: Rc<RefCell<Link>>,
    pub orders: ExecOrders,
    pub control: ExecControl,
    pub task: tokio::task::JoinHandle<()>,
    /// Why its run ended, once it did.
    pub ended: Rc<RefCell<Option<String>>>,
    pub planner: ExecutionPlanner,
    /// The venue's caps with no amend, which GRVT has none of: a change is a cancel and then a place.
    pub caps: OrderCaps,
    pub mint: CidMint,
    /// The client ids up to this one are kept on disk as used.
    pub reserved: u64,
    /// The market's lease until Start takes it.
    pub lease: Option<MarketLease>,
    pub started: bool,
    /// Since when its connection is down.
    pub down: Option<Instant>,
    /// Whether this connection's own reading of the account was applied, and whether the orders of ours
    /// still open are to be cancelled before anything is placed on it.
    resynced: bool,
    sweep_due: bool,
    sweep: Option<(Sweep, Instant)>,
    /// Whether it Stops: each sweep is then Stop's own, on whatever connection.
    stopping: bool,
    hold: RateHold,
    /// The position GRVT's stream reported last on this connection.
    streamed: Option<SignedLots>,
    /// The orders that ended with fewer fills heard than GRVT stated.
    behind: Vec<ClientOrderId>,
    /// Since when the streams disagree, and since when an order is in doubt.
    apart: Option<Instant>,
    doubt: Option<Instant>,
    resync_at: Instant,
    /// The comparison of GRVT's position with the fills', once a first reading disagreed.
    pub watch: Option<PositionWatch>,
    /// When the positions are compared next.
    pub check_at: Instant,
    pub fills: u32,
    /// How often it connected.
    pub opens: u32,
    /// What Stops the session, the first thing that did.
    trouble: Option<String>,
    /// Whether an order not the session's was shown open.
    stranger: bool,
    /// What was last said of the sides left out, so that it is said once.
    said: String,
}

/// What a session is made of beside its own state.
pub struct Parts {
    pub link: Rc<RefCell<Link>>,
    pub orders: ExecOrders,
    pub control: ExecControl,
    pub task: tokio::task::JoinHandle<()>,
    pub ended: Rc<RefCell<Option<String>>>,
    pub planner: ExecutionPlanner,
    pub caps: OrderCaps,
    pub mint: CidMint,
    pub reserved: u64,
    pub lease: MarketLease,
}

impl Session {
    pub fn new(parts: Parts) -> Session {
        let now = Instant::now();
        Session {
            link: parts.link,
            orders: parts.orders,
            control: parts.control,
            task: parts.task,
            ended: parts.ended,
            planner: parts.planner,
            caps: OrderCaps {
                amend: None,
                ..parts.caps
            },
            mint: parts.mint,
            reserved: parts.reserved,
            lease: Some(parts.lease),
            started: false,
            down: Some(now),
            resynced: false,
            sweep_due: true,
            sweep: None,
            stopping: false,
            hold: RateHold::new(RATE_HOLD).expect("not zero"),
            streamed: None,
            behind: Vec::new(),
            apart: None,
            doubt: None,
            resync_at: now,
            watch: None,
            check_at: now,
            fills: 0,
            opens: 0,
            trouble: None,
            stranger: false,
            said: String::new(),
        }
    }

    /// The shard's clock.
    pub fn now(&self) -> MonoNs {
        self.orders.now().0
    }

    /// What the fills add up to.
    pub fn inventory(&self) -> SignedLots {
        self.link.borrow().registry().inventory(INST)
    }

    /// The orders not known to have ended.
    pub fn live(&self) -> Vec<ClientOrderId> {
        self.link.borrow().live_on(INST)
    }

    /// Stops the session for `why`, unless something already did.
    pub fn stops(&mut self, why: impl Into<String>) {
        self.trouble.get_or_insert(why.into());
    }

    /// What Stopped it, taken: what comes after is Stop's own.
    pub fn take_trouble(&mut self) -> Option<String> {
        self.trouble.take()
    }

    /// Why the session is to Stop, if it is.
    pub fn trouble(&self) -> Option<String> {
        if let Some(why) = &self.trouble {
            return Some(why.clone());
        }
        if let Some(why) = self.ended.borrow().as_ref() {
            return Some(in_words("the order-entry session ended by itself", why));
        }
        let past =
            |since: Option<Instant>, limit| since.is_some_and(|since| since.elapsed() >= limit);
        let sweeping = self.sweep.as_ref().map(|(_, since)| *since);
        for (since, limit, why) in [
            (
                self.down,
                PATIENCE,
                "the order-entry session was not connected for 30 s",
            ),
            (
                sweeping,
                PATIENCE,
                "the orders of the connection before were not all seen to end in 30 s",
            ),
            (
                self.apart,
                PATIENCE,
                "GRVT's order, fill and position streams did not agree for 30 s",
            ),
            (self.doubt, DOUBT, "an order was in doubt for a minute"),
        ] {
            if past(since, limit) {
                return Some(why.to_owned());
            }
        }
        None
    }

    // -- what was heard

    /// Reads what the link noted since the last call.
    pub fn absorb(&mut self, report: &mut Report) {
        let (notes, failures) = {
            let mut link = self.link.borrow_mut();
            // An order in doubt is judged by its state, below.
            drop(link.take_ladder_notes());
            (link.forget(usize::MAX), link.take_login_failures())
        };
        for (_, failure) in failures {
            let barred = Barred {
                region: failure.class == LoginRefusal::Region,
                rate: failure.status == Some(429),
            };
            report.line(format_args!(
                "NOTE a login before a connection: {failure:?}"
            ));
            if let Some(why) = barred.why() {
                self.stops(why);
            } else if failure.class == LoginRefusal::Credential {
                self.stops("GRVT refused the order-entry session's login");
            }
        }
        for note in notes {
            if let Some((sweep, _)) = &mut self.sweep {
                sweep.observe(&self.link.borrow(), &note);
            }
            self.take(note, report);
        }
        let shown = self.link.borrow().registry().not_ours_shown(INST);
        let stranger = shown.nameless || !shown.ids.is_empty();
        if stranger && !std::mem::replace(&mut self.stranger, true) {
            self.stops(STRANGER);
        }
        let doubt = {
            let link = self.link.borrow();
            // On the Unknown ladder: its place, or a cancel of it, was not answered.
            let unknown = |cid: &ClientOrderId| {
                let order = link.registry().get(*cid);
                order.is_some_and(|order| order.unknown_since().is_some())
            };
            link.live_on(INST).iter().any(unknown)
        };
        self.doubt = doubt.then(|| self.doubt.unwrap_or_else(Instant::now));
    }

    fn take(&mut self, note: Note, report: &mut Report) {
        match note {
            Note::Outcome {
                rpc,
                outcome,
                ours: true,
                ..
            } => {
                let cancel = self.link.borrow().is_cancel_on(rpc, INST);
                self.answered(cancel, &outcome, report);
            }
            // The timer's refreshes, which the session itself acts on.
            Note::Outcome { ours: false, .. } => {}
            Note::Submitted { sent: Err(why), .. } => self.not_sent(why, report),
            Note::Submitted { sent: Ok(()), .. } => {}
            Note::Order(Routed::Ours(cid, _)) => self.moved_on(cid),
            // A stream begins with the account's past, orders of an earlier run among it: one that is not
            // the session's matters while it is open, which the registry shows (below) and every resync.
            Note::Order(_) | Note::Orphan { .. } => {}
            Note::Fill {
                unexplained: true, ..
            } => self.stops("a fill that is not the session's came"),
            Note::Fill { ours, seen, .. } => {
                if ours {
                    self.fills += 1;
                    report.line(format_args!(
                        "FILL {seen}; the fills now add up to {} lots",
                        self.inventory().0
                    ));
                    self.compare_soon();
                }
            }
            Note::Position { inst, qty } => {
                if inst == INST {
                    self.streamed = Some(qty);
                }
            }
            Note::Resynced {
                report: found,
                snapshot,
            } => {
                let mut orders = snapshot.orders.iter();
                let ours = orders.all(|order| matches!(order.cid, Some(CidMatch::Ours(_))));
                if !ours || !found.untracked.is_empty() {
                    self.stops(STRANGER);
                }
                if !found.unsettled.is_empty() {
                    self.stops("a fill could not be placed against GRVT's first position");
                }
                if !found.on_demand {
                    self.resynced = true;
                }
                let differs = |check: &PositionCheck| matches!(check, PositionCheck::Desync { inst, .. } if *inst == INST);
                // A first reading that disagrees like any other. One already waiting is read again anyway.
                if self.watch.is_none() && found.checks.iter().any(differs) {
                    let (at, held) = (self.now(), self.inventory());
                    let fills = self.fills as usize;
                    self.judge(resync_reading(&found, INST, at, held, fills), report);
                }
                self.compare_soon();
            }
            Note::ResyncRefused(why) => {
                report.line(format_args!("NOTE a reading of the account: {why}"));
                self.stops("a reading of the account could not be applied");
            }
            Note::AsyncReject { op, reject, .. } => {
                self.refused(op != OpKind::Place, &reject, report);
            }
            Note::Problem(what) => {
                report.line(format_args!("NOTE {what}"));
                self.stops("the session's events could not all be applied");
            }
            Note::LoginRefused(why) => {
                report.line(format_args!("NOTE {why}"));
                self.stops("the order-entry session's login was refused");
            }
            Note::EpochEnd { why, .. } => {
                report.line(format_args!("NOTE the connection ended: {why}"));
                self.down.get_or_insert_with(Instant::now);
                self.resynced = false;
                self.sweep_due = true;
                self.sweep = None;
                self.streamed = None;
            }
            Note::Conn(ConnState::Authenticated) => {
                self.down = None;
                self.opens += 1;
            }
            Note::Conn(_) => {}
            Note::Unprotected { left, .. } => {
                if !left.is_empty() {
                    self.stops("an order the timer may not cover could not be cancelled");
                }
            }
            Note::CancelNotOurs { .. } => {
                self.stops("an order ended, and not by this program");
            }
        }
    }

    /// An event of the order `cid`, applied. Nothing but this program ends an order of the session's: one that
    /// ended for another reason Stops it, unless it is of the connection before, whose orders are being cleared
    /// away, or would have crossed.
    fn moved_on(&mut self, cid: ClientOrderId) {
        let (state, behind) = {
            let link = self.link.borrow();
            let Some(order) = link.registry().get(cid) else {
                return;
            };
            (order.state(), fills_behind(order))
        };
        let OrdState::Terminal(how) = state else {
            return;
        };
        if behind && !self.behind.contains(&cid) {
            self.behind.push(cid);
        }
        let clearing = self.sweep_due || self.sweep.is_some();
        let other = match how {
            TerminalKind::Canceled(why) => {
                !matches!(why, CancelReason::Requested | CancelReason::PostOnly)
            }
            how => how == TerminalKind::Expired,
        };
        if other && !clearing {
            self.stops(in_words(
                "an order ended, and not by this program",
                &format!("{how:?}"),
            ));
        }
    }

    fn compare_soon(&mut self) {
        // A re-read already due keeps its time.
        if self.watch.is_none() {
            self.check_at = self.check_at.min(Instant::now() + SOON);
        }
    }

    /// Judges a reading of GRVT's position against the one the fills add up to: one that disagrees is read
    /// once more [`REREAD`] later, and nothing is placed meanwhile.
    pub fn judge(&mut self, reading: Reading, report: &mut Report) {
        if !reading.agrees() {
            // On the terminal alone.
            let read = match &reading.venue {
                Ok(lots) => format!("{} lots", lots.0),
                Err(why) => format!("as nothing: {why}"),
            };
            report.line(format_args!(
                "NOTE GRVT's position reads {read}, and the fills add up to {} lots",
                reading.registry.0
            ));
        }
        let mut watch = match self.watch.take() {
            Some(watch) => watch,
            None => PositionWatch::new(REREAD).expect("not zero"),
        };
        match watch.judge(reading) {
            Next::ReadAgainAt(_) => {
                self.check_at = Instant::now() + REREAD;
                self.watch = Some(watch);
            }
            Next::Done(Verdict::Agrees(_)) => report.lag(POSITIONS, Some(Duration::ZERO)),
            Next::Done(Verdict::Cleared(..)) => report.lag(POSITIONS, Some(REREAD)),
            Next::Done(Verdict::Persists(_, last)) => {
                report.missed(POSITIONS, REREAD);
                self.stops(if last.venue.is_ok() {
                    "GRVT's position differs from the one the fills add up to, and still did when read again \
                     10 s later"
                } else {
                    "GRVT's position could not be read, nor 10 s later"
                });
            }
        }
    }

    /// Something of another market was heard on the reading socket: nothing there is the session's.
    pub fn elsewhere(&mut self) {
        if !std::mem::replace(&mut self.stranger, true) {
            self.stops("an order or a trade on another market is on the sub-account");
        }
    }

    fn answered(&mut self, cancel: bool, outcome: &SubmitOutcome, report: &Report) {
        match outcome {
            SubmitOutcome::Accepted { .. } => {}
            // The ladder asks about it, and it is never sent again.
            SubmitOutcome::Unknown => {
                report.line(format_args!("NOTE a request was not answered"));
                // A sweep under way sends no such cancel again: it begins again.
                self.sweep_due |= cancel && self.sweep.is_some();
            }
            SubmitOutcome::NotSent(why) => self.not_sent(*why, report),
            SubmitOutcome::Rejected(reject) => self.refused(cancel, reject, report),
        }
    }

    fn not_sent(&mut self, why: NotSentReason, report: &Report) {
        report.line(format_args!("NOTE a request was not sent: {why:?}"));
        match why {
            NotSentReason::Disconnected | NotSentReason::StaleAuthorization => {}
            NotSentReason::RateBudget | NotSentReason::Backpressure => self.hold_back(None),
            _ => self.stops(format!("a request could not be sent ({why:?})")),
        }
    }

    fn hold_back(&mut self, retry_after: Option<Duration>) {
        let now = self.now();
        self.hold.refused(retry_after, now);
    }

    fn refused(&mut self, cancel: bool, reject: &Reject, report: &Report) {
        let what = if cancel { "a cancel" } else { "an order" };
        report.line(format_args!("NOTE {what} was refused: {:?}", reject.kind));
        match reject.kind {
            RejectKind::RateLimited { retry_after } => self.hold_back(retry_after),
            // The touch moved through it: it is placed again behind the next one.
            RejectKind::PostOnlyWouldCross if !cancel => {}
            RejectKind::AlreadyTerminal(_) | RejectKind::NotFound if cancel => {}
            _ => self.stops(in_words(
                &format!("GRVT refused {what}"),
                &format!("{:?}", reject.kind),
            )),
        }
    }

    // -- what is sent

    /// Starts the market once the timer is set and the first reading shows it flat.
    pub fn start(&mut self) {
        if self.started || !self.resynced || !self.orders.may_place() {
            return;
        }
        let Some(lease) = self.lease.take() else {
            return;
        };
        let started = {
            let mut link = self.link.borrow_mut();
            let reg = link.reg();
            if reg.position(INST) == Some(SignedLots(0)) {
                reg.start(INST, Leases::market(lease))
                    .map(|_| ())
                    .map_err(|e| in_words("the market could not be Started", &format!("{e:?}")))
            } else {
                Err("the session's first reading does not show the market flat".to_owned())
            }
        };
        match started {
            Ok(()) => self.started = true,
            Err(why) => self.stops(why),
        }
    }

    /// One pass of the Unknown ladder, and a resync when an order waits for one, no more often than
    /// [`RESYNC_PACE`]: no list ends an order here, so a doubt asks for one at every pass.
    pub fn ladder(&mut self) {
        let now = self.now();
        let mut link = self.link.borrow_mut();
        if link.ladder(&self.orders, now).resync_wanted && Instant::now() >= self.resync_at {
            // One refused is asked for again at a later pass.
            let _ = link.resync(&self.orders);
            self.resync_at = Instant::now() + RESYNC_PACE;
        }
    }

    /// Cancels the orders of the connection before, until all of them ended.
    pub fn clear(&mut self) {
        if self.sweep_due && self.resynced {
            self.sweep_due = false;
            let end = if self.stopping {
                SweepEnd::AtStop
            } else {
                SweepEnd::BeforePlaces
            };
            let mut link = self.link.borrow_mut();
            let (sweep, _) = Sweep::start(&mut link, &self.orders, ACCT, INST, end);
            // One that begins again has the time that is left.
            let since = self
                .sweep
                .take()
                .map_or_else(Instant::now, |(_, since)| since);
            self.sweep = Some((sweep, since));
        }
        self.poll_sweep();
    }

    /// Turns the kill switch on; [`Session::clear`] then cancels every order of ours on the market, on the
    /// connection there is or the next one.
    pub fn kill(&mut self) {
        self.link.borrow_mut().reg().kill(INST);
        self.stopping = true;
        self.sweep_due = true;
        self.sweep = None;
    }

    /// Whether every order of ours was seen to end, and no cancel waits for its answer.
    pub fn cleared(&self) -> bool {
        self.sweep.is_none() && self.live().is_empty()
    }

    fn poll_sweep(&mut self) {
        let now = self.now();
        let over = self.sweep.as_mut().is_none_or(|(sweep, _)| {
            let mut link = self.link.borrow_mut();
            sweep.poll(&mut link, &self.orders, &self.hold, now).state == SweepState::Ended
        });
        if over {
            self.sweep = None;
        }
    }

    /// Whether orders may be placed or moved now: connected behind the timer, nothing of an earlier
    /// connection left, no refusal for the rate in force, and GRVT's position the one the fills add up to,
    /// on its streams and by the last reading.
    pub fn may_plan(&mut self) -> bool {
        let agrees = {
            let link = self.link.borrow();
            let watched = link.live_on(INST);
            let inventory = link.registry().inventory(INST);
            let (reg, behind) = (link.registry(), &mut self.behind);
            unreconciled(reg, self.streamed, inventory, &watched, behind).is_none()
        };
        self.apart = (!agrees).then(|| self.apart.unwrap_or_else(Instant::now));
        self.started
            && agrees
            && self.watch.is_none()
            && !self.sweep_due
            && self.sweep.is_none()
            && !self.hold.held(self.now())
            && self.orders.may_place()
    }

    /// Closes the difference between what `touch` asks for and what rests, by one pass of the planner: what
    /// waits for an answer waits for the next.
    pub fn plan(&mut self, quoting: &Quoting, touch: Touch, report: &Report) {
        if self.mint.high_water() + 2 > self.reserved {
            return self.stops("the client ids kept for the session are used up");
        }
        let wanted = quoting.wanted(touch, self.inventory());
        let mut said: Vec<String> = Vec::new();
        for (side, why) in &wanted.left_out {
            said.push(format!("no {side:?}: {why}"));
        }
        let now = self.now();
        let mut link = self.link.borrow_mut();
        let venue = PlanVenue {
            caps: &self.caps,
            account_mode: VenueMode::Normal,
            market_mode: VenueMode::Normal,
            // GRVT refuses what the market's status refuses, and that Stops the session.
            status: TradingStatus::Trading,
            rates: RateView::new(Vec::new()),
            batching: Batching::One,
        };
        let plan = self
            .planner
            .plan(&wanted.book, link.reg(), &venue, ACCT, &mut self.mint, now);
        let plan = match plan {
            Ok(plan) => plan,
            Err(e) => {
                drop(link);
                return self.stops(in_words("the planner refused the pass", &format!("{e:?}")));
            }
        };
        for refused in &plan.refused {
            said.push(format!("no {:?}: {:?}", refused.side, refused.why));
        }
        for planned in plan.commands {
            if let Err(e) = link.submit(&self.orders, planned.auth) {
                said.push(format!("not submitted: {e}"));
            }
        }
        drop(link);
        let said = said.join("; ");
        if said != self.said {
            report.line(format_args!(
                "QUOTING {}",
                if said.is_empty() { "both sides" } else { &said }
            ));
            self.said = said;
        }
    }

    /// Closes the session once what it was sent has been read. The timer is not set again.
    pub async fn close(&mut self) {
        let bound = DrainBound::new(Duration::from_secs(3)).expect("a bound");
        self.control.drain_then_stop(bound);
        let over = tokio::time::timeout(Duration::from_secs(10), &mut self.task).await;
        if over.is_err() {
            self.task.abort();
            let _ = (&mut self.task).await;
        }
    }
}
