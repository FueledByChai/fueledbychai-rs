//! What an order-entry session takes commands through, and the deadlines of the requests it
//! wrote (FBC-0ga, decision 0057).
//!
//! [`ExecOrders`] is the only way a command reaches an [`ExecSession`](crate::ExecSession)'s
//! codec: an order-affecting one (a place, an amend, a batch of places, a cancel, a cancel-many
//! or an instrument cancel-all) only as the [`Authorization`] fbc-oms issued for it, which the
//! submission consumes (0013 rule 2, 0045), and one that affects no order as a
//! [`ControlCommand`]. Neither takes a [`VenueCommand`]
//! (`tests/submit_compile_fail.rs`). A submission is given its [`RpcId`] at once and waits for
//! the session's next turn on its thread, which encodes it and tells the handler what became of
//! it ([`ExecHandler::on_submitted`](crate::ExecHandler::on_submitted)).
//!
//! The commands waiting are bounded by the consumer's [`ReservedBound`], a Normal bound plus a
//! reserve for Safety traffic; one submitted past it is refused as it is submitted,
//! [`SubmitRefusal::Backpressure`], nothing of it kept (decision 0105).
//!
//! [`Rpcs`] holds each written request's deadline until the first event that answers it
//! ([`ExecEvent::answers`](fbc_core::ExecEvent::answers)); one still unanswered at its deadline
//! is handed to the codec's `on_rpc_timeout`, once, which reports it `Unknown` (0005, 0014
//! item 3). A request asked as an HTTP request is also cleared by the call to the codec's
//! `on_http` for it, and its deadline stands only once the epoch that asked has ended, since
//! until then its result always comes back to `on_http` (FBC-m8vm, decision 0081).
//! It also holds each such request's place in the consumer's [`InFlight`] table, taken when a
//! submitted command is admitted at its encode and given back when the request is settled, not
//! written, or the session ends (decision 0105).
//!
//! [`ExecOrders::resync`] asks the session for a resync mid-epoch on a venue that declares it
//! (decision 0171): not a command, so it takes no request id, outcome, deadline in the request
//! table, place in the outbound bound or place in the in-flight table, and it is refused at
//! once, nothing kept, as a [`ResyncRefusal`].

use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fbc_core::{
    AccountKey, ConnKey, InstrumentId, MonoNs, NotSentReason, RpcCall, RpcId, Stamp, TrafficClass,
    VenueCommand, VenueOrderSnapshot, WallNs,
};
use fbc_journal::{Record, WriteRes};
use fbc_oms::{Authorization, ControlCommand, Handed};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::bounds::{InFlight, ReservedBound};
use crate::exec_gate::{DeadManPlan, Gate};
use crate::journal::Journal;
use crate::session_core::IngestClock;

/// Why [`ExecOrders`] took no command. Nothing of it reached the session.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum SubmitRefusal {
    /// The authorization is for another account than the session's.
    OtherAccount,
    /// The session has run, its run included dropped once polled, or was dropped, or its drain has
    /// begun ([`ExecOrders::ended`]; decisions 0169, 0172 item 2): it takes no more commands.
    Ended,
    /// Not sent, `NotSent(Backpressure)`: the commands already waiting for the connection fill
    /// the bound its class may use (design §5.4, decision 0105). Nothing of it reached the
    /// session; it was given request id `rpc`, under which the refusal is journaled as a write
    /// result, and which no other submission is given. The consumer settles it exactly as an
    /// [`ExecHandler::on_submitted`](crate::ExecHandler::on_submitted) receipt for `rpc` not
    /// sent for `Backpressure`: a place or a batch item by `NotSent(Backpressure)` through
    /// `Registry::on_outcome`, an amend by `Registry::amend_sent` under `rpc` and then that
    /// outcome (Codex P1 r4312949568 on PR #174), and plans again. Its authorization was spent.
    Backpressure {
        /// The request id the refused submission was given.
        rpc: RpcId,
    },
}

impl fmt::Display for SubmitRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SubmitRefusal::OtherAccount => "the authorization is for another account",
            SubmitRefusal::Ended => "the order-entry session has ended",
            SubmitRefusal::Backpressure { .. } => {
                "the commands waiting for the connection fill the bound its class may use"
            }
        })
    }
}

impl std::error::Error for SubmitRefusal {}

/// Why [`ExecOrders::resync`] took no request (decision 0171 item 1), checked in this order.
/// Nothing of it was kept.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ResyncRefusal {
    /// The session has run, its run included dropped once polled, or was dropped, or its drain has
    /// begun ([`ExecOrders::ended`]; decisions 0169 item 5, 0172 item 2).
    Ended,
    /// The venue's caps declare no on-demand resync (`OrderCaps::resync_on_demand`).
    Unsupported,
    /// The current epoch does not place ([`ExecOrders::may_place`] is false): not
    /// authenticated, its arm not accepted, its own resync not ended, or its rotation due
    /// (decisions 0058, 0160); or, behind a venue's dead-man timer, a timer's first refresh not
    /// accepted, or its protection ended (decisions 0182 items 4 and 9, 0196 item 3).
    NotReady,
    /// A request taken on this epoch has not ended: one resync in flight at a time (item 5).
    InFlight,
    /// The buckets refused the last on-demand resync's reads, and would not admit them yet, or
    /// could never admit them as Normal traffic (item 3).
    RateBudget,
}

impl fmt::Display for ResyncRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ResyncRefusal::Ended => "the order-entry session has ended",
            ResyncRefusal::Unsupported => "the venue declares no on-demand resync",
            ResyncRefusal::NotReady => "the order-entry epoch does not place",
            ResyncRefusal::InFlight => "an on-demand resync has not ended",
            ResyncRefusal::RateBudget => "the buckets refused the last on-demand resync's reads",
        })
    }
}

impl std::error::Error for ResyncRefusal {}

/// How long [`ExecOrders::resync`] is refused [`ResyncRefusal::RateBudget`] after the buckets
/// refused an on-demand resync's reads (decision 0171 item 3).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum OnDemandHold {
    /// Not refused.
    None,
    /// Until the buckets would admit the refused reads.
    Until(Instant),
    /// For the rest of the session: they could never admit them as Normal traffic.
    Never,
}

/// What was submitted: the authorization fbc-oms issued for an order-affecting command, kept
/// until the command is encoded so fbc-oms's submit-time re-check (decision 0060) runs then, in
/// `ExecSession::send` just before the encode, not at queue time (decisions 0057, 0062; PR #87
/// Reviewer B B7), or a command that affects no order. Until the session takes it over, at its
/// turn (it has one while the order connection waits to connect or reconnect too), as a drain
/// begins, or as it is refused for want of room, a dropped authorization releases its orders
/// (decision 0152): one refused for another account or an ended session, and one still waiting
/// when the session ends.
pub(crate) enum Submitted {
    Authorized(Authorization),
    Control(VenueCommand),
}

/// A submitted command the session took ([`Submitted::take`]): an authorization taken over
/// ([`Authorization::hand_over`]), whose drop releases nothing, as everything the session does
/// with it from then on is reported, to the handler or, refused for want of room, by the refusal
/// (decision 0152), or a control command.
pub(crate) enum Taken {
    Handed(Handed),
    Control(VenueCommand),
}

impl Taken {
    /// The command to encode.
    pub(crate) fn command(&self) -> &VenueCommand {
        match self {
            Taken::Handed(handed) => handed.command(),
            Taken::Control(cmd) => cmd,
        }
    }

    /// The traffic class its frames are charged as ([`Submitted::class`]).
    pub(crate) fn class(&self) -> TrafficClass {
        match self {
            Taken::Handed(handed) => handed.command().traffic_class(),
            Taken::Control(_) => TrafficClass::Normal,
        }
    }

    /// What it was submitted as, never encoded and never reported: an authorization given back
    /// unspent ([`Handed::unencoded`]), for a session that failed before its codec saw it
    /// (decisions 0057, 0100).
    pub(crate) fn unencoded(self) -> Submitted {
        match self {
            Taken::Handed(handed) => Submitted::Authorized(handed.unencoded()),
            Taken::Control(cmd) => Submitted::Control(cmd),
        }
    }
}

impl Submitted {
    /// Taken by the session: an authorization taken over, before anything checks, encodes or
    /// reports it (decision 0152).
    pub(crate) fn take(self) -> Taken {
        match self {
            Submitted::Authorized(auth) => Taken::Handed(auth.hand_over()),
            Submitted::Control(cmd) => Taken::Control(cmd),
        }
    }

    /// The command it carries, read only.
    #[cfg(test)]
    pub(crate) fn command(&self) -> &VenueCommand {
        match self {
            Submitted::Authorized(auth) => auth.command(),
            Submitted::Control(cmd) => cmd,
        }
    }

    /// The traffic class its frames are charged as (decision 0073) and the session's bounds
    /// admit it under (decision 0105): an authorized order command's own
    /// ([`VenueCommand::traffic_class`]), so cancels and reducing orders may use the safety
    /// reserves; every control command normal traffic, whatever its label. The consumer submits
    /// control commands without authorization or count (the Unknown ladder's order queries, an
    /// arm, the fee query), so they stop at each Normal bound and never take what cancels and
    /// reducing orders need (design §4.10 step 7; Reviewer B RB-e8i-1 on PR #113); a dead-man
    /// refresh it submits waits as they do and is never sent (decision 0182 item 7). The
    /// session's own arm, one per epoch, and its own dead-man refreshes are charged their label.
    pub(crate) fn class(&self) -> TrafficClass {
        match self {
            Submitted::Authorized(auth) => auth.command().traffic_class(),
            Submitted::Control(_) => TrafficClass::Normal,
        }
    }
}

/// A command waiting for the session's next turn.
pub(crate) struct Queued {
    pub(crate) rpc: RpcId,
    pub(crate) item: Submitted,
    /// The epoch whose stream was authenticated when it was submitted, if one was: it is sent
    /// only on that epoch.
    pub(crate) epoch: Option<u32>,
    /// The input being handled on the shard when it was submitted, if one was, which its write
    /// is attributed to (decision 0100).
    pub(crate) origin: Option<Stamp>,
}

/// The request ids one account's order-entry sessions give, counted up across them: the
/// consumer builds one per account and hands a clone to each session it builds for the account
/// ([`ExecSessionConfig::rpc_ids`](crate::ExecSessionConfig::rpc_ids)), so an answer or an
/// `Unknown` for one session's request is never matched to an earlier session's request whose
/// fate fbc-oms still waits on (decision 0057; PR #87 Reviewer B B2).
#[derive(Clone, Debug, Default)]
pub struct RpcIds {
    /// The last id given; the first is one past the counter's start.
    last: Arc<AtomicU64>,
}

impl RpcIds {
    /// Ids from one past `last` on: for a consumer that resumes the account's ids from where its
    /// journal left them. [`RpcIds::default`] gives ids from 1.
    pub fn after(last: RpcId) -> RpcIds {
        RpcIds {
            last: Arc::new(AtomicU64::new(last.0)),
        }
    }

    /// The next id.
    fn next(&self) -> RpcId {
        let give = |last: u64| last.checked_add(1);
        let last = self
            .last
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, give);
        RpcId(last.expect("an account gives fewer than u64::MAX request ids") + 1)
    }
}

/// What [`ExecOrders`] and its session share, on the session's thread.
pub(crate) struct Shared {
    acct: AccountKey,
    /// Where request ids are given from.
    ids: RpcIds,
    queue: RefCell<VecDeque<Queued>>,
    /// The bound on the commands waiting, Safety traffic having a reserve beyond its Normal
    /// part (decision 0105).
    bound: ReservedBound,
    /// The submissions refused for want of room in the queue.
    backpressured: Cell<u64>,
    /// The HTTP requests their last check kept from being written (decision 0181 item 2).
    last_check_refusals: Cell<u64>,
    /// Where such a refusal is journaled as a write result, once the consumer sets a journal.
    journal: RefCell<Option<Journal>>,
    /// The connection epoch the session is in, or waits to open: the one a refusal is journaled
    /// under.
    conn: Cell<ConnKey>,
    /// The request the shard host submitted from its ladder and may take back ([`Shared::keep`]).
    kept: Cell<Option<RpcId>>,
    /// That request, never to be sent, when it still waited as the session ended or was popped
    /// and never encoded: kept so the host can take it back (decision 0100). No other command
    /// is kept once the session ends (Codex P2 r4309350878 on PR #164).
    left: RefCell<Option<Queued>>,
    /// Wakes the session when a command is submitted.
    pub(crate) wake: Notify,
    /// The epoch whose stream the codec reported authenticated, while it lasts.
    ready: Cell<Option<u32>>,
    /// Whether that epoch takes places and amends yet: its cancel-on-disconnect arm and its
    /// resync (FBC-w19, decision 0058).
    pub(crate) gate: RefCell<Gate>,
    ended: Cell<bool>,
    /// Whether the session is taking the commands of a turn: one popped may still be encoding or
    /// writing (decision 0100).
    sending: Cell<bool>,
    /// The shard clock, whose input being handled a submission is attributed to.
    clock: IngestClock,
    /// The venue's caps declare an on-demand resync (decision 0171 item 2).
    on_demand: Cell<bool>,
    /// How long an on-demand resync is refused for the buckets (decision 0171 item 3).
    on_demand_hold: Cell<OnDemandHold>,
}

impl Shared {
    /// What the session for `acct` shares with its orders, its request ids from `ids`, its
    /// venue's protection per connection, re-armed on each when `rearm` and covering the
    /// orders already open when `covers_open`, its venue's amends keeping the venue id (or
    /// none taken) when `one_id`, each submission attributed to the input `clock` says is being
    /// handled, and the commands waiting bounded by `bound`.
    pub(crate) fn new(
        acct: AccountKey,
        ids: RpcIds,
        rearm: bool,
        covers_open: bool,
        one_id: bool,
        clock: IngestClock,
        bound: ReservedBound,
    ) -> Rc<Shared> {
        Rc::new(Shared {
            acct,
            ids,
            queue: RefCell::default(),
            bound,
            backpressured: Cell::new(0),
            last_check_refusals: Cell::new(0),
            journal: RefCell::new(None),
            conn: Cell::new(ConnKey { conn: 0, epoch: 0 }),
            kept: Cell::new(None),
            left: RefCell::default(),
            wake: Notify::new(),
            ready: Cell::new(None),
            gate: RefCell::new(Gate::new(rearm, covers_open, one_id)),
            ended: Cell::new(false),
            sending: Cell::new(false),
            clock,
            on_demand: Cell::new(false),
            on_demand_hold: Cell::new(OnDemandHold::None),
        })
    }

    /// The venue's protection is a dead-man timer, for each instrument or for the account,
    /// refreshed by `plan` (decisions 0182, 0196; [`Gate::set_dead_man`]).
    pub(crate) fn set_dead_man(&self, plan: DeadManPlan) {
        self.gate.borrow_mut().set_dead_man(plan);
    }

    /// The venue's caps declare an on-demand resync, which [`ExecOrders::resync`] then takes
    /// (decision 0171 item 2).
    pub(crate) fn serve_on_demand(&self) {
        self.on_demand.set(true);
    }

    /// The buckets refused an on-demand resync's reads: [`ExecOrders::resync`] is refused
    /// [`ResyncRefusal::RateBudget`] until `hold` passes (decision 0171 item 3).
    pub(crate) fn hold_on_demand(&self, hold: OnDemandHold) {
        self.on_demand_hold.set(hold);
    }

    /// What a decoder replay of a session hands its events through (FBC-tgt): the readiness and
    /// gate the live session's events move, built with the venue's gate flags (as
    /// [`Shared::new`] takes them), each event's input named on `clock` as it is handed on. It
    /// takes no command, so it is ended at once and serves no account.
    pub(crate) fn replaying(
        rearm: bool,
        covers_open: bool,
        one_id: bool,
        clock: IngestClock,
    ) -> Rc<Shared> {
        let bound = ReservedBound::new(1, 0).expect("one entry for Normal traffic is a bound");
        let ids = RpcIds::default();
        let acct = AccountKey::new(0);
        let shared = Shared::new(acct, ids, rearm, covers_open, one_id, clock, bound);
        shared.end();
        shared
    }

    /// The next request id, for a request the session sends of its own (its arm, a dead-man
    /// refresh).
    pub(crate) fn next_rpc(&self) -> RpcId {
        self.ids.next()
    }

    /// Gives `item` the next request id and queues it for the session's next turn, if the
    /// commands waiting leave room for its class (decision 0105): a Normal one while fewer than
    /// the bound's Normal part wait, a Safety one while fewer than the whole bound do. Otherwise
    /// it is refused, [`SubmitRefusal::Backpressure`] naming the request id it was given, with
    /// nothing of it kept (an authorization is taken over and dropped, spent, so the consumer's
    /// settlement of the refusal applies, decision 0152), the refusal counted and journaled as a
    /// write result under its class and that id. Refused for an ended session, an authorization
    /// is dropped unspent, releasing its orders.
    fn push(&self, item: Submitted) -> Result<RpcId, SubmitRefusal> {
        if self.ended.get() {
            return Err(SubmitRefusal::Ended);
        }
        let class = item.class();
        let rpc = self.ids.next();
        let waiting = u64::try_from(self.queue.borrow().len()).unwrap_or(u64::MAX);
        if !self.bound.admits(waiting, class) {
            self.backpressured.set(self.backpressured.get() + 1);
            self.journal_refusal(class, rpc);
            // Reported under `rpc`, which the consumer settles: taken over, so its drop
            // releases nothing (decision 0152).
            drop(item.take());
            return Err(SubmitRefusal::Backpressure { rpc });
        }
        let epoch = self.ready.get();
        let origin = self.clock.handling();
        let queued = Queued {
            rpc,
            item,
            epoch,
            origin,
        };
        self.queue.borrow_mut().push_back(queued);
        self.wake.notify_one();
        Ok(rpc)
    }

    /// Journals submission `rpc` of `class`, refused for want of room, as its write result, on
    /// the epoch the session is in or waits to open, at the shard clock's time.
    fn journal_refusal(&self, class: TrafficClass, rpc: RpcId) {
        if let Some(journal) = &*self.journal.borrow() {
            let (at, wall) = self.clock.now();
            let record = Record::WriteResult {
                at,
                conn: self.conn.get(),
                rpc: Some(rpc),
                result: WriteRes::NotSent(NotSentReason::Backpressure),
            };
            journal.record(class, wall, &record);
        }
    }

    /// The journal a refusal is recorded in from now on.
    pub(crate) fn set_journal(&self, journal: Journal) {
        *self.journal.borrow_mut() = Some(journal);
    }

    /// The connection epoch the session is in, or waits to open, from now on.
    pub(crate) fn set_conn(&self, conn: ConnKey) {
        self.conn.set(conn);
    }

    /// The command submitted first of those waiting.
    pub(crate) fn pop(&self) -> Option<Queued> {
        self.queue.borrow_mut().pop_front()
    }

    /// The submissions refused because the commands waiting filled their bound.
    pub(crate) fn backpressured(&self) -> u64 {
        self.backpressured.get()
    }

    /// A request's last check kept it from being written ([`crate::last_check`]).
    pub(crate) fn count_last_check_refusal(&self) {
        self.last_check_refusals
            .set(self.last_check_refusals.get() + 1);
    }

    /// The HTTP requests their last check kept from being written.
    pub(crate) fn last_check_refusals(&self) -> u64 {
        self.last_check_refusals.get()
    }

    /// Whether a command waits.
    pub(crate) fn waiting(&self) -> bool {
        !self.queue.borrow().is_empty()
    }

    /// One turn per command waiting now: a turn takes only those, so what is submitted while
    /// it runs waits for the next.
    pub(crate) fn waiting_now(&self) -> std::iter::RepeatN<()> {
        std::iter::repeat_n((), self.queue.borrow().len())
    }

    /// The session is taking a turn's commands (`true`), or has finished it.
    pub(crate) fn set_sending(&self, sending: bool) {
        self.sending.set(sending);
    }

    /// Whether the session holds no command: none waits, and none popped is still encoding or
    /// writing; or it has ended.
    pub(crate) fn idle(&self) -> bool {
        self.ended.get() || (!self.sending.get() && !self.waiting())
    }

    /// Takes back the command submitted as request `rpc` while it still waits for the session's
    /// turn, or, when it is the request [kept](Shared::keep), was left waiting when the session
    /// ended or popped and never encoded: nothing of it reached the codec (decision 0100; Codex
    /// P1 r4309207253, r4309350872 on PR #164).
    pub(crate) fn withdraw(&self, rpc: RpcId) -> Option<Submitted> {
        let mut queue = self.queue.borrow_mut();
        if let Some(at) = queue.iter().position(|queued| queued.rpc == rpc) {
            return queue.remove(at).map(|queued| queued.item);
        }
        let mut left = self.left.borrow_mut();
        let found = left.as_ref().is_some_and(|queued| queued.rpc == rpc);
        found
            .then(|| left.take())
            .flatten()
            .map(|queued| queued.item)
    }

    /// Request `rpc` is the shard host's to take back should the session end before encoding it
    /// ([`Shared::withdraw`]); it replaces the request kept before, which the host is done with.
    pub(crate) fn keep(&self, rpc: RpcId) {
        self.kept.set(Some(rpc));
    }

    /// Keeps `queued`, popped and never encoded or reported because the session failed first,
    /// for withdrawal when it is the request [kept](Shared::keep); any other is dropped, as
    /// decision 0057 has it (Codex P1 r4309350872 on PR #164).
    pub(crate) fn unsent(&self, queued: Queued) {
        if self.kept.get() == Some(queued.rpc) {
            *self.left.borrow_mut() = Some(queued);
        }
    }

    /// The shard clock, which names the input whose events are being handed on.
    pub(crate) fn clock(&self) -> &IngestClock {
        &self.clock
    }

    /// The epoch whose stream is authenticated, if one is.
    pub(crate) fn ready(&self) -> Option<u32> {
        self.ready.get()
    }

    pub(crate) fn set_ready(&self, epoch: Option<u32>) {
        self.ready.set(epoch);
    }

    /// The session's drain has begun (decision 0169 item 5), or it has run or dropped: it takes
    /// no more commands, none still waiting is sent, and none is in progress. Of those waiting,
    /// the request [kept](Shared::keep) is left for [`Shared::withdraw`], and the others are
    /// handed back in the order submitted. The epoch's readiness is kept: a drain's events still
    /// move it (0058), though nothing is placed.
    pub(crate) fn stop_taking(&self) -> Vec<Queued> {
        self.ended.set(true);
        self.sending.set(false);
        let waiting = std::mem::take(&mut *self.queue.borrow_mut());
        let kept = self.kept.get();
        let (left, back): (Vec<Queued>, Vec<Queued>) = waiting
            .into_iter()
            .partition(|queued| Some(queued.rpc) == kept);
        for queued in left {
            self.unsent(queued);
        }
        back
    }

    /// The session has run or dropped, or its run was dropped: no more commands, none still
    /// waiting is sent, and none is in progress; of those waiting only the request
    /// [kept](Shared::keep) is kept, for [`Shared::withdraw`]. The others are dropped
    /// unreported, an authorization unspent, so its orders are released (decision 0152).
    pub(crate) fn end(&self) {
        self.ready.set(None);
        drop(self.stop_taking());
    }
}

/// Submits commands to one account's order-entry session ([`ExecSession::orders`]
/// (crate::ExecSession::orders)), on the thread that drives it. Each submission is given its
/// request id at once; the session encodes it on its next turn, with an
/// [`EncodeCtx`](fbc_core::EncodeCtx) holding one nonce per item reserved from the consumer's
/// source, and tells the handler what became of it
/// ([`ExecHandler::on_submitted`](crate::ExecHandler::on_submitted)): sent, with the nonces
/// it used, or not sent and why. A sent request is never written again: one the venue leaves
/// unanswered is reported `Unknown` at its deadline (decision 0057). A submission the commands
/// already waiting leave no room for, under the consumer's outbound bound for its class, is
/// refused at once, [`SubmitRefusal::Backpressure`], nothing of it kept (decision 0105).
#[derive(Clone)]
pub struct ExecOrders {
    pub(crate) shared: Rc<Shared>,
}

impl fmt::Debug for ExecOrders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecOrders")
            .field("acct", &self.shared.acct)
            .finish_non_exhaustive()
    }
}

impl ExecOrders {
    /// The account the session trades.
    pub fn account(&self) -> AccountKey {
        self.shared.acct
    }

    /// Now on the session's shard clock, its [`IngestClock`], read as the session reads it:
    /// the monotonic time from the clock's origin and the wall time, a closed-loop replay's
    /// from its anchor (decision 0155 item 3). An input stamped next is stamped no earlier, so a
    /// holder of the session's handle times what it submits on the clock its inputs are stamped
    /// on (decision 0057).
    pub fn now(&self) -> (MonoNs, WallNs) {
        self.shared.clock.now()
    }

    /// Whether `other`'s session stamps on this session's shard clock, one [`IngestClock`] or a
    /// clone of it (decision 0155 item 3), read through the handle every submitter holds
    /// (decision 0057).
    pub fn shares_clock(&self, other: &ExecOrders) -> bool {
        self.shared.clock.same(&other.shared.clock)
    }

    /// Whether the session holds no command submitted through it (decision 0100).
    pub(crate) fn idle(&self) -> bool {
        self.shared.idle()
    }

    /// Whether the session has ended, so it takes no more commands (decision 0172 item 2): its
    /// run returned or was dropped, the session dropped, or its drain began (decision 0169 item
    /// 5). Never false again. A run's future dropped before its first poll started no run, so it
    /// stays false until the session runs and ends, or drops; under a shard host the same holds
    /// of the host's run.
    pub fn ended(&self) -> bool {
        self.shared.ended.get()
    }

    /// Keeps request `rpc` for withdrawal ([`Shared::keep`]).
    pub(crate) fn keep(&self, rpc: RpcId) {
        self.shared.keep(rpc);
    }

    /// The session's run was dropped, so it never sends what waits ([`Shared::end`]).
    pub(crate) fn end(&self) {
        self.shared.end();
    }

    /// Takes back request `rpc` while it still waits for the session's turn ([`Shared::withdraw`]).
    pub(crate) fn withdraw(&self, rpc: RpcId) -> Option<Submitted> {
        self.shared.withdraw(rpc)
    }

    /// Submits the order-affecting command fbc-oms authorized, spending the authorization: its
    /// request id, or why nothing was submitted (an authorization for another account, or a
    /// session that has ended or begun its drain, either dropped unspent, so its orders are
    /// released at its registry's next mutating call, decisions 0152 and 0169 item 5). The
    /// session keeps the authorization until its turn takes it over, before fbc-oms's
    /// submit-time re-check: one the check refuses is reported `NotSent(StaleAuthorization)`,
    /// nothing reserved or written (decisions 0057, 0060, 0062). One whose turn comes while the
    /// order connection waits to connect or reconnect, or still waiting when its drain begins, is
    /// taken over and reported `NotSent(Disconnected)`, not re-checked, which the consumer settles
    /// (decisions 0152, 0169 item 5); one still waiting when the session ends is dropped unspent
    /// and released.
    pub fn submit(&self, auth: Authorization) -> Result<RpcId, SubmitRefusal> {
        if auth.account() != self.shared.acct {
            return Err(SubmitRefusal::OtherAccount);
        }
        self.shared.push(Submitted::Authorized(auth))
    }

    /// Submits a command that affects no order: its request id, or [`SubmitRefusal::Ended`].
    /// The session reports a dead-man refresh `NotSent(Unsupported)`, since it alone refreshes
    /// the timers it is given authority for, and so too an arm on a venue whose protection is a
    /// dead-man timer, which takes none (decision 0182 items 2 and 7).
    pub fn submit_control(&self, cmd: ControlCommand) -> Result<RpcId, SubmitRefusal> {
        self.shared.push(Submitted::Control(cmd.into_command()))
    }

    /// Whether the session's current epoch takes places and amends (FBC-w19, decision 0058):
    /// the codec reported its stream authenticated, the venue finally accepted the
    /// cancel-on-disconnect arm the session sent then (or, where the protection outlives a
    /// connection, one on an earlier epoch), and the resync the session asked for then has
    /// pushed its `ResyncEnd` to the handler. It is true already while the handler is handed the
    /// last of those two, and a place submitted then goes out once the handler returns. Until then
    /// a place, a batch of places or an amend is `NotSent(Disconnected)`, with no nonce reserved
    /// and nothing written; a cancel, a cancel-many, an instrument cancel-all and a control
    /// command are not held. False once the session has ended or its drain has begun (decision
    /// 0169 item 5). An on-demand resync ([`ExecOrders::resync`]) changes nothing of it (decision
    /// 0171 item 4). Behind a venue's dead-man timer, which takes no arm, it waits in place of the
    /// arm for every timer's first refresh on the epoch, sent once the resync has ended, to be
    /// accepted (decision 0182 item 4), and is false again on every market once one timer's
    /// protection on the epoch has ended, read now on the session's shard clock and wall time
    /// ([`ExecOrders::now`]), since that ends the epoch (item 9); [`ExecOrders::may_place_on`]
    /// says where a timer's margin holds its market alone, or every market where the timer is the
    /// account's (decision 0196 item 3).
    pub fn may_place(&self) -> bool {
        let gate = self.shared.gate.borrow();
        let places = |epoch| gate.places(epoch, || self.shared.clock.now());
        self.shared.ready().is_some_and(places) && !self.shared.ended.get()
    }

    /// Asks the session for a resync on its current epoch (decision 0171): `Ok` once the request
    /// is taken. The first turn that finds it requested before taking the commands waiting asks
    /// the codec's resync at its end on the order connection, if the epoch still places then and
    /// the session is not stopped or draining: the turn under way when a handler takes it with
    /// that turn's input, the next turn when it is taken between turns, or, for a request taken
    /// while a turn takes its commands (from `on_submitted`, say), the turn after, so a cancel
    /// submitted with it goes first. The handler is told
    /// ([`ExecHandler::on_resync`](crate::ExecHandler::on_resync)) `Asked` as its first read is
    /// journaled, before that read is written, or `Unwritten` once none of it was written, unless
    /// the session stopped first. Its answer is handed on as
    /// `ResyncBegin`, its rows and `ResyncEnd`, or as `ResyncFailed`. It holds no place or amend
    /// while it runs. It is not a command: no request id, outcome or deadline in the request
    /// table, and no place in the outbound bound or the in-flight table. It is refused at once,
    /// nothing kept, in this order: the session ended or began its drain, the venue declares
    /// none, the epoch does not place, one taken on this epoch has not ended, or the buckets
    /// refused the last one's reads ([`ResyncRefusal`]).
    pub fn resync(&self) -> Result<(), ResyncRefusal> {
        let shared = &self.shared;
        if shared.ended.get() {
            return Err(ResyncRefusal::Ended);
        }
        if !shared.on_demand.get() {
            return Err(ResyncRefusal::Unsupported);
        }
        let mut gate = shared.gate.borrow_mut();
        let places = |epoch: &u32| gate.places(*epoch, || shared.clock.now());
        let Some(epoch) = shared.ready().filter(places) else {
            return Err(ResyncRefusal::NotReady);
        };
        if gate.on_demand_held(epoch) {
            return Err(ResyncRefusal::InFlight);
        }
        match shared.on_demand_hold.get() {
            OnDemandHold::Never => return Err(ResyncRefusal::RateBudget),
            OnDemandHold::Until(at) if Instant::now() < at => {
                return Err(ResyncRefusal::RateBudget);
            }
            OnDemandHold::Until(_) | OnDemandHold::None => {}
        }
        gate.request_on_demand(epoch);
        shared.wake.notify_one();
        Ok(())
    }

    /// Whether the session's current epoch takes places and amends on `inst`: it
    /// [may place](ExecOrders::may_place), and no order of ours on `inst` that its resync
    /// showed resting rests still unprotected (FBC-nvxn, decision 0080). Until then a place, a
    /// batch with an item on `inst`, or an amend on `inst` is `NotSent(Disconnected)`, counted
    /// ([`ExecCounters::unprotected_refusals`](crate::ExecCounters::unprotected_refusals)).
    /// Behind a venue's dead-man timer (decision 0182) it is false too on a market the
    /// consumer's authority does not name, where such a command is `NotSent(Unencodable)` (item
    /// 12), and from the margin before the end of the protection `inst` was given on the epoch,
    /// read now on the session's shard clock and wall time ([`ExecOrders::now`]), where it is
    /// `NotSent(Disconnected)`, counted
    /// ([`ExecCounters::margin_refusals`](crate::ExecCounters::margin_refusals), item 5).
    pub fn may_place_on(&self, inst: InstrumentId) -> bool {
        let gate = self.shared.gate.borrow();
        let open = !gate.dead_man() || gate.market_open(inst, self.shared.clock.now());
        self.may_place() && !gate.unprotected_on(inst) && open
    }

    /// The orders of ours this or an earlier epoch's resync showed resting that rest still
    /// unprotected: placed on an earlier epoch, so the epoch's cancel-on-disconnect arm may not
    /// cover them, on a venue that does not declare that it does (`covers_open_orders`); behind a
    /// venue's dead-man timer, only those on a market the consumer's authority does not name,
    /// which no refresh covers (decision 0182 items 10 and 12), or, where one timer covers the
    /// whole account, whose orders each refresh keeps resting with no session working them (0196
    /// item 6). Each holds its market until an order event or an order query's answer shows it
    /// ended; the consumer cancels them through fbc-oms
    /// ([`ExecHandler::on_unprotected`](crate::ExecHandler::on_unprotected)). Empty before the
    /// resync has ended, and once the session has ended or its drain has begun (decision 0169 item
    /// 5).
    pub fn unprotected(&self) -> Vec<VenueOrderSnapshot> {
        if self.may_place() {
            self.shared.gate.borrow().unprotected()
        } else {
            Vec::new()
        }
    }
}

/// The deadlines of the requests a session wrote, each until the first event that answers it,
/// and the places they hold in the consumer's table of requests in flight (decision 0105).
pub(crate) struct Rpcs {
    due: BinaryHeap<Reverse<(Instant, RpcId)>>,
    /// The requests written and neither answered nor timed out.
    live: HashSet<RpcId>,
    /// The requests asked as HTTP requests whose epoch has not ended: the connection epoch that
    /// asked and the deadline, which stands once that epoch ends (decision 0081).
    held: HashMap<RpcId, (ConnKey, Option<Instant>)>,
    /// The places the requests hold in the consumer's table, shared with the guard a run holds
    /// ([`Rpcs::give_back_on_drop`]).
    places: Rc<Places>,
}

/// The requests holding a place in the consumer's table of requests in flight: each live one,
/// and one admitted and not yet written.
struct Places {
    /// The table of requests in flight the session counts against.
    table: InFlight,
    held: RefCell<HashSet<RpcId>>,
}

impl Places {
    /// Gives back every place held.
    fn give_back_all(&self) {
        for _ in self.held.borrow_mut().drain() {
            self.table.release();
        }
    }
}

/// Held by a session's run, in its future: dropped, as the run ends or its future is dropped
/// mid-epoch, it gives back every place the session's requests hold, since nothing more is
/// reported for them (decision 0105; Codex P1 r4312949559 on PR #174).
pub(crate) struct GiveBack(Rc<Places>);

impl Drop for GiveBack {
    fn drop(&mut self) {
        self.0.give_back_all();
    }
}

/// Held by a session's run, in its future: dropped, as the run ends or its future is dropped
/// once polled, it ends the session's orders ([`Shared::end`]), since the session runs once and
/// never sends what waits (decisions 0053, 0172 item 2).
pub(crate) struct EndOnDrop(pub(crate) Rc<Shared>);

impl Drop for EndOnDrop {
    fn drop(&mut self) {
        self.0.end();
    }
}

impl Rpcs {
    /// No request yet, the places counted in `table`.
    pub(crate) fn new(table: InFlight) -> Rpcs {
        Rpcs {
            due: BinaryHeap::new(),
            live: HashSet::new(),
            held: HashMap::new(),
            places: Rc::new(Places {
                table,
                held: RefCell::default(),
            }),
        }
    }

    /// A guard that gives back every place the requests hold once it drops, for the run to hold
    /// while it may be dropped mid-epoch.
    pub(crate) fn give_back_on_drop(&self) -> GiveBack {
        GiveBack(Rc::clone(&self.places))
    }

    /// Admits submitted request `rpc` of `class` into the table of requests in flight, if the
    /// table has room for its class: true when it took a place, which it holds until it is
    /// answered or times out, or, never written, until [`Self::unsent`] (decision 0105).
    pub(crate) fn admit(&mut self, rpc: RpcId, class: TrafficClass) -> bool {
        let taken = self.places.table.try_take(class);
        if taken {
            self.places.held.borrow_mut().insert(rpc);
        }
        taken
    }

    /// Request `rpc`, admitted, may have gone unwritten: unless it is live, its place is given
    /// back.
    pub(crate) fn unsent(&mut self, rpc: RpcId) {
        if !self.live.contains(&rpc) {
            self.give_back(rpc);
        }
    }

    /// Request `rpc` went live: it holds a place, taken now, past the bound, when it was not
    /// admitted (a request the session writes of its own).
    fn hold(&mut self, rpc: RpcId) {
        if self.places.held.borrow_mut().insert(rpc) {
            self.places.table.take();
        }
    }

    /// Gives back the place request `rpc` holds, if it holds one.
    fn give_back(&mut self, rpc: RpcId) {
        if self.places.held.borrow_mut().remove(&rpc) {
            self.places.table.release();
        }
    }

    /// The session has ended: no request it wrote is reported any more, and every place one
    /// holds is given back.
    pub(crate) fn clear(&mut self) {
        self.due.clear();
        self.live.clear();
        self.held.clear();
        self.places.give_back_all();
    }

    /// Request `call` is written at `now`: its deadline is `call.timeout` from then. A request
    /// already waiting keeps the deadline of its first frame; one whose deadline is past the end
    /// of the clock never falls due, which is why the session refuses to send one (PR #87
    /// Reviewer B B9).
    pub(crate) fn sent(&mut self, call: RpcCall, now: Instant) {
        if self.live.insert(call.id) {
            self.hold(call.id);
            if let Some(at) = now.checked_add(call.timeout) {
                self.due.push(Reverse((at, call.id)));
            }
        }
    }

    /// Request `call` is asked as an HTTP request of connection epoch `key` at `now`: its
    /// deadline is `call.timeout` from then, standing only once that epoch has ended
    /// ([`Self::ended`]), since until then its result, or the failure that stands for one, always
    /// reaches the codec's `on_http` (decision 0081). A request already waiting keeps its first
    /// deadline.
    pub(crate) fn asked(&mut self, call: RpcCall, key: ConnKey, now: Instant) {
        if self.live.insert(call.id) {
            self.hold(call.id);
            let at = now.checked_add(call.timeout);
            self.held.insert(call.id, (key, at));
        }
    }

    /// Connection epoch `key` ended: the deadlines of the HTTP requests it asked stand, since a
    /// result coming back now is dropped and never reaches the codec. Another connection's
    /// epoch of the same number is another epoch (FBC-tnsf).
    pub(crate) fn ended(&mut self, key: ConnKey) {
        let ended: Vec<RpcId> = self
            .held
            .iter()
            .filter(|(_, (asked, _))| *asked == key)
            .map(|(rpc, _)| *rpc)
            .collect();
        for rpc in ended {
            if let Some((_, Some(at))) = self.held.remove(&rpc) {
                self.due.push(Reverse((at, rpc)));
            }
        }
    }

    /// Request `rpc` was answered, or its HTTP result handed to the codec: it reaches no
    /// deadline.
    pub(crate) fn answered(&mut self, rpc: RpcId) {
        self.live.remove(&rpc);
        self.held.remove(&rpc);
        self.give_back(rpc);
    }

    /// When the earliest deadline falls due; it may be an answered request's, which falls due
    /// into nothing.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.due.peek().map(|Reverse((at, _))| *at)
    }

    /// The requests still unanswered whose deadlines fell due by `now`, in deadline order, each
    /// given once.
    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<RpcId> {
        let mut due = Vec::new();
        while let Some(Reverse((at, rpc))) = self.due.peek().copied()
            && at <= now
        {
            self.due.pop();
            if self.live.remove(&rpc) {
                self.give_back(rpc);
                due.push(rpc);
            }
        }
        due
    }
}

/// A session dropped, its run dropped with it, gives back the places its requests held.
impl Drop for Rpcs {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A table no test here fills.
    fn table() -> InFlight {
        InFlight::new(ReservedBound::new(64, 64).unwrap())
    }

    /// A queue no test here fills.
    fn roomy() -> ReservedBound {
        ReservedBound::new(64, 64).unwrap()
    }

    /// The command that waited first.
    fn queued(waiting: Option<Queued>) -> Queued {
        waiting.expect("a command waits")
    }

    fn call(id: u64, ms: u64) -> RpcCall {
        RpcCall {
            id: RpcId(id),
            timeout: Duration::from_millis(ms),
        }
    }

    /// Epoch `epoch` of connection 1.
    fn on(epoch: u32) -> ConnKey {
        ConnKey { conn: 1, epoch }
    }

    #[test]
    fn a_deadline_falls_due_once_unless_answered_first() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let mut rpcs = Rpcs::new(table());
        rpcs.sent(call(1, 20), now);
        rpcs.sent(call(2, 10), now);
        // A second frame of request 1 keeps its first deadline.
        rpcs.sent(call(1, 5), now);
        rpcs.sent(call(3, 30), now);
        rpcs.answered(RpcId(3));
        assert_eq!(rpcs.next_deadline(), Some(now + ms(10)));
        assert!(rpcs.take_due(now + ms(9)).is_empty());
        assert_eq!(rpcs.take_due(now + ms(25)), [RpcId(2), RpcId(1)]);
        // The answered one falls due into nothing, and nothing falls due twice.
        assert_eq!(rpcs.take_due(now + ms(60)), []);
        assert_eq!(rpcs.next_deadline(), None);
    }

    #[test]
    fn an_http_requests_deadline_stands_only_once_its_epoch_ended_and_never_once_handed_over() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let mut rpcs = Rpcs::new(table());
        // Asked on epoch 0: two still out, one handed over, one of epoch 1.
        rpcs.asked(call(1, 10), on(0), now);
        rpcs.asked(call(2, 20), on(0), now);
        rpcs.asked(call(3, 10), on(0), now);
        rpcs.asked(call(4, 10), on(1), now);
        // A second ask of request 1 keeps its first deadline; a frame of it sets none.
        rpcs.asked(call(1, 5), on(0), now);
        rpcs.sent(call(1, 5), now);
        rpcs.answered(RpcId(3));
        // While epoch 0 lasts, nothing falls due.
        assert_eq!(rpcs.next_deadline(), None);
        assert!(rpcs.take_due(now + ms(60)).is_empty());
        rpcs.ended(on(0));
        assert_eq!(rpcs.next_deadline(), Some(now + ms(10)));
        assert_eq!(rpcs.take_due(now + ms(25)), [RpcId(1), RpcId(2)]);
        // Epoch 1's still waits, and one whose deadline the clock cannot hold never falls due.
        let never = RpcCall {
            id: RpcId(5),
            timeout: Duration::MAX,
        };
        rpcs.asked(never, on(1), now);
        assert!(rpcs.take_due(now + ms(60)).is_empty());
        // Epoch 1 of another connection is another epoch (FBC-tnsf).
        rpcs.ended(ConnKey { conn: 2, epoch: 1 });
        assert!(rpcs.take_due(now + ms(60)).is_empty());
        rpcs.ended(on(1));
        assert_eq!(rpcs.take_due(now + ms(60)), [RpcId(4)]);
        assert_eq!(rpcs.next_deadline(), None);
    }

    #[test]
    fn a_deadline_past_the_end_of_the_clock_never_falls_due() {
        let mut rpcs = Rpcs::new(table());
        let never = RpcCall {
            id: RpcId(1),
            timeout: Duration::MAX,
        };
        rpcs.sent(never, Instant::now());
        assert_eq!(rpcs.next_deadline(), None);
    }

    #[test]
    fn a_refusal_reads_as_its_cause() {
        assert_eq!(
            SubmitRefusal::OtherAccount.to_string(),
            "the authorization is for another account"
        );
        assert_eq!(
            SubmitRefusal::Ended.to_string(),
            "the order-entry session has ended"
        );
    }

    #[test]
    fn request_ids_count_up_across_the_sessions_sharing_them_from_where_they_start() {
        let ids = RpcIds::default();
        let (first, second) = (
            Shared::new(
                AccountKey::new(2),
                ids.clone(),
                true,
                false,
                true,
                IngestClock::new(),
                roomy(),
            ),
            Shared::new(
                AccountKey::new(2),
                ids,
                true,
                false,
                true,
                IngestClock::new(),
                roomy(),
            ),
        );
        let fee = || Submitted::Control(VenueCommand::FeeQuery);
        assert_eq!(first.push(fee()), Ok(RpcId(1)));
        assert_eq!(second.push(fee()), Ok(RpcId(2)));
        assert_eq!(RpcIds::after(RpcId(41)).next(), RpcId(42));
        assert!(format!("{:?}", RpcIds::default()).starts_with("RpcIds"));
    }

    /// Decision 0152: a control command taken at the session's turn is the command it was, a
    /// normal one, and given back unencoded is submitted as it was.
    #[test]
    fn a_control_command_taken_and_given_back_unencoded_is_the_command_it_was() {
        let taken = Submitted::Control(VenueCommand::FeeQuery).take();
        assert_eq!(taken.command(), &VenueCommand::FeeQuery);
        assert_eq!(taken.class(), TrafficClass::Normal);
        let back = taken.unencoded();
        assert!(matches!(back, Submitted::Control(VenueCommand::FeeQuery)));
    }

    /// The orders of a session for account 2 stamping on `clock`.
    fn orders_on(clock: &IngestClock) -> ExecOrders {
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            clock.clone(),
            roomy(),
        );
        ExecOrders { shared }
    }

    /// Decision 0155 item 3: a session's orders read now on its shard clock as the session
    /// does, so on a paused runtime the time is the runtime's virtual time and the next input
    /// is stamped at it, never earlier.
    #[tokio::test(start_paused = true)]
    async fn now_is_the_sessions_shard_clock_the_next_stamp_reads_on_a_paused_runtime() {
        let clock = IngestClock::new();
        let orders = orders_on(&clock);
        tokio::time::advance(Duration::from_secs(10)).await;
        let (mono, wall) = orders.now();
        assert_eq!(mono, MonoNs(10_000_000_000));
        let next = clock.stamp(ConnKey { conn: 0, epoch: 1 }, None);
        assert_eq!(next.recv_mono, mono);
        assert!(next.recv_wall >= wall);
    }

    /// Decision 0155 item 3: on a closed-loop replay's clock the wall time is the anchor's,
    /// moved on by the monotonic time since it, and the next input is stamped at both.
    #[tokio::test(start_paused = true)]
    async fn now_on_a_replayed_clock_reads_its_wall_time_from_the_anchor() {
        let clock = IngestClock::replayed(WallNs(1_700_000_000_000_000_000));
        let orders = orders_on(&clock);
        tokio::time::advance(Duration::from_millis(5)).await;
        let now = orders.now();
        assert_eq!(now, (MonoNs(5_000_000), WallNs(1_700_000_000_005_000_000)));
        let (_, mono, wall) = clock.tick();
        assert_eq!((mono, wall), now);
    }

    /// Decision 0155 item 3: sessions built on one shard clock, or on clones of it, share it;
    /// sessions on two clocks, both started at the same instant, do not.
    #[tokio::test(start_paused = true)]
    async fn sessions_on_one_clock_share_it_and_sessions_on_two_clocks_do_not() {
        let clock = IngestClock::new();
        let (one, two) = (orders_on(&clock), orders_on(&clock.clone()));
        assert!(one.shares_clock(&one));
        assert!(one.shares_clock(&two) && two.shares_clock(&one));
        let other = orders_on(&IngestClock::new());
        // The same time on both is not the same clock.
        assert_eq!(other.now().0, one.now().0);
        assert!(!one.shares_clock(&other) && !other.shares_clock(&one));
    }

    /// Decision 0100: a submission is attributed to the input the shard is handling as it is
    /// submitted, on whichever session that input came, and to none once it was handled; the
    /// session holds a command from its submission until its turn ends.
    #[test]
    fn a_submission_is_attributed_to_the_input_being_handled_and_held_until_its_turn_ends() {
        use fbc_core::ConnKey;
        let clock = IngestClock::new();
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            clock.clone(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        assert!(orders.idle());
        // A frame of another session of the shard, being handled.
        let frame = clock.stamp(ConnKey { conn: 9, epoch: 1 }, None);
        clock.attributing(frame, || {
            orders.submit_control(ControlCommand::FeeQuery).unwrap()
        });
        assert!(!orders.idle());
        // Once its events were handed on, a submission names no input.
        orders.submit_control(ControlCommand::FeeQuery).unwrap();
        let (first, second) = (queued(shared.pop()), queued(shared.pop()));
        assert_eq!((first.origin, second.origin), (Some(frame), None));
        // Popped, but its turn still going: held until the turn ends.
        shared.set_sending(true);
        assert!(!orders.idle());
        shared.set_sending(false);
        assert!(orders.idle());
        // An ended session holds nothing.
        shared.set_sending(true);
        shared.end();
        assert!(orders.idle());
    }

    /// A command still waiting, or left waiting when the session ended, can be taken back by
    /// its request id, once; one the session took cannot (decision 0100).
    #[test]
    fn a_waiting_command_is_withdrawn_by_its_request_id_before_and_after_the_session_ends() {
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        let fee = |orders: &ExecOrders| orders.submit_control(ControlCommand::FeeQuery).unwrap();
        let (taken, waiting, left) = (fee(&orders), fee(&orders), fee(&orders));
        assert_eq!(queued(shared.pop()).rpc, taken);
        assert!(orders.withdraw(taken).is_none());
        let back = orders.withdraw(waiting).map(|item| item.command().clone());
        assert_eq!(back, Some(VenueCommand::FeeQuery));
        assert!(orders.withdraw(waiting).is_none());
        orders.keep(left);
        shared.end();
        assert!(!shared.waiting() && orders.ended());
        assert!(orders.withdraw(left).is_some());
        assert!(orders.withdraw(left).is_none());
    }

    /// Codex P2 r4309350878 on PR #164: an ended session keeps only the command the shard host
    /// keeps for withdrawal, and none of the others still waiting; Codex P1 r4309350872: one the
    /// session popped and could not encode is kept as well when it is that command.
    #[test]
    fn an_ended_session_keeps_only_the_command_kept_for_withdrawal_waiting_or_popped_unsent() {
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        let fee = |orders: &ExecOrders| orders.submit_control(ControlCommand::FeeQuery).unwrap();
        let (first, kept, last) = (fee(&orders), fee(&orders), fee(&orders));
        orders.keep(kept);
        shared.end();
        assert!(orders.withdraw(first).is_none());
        assert!(orders.withdraw(last).is_none());
        assert!(orders.withdraw(kept).is_some());

        // Popped, then not encoded: kept only when it is the command kept.
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        let (other, kept) = (fee(&orders), fee(&orders));
        orders.keep(kept);
        shared.unsent(queued(shared.pop()));
        shared.unsent(queued(shared.pop()));
        shared.end();
        assert!(orders.withdraw(other).is_none());
        let back = orders.withdraw(kept).map(|item| item.command().clone());
        assert_eq!(back, Some(VenueCommand::FeeQuery));
    }

    /// Decision 0105: past the Normal bound, a Normal submission is refused at once, naming the
    /// request id it was given, kept nowhere, and journaled as a write result under that id and
    /// the epoch the session is in; a turn taking a command makes room again.
    #[test]
    fn a_submission_past_the_bound_its_class_may_use_is_refused_and_journaled() {
        use fbc_core::WallNs;
        use fbc_journal::{JournalSink, Recorded};
        #[derive(Default)]
        struct Kept(Vec<(TrafficClass, Record)>);
        impl JournalSink for Kept {
            fn record(&mut self, class: TrafficClass, _: WallNs, record: &Record) -> Recorded {
                self.0.push((class, record.clone()));
                Recorded::Ok
            }
            fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
                Recorded::Ok
            }
        }
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            ReservedBound::new(1, 1).unwrap(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        let fee = || orders.submit_control(ControlCommand::FeeQuery);
        // Refused before a journal is set: counted, nothing recorded.
        let taken = fee().unwrap();
        let first = RpcId(taken.0 + 1);
        assert_eq!(fee(), Err(SubmitRefusal::Backpressure { rpc: first }));
        let sink = Rc::new(RefCell::new(Kept::default()));
        shared.set_journal(Journal::new(Rc::clone(&sink)));
        let conn = ConnKey { conn: 3, epoch: 2 };
        shared.set_conn(conn);
        // A control command is Normal traffic: the reserve is not its to use.
        let second = RpcId(first.0 + 1);
        assert_eq!(fee(), Err(SubmitRefusal::Backpressure { rpc: second }));
        assert_eq!(shared.backpressured(), 2);
        let refused = WriteRes::NotSent(NotSentReason::Backpressure);
        let journaled = |record: &Record| matches!(record, Record::WriteResult { conn: c, rpc: Some(r), result, .. } if *c == conn && *r == second && *result == refused);
        let records = &sink.borrow().0;
        assert_eq!(records.len(), 1);
        assert!(records[0].0 == TrafficClass::Normal && journaled(&records[0].1));
        // Room again once a turn took the command; the next id follows the last one given.
        assert_eq!(queued(shared.pop()).rpc, taken);
        assert_eq!(fee(), Ok(RpcId(second.0 + 1)));
        assert_eq!(
            SubmitRefusal::Backpressure { rpc: first }.to_string(),
            "the commands waiting for the connection fill the bound its class may use"
        );
    }

    /// Decision 0105: an admitted request holds its place in the table until it is answered,
    /// times out or goes unwritten; a request the session writes of its own takes one past the
    /// bound; an HTTP query holds one too; and the end of the session gives back every place.
    #[test]
    fn a_request_holds_its_place_in_flight_until_it_is_settled_unwritten_or_the_session_ends() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let table = InFlight::new(ReservedBound::new(1, 1).unwrap());
        let mut rpcs = Rpcs::new(table.clone());
        let (normal, safety) = (TrafficClass::Normal, TrafficClass::Safety);
        assert!(rpcs.admit(RpcId(1), normal));
        assert!(!rpcs.admit(RpcId(2), normal));
        assert!(rpcs.admit(RpcId(3), safety));
        assert!(!rpcs.admit(RpcId(4), safety));
        // Written: its place is the one it took; a second frame takes none.
        rpcs.sent(call(1, 10), now);
        rpcs.sent(call(1, 10), now);
        rpcs.unsent(RpcId(1));
        assert_eq!(table.held(), 2);
        // Never written: given back.
        rpcs.unsent(RpcId(3));
        assert_eq!(table.held(), 1);
        // The session's own request, past the bound.
        rpcs.sent(call(5, 20), now);
        assert_eq!(table.held(), 2);
        // An answer, then a deadline, give theirs back.
        rpcs.answered(RpcId(1));
        assert_eq!(table.held(), 1);
        assert_eq!(rpcs.take_due(now + ms(25)), [RpcId(5)]);
        assert_eq!(table.held(), 0);
        // An HTTP query holds one, and the end gives back every place still held.
        rpcs.asked(call(6, 10), on(0), now);
        assert!(rpcs.admit(RpcId(7), safety));
        assert_eq!(table.held(), 2);
        rpcs.clear();
        assert_eq!(table.held(), 0);
        assert_eq!(rpcs.next_deadline(), None);
        // A session dropped gives back its places too.
        let mut dropped = Rpcs::new(table.clone());
        dropped.sent(call(8, 10), now);
        assert_eq!(table.held(), 1);
        drop(dropped);
        assert_eq!(table.held(), 0);
    }

    #[test]
    #[should_panic(expected = "fewer than u64::MAX request ids")]
    fn request_ids_never_wrap() {
        RpcIds::after(RpcId(u64::MAX)).next();
    }

    #[test]
    fn orders_give_increasing_request_ids_and_none_once_ended() {
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        assert_eq!(orders.account(), AccountKey::new(2));
        assert!(format!("{orders:?}").starts_with("ExecOrders"));
        // No epoch authenticated: no market takes places, and nothing is unprotected.
        assert!(!orders.may_place_on(InstrumentId::new(1)));
        assert!(orders.unprotected().is_empty());
        shared.set_ready(Some(3));
        let first = orders.submit_control(ControlCommand::FeeQuery);
        let second = orders.submit_control(ControlCommand::RefreshDeadMan {
            timer: fbc_core::DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
            ttl: std::time::Duration::from_secs(30),
        });
        assert_eq!((first, second), (Ok(RpcId(1)), Ok(RpcId(2))));
        assert!(shared.waiting());
        let first = queued(shared.pop());
        assert_eq!((first.rpc, first.epoch), (RpcId(1), Some(3)));
        assert_eq!(first.item.command(), &VenueCommand::FeeQuery);
        shared.end();
        assert!(!shared.waiting());
        assert_eq!(shared.ready(), None);
        assert_eq!(
            orders.submit_control(ControlCommand::FeeQuery),
            Err(SubmitRefusal::Ended)
        );
    }

    /// Decision 0169 item 5: the drain's beginning hands back every command waiting but the
    /// shard host's kept one, which it leaves for the host to withdraw, in the order submitted;
    /// from then on the session takes no command, and reads as placing nothing whatever its
    /// gate says, while its epoch stays authenticated.
    #[test]
    fn a_draining_session_hands_back_what_waits_keeps_the_hosts_command_and_takes_no_more() {
        use crate::exec_gate::Settled;
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        // Epoch 3 authenticated, armed and resynced: it places.
        shared.set_ready(Some(3));
        {
            let mut gate = shared.gate.borrow_mut();
            gate.authenticated(3);
            gate.settle(3, Settled::Arm { accepted: true });
            gate.settle(3, Settled::Resync);
        }
        let inst = InstrumentId::new(1);
        assert!(orders.may_place() && orders.may_place_on(inst));
        let fee = || orders.submit_control(ControlCommand::FeeQuery).unwrap();
        let (first, kept, third) = (fee(), fee(), fee());
        shared.keep(kept);
        let handed: Vec<RpcId> = shared.stop_taking().iter().map(|q| q.rpc).collect();
        assert_eq!(handed, [first, third]);
        assert!(shared.withdraw(kept).is_some());
        assert!(orders.ended() && orders.idle());
        assert_eq!(shared.ready(), Some(3));
        assert_eq!(
            orders.submit_control(ControlCommand::FeeQuery),
            Err(SubmitRefusal::Ended)
        );
        assert!(!orders.may_place());
        assert!(!orders.may_place_on(inst));
        assert!(orders.unprotected().is_empty());
    }

    /// Decision 0171 items 1, 3 and 5: an on-demand resync is refused at once, in the record's
    /// order: the session ended, the venue declares none, the epoch does not place, one taken
    /// has not ended, or the buckets refused the last one's reads, until they would admit them or,
    /// where they never could, for the rest of the session. One taken wakes the session.
    #[test]
    fn an_on_demand_resync_is_refused_in_the_records_order_and_one_taken_wakes_the_session() {
        use crate::exec_gate::Settled;
        use futures_util::FutureExt;
        let shared = Shared::new(
            AccountKey::new(2),
            RpcIds::default(),
            true,
            false,
            true,
            IngestClock::new(),
            roomy(),
        );
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        // The venue declares none: refused so before the epoch is looked at.
        assert_eq!(orders.resync(), Err(ResyncRefusal::Unsupported));
        shared.serve_on_demand();
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        // Epoch 3 authenticated takes none until armed and resynced.
        shared.set_ready(Some(3));
        shared.gate.borrow_mut().authenticated(3);
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        shared
            .gate
            .borrow_mut()
            .settle(3, Settled::Arm { accepted: true });
        assert_eq!(orders.resync(), Err(ResyncRefusal::NotReady));
        shared.gate.borrow_mut().settle(3, Settled::Resync);
        // Taken: the session is woken, and none other is taken until it ends.
        assert_eq!(shared.wake.notified().now_or_never(), None);
        assert_eq!(orders.resync(), Ok(()));
        assert_eq!(shared.wake.notified().now_or_never(), Some(()));
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        assert!(shared.gate.borrow().take_requested(3));
        shared.gate.borrow_mut().on_demand_asked(3);
        assert_eq!(orders.resync(), Err(ResyncRefusal::InFlight));
        shared.gate.borrow_mut().settle(3, Settled::OnDemand);
        // The buckets refused the last one's reads: refused until they would admit them.
        let now = Instant::now();
        shared.hold_on_demand(OnDemandHold::Until(now + Duration::from_secs(1)));
        assert_eq!(orders.resync(), Err(ResyncRefusal::RateBudget));
        shared.hold_on_demand(OnDemandHold::Until(now));
        assert_eq!(orders.resync(), Ok(()));
        shared.gate.borrow_mut().on_demand_unwritten(3);
        // Never, where they never could.
        shared.hold_on_demand(OnDemandHold::Never);
        assert_eq!(orders.resync(), Err(ResyncRefusal::RateBudget));
        // The session ended: refused so first.
        shared.end();
        assert_eq!(orders.resync(), Err(ResyncRefusal::Ended));
    }

    #[test]
    fn each_resync_refusal_says_why() {
        let said = [
            (ResyncRefusal::Ended, "the order-entry session has ended"),
            (
                ResyncRefusal::Unsupported,
                "the venue declares no on-demand resync",
            ),
            (
                ResyncRefusal::NotReady,
                "the order-entry epoch does not place",
            ),
            (ResyncRefusal::InFlight, "an on-demand resync has not ended"),
            (
                ResyncRefusal::RateBudget,
                "the buckets refused the last on-demand resync's reads",
            ),
        ];
        for (refusal, text) in said {
            assert_eq!(refusal.to_string(), text);
            assert!(std::error::Error::source(&refusal).is_none());
        }
    }
}
