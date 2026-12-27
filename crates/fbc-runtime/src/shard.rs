//! The shard host (FBC-ct0, decisions 0002, 0023, 0057, 0100): one current-thread loop per
//! group of markets that drains every input its sessions have ready, journals a `Cycle` record,
//! runs the consumer's decide pass, and submits the commands that pass decided one at a time,
//! polling every session between two, so a protective cancel a handler issues meanwhile waits
//! for at most the one command in progress and goes ahead of the rest (design §5.1-§5.2).
//!
//! The host drives the runs of the shard's sessions as its [`Member`]s
//! ([`MdSession::run`], [`MdVenue::run`], [`ExecSession::run`], the consumer's own inputs'
//! [`ConsumerInputs::run`], FBC-hvqi, and a closed-loop replay's market data, FBC-066n,
//! decision 0107) on the one task that awaits [`ShardHost::run`], polling each itself, and spawns no task. Every session and the host share
//! one [`IngestClock`]: every input a session takes is stamped from it, which is how the host
//! sees one taken.
//!
//! **Where it runs.** On a current-thread runtime, in any task its scheduler polls:
//! `Runtime::block_on`'s own future, a spawned task, a `LocalSet`'s or a `LocalRuntime`'s, alone
//! or beside others in a `select!` or a `join!` (FBC-y0cj). Between its polls of the members the
//! host waits until the runtime has polled its I/O and time drivers (a driver turn), which it
//! learns from the scheduler itself, so a wake of its task from elsewhere never cuts the wait
//! short (the `driver_turn` module says how, and why one `yield_now` is not enough off
//! `block_on`). The host refuses to run, [`ShardError::Undriven`], no member polled, where no
//! turn can be waited for: on a multi-thread runtime, whose workers share one driver, and in
//! `Handle::block_on`, or a `Runtime::block_on` another thread got to first, whose thread polls
//! no driver. A run begun where it may run and then moved to such a thread ends with the same
//! error at its next turn. [`ShardHost`] says what the host cannot guard against.
//!
//! **A pass.** Once an input has been stamped since the last pass, the host drains: it waits for
//! a driver turn, then polls
//! every member once (again while such a round ends with the task's coop budget spent, since
//! the members share one task poll's budget), until such a round stamps no input. It then journals
//! [`Record::Cycle`](fbc_journal::Record::Cycle) under Normal, with the last ingest sequence the
//! clock gave and the instruments the consumer marked through [`ShardHost::changed`] since the
//! last pass, in the order first marked, and calls [`Decide::decide`] with those instruments
//! once. The events of every input the pass covers have reached the consumer's handlers
//! (`MdHandler::on_md`, `ExecHandler::on_exec`) inline, as they always do (0023, 0053).
//!
//! **The ladder.** The decide pass pushes its commands onto a [`Ladder`]: each an fbc-oms
//! [`Authorization`] for an order-entry session's [`ExecOrders`], or a [`ControlCommand`], in the
//! order pushed. The host submits one once every order-entry member's session holds nothing,
//! lets the members run until they again hold nothing (the command encoded, signed and written,
//! or reported not sent), waits for a driver turn and
//! polls every member once, again while the round ends with the coop budget spent (the
//! between-command poll: frames the kernel has delivered are read and handed to the handlers),
//! and only then submits the next. A command a handler submits
//! through `ExecOrders` meanwhile is therefore taken before the ladder's next one, and every
//! ladder command is re-checked at its encode (`Handed::check_at_submit`, 0060, 0066, 0152): a
//! kill switch a handler turns on between two commands, or a fill a handler applies there that
//! moves the market's position (0153), leaves each remaining place, batch and amend
//! `NotSent(StaleAuthorization)`, nothing written, while cancels still go out.
//!
//! **The hand-over (decision 0167).** Right after a submission returns the command's request
//! id, and before the host polls any member again, it hands the consumer the command, a clone
//! taken just before the submission (which spends an authorization), with its session's
//! [`ExecOrders`], account and request id ([`Decide::submitted`], a [`LadderSubmission`]): so
//! before the session takes it, reports it (`on_submitted`) or journals anything of it, and
//! outside every handler. A consumer keys the command there, for replay as 0138 item 4 has it.
//! What it submits there is a direct submission, no ladder command, taken as the decide pass's
//! are.
//!
//! **Attribution.** A command a handler submits while it is handed an input's events is
//! attributed to that input, whichever session takes it (the clock names that input for the
//! length of the call), for FBC-2y3's tick-to-wire; a ladder command is attributed to no input.
//!
//! **Ends.** A member that ends without an error is polled no more, and the run returns once
//! every member has ended. A member's error ends the run at once and is returned, its other
//! members' runs dropped (their connections close, which per-connection cancel-on-disconnect
//! protects, 0058) and their orders ended, so nothing submitted to them afterwards is taken;
//! the run's return or drop ends them too. A ladder command never submitted, because its
//! session had ended or begun its drain (decision 0169 item 5) or the run ended before its
//! turn, is handed back to the consumer with no request id ([`Decide::unsubmitted`]); one
//! submitted and withdrawn because the run or its session ended, or its session's drain began,
//! before the session encoded it (a session failing after taking it, as on a short nonce
//! reservation, included) is handed back with the account and request id [`Decide::submitted`]
//! named ([`Decide::withdrawn`], a [`LadderWithdrawal`], by default handed on to
//! [`Decide::unsubmitted`]; decisions 0167 item 5 and 0169 item 5). Both are counted
//! ([`ShardHost::unsubmitted`]); nothing of either reached a codec. A consumer that drops the
//! run while a ladder goes out is handed back the same.
//!
//! **Fairness.** The members share the coop budget of the task poll they are polled in, with one
//! another and with whatever else the task polls. When it runs out, the next poll of every member
//! starts at the first member it ran out before, so a member that spends every budget it is given
//! starves no other; the drain's and the between-command rounds go on until every member has had
//! a poll that left budget, or one whose budget it was the first to spend: all of it, less what a
//! sibling of the host's in a `select!` or a `join!` spent before the host was polled. Where that
//! was the whole, the round read nothing and is run again.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use fbc_core::{AccountKey, InstrumentId, RpcId, TrafficClass, VenueCommand};
use fbc_journal::Record;
use fbc_oms::{Authorization, ControlCommand};

use crate::driver_turn::{can_turn, driver_turn};
use crate::exec_orders::{ExecOrders, Submitted};
use crate::exec_session::{ExecHandler, ExecSession, ExecSessionError};
use crate::inputs::{ConsumerInputs, InputHandler};
use crate::journal::Journal;
use crate::md_venue::MdVenue;
use crate::replay::{ClosedLoop, MdReplay, ReplayFailure};
use crate::session::{MdHandler, MdSession, SessionError};
use crate::session_core::IngestClock;

/// Why a shard's run ended in an error: the error of the member that failed, or that the host
/// was run where it may not be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardError {
    /// The run was polled where it cannot wait for the runtime to poll its I/O driver: on a
    /// multi-thread runtime, or on a thread that drives no runtime (`Handle::block_on`). The
    /// answers to a ladder's commands would go unread until the whole ladder was out (decision
    /// 0100 items 2 and 4).
    Undriven,
    /// A market-data session or venue failed.
    Md(SessionError),
    /// An order-entry session failed.
    Exec(ExecSessionError),
    /// A closed-loop replay stopped (FBC-066n).
    Replay(ReplayFailure),
}

impl fmt::Display for ShardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ShardError::Undriven => f.write_str(
                "the shard host was not run by a current-thread runtime, so it cannot read what \
                 arrived between two commands",
            ),
            ShardError::Md(e) => write!(f, "a market-data session failed: {e}"),
            ShardError::Exec(e) => write!(f, "an order-entry session failed: {e}"),
            ShardError::Replay(e) => write!(f, "a closed-loop replay stopped: {e}"),
        }
    }
}

impl std::error::Error for ShardError {}

/// A member's run, until it ends.
type Run<'a> = Pin<Box<dyn Future<Output = Result<(), ShardError>> + 'a>>;

/// One session of the shard, whose run the host drives ([`ShardHost::run`]).
pub struct Member<'a> {
    run: Run<'a>,
    /// An order-entry member's orders: the host waits for what its handlers submitted there.
    orders: Option<ExecOrders>,
}

impl fmt::Debug for Member<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Member")
    }
}

impl<'a> Member<'a> {
    /// A market-data session: its [`MdSession::run`].
    pub fn md<H: MdHandler + 'a>(session: &'a mut MdSession<H>) -> Member<'a> {
        let run = async move { session.run().await.map_err(ShardError::Md) };
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// A venue's market data: its [`MdVenue::run`].
    pub fn md_venue<H: MdHandler + 'static>(venue: &'a mut MdVenue<H>) -> Member<'a> {
        let run = async move { venue.run().await.map_err(ShardError::Md) };
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// A closed-loop replay's market data (FBC-066n): `replay` fed `closed`'s records, each at
    /// its recorded instant on the shard's replayed clock.
    pub fn md_replay<H, I>(replay: &'a mut MdReplay<H>, closed: ClosedLoop<I>) -> Member<'a>
    where
        H: MdHandler + 'a,
        I: IntoIterator<Item = Result<fbc_journal::Record, fbc_journal::JournalError>> + 'a,
    {
        let run = async move { replay.play(closed).await.map_err(ShardError::Replay) };
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// The consumer's own inputs: [`ConsumerInputs::run`], which never fails.
    pub fn inputs<H: InputHandler + 'a>(inputs: &'a mut ConsumerInputs<H>) -> Member<'a> {
        // Called now, not on the first poll: a member dropped unpolled ends the inputs too
        // (Codex P1 r4311000152 on PR #172).
        let run = inputs.run();
        let run = async move {
            run.await;
            Ok(())
        };
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// An order-entry session: its [`ExecSession::run`].
    pub fn exec<H: ExecHandler + 'a>(session: &'a mut ExecSession<H>) -> Member<'a> {
        let orders = Some(session.orders());
        let run = async move { session.run().await.map_err(ShardError::Exec) };
        Member {
            run: Box::pin(run),
            orders,
        }
    }
}

/// The instruments the consumer marks changed between two passes, which the next pass decides
/// for, in the order first marked ([`ShardHost::changed`]). Cloning it shares it.
#[derive(Clone, Debug, Default)]
pub struct Changed {
    marked: Rc<RefCell<Vec<InstrumentId>>>,
}

impl Changed {
    /// Marks `inst` changed since the last pass; marking it again changes nothing.
    pub fn mark(&self, inst: InstrumentId) {
        let mut marked = self.marked.borrow_mut();
        if !marked.contains(&inst) {
            marked.push(inst);
        }
    }

    /// The instruments marked since the last take, in the order first marked.
    fn take(&self) -> Vec<InstrumentId> {
        std::mem::take(&mut *self.marked.borrow_mut())
    }
}

/// A ladder command handed back to the consumer: one the host never submitted
/// ([`Decide::unsubmitted`]), or one it submitted and took back before its session encoded it
/// ([`Decide::withdrawn`], decision 0167 item 5). Nothing of it reached a codec.
#[derive(Debug)]
pub enum Unsubmitted {
    /// An order-affecting command fbc-oms authorized, its authorization unspent.
    Authorized(Authorization),
    /// A command that affects no order.
    Control(ControlCommand),
}

/// A ladder command the host has just submitted, handed to the consumer before any member is
/// polled again ([`Decide::submitted`], decision 0167 items 1 and 2). Only the host builds one.
#[derive(Debug)]
pub struct LadderSubmission<'a> {
    orders: &'a ExecOrders,
    rpc: RpcId,
    command: &'a VenueCommand,
}

impl<'a> LadderSubmission<'a> {
    fn new(orders: &'a ExecOrders, rpc: RpcId, command: &'a VenueCommand) -> LadderSubmission<'a> {
        LadderSubmission {
            orders,
            rpc,
            command,
        }
    }

    /// The handle of the order-entry session the host submitted the command through.
    pub fn orders(&self) -> &'a ExecOrders {
        self.orders
    }

    /// That session's account ([`ExecOrders::account`]): request ids are unique only per
    /// account (decision 0057), so a consumer keys the command by this and [`rpc`](Self::rpc).
    pub fn account(&self) -> AccountKey {
        self.orders.account()
    }

    /// The request id the submission returned, which the session's report
    /// ([`ExecHandler::on_submitted`]) and every record it journals of the request name.
    pub fn rpc(&self) -> RpcId {
        self.rpc
    }

    /// The command: for an authorization, a clone of its
    /// [`Authorization::command`] taken just before the host submitted it; for a control
    /// command, [`ControlCommand::into_command`] of a clone of it.
    pub fn command(&self) -> &'a VenueCommand {
        self.command
    }
}

/// A ladder command the host submitted and took back, its session or the run having ended, or
/// its session's drain begun, before the session encoded it ([`Decide::withdrawn`], decisions
/// 0167 item 5 and 0169 item 5): nothing of it reached a codec, so no context names its request
/// id, nothing answers it and no `on_submitted` reports it. Only the host builds one.
#[derive(Debug)]
pub struct LadderWithdrawal {
    account: AccountKey,
    rpc: RpcId,
    command: Unsubmitted,
}

impl LadderWithdrawal {
    fn new(account: AccountKey, rpc: RpcId, command: Unsubmitted) -> LadderWithdrawal {
        LadderWithdrawal {
            account,
            rpc,
            command,
        }
    }

    /// The account [`Decide::submitted`] named for the command.
    pub fn account(&self) -> AccountKey {
        self.account
    }

    /// The request id [`Decide::submitted`] named for the command.
    pub fn rpc(&self) -> RpcId {
        self.rpc
    }

    /// The command, an authorization unspent.
    pub fn command(&self) -> &Unsubmitted {
        &self.command
    }

    /// The command, taken out.
    pub fn into_command(self) -> Unsubmitted {
        self.command
    }
}

/// A planned command and the session it goes to.
struct Planned {
    orders: ExecOrders,
    command: Unsubmitted,
}

/// A ladder command submitted and not yet known taken: its request id, and the control command
/// it was, kept to hand back should it be withdrawn.
struct InFlight {
    rpc: RpcId,
    control: Option<ControlCommand>,
}

impl Planned {
    /// Submits the command to its session, which takes it: the ladder took only an authorization
    /// for the session's account, and the host submits only to a session that has not ended.
    /// With it, the command as read just before it was submitted, which the submission spends,
    /// for [`Decide::submitted`] (decision 0167 items 1 and 8).
    fn submit(self) -> Option<(InFlight, VenueCommand)> {
        let (submitted, control, command) = match self.command {
            Unsubmitted::Authorized(auth) => {
                let command = auth.command().clone();
                (self.orders.submit(auth), None, command)
            }
            Unsubmitted::Control(cmd) => {
                let command = cmd.clone().into_command();
                (self.orders.submit_control(cmd.clone()), Some(cmd), command)
            }
        };
        debug_assert!(submitted.is_ok(), "{submitted:?}");
        let rpc = submitted.ok()?;
        // The session keeps it for the host to take back, should it end before encoding it.
        self.orders.keep(rpc);
        Some((InFlight { rpc, control }, command))
    }
}

/// The commands one decide pass planned, which the host submits one at a time, in the order
/// they were pushed, polling every session between two (decision 0100).
#[derive(Default)]
pub struct Ladder {
    planned: VecDeque<Planned>,
}

impl fmt::Debug for Ladder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ladder")
            .field("len", &self.planned.len())
            .finish()
    }
}

impl Ladder {
    /// Plans the order-affecting command fbc-oms authorized, for the session `orders` reaches.
    /// An authorization for another account than that session's, which the session would refuse
    /// ([`SubmitRefusal::OtherAccount`](crate::SubmitRefusal::OtherAccount)), is handed back,
    /// with nothing planned.
    pub fn push(
        &mut self,
        orders: &ExecOrders,
        auth: Authorization,
    ) -> Result<(), Box<Authorization>> {
        if auth.account() != orders.account() {
            return Err(Box::new(auth));
        }
        let command = Unsubmitted::Authorized(auth);
        let orders = orders.clone();
        self.planned.push_back(Planned { orders, command });
        Ok(())
    }

    /// Plans a command that affects no order, for the session `orders` reaches.
    pub fn push_control(&mut self, orders: &ExecOrders, cmd: ControlCommand) {
        let command = Unsubmitted::Control(cmd);
        let orders = orders.clone();
        self.planned.push_back(Planned { orders, command });
    }

    /// How many commands are planned.
    pub fn len(&self) -> usize {
        self.planned.len()
    }

    /// Whether no command is planned.
    pub fn is_empty(&self) -> bool {
        self.planned.is_empty()
    }
}

/// The consumer's decide pass (design §4.8): called once per pass, after every ready input has
/// been handed to the handlers, with the instruments marked changed since the last pass, in the
/// order first marked (none when nothing was marked). The commands it decides go on `ladder`.
pub trait Decide {
    fn decide(&mut self, instruments: &[InstrumentId], ladder: &mut Ladder);

    /// A ladder command the host never submitted, so given no request id: its session had ended
    /// when its turn came, or the run ended first (every member ended, or one failed), and
    /// [`submitted`](Decide::submitted) was never called for it (decision 0167 item 4); and,
    /// through [`withdrawn`](Decide::withdrawn)'s default, one it submitted and took back, its
    /// session or the run ending before the session encoded it. Nothing of it reached a codec,
    /// so no `on_submitted` reports it; an authorization comes back unspent. Dropped, as the
    /// default drops it, an authorization releases its place's or batch's orders or its amend's
    /// build at its registry's next mutating call, and
    /// [`Registry::withdraw`](fbc_oms::Registry::withdraw) releases them at once (decision
    /// 0152). Nothing else by default.
    fn unsubmitted(&mut self, command: Unsubmitted) {
        let _ = command;
    }

    /// A ladder command the host has just submitted, with the account and request id it was
    /// given (decision 0167 items 1 and 2): called once for each, right after the submission
    /// returns its id and before the host next polls any member, so before the command's session
    /// takes it, encodes it, reports it ([`ExecHandler::on_submitted`]) or journals anything of
    /// it, and outside every handler. Until it returns no member is polled, so the command's own
    /// encode and write wait for it: keep it short. A consumer keys the command here, by
    /// [`LadderSubmission::account`] and [`LadderSubmission::rpc`], as 0138 item 4 has it for
    /// the commands it submits itself, and may offer one of 0101's records to the shard's
    /// journal sink, which then comes before every record the session journals of the request
    /// (item 7).
    ///
    /// It is given no [`Ladder`]. A command it submits through an [`ExecOrders`] is a direct
    /// submission, no ladder command (item 3): on the ladder command's session it is queued
    /// behind it and the session's next turn takes both, unless that turn's epoch ends first
    /// (0057), so a protective cancel a handler submits while that turn goes out waits behind
    /// both, past 0100 item 5's bound; on any order-entry member's session it is taken before
    /// the host submits its next ladder command; and if its session ends first it is dropped
    /// unreported (0057), never handed back.
    ///
    /// The command then reaches exactly one of `on_submitted`, its session having taken it, or
    /// [`withdrawn`](Decide::withdrawn) (item 6). A consumer that implements this implements
    /// `withdrawn` too: through `withdrawn`'s default a withdrawn command reaches
    /// [`unsubmitted`](Decide::unsubmitted) with no account or id, and what was recorded here
    /// would wait for an answer that never comes. Nothing by default.
    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let _ = submission;
    }

    /// A ladder command the host submitted ([`submitted`](Decide::submitted)) and took back, its
    /// session or the run having ended before the session encoded it, the consumer dropping the
    /// run included (decision 0167 item 5): it names the account and request id `submitted`
    /// named, and carries the command, an authorization unspent. Nothing of it reached a codec:
    /// no context names its request id, nothing answers it, and `on_submitted` never reports
    /// it. A consumer that implements `submitted` implements this too, undoing what it recorded
    /// there (item 6). By default the command is handed to
    /// [`unsubmitted`](Decide::unsubmitted), as before this call existed.
    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        self.unsubmitted(withdrawal.into_command());
    }
}

impl<F: FnMut(&[InstrumentId], &mut Ladder)> Decide for F {
    fn decide(&mut self, instruments: &[InstrumentId], ladder: &mut Ladder) {
        self(instruments, ladder)
    }
}

/// One shard's loop over its sessions (decision 0100), driven by [`ShardHost::run`].
///
/// **Where it may run.** In any task of a current-thread runtime: `Runtime::block_on`'s own
/// future, a `tokio::spawn`ed task, a `LocalSet`'s or a `LocalRuntime`'s `spawn_local`, alone or
/// beside others in a `select!` or a `join!`. In each, a frame the kernel holds before a ladder
/// command's turn is read and handed on before that command is submitted, whatever else wakes
/// the task; of a backlog longer than a member's share of the task's coop budget (the module's
/// fairness rule), that share is. Nowhere else: on a multi-thread runtime, in
/// `Handle::block_on`, or in a `Runtime::block_on` while another thread drives that runtime, the
/// host cannot tell when the I/O driver was polled, and its run is refused
/// ([`ShardError::Undriven`]).
///
/// **What it cannot guard against.** A sibling in the host's own task that is polled before it
/// every time and always spends the whole budget (a busy branch ahead of it in a `biased`
/// `select!`) leaves its sessions none to read or write with, so the host waits for as long as
/// that lasts: give it a task of its own there. And the run goes by the runtime entered on its
/// thread: polled under the `Handle::enter` guard of another current-thread runtime it is not
/// refused, but its sessions' sockets register with that runtime, whose driver may not have
/// been polled, so the read between two commands is not promised.
pub struct ShardHost {
    clock: IngestClock,
    changed: Changed,
    journal: Option<Journal>,
    passes: u64,
    unsubmitted: u64,
}

impl fmt::Debug for ShardHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardHost")
            .field("passes", &self.passes)
            .field("unsubmitted", &self.unsubmitted)
            .finish_non_exhaustive()
    }
}

impl ShardHost {
    /// A host whose sessions stamp their inputs from `clock`: the same clock every member's
    /// session was configured with.
    pub fn new(clock: IngestClock) -> ShardHost {
        ShardHost {
            clock,
            changed: Changed::default(),
            journal: None,
            passes: 0,
            unsubmitted: 0,
        }
    }

    /// Where the consumer marks the instruments its handlers saw change, which the next pass
    /// decides for.
    pub fn changed(&self) -> Changed {
        self.changed.clone()
    }

    /// Journals each pass's `Cycle` record into `journal` from now on (0006), under Normal.
    pub fn set_journal(&mut self, journal: Journal) {
        self.journal = Some(journal);
    }

    /// The decide passes run so far.
    pub fn passes(&self) -> u64 {
        self.passes
    }

    /// The ladder commands handed back, never submitted ([`Decide::unsubmitted`]) or withdrawn
    /// ([`Decide::withdrawn`]).
    pub fn unsubmitted(&self) -> u64 {
        self.unsubmitted
    }

    /// Drives `members` until every one has ended, or one fails, running a decide pass through
    /// `decide` after each drain and submitting what it decides one command at a time (the
    /// module docs say how).
    ///
    /// Polled first where it may not run ([`ShardHost`] says where), it returns
    /// [`ShardError::Undriven`] with no member polled and their orders ended, as every return
    /// ends them.
    pub async fn run<D: Decide + ?Sized>(
        &mut self,
        members: Vec<Member<'_>>,
        decide: &mut D,
    ) -> Result<(), ShardError> {
        let ShardHost {
            clock,
            changed,
            journal,
            passes,
            unsubmitted,
        } = self;
        // Declared before the members' runs, so it drops after them: what it hands back on a
        // drop meets orders already ended.
        let mut climb = Climb {
            decide,
            unsubmitted,
            ladder: Ladder::default(),
            sent: None,
        };
        let execs = members.iter().filter_map(|m| m.orders.clone()).collect();
        let runs = members.into_iter().map(|m| Some(m.run)).collect();
        let mut running = Running {
            runs,
            execs,
            start: 0,
        };
        if !can_turn() {
            return Err(ShardError::Undriven);
        }
        // The next ingest sequence as the last pass began: an input stamped since calls for one.
        let mut decided = clock.next_seq();
        // What was stamped before the run is no pass's to decide.
        clock.decided(decided);
        loop {
            let clock = &*clock;
            if !running.until(|_| clock.next_seq() != decided).await? {
                return Ok(());
            }
            if !running.drain(clock).await? {
                return Ok(());
            }
            decided = clock.next_seq();
            let instruments = changed.take();
            if let Some(journal) = &*journal {
                let (_, wall) = clock.now();
                let record = Record::Cycle {
                    last_ingest_seq: decided.wrapping_sub(1),
                    instruments: instruments.clone(),
                };
                journal.record(TrafficClass::Normal, wall, &record);
            }
            climb.decide.decide(&instruments, &mut climb.ladder);
            *passes += 1;
            let climbed = climb.climb(&mut running).await;
            // What the run's end left of the ladder goes back to the consumer.
            if !matches!(climbed, Ok(true)) {
                climb.give_back();
            }
            if !climbed? {
                return Ok(());
            }
            clock.decided(decided);
        }
    }
}

/// The ladder of the pass going out, and the command of it submitted and not yet known taken:
/// what is left of it goes back to the consumer however the run ends, the consumer dropping the
/// run included (Codex P1 r4309505789 on PR #164).
struct Climb<'d, D: Decide + ?Sized> {
    decide: &'d mut D,
    unsubmitted: &'d mut u64,
    ladder: Ladder,
    /// The command submitted, with its session's orders, until the session took it.
    sent: Option<(ExecOrders, InFlight)>,
}

impl<D: Decide + ?Sized> Climb<'_, D> {
    /// Submits the ladder's commands one at a time, each once its session holds nothing, polling
    /// every member between two: true once every one was taken, false (with what is left still
    /// in the ladder) once every member has ended, or the first error.
    async fn climb(&mut self, running: &mut Running<'_>) -> Result<bool, ShardError> {
        while let Some(planned) = self.ladder.planned.pop_front() {
            let orders = planned.orders.clone();
            // What a handler submitted, on any order-entry session of the shard, is taken first
            // (Codex P1 r4309119894 on PR #164).
            let quiet = |execs: &[ExecOrders]| execs.iter().all(ExecOrders::idle) && orders.idle();
            let idle = running.until(quiet).await;
            if !matches!(idle, Ok(true)) {
                self.ladder.planned.push_front(planned);
                return idle;
            }
            if orders.ended() {
                self.hand_back(planned.command);
                continue;
            }
            let Some((sent, command)) = planned.submit() else {
                continue;
            };
            let rpc = sent.rpc;
            self.sent = Some((orders.clone(), sent));
            // Handed to the consumer before any member is polled again, so before the session
            // takes, reports or journals anything of it (decision 0167 item 2).
            let submission = LadderSubmission::new(&orders, rpc, &command);
            self.decide.submitted(submission);
            drop(command);
            let taken = running.until(quiet).await;
            if !matches!(taken, Ok(true)) || orders.ended() {
                // The run, or its session, ends before the session took it: it is taken back,
                // nothing of it sent (Codex P1 r4309119897, r4309207253 on PR #164).
                self.withdraw();
                if !matches!(taken, Ok(true)) {
                    return taken;
                }
            }
            self.sent = None;
            // Between two commands: what the kernel has delivered is read and handed on.
            if !running.round().await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Takes back the command submitted, if its session has not taken it, and hands it back
    /// with the account and request id [`Decide::submitted`] named (decision 0167 item 5).
    fn withdraw(&mut self) {
        let Some((orders, sent)) = self.sent.take() else {
            return;
        };
        let item = orders.withdraw(sent.rpc);
        let command = item.and_then(|item| match item {
            Submitted::Authorized(auth) => Some(Unsubmitted::Authorized(auth)),
            Submitted::Control(_) => sent.control.map(Unsubmitted::Control),
        });
        if let Some(command) = command {
            *self.unsubmitted += 1;
            let withdrawal = LadderWithdrawal::new(orders.account(), sent.rpc, command);
            self.decide.withdrawn(withdrawal);
        }
    }

    /// Hands back the command submitted and not taken, and every one not yet submitted.
    fn give_back(&mut self) {
        self.withdraw();
        while let Some(planned) = self.ladder.planned.pop_front() {
            self.hand_back(planned.command);
        }
    }

    /// Hands `command` back to the consumer, never submitted, so with no request id.
    fn hand_back(&mut self, command: Unsubmitted) {
        *self.unsubmitted += 1;
        self.decide.unsubmitted(command);
    }
}

/// A run the consumer drops hands back what is left of its ladder; not as a panic unwinds,
/// since the consumer's callback may have panicked itself.
impl<D: Decide + ?Sized> Drop for Climb<'_, D> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.give_back();
        }
    }
}

/// The members still running, and the orders of every order-entry member.
struct Running<'a> {
    runs: Vec<Option<Run<'a>>>,
    execs: Vec<ExecOrders>,
    /// The member the next poll of every member starts at ([`Running::poll_all`]).
    start: usize,
}

impl Running<'_> {
    /// Polls every member still running once, from the one at `start`: false once none is, or
    /// the first error, every other member's run dropped then ([`Running::abort`]).
    ///
    /// The members share the task poll's coop budget. When it runs out, the next poll starts
    /// at the first member polled with none left, or, when the first member polled spent it,
    /// at the member after that one, so a member that spends every budget it is given starves
    /// no other (Codex P1 r4309505785 on PR #164). `served` marks each member whose poll left
    /// budget, or that was polled first with budget to spend: the poll's whole one, less what
    /// any sibling of the host's polled before it took. Where such a sibling took it all, no
    /// member's poll read anything: none is marked, and the next starts at the same member
    /// (FBC-y0cj).
    fn poll_all(
        &mut self,
        cx: &mut Context<'_>,
        mut served: Option<&mut [bool]>,
    ) -> Result<bool, ShardError> {
        let n = self.runs.len();
        // Whether the member to poll is the first that has budget to spend.
        let mut first = tokio::task::coop::has_budget_remaining();
        let mut next = None;
        for k in 0..n {
            let at = (self.start + k) % n;
            let Some(run) = &mut self.runs[at] else {
                continue;
            };
            let polled = run.as_mut().poll(cx);
            let left = tokio::task::coop::has_budget_remaining();
            if let Some(served) = served.as_deref_mut()
                && (left || first)
            {
                served[at] = true;
            }
            if !left && next.is_none() {
                next = Some(if first { (at + 1) % n } else { at });
            }
            first = false;
            if let Poll::Ready(ended) = polled {
                self.runs[at] = None;
                if let Err(e) = ended {
                    self.abort();
                    return Err(e);
                }
            }
        }
        if let Some(next) = next {
            self.start = next;
        }
        Ok(self.runs.iter().any(Option::is_some))
    }

    /// Drops every member's run and ends every order-entry member's orders: a session runs
    /// once, so one whose run is dropped never sends what waits in it, and its orders take no
    /// more (Codex P1 r4309350874, Reviewer B RB-ct0-3 on PR #164). What the host keeps for
    /// withdrawal stays withdrawable.
    fn abort(&mut self) {
        self.runs.clear();
        for orders in &self.execs {
            orders.end();
        }
    }

    /// Polls the members until `done`, given the order-entry members' orders, holds after a
    /// round: true then, false once every member has ended, or the first error.
    async fn until(
        &mut self,
        mut done: impl FnMut(&[ExecOrders]) -> bool,
    ) -> Result<bool, ShardError> {
        poll_fn(|cx| match self.poll_all(cx, None) {
            Err(e) => Poll::Ready(Err(e)),
            Ok(false) => Poll::Ready(Ok(false)),
            Ok(true) if done(&self.execs) => Poll::Ready(Ok(true)),
            Ok(true) => Poll::Pending,
        })
        .await
    }

    /// A round: waits until the runtime has polled its I/O and time drivers, then polls every
    /// member once, and again until every member still running has had a poll that left coop
    /// budget, or was the first polled with budget to spend ([`Running::poll_all`]). The members
    /// share the budget of the one task poll, so a member with a backlog, or a sibling of the
    /// host's polled before it, can spend it and leave a later member's resource reporting
    /// nothing ready though its frame was delivered; a member whose poll left budget read all it
    /// had ready (Reviewer B RB-ct0-1 on PR #164), and one polled first had its share, so a
    /// member that never runs dry ends no round late (Codex P1 r4309505785). False once none is
    /// running, or the first error.
    async fn round(&mut self) -> Result<bool, ShardError> {
        let mut served = vec![false; self.runs.len()];
        loop {
            if !driver_turn().await {
                self.abort();
                return Err(ShardError::Undriven);
            }
            let polled = poll_fn(|cx| Poll::Ready(self.poll_all(cx, Some(&mut served))));
            if !polled.await? {
                return Ok(false);
            }
            let runs = self.runs.iter().zip(&served);
            if runs
                .into_iter()
                .all(|(run, served)| run.is_none() || *served)
            {
                return Ok(true);
            }
        }
    }

    /// Rounds ([`Running::round`]) until one stamps no input from `clock`: false once none is
    /// running, or the first error.
    async fn drain(&mut self, clock: &IngestClock) -> Result<bool, ShardError> {
        loop {
            let before = clock.next_seq();
            if !self.round().await? {
                return Ok(false);
            }
            if clock.next_seq() == before {
                return Ok(true);
            }
        }
    }
}

/// A run that returns, or is dropped, drops what is left of its members' runs and ends their
/// orders ([`Running::abort`]).
impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bounds::ReservedBound;
    use crate::exec_orders::{RpcIds, Shared};
    use fbc_core::ConnKey;
    use std::cell::Cell;

    /// What a scripted member does each time it is polled.
    #[derive(Copy, Clone, Debug)]
    enum Act {
        /// Stamps an input and waits.
        Stamp,
        /// Waits.
        Wait,
        /// Takes the command waiting in the session and waits.
        Take,
        /// Ends the session, which takes no more commands, and waits.
        Close,
        /// Ends.
        End,
        /// Fails.
        Fail,
    }

    /// A member that does `acts`, one per poll, waking itself after each wait, and waits
    /// forever once they run out.
    fn scripted(clock: &IngestClock, shared: &Rc<Shared>, acts: &[Act]) -> Member<'static> {
        scripted_as("", &Calls::default(), clock, shared, acts)
    }

    /// What reached a run's decide pass, what it submitted itself and what its scripted members
    /// took, in one order.
    #[derive(Clone, Debug, PartialEq)]
    enum Call {
        /// [`Decide::submitted`], read through every accessor.
        Submitted(AccountKey, RpcId, VenueCommand),
        /// A command the decide pass submitted from `submitted`, to the session of this account,
        /// given this request id.
        Direct(AccountKey, RpcId),
        /// [`Decide::withdrawn`], with the command it carried as `Debug` shows it.
        Withdrawn(AccountKey, RpcId, String),
        /// [`Decide::unsubmitted`].
        Unsubmitted,
        /// The scripted member of this name took this request from its session.
        Took(&'static str, RpcId),
    }

    /// The log of [`Call`]s, shared by a run's decide pass and its scripted members.
    type Calls = Rc<RefCell<Vec<Call>>>;

    /// A fee query handed back withdrawn, as [`Call::Withdrawn`] shows it.
    const FEE_BACK: &str = "Control(FeeQuery)";

    /// The commands the scripted members took, by member name, in order.
    fn took(calls: &Calls) -> Vec<(&'static str, RpcId)> {
        let took = |call: &Call| match call {
            Call::Took(name, rpc) => Some((*name, *rpc)),
            _ => None,
        };
        calls.borrow().iter().filter_map(took).collect()
    }

    /// [`scripted`], named `name`, logging each command it takes in `calls`.
    fn scripted_as(
        name: &'static str,
        calls: &Calls,
        clock: &IngestClock,
        shared: &Rc<Shared>,
        acts: &[Act],
    ) -> Member<'static> {
        let (clock, shared, taken) = (clock.clone(), Rc::clone(shared), Rc::clone(calls));
        let acts = acts.to_vec();
        let next = Cell::new(0);
        let run = poll_fn(move |cx| {
            let act = acts.get(next.get()).copied();
            next.set(next.get() + 1);
            match act {
                Some(Act::End) => return Poll::Ready(Ok(())),
                Some(Act::Fail) => {
                    return Poll::Ready(Err(ShardError::Md(SessionError::NoConnectionLeft)));
                }
                Some(Act::Stamp) => {
                    clock.stamp(ConnKey { conn: 1, epoch: 0 }, None);
                }
                Some(Act::Take) => {
                    if let Some(queued) = shared.pop() {
                        taken.borrow_mut().push(Call::Took(name, queued.rpc));
                    }
                }
                Some(Act::Close) => shared.end(),
                Some(Act::Wait) | None => {}
            }
            if act.is_some() {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        });
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// The orders of a session for account `acct` that stamps from `clock`.
    fn session_orders(acct: u16, clock: &IngestClock) -> (Rc<Shared>, ExecOrders) {
        let ids = RpcIds::default();
        let bound = ReservedBound::new(64, 64).unwrap();
        let (acct, clock) = (AccountKey::new(acct), clock.clone());
        let shared = Shared::new(acct, ids, true, false, true, clock, bound);
        let orders = ExecOrders {
            shared: Rc::clone(&shared),
        };
        (shared, orders)
    }

    /// Codex P1 r4309119894 on PR #164: a command a handler left waiting on one order-entry
    /// session goes out before the ladder's next command on another, so a protective cancel
    /// waits behind at most the one command in progress whichever session it is for.
    #[tokio::test]
    async fn a_command_waiting_on_one_session_goes_before_the_ladders_next_on_another() {
        use Act::{Stamp, Take, Wait};
        let clock = IngestClock::new();
        let (a_shared, a) = session_orders(2, &clock);
        let (b_shared, b) = session_orders(3, &clock);
        let taken = Calls::default();
        // Session A takes what waits on it only at its fifth poll: the wait for an input, the
        // drain's round, then the ladder's. B takes at once.
        let a_acts = [Stamp, Wait, Wait, Wait, Take];
        let mut a_member = scripted_as("A", &taken, &clock, &a_shared, &a_acts);
        a_member.orders = Some(a.clone());
        let mut b_member = scripted_as("B", &taken, &clock, &b_shared, &[Take; 8]);
        b_member.orders = Some(b.clone());
        let mut host = ShardHost::new(clock.clone());
        let handler = Rc::new(Cell::new(None));
        let sent = Rc::clone(&handler);
        let mut decide = |_: &[InstrumentId], ladder: &mut Ladder| {
            if sent.get().is_none() {
                // As a handler would: a cancel submitted straight to A.
                sent.set(Some(a.submit_control(ControlCommand::FeeQuery).unwrap()));
                ladder.push_control(&b, ControlCommand::FeeQuery);
            }
        };
        let members = vec![a_member, b_member];
        let run = host.run(members, &mut decide);
        let mut run = Box::pin(run);
        // Until both commands were taken.
        let mut polls = 0;
        while took(&taken).len() < 2 {
            assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
            tokio::task::yield_now().await;
            polls += 1;
            assert!(polls < 1_000, "{:?}", taken.borrow());
        }
        let order: Vec<_> = took(&taken).iter().map(|(name, _)| *name).collect();
        assert_eq!(order, ["A", "B"]);
    }

    /// Where a decide pass that logs what reaches it submits a command from `submitted`.
    enum Direct {
        /// To the session the ladder command went to, through the submission's orders.
        Same,
        /// To another session.
        To(ExecOrders),
    }

    /// A decide pass that plans `plan` on its first pass and logs in `calls` every command the
    /// host hands it, through every accessor (decision 0167 items 1, 4 and 5); on its first
    /// `submitted` it submits a fee query where `direct` says (item 3).
    struct Seen {
        calls: Calls,
        plan: Vec<(ExecOrders, ControlCommand)>,
        direct: Option<Direct>,
    }

    impl Seen {
        fn new(calls: &Calls, plan: Vec<(ExecOrders, ControlCommand)>) -> Seen {
            let calls = Rc::clone(calls);
            Seen {
                calls,
                plan,
                direct: None,
            }
        }
    }

    impl Decide for Seen {
        fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
            for (orders, cmd) in self.plan.drain(..) {
                ladder.push_control(&orders, cmd);
            }
        }

        fn submitted(&mut self, submission: LadderSubmission<'_>) {
            // The account it names is its handle's.
            assert_eq!(submission.orders().account(), submission.account());
            let (account, rpc) = (submission.account(), submission.rpc());
            let command = submission.command().clone();
            let mut calls = self.calls.borrow_mut();
            calls.push(Call::Submitted(account, rpc, command));
            let to = match self.direct.take() {
                Some(Direct::Same) => submission.orders().clone(),
                Some(Direct::To(orders)) => orders,
                None => return,
            };
            let direct = to.submit_control(ControlCommand::FeeQuery).unwrap();
            calls.push(Call::Direct(to.account(), direct));
        }

        fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
            let command = format!("{:?}", withdrawal.command());
            let (account, rpc) = (withdrawal.account(), withdrawal.rpc());
            let call = Call::Withdrawn(account, rpc, command);
            self.calls.borrow_mut().push(call);
            drop(withdrawal.into_command());
        }

        fn unsubmitted(&mut self, _: Unsubmitted) {
            self.calls.borrow_mut().push(Call::Unsubmitted);
        }
    }

    /// What one scripted run showed: its result, the passes and the ladder commands handed back,
    /// and every call of its decide pass's and every take, in order.
    async fn scripted_run(
        acts: &[Act],
        planned: usize,
    ) -> ((Result<(), ShardError>, u64, u64), Vec<Call>) {
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let mut host = ShardHost::new(clock.clone());
        // The ladder's commands, each a control command for a session that never takes one by
        // itself; a member taking one stands in for it.
        let calls = Calls::default();
        let plan = vec![(orders, ControlCommand::FeeQuery); planned];
        let mut decide = Seen::new(&calls, plan);
        let member = scripted_as("", &calls, &clock, &shared, acts);
        assert_eq!(format!("{member:?}"), "Member");
        let ran = host.run(vec![member], &mut decide).await;
        let calls = calls.take();
        ((ran, host.passes(), host.unsubmitted()), calls)
    }

    /// Runs a host whose one member fails as soon as it is polled: the run's result, and whether
    /// the member's orders take no more after it.
    async fn run_of_a_failing_member() -> (Result<(), ShardError>, bool) {
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let mut member = scripted(&clock, &shared, &[Act::Fail]);
        member.orders = Some(orders.clone());
        let mut host = ShardHost::new(clock);
        let mut decide = |_: &[InstrumentId], _: &mut Ladder| {};
        let ran = host.run(vec![member], &mut decide).await;
        (ran, orders.ended())
    }

    /// Where the host cannot wait for the runtime to poll its I/O driver it is refused, no
    /// member polled, which would have failed the run otherwise, and their orders ended
    /// (FBC-y0cj): on a multi-thread runtime, in its `block_on` or a worker's task, and on a
    /// thread that drives no runtime, in `Handle::block_on` or in the `block_on` of a
    /// current-thread runtime another thread is driving.
    #[test]
    fn a_host_run_where_no_driver_turn_can_be_waited_for_is_refused_with_no_member_polled() {
        use tokio::runtime::Builder;
        let refused = (Err(ShardError::Undriven), true);
        let single = Builder::new_current_thread().build().unwrap();
        let failed = Err(ShardError::Md(SessionError::NoConnectionLeft));
        assert_eq!(single.block_on(run_of_a_failing_member()), (failed, true));

        let multi = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        assert_eq!(multi.block_on(run_of_a_failing_member()), refused);
        // The run is not `Send`: the task makes it and polls it once, on its worker.
        let once = poll_fn(|cx| {
            let polled = std::pin::pin!(run_of_a_failing_member()).poll(cx);
            Poll::Ready(polled)
        });
        let polled = multi.block_on(async { tokio::spawn(once).await.unwrap() });
        assert_eq!(polled, Poll::Ready(refused.clone()));

        let handle = single.handle();
        assert_eq!(handle.block_on(run_of_a_failing_member()), refused);
        let (drives, driven) = std::sync::mpsc::channel();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let contended = std::thread::scope(|threads| {
            let single = &single;
            threads.spawn(move || {
                single.block_on(async {
                    drives.send(()).unwrap();
                    let _ = released.await;
                });
            });
            driven.recv().unwrap();
            let ran = single.block_on(run_of_a_failing_member());
            drop(release);
            ran
        });
        assert_eq!(contended, refused);
    }

    /// A run begun where it may run, then polled by a thread that drives no runtime, ends at its
    /// next turn rather than go on with no driver polled between its commands (FBC-y0cj). As at
    /// a member's error, its sessions take no more before the rest of the ladder is handed back.
    #[test]
    fn a_run_moved_between_two_commands_to_a_thread_that_drives_no_runtime_ends_there() {
        use Act::{End, Stamp, Take, Wait};
        /// Plans two commands, and notes of each handed back whether its session takes no more.
        struct Two(ExecOrders, Rc<RefCell<Vec<bool>>>);
        impl Decide for Two {
            fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
                ladder.push_control(&self.0, ControlCommand::FeeQuery);
                ladder.push_control(&self.0, ControlCommand::FeeQuery);
            }

            fn unsubmitted(&mut self, _: Unsubmitted) {
                self.1.borrow_mut().push(self.0.ended());
            }
        }
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let taken = Calls::default();
        // Polled: the wait for an input, the drain's round, then twice for the first command.
        let acts = [Stamp, Wait, Wait, Take, End];
        let mut member = scripted_as("", &taken, &clock, &shared, &acts);
        member.orders = Some(orders.clone());
        let back = Rc::default();
        let mut decide = Two(orders, Rc::clone(&back));
        let mut host = ShardHost::new(clock);
        let mut run = Box::pin(host.run(vec![member], &mut decide));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            for _ in 0..1_000 {
                assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
                if !taken.borrow().is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        });
        assert_eq!(took(&taken), [("", RpcId(1))]);
        let ran = runtime.handle().block_on(run);
        assert_eq!(ran, Err(ShardError::Undriven));
        assert_eq!(*back.borrow(), [true]);
    }

    #[tokio::test]
    async fn a_member_ending_or_failing_as_the_shard_drains_ends_the_run_before_any_pass() {
        let ((ran, passes, back), calls) = scripted_run(&[Act::Stamp, Act::End], 1).await;
        assert_eq!((ran, passes, back), (Ok(()), 0, 0));
        assert_eq!(calls, []);
        let ((ran, passes, _), _) = scripted_run(&[Act::Stamp, Act::Fail], 1).await;
        assert_eq!(ran, Err(ShardError::Md(SessionError::NoConnectionLeft)));
        assert_eq!(passes, 0);
    }

    /// Codex P1 r4311000152 on PR #172: the consumer's inputs, dropped unpolled because a member
    /// polled before them failed at once, are ended all the same: the ring refuses every push
    /// after the run and the timers arm nothing, so nothing reports taken what no shard reads.
    #[tokio::test]
    async fn inputs_a_failing_member_drops_before_their_first_poll_are_ended() {
        use crate::inputs::{ConsumerInputs, ConsumerInputsConfig, ConsumerTimers, InputRefusal};
        let clock = IngestClock::new();
        let (shared, _orders) = session_orders(1, &clock);
        let timers = ConsumerTimers::new();
        let config = ConsumerInputsConfig {
            clock: clock.clone(),
            capacity: 4,
            timers: timers.clone(),
        };
        let (mut inputs, sender) = ConsumerInputs::new(config, |_: _| {}).unwrap();
        let mut host = ShardHost::new(clock.clone());
        let mut decide = |_: &[InstrumentId], _: &mut Ladder| {};
        let failing = scripted(&clock, &shared, &[Act::Fail]);
        let members = vec![failing, Member::inputs(&mut inputs)];
        let ran = host.run(members, &mut decide).await;
        assert_eq!(ran, Err(ShardError::Md(SessionError::NoConnectionLeft)));
        assert_eq!(
            sender.push(TrafficClass::Safety, 1, b"Stop".to_vec()),
            Err(InputRefusal::Closed)
        );
        let armed = timers.arm(
            std::time::Duration::ZERO,
            TrafficClass::Normal,
            2,
            Vec::new(),
        );
        assert_eq!(armed, Err(crate::ArmRefusal::Ended));
        assert_eq!((timers.not_armed(), timers.pending()), (1, 0));
        // A run of the inputs dropped before its first poll ends them too.
        let (mut inputs, sender) = ConsumerInputs::new(
            ConsumerInputsConfig {
                clock: clock.clone(),
                capacity: 4,
                timers: ConsumerTimers::new(),
            },
            |_: _| {},
        )
        .unwrap();
        drop(inputs.run());
        let refused = sender.push(TrafficClass::Safety, 1, Vec::new());
        assert_eq!(refused, Err(InputRefusal::Closed));
    }

    /// The pass's ladder of two: the member ends or fails at the poll the host makes before the
    /// first command's turn, after it was submitted, or between the two; every command not yet
    /// submitted is handed back through `unsubmitted`, with no request id, and the one submitted
    /// and not taken through `withdrawn`, naming the account and request id `submitted` named
    /// (decision 0167 items 4 to 6).
    #[tokio::test]
    async fn the_runs_end_before_a_ladder_commands_turn_hands_it_back() {
        use Act::{End, Fail, Stamp, Take, Wait};
        use Call::{Took, Unsubmitted};
        let failed = || Err(ShardError::Md(SessionError::NoConnectionLeft));
        let (acct, rpc) = (AccountKey::new(2), RpcId(1));
        let submitted = Call::Submitted(acct, rpc, VenueCommand::FeeQuery);
        let withdrawn = Call::Withdrawn(acct, rpc, FEE_BACK.to_owned());
        let never = vec![Unsubmitted, Unsubmitted];
        let back_after = vec![submitted.clone(), withdrawn, Unsubmitted];
        let taken = vec![submitted, Took("", rpc), Unsubmitted];
        /// The member's acts, the run's result, the commands handed back and the calls.
        type Case<'a> = (&'a [Act], Result<(), ShardError>, u64, &'a [Call]);
        // Polled: the wait for an input, the drain's round, then the ladder's.
        let cases: [Case<'_>; 5] = [
            (&[Stamp, Wait, End], Ok(()), 2, &never),
            (&[Stamp, Wait, Fail], failed(), 2, &never),
            // A command submitted that its session had not taken when the run ended is
            // withdrawn and handed back too (Codex P1 r4309119897 on PR #164).
            (&[Stamp, Wait, Wait, End], Ok(()), 2, &back_after),
            (&[Stamp, Wait, Wait, Fail], failed(), 2, &back_after),
            (&[Stamp, Wait, Wait, Take, End], Ok(()), 1, &taken),
        ];
        for (acts, want, back, calls) in cases {
            let (shown, seen) = scripted_run(acts, 2).await;
            assert_eq!(shown, (want, 1, back), "{acts:?}");
            assert_eq!(seen, calls, "{acts:?}");
        }
        // The session ends with the command still queued, the run going on: it is handed back
        // too, and the next, whose session has ended, with it (Codex P1 r4309207253 on PR #164).
        let acts = [Stamp, Wait, Wait, Act::Close, Wait, Wait, End];
        let (shown, seen) = scripted_run(&acts, 2).await;
        assert_eq!(shown, (Ok(()), 1, 2));
        assert_eq!(seen, back_after);
        // Between the two, an error ends it too.
        let acts = [Stamp, Wait, Wait, Take, Fail];
        let ((ran, _, back), seen) = scripted_run(&acts, 2).await;
        assert_eq!((ran.is_err(), back), (true, 1));
        assert_eq!(seen, taken);
    }

    /// Decision 0167 item 5: request ids are unique only per account (0057), so a withdrawal
    /// names its account. Two sessions of two accounts each give request id 1 first; the first
    /// takes its ladder command, and the second's is withdrawn as the run ends, named by its own
    /// account. The two are different control commands, each handed over and back as itself
    /// (item 1).
    #[tokio::test]
    async fn a_withdrawal_names_the_account_of_two_whose_requests_share_an_id() {
        use Act::{End, Stamp, Take, Wait};
        let clock = IngestClock::new();
        let (a_shared, a) = session_orders(2, &clock);
        let (_, b) = session_orders(3, &clock);
        let calls = Calls::default();
        let plan = vec![
            (a.clone(), ControlCommand::FeeQuery),
            (
                b.clone(),
                ControlCommand::RefreshDeadMan {
                    timer: fbc_core::DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
                    ttl: std::time::Duration::from_secs(30),
                },
            ),
        ];
        let mut decide = Seen::new(&calls, plan);
        // Polled: the wait for an input, the drain's round, before the first command's turn, its
        // take, the round between the two, before the second's turn, then the end.
        let acts = [Stamp, Wait, Wait, Take, Wait, Wait, End];
        let member = scripted_as("A", &calls, &clock, &a_shared, &acts);
        let mut host = ShardHost::new(clock.clone());
        let ran = host.run(vec![member], &mut decide).await;
        assert_eq!((ran, host.passes(), host.unsubmitted()), (Ok(()), 1, 1));
        let rpc = RpcId(1);
        let refresh = VenueCommand::RefreshDeadMan {
            timer: fbc_core::DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
            ttl: std::time::Duration::from_secs(30),
        };
        let control = format!("Control({refresh:?})");
        let want = [
            Call::Submitted(a.account(), rpc, VenueCommand::FeeQuery),
            Call::Took("A", rpc),
            Call::Submitted(b.account(), rpc, refresh),
            Call::Withdrawn(b.account(), rpc, control),
        ];
        assert_eq!(calls.take(), want);
    }

    /// Decision 0167 item 3: a command the consumer submits from `submitted` is a direct
    /// submission, no ladder command: on the ladder command's own session it is taken behind it,
    /// on another order-entry member's session it is taken before the host submits the ladder's
    /// next command, and neither is handed over (`submitted`) nor handed back.
    #[tokio::test]
    async fn a_command_submitted_from_submitted_goes_after_the_ladder_command_and_before_the_next()
    {
        use Act::{End, Stamp, Take, Wait};
        let acct = AccountKey::new(2);
        let fee = || VenueCommand::FeeQuery;
        // On the ladder command's own session: taken in its turn, behind it.
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let calls = Calls::default();
        let plan = vec![(orders.clone(), ControlCommand::FeeQuery); 2];
        let mut decide = Seen::new(&calls, plan);
        decide.direct = Some(Direct::Same);
        let acts = [Stamp, Wait, Wait, Take, Take, Wait, Wait, Take, End];
        let mut member = scripted_as("", &calls, &clock, &shared, &acts);
        member.orders = Some(orders.clone());
        let mut host = ShardHost::new(clock.clone());
        let ran = host.run(vec![member], &mut decide).await;
        assert_eq!((ran, host.passes(), host.unsubmitted()), (Ok(()), 1, 0));
        let want = [
            Call::Submitted(acct, RpcId(1), fee()),
            Call::Direct(acct, RpcId(2)),
            Call::Took("", RpcId(1)),
            Call::Took("", RpcId(2)),
            Call::Submitted(acct, RpcId(3), fee()),
            Call::Took("", RpcId(3)),
        ];
        assert_eq!(calls.take(), want);

        // Its session ends before taking it: dropped unreported (0057), never handed back, while
        // the ladder command is withdrawn and the next handed back.
        let (shared, orders) = session_orders(2, &clock);
        let calls = Calls::default();
        let plan = vec![(orders.clone(), ControlCommand::FeeQuery); 2];
        let mut decide = Seen::new(&calls, plan);
        decide.direct = Some(Direct::Same);
        let acts = [Stamp, Wait, Wait, Act::Close, Wait, Wait, End];
        let member = scripted_as("", &calls, &clock, &shared, &acts);
        let mut host = ShardHost::new(clock.clone());
        let ran = host.run(vec![member], &mut decide).await;
        assert_eq!((ran, host.passes(), host.unsubmitted()), (Ok(()), 1, 2));
        let control = FEE_BACK.to_owned();
        let want = [
            Call::Submitted(acct, RpcId(1), fee()),
            Call::Direct(acct, RpcId(2)),
            Call::Withdrawn(acct, RpcId(1), control),
            Call::Unsubmitted,
        ];
        assert_eq!(calls.take(), want);
        assert!(!shared.waiting());

        // On another order-entry member's session, which takes it only some polls later: the
        // ladder's next command waits for it. B takes it after the poll at which a host waiting
        // on the ladder command's own session alone would submit the next.
        let clock = IngestClock::new();
        let (a_shared, a) = session_orders(2, &clock);
        let (b_shared, b) = session_orders(3, &clock);
        let calls = Calls::default();
        let plan = vec![(a.clone(), ControlCommand::FeeQuery); 2];
        let mut decide = Seen::new(&calls, plan);
        decide.direct = Some(Direct::To(b.clone()));
        let a_acts = [
            Stamp, Wait, Wait, Take, Wait, Wait, Wait, Wait, Wait, Wait, Take, End,
        ];
        let b_acts = [
            Wait, Wait, Wait, Wait, Wait, Wait, Wait, Take, Wait, Wait, Wait, End,
        ];
        let mut a_member = scripted_as("A", &calls, &clock, &a_shared, &a_acts);
        a_member.orders = Some(a.clone());
        let mut b_member = scripted_as("B", &calls, &clock, &b_shared, &b_acts);
        b_member.orders = Some(b.clone());
        let mut host = ShardHost::new(clock.clone());
        let ran = host.run(vec![a_member, b_member], &mut decide).await;
        assert_eq!((ran, host.passes(), host.unsubmitted()), (Ok(()), 1, 0));
        let want = [
            Call::Submitted(acct, RpcId(1), fee()),
            Call::Direct(b.account(), RpcId(1)),
            Call::Took("A", RpcId(1)),
            Call::Took("B", RpcId(1)),
            Call::Submitted(acct, RpcId(2), fee()),
            Call::Took("A", RpcId(2)),
        ];
        let taken = [("A", RpcId(1)), ("B", RpcId(1)), ("A", RpcId(2))];
        assert_eq!(took(&calls), taken);
        assert_eq!(calls.take(), want);
    }

    /// Codex P1 r4309350874 and Reviewer B RB-ct0-3 on PR #164: a member's error ends the
    /// orders of every order-entry member whose run the host drops, and so does dropping the
    /// host's run, so nothing submitted to them afterwards is taken and never sent.
    #[tokio::test]
    async fn a_members_error_or_the_runs_drop_ends_the_orders_of_every_order_entry_member_dropped()
    {
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let mut exec = scripted(&clock, &shared, &[Act::Wait]);
        exec.orders = Some(orders.clone());
        orders.submit_control(ControlCommand::FeeQuery).unwrap();
        let failing = scripted(&clock, &shared, &[Act::Stamp, Act::Fail]);
        let mut host = ShardHost::new(clock.clone());
        let mut decide = |_: &[InstrumentId], _: &mut Ladder| {};
        let ran = host.run(vec![exec, failing], &mut decide).await;
        assert!(ran.is_err());
        let refused = orders.submit_control(ControlCommand::FeeQuery);
        assert_eq!(refused, Err(crate::SubmitRefusal::Ended));
        assert!(orders.idle() && !shared.waiting());

        // The consumer drops the run while the member still runs.
        let (shared, orders) = session_orders(2, &clock);
        let mut exec = scripted(&clock, &shared, &[Act::Wait]);
        exec.orders = Some(orders.clone());
        let mut run = Box::pin(host.run(vec![exec], &mut decide));
        assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
        drop(run);
        let refused = orders.submit_control(ControlCommand::FeeQuery);
        assert_eq!(refused, Err(crate::SubmitRefusal::Ended));
    }

    /// What the members of the coop-budget tests and their decide pass did, in order.
    type Log = Rc<RefCell<Vec<&'static str>>>;

    /// A member that reads every message waiting on `rx`, each a ready operation that spends
    /// the task's coop budget, logging `name` and stamping an input for each when it has one;
    /// with `refill`, it then sends itself more than a budget's worth again, never running dry.
    fn reader(
        mut rx: tokio::sync::mpsc::UnboundedReceiver<()>,
        named: Option<(&'static str, &Log, &IngestClock)>,
        refill: Option<tokio::sync::mpsc::UnboundedSender<()>>,
    ) -> Member<'static> {
        let named = named.map(|(name, log, clock)| (name, Rc::clone(log), clock.clone()));
        let run = poll_fn(move |cx| {
            while let Poll::Ready(Some(())) = rx.poll_recv(cx) {
                if let Some((name, log, clock)) = &named {
                    log.borrow_mut().push(name);
                    clock.stamp(ConnKey { conn: 2, epoch: 0 }, None);
                }
            }
            if let Some(tx) = &refill {
                while rx.len() < 512 {
                    tx.send(()).unwrap();
                }
            }
            Poll::Pending
        });
        let orders = None;
        Member {
            run: Box::pin(run),
            orders,
        }
    }

    /// A busy member's backlog: more messages than one task poll's coop budget reads.
    const BACKLOG: usize = 4096;

    /// Runs a shard of a busy member, a reference member and an order-entry member (in that
    /// order), with `busy` and `reference` messages waiting at the start; the order-entry member
    /// stamps an input at its first poll and takes each command at once, and on its first take
    /// fills the busy member's backlog and delivers one reference message. The first decide pass
    /// plans `planned` commands. What happened, once the log has `until` entries.
    async fn budgeted(
        busy: usize,
        reference: usize,
        planned: usize,
        until: usize,
        firehose: bool,
    ) -> Vec<&'static str> {
        let clock = IngestClock::new();
        let log = Log::default();
        let (busy_tx, busy_rx) = tokio::sync::mpsc::unbounded_channel();
        let (ref_tx, ref_rx) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..busy {
            busy_tx.send(()).unwrap();
        }
        for _ in 0..reference {
            ref_tx.send(()).unwrap();
        }
        let refill = firehose.then(|| busy_tx.clone());
        let (shared, orders) = session_orders(2, &clock);
        let (exec_log, exec_clock) = (Rc::clone(&log), clock.clone());
        let mut first = true;
        let run = poll_fn(move |_| {
            if std::mem::take(&mut first) {
                exec_clock.stamp(ConnKey { conn: 1, epoch: 0 }, None);
            }
            if shared.pop().is_some() {
                let mut log = exec_log.borrow_mut();
                if !log.contains(&"cmd") {
                    for _ in 0..BACKLOG {
                        busy_tx.send(()).unwrap();
                    }
                    ref_tx.send(()).unwrap();
                }
                log.push("cmd");
            }
            Poll::Pending
        });
        let exec = Member {
            run: Box::pin(run),
            orders: Some(orders.clone()),
        };
        let members = vec![
            reader(busy_rx, None, refill),
            reader(ref_rx, Some(("ref", &log, &clock)), None),
            exec,
        ];
        let (pass_log, mut decided) = (Rc::clone(&log), false);
        let mut decide = move |_: &[InstrumentId], ladder: &mut Ladder| {
            pass_log.borrow_mut().push("pass");
            if !std::mem::replace(&mut decided, true) {
                for _ in 0..planned {
                    ladder.push_control(&orders, ControlCommand::FeeQuery);
                }
            }
        };
        let mut host = ShardHost::new(clock.clone());
        let mut run = Box::pin(host.run(members, &mut decide));
        let mut polls = 0;
        while log.borrow().len() < until {
            assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
            tokio::task::yield_now().await;
            polls += 1;
            assert!(polls < 10_000, "{:?}", log.borrow());
        }
        drop(run);
        log.borrow().clone()
    }

    /// Reviewer B RB-ct0-1 on PR #164: the members polled in one task poll share tokio's coop
    /// budget, so a busy member early in the shard can spend it all and leave a later member's
    /// delivered frame unread in a round. The host's round between two ladder commands goes on
    /// until a round leaves budget, so the reference message delivered as the first command was
    /// taken is read before the second is submitted (decision 0100, point 4).
    #[tokio::test]
    async fn a_busy_member_spending_the_coop_budget_leaves_no_delivered_frame_unread_between_two_commands()
     {
        let log = budgeted(0, 0, 2, 4, false).await;
        assert_eq!(log[..4], ["pass", "cmd", "ref", "cmd"]);
    }

    /// Reviewer B RB-ct0-1 on PR #164: the drain goes on while a round spent the coop budget, so
    /// an input waiting behind a busy member's backlog is taken before the pass (point 2).
    #[tokio::test]
    async fn a_busy_member_spending_the_coop_budget_leaves_no_ready_input_out_of_the_pass() {
        let log = budgeted(BACKLOG, 1, 0, 2, false).await;
        assert_eq!(log[..2], ["ref", "pass"]);
    }

    /// Codex P1 r4309505785 on PR #164: a member that spends every fresh coop budget it is
    /// given, first in the shard, starves no later member: the next poll starts at the first
    /// member the budget ran out before, and a round ends once every member has had a poll that
    /// left budget, or one with the budget fresh. The pass still comes, and so do the ladder's
    /// commands, the reference message read between them.
    #[tokio::test]
    async fn a_member_that_always_spends_the_coop_budget_starves_no_later_member() {
        let log = budgeted(0, 1, 0, 2, true).await;
        assert_eq!(log[..2], ["ref", "pass"]);
        let log = budgeted(0, 0, 2, 4, true).await;
        assert_eq!(log[..4], ["pass", "cmd", "ref", "cmd"]);
    }

    /// A poll of the members begun with the task's coop budget already spent, by a sibling of the
    /// host's, is no member's turn (FBC-y0cj): none of them is served by it, and the next one
    /// starts at the same member, which would otherwise be passed over whenever its turn met such
    /// a poll.
    #[tokio::test]
    async fn a_poll_of_the_members_with_no_budget_left_to_it_serves_none_and_skips_none() {
        let clock = IngestClock::new();
        let log = Log::default();
        let mut runs = Vec::new();
        let mut sends = Vec::new();
        for name in ["a", "b"] {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            tx.send(()).unwrap();
            sends.push(tx);
            runs.push(Some(reader(rx, Some((name, &log, &clock)), None).run));
        }
        let (execs, start) = (Vec::new(), 0);
        let mut running = Running { runs, execs, start };
        let mut served = [false; 2];
        poll_fn(|cx| {
            while tokio::task::coop::has_budget_remaining() {
                let spent = tokio::task::coop::consume_budget();
                let _ = futures_util::FutureExt::now_or_never(spent);
            }
            Poll::Ready(running.poll_all(cx, Some(&mut served)))
        })
        .await
        .unwrap();
        assert_eq!((served, running.start), ([false; 2], 0));
        assert!(log.borrow().is_empty());
        tokio::task::yield_now().await;
        poll_fn(|cx| Poll::Ready(running.poll_all(cx, Some(&mut served))))
            .await
            .unwrap();
        assert_eq!((served, &log.borrow()[..]), ([true; 2], &["a", "b"][..]));
    }

    /// Codex P1 r4309505789 on PR #164: a consumer that drops the run while a ladder goes out
    /// is handed back the command its session had not taken and every one not yet submitted. A
    /// consumer that implements neither `submitted` nor `withdrawn` is handed both through
    /// `unsubmitted`, as before; one that implements both is handed the first, withdrawn, with
    /// the account and request id `submitted` named (decision 0167 items 5, 6 and 8).
    #[tokio::test]
    async fn dropping_the_run_while_a_ladder_goes_out_hands_back_what_was_not_taken() {
        /// Plans two commands on its first pass, counting what it is handed back.
        struct Plan(ExecOrders, bool, Rc<Cell<usize>>);
        impl Decide for Plan {
            fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
                if !std::mem::replace(&mut self.1, true) {
                    ladder.push_control(&self.0, ControlCommand::FeeQuery);
                    ladder.push_control(
                        &self.0,
                        ControlCommand::RefreshDeadMan {
                            timer: fbc_core::DeadManTimer::Instrument(fbc_core::InstrumentId::new(
                                1,
                            )),
                            ttl: std::time::Duration::from_secs(30),
                        },
                    );
                }
            }
            fn unsubmitted(&mut self, _: Unsubmitted) {
                self.2.set(self.2.get() + 1);
            }
        }
        let clock = IngestClock::new();
        let (shared, orders) = session_orders(2, &clock);
        let mut exec = scripted(&clock, &shared, &[Act::Stamp]);
        exec.orders = Some(orders.clone());
        let back = Rc::new(Cell::new(0));
        let mut decide = Plan(orders.clone(), false, Rc::clone(&back));
        let mut host = ShardHost::new(clock.clone());
        let mut run = Box::pin(host.run(vec![exec], &mut decide));
        let mut polls = 0;
        while !shared.waiting() {
            assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
            tokio::task::yield_now().await;
            polls += 1;
            assert!(polls < 1_000);
        }
        drop(run);
        assert_eq!(back.get(), 2);
        assert_eq!(host.unsubmitted(), 2);

        // A consumer that implements `submitted` and `withdrawn`.
        let (shared, orders) = session_orders(2, &clock);
        let mut exec = scripted(&clock, &shared, &[Act::Stamp]);
        exec.orders = Some(orders.clone());
        let calls = Calls::default();
        let plan = vec![
            (orders.clone(), ControlCommand::FeeQuery),
            (
                orders.clone(),
                ControlCommand::RefreshDeadMan {
                    timer: fbc_core::DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
                    ttl: std::time::Duration::from_secs(30),
                },
            ),
        ];
        let mut decide = Seen::new(&calls, plan);
        let mut host = ShardHost::new(clock.clone());
        let mut run = Box::pin(host.run(vec![exec], &mut decide));
        let mut polls = 0;
        while !shared.waiting() {
            assert!(futures_util::FutureExt::now_or_never(&mut run).is_none());
            tokio::task::yield_now().await;
            polls += 1;
            assert!(polls < 1_000);
        }
        drop(run);
        let (acct, rpc) = (orders.account(), RpcId(1));
        let want = [
            Call::Submitted(acct, rpc, VenueCommand::FeeQuery),
            Call::Withdrawn(acct, rpc, FEE_BACK.to_owned()),
            Call::Unsubmitted,
        ];
        assert_eq!(calls.take(), want);
        assert_eq!(host.unsubmitted(), 2);
    }

    #[test]
    fn an_instrument_marked_again_keeps_its_first_place_and_a_take_empties_the_marks() {
        let changed = Changed::default();
        let shared = changed.clone();
        let (a, b) = (InstrumentId::new(1), InstrumentId::new(2));
        changed.mark(b);
        shared.mark(a);
        changed.mark(b);
        assert_eq!(changed.take(), [b, a]);
        assert!(shared.take().is_empty());
    }

    #[test]
    fn a_shard_error_reads_as_the_failed_members() {
        let md = ShardError::Md(SessionError::NoConnectionLeft);
        assert_eq!(
            md.to_string(),
            "a market-data session failed: the venue has no connection number left for an \
             endpoint"
        );
        let exec = ShardError::Exec(ExecSessionError::Ended);
        assert_eq!(
            exec.to_string(),
            "an order-entry session failed: the session has run; it runs once"
        );
        assert_eq!(
            ShardError::Undriven.to_string(),
            "the shard host was not run by a current-thread runtime, so it cannot read what \
             arrived between two commands"
        );
        let host = ShardHost::new(IngestClock::new());
        assert!(format!("{host:?}").starts_with("ShardHost"));
        assert_eq!(format!("{:?}", Ladder::default()), "Ladder { len: 0 }");
        // What the host hands the consumer reads as what it names.
        let (_, orders) = session_orders(2, &IngestClock::new());
        let submission = LadderSubmission::new(&orders, RpcId(7), &VenueCommand::FeeQuery);
        let shown = format!("{submission:?}");
        assert!(shown.starts_with("LadderSubmission"), "{shown}");
        assert!(shown.contains("FeeQuery"), "{shown}");
        let command = Unsubmitted::Control(ControlCommand::FeeQuery);
        let withdrawal = LadderWithdrawal::new(AccountKey::new(2), RpcId(7), command);
        let shown = format!("{withdrawal:?}");
        assert!(shown.starts_with("LadderWithdrawal"), "{shown}");
        assert!(shown.contains("FeeQuery"), "{shown}");
    }
}
