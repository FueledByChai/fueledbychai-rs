//! The authorization every order-affecting command needs to reach a gateway (decision 0045),
//! and its check at submit (decision 0060).
//!
//! 0013 rule 2 puts the caps and the kill switch in the one path every order command takes,
//! and that path is `fbc-oms`. [`VenueCommand`] is a plain value anyone can build, so the
//! gateway does not take one for an order: [`OrderGateway::submit`](crate::OrderGateway::submit)
//! takes an [`Authorization`], which only this crate issues ([`Registry::authorize`]). It is
//! issued for one account and one market, for a place, an amend, a batch of places, a cancel, a
//! cancel-many or an instrument cancel-all, each only as the [`PermittedCommand`] this crate
//! built (the instrument cancel-all under 0005's I7 guard); never for an account cancel-all,
//! which no record admits (0005's I7 admits only the instrument one). A command a cap or the
//! market's state refused was never built, so it never receives one. It has no `Clone`, no
//! public constructor and no way to edit its command, and submitting consumes it, so each one
//! is spent once (the compile-fail cases in `tests/ui_authorization/`).
//!
//! **At issue** (decision 0082). Only the registry that built a command authorizes it, and a
//! registry is one account's: the account it was bound to ([`Registry::bind_account`]) or else
//! the one its first authorization bound it to. A place, a batch or an amend is judged against
//! the pre-trade caps again, with the position and our orders as they are when it is
//! authorized, so one retained after its build while a fill moved the position is refused.
//! A command refused at issue is never sent: what it reserved is released.
//!
//! **The hand-over** (decision 0152). An authorization for a place, a batch or an amend holds
//! what the command's build reserved, as the command did (decision 0084): its orders and the
//! amend's build. Dropped before a gateway takes it over (an early return, a refusal for another
//! account or an ended session, a session ending with it unencoded, a ladder command handed back
//! unsubmitted), it hands them back to the registry that issued it, whose next mutating call
//! releases them; [`Registry::withdraw`] releases them at once. A gateway takes it over with
//! [`Authorization::hand_over`] before it runs the check at submit, encodes the command or
//! reports anything of it: the [`Handed`] form alone runs the check, and dropping it releases
//! nothing, so a gateway that keeps decision 0060, checking each command immediately before it
//! encodes it, never writes one whose authorization a drop could release. The hand-over gates
//! the check, not the encode: [`Authorization::command`] stays readable, as a consumer that
//! inspects a command needs, and a gateway that skipped the check could write that command and
//! then drop the authorization, releasing a written order; so could one that called
//! [`Handed::unencoded`] after an encode. Both break 0060 or 0152, and no type prevents them.
//! What the gateway reports of a handed authorization, sent or not sent, settles its orders, as
//! before.
//!
//! **At submit** (decision 0060). The shard host interleaves handler work between the commands
//! of one decide pass, so the kill switch can go on between an authorization's issue and its
//! write. The gateway calls [`Handed::check_at_submit`] immediately before encoding and
//! writes nothing when it refuses:
//!
//! - a place, a batch of places or an amend goes through only while its market's
//!   [`StateGeneration`] is still the one it was built under: the kill switch, a disarm, an
//!   arming call, lease names given again that change what the market admits, or any other
//!   change of the market's state since its build refuses it; one built while its market is
//!   in Exit, or while an orphan cooldown suppresses its adding side, goes through only while
//!   the market's position revision is also still the one it was built under, and any other
//!   only while it is still the one it was authorized under: a fill or a seed that moved the
//!   inventory since refuses it (decisions 0066, 0108 and 0153; the caps were judged against
//!   the position as it was authorized, decision 0082); one built while an order not ours was
//!   shown resting on its market watches the position from its build too, and one authorized
//!   while none was that 0158's refusal would have refused beside one goes through only while
//!   none has come to be shown resting there since (decision 0158 item 7); and one authorized
//!   while its market is in Quoting only while its registry was not tripped to Cancel-only
//!   since its authorization, which the shard's journal does at its soft
//!   limit, before the registry applies the trip to the market's state (a trip before its
//!   authorization, applied then, moved its generation; a trip leaves Exit as it is, so one
//!   authorized in Exit is not held back by it; decision 0139);
//! - an instrument cancel-all goes through only while 0005's I7 guard it was built under still
//!   holds ([`Registry::cancel_everything`]): the registry's hold of the market's exclusive
//!   lease has not changed since (no disarm, no arming of the disarmed market, no lease names
//!   given again that cover its held leases differently), no event has shown an order not
//!   ours on the market since, and the consumer reported no order-entry epoch end of the
//!   registry's account since ([`Registry::order_entry_epoch_ended`]: an order not ours placed
//!   while the stream was down is in no view it was built under; decision 0161), nor a live
//!   report later than the one the view it was built under was restored from
//!   ([`Registry::order_entry_stream_live`], decision 0165 item 3). A change of
//!   the market's state that leaves those as they were (the kill switch, its lift, Flatten or
//!   Wind-down on the armed market) does not hold it back: the kill switch must not keep our
//!   orders resting (0012; Reviewer B's RB94-1);
//! - a cancel or a cancel-many always goes through: cancels are built in every state, within
//!   0005's I4 (they name our orders only) and I7 (no account cancel-all is ever built), and
//!   the kill switch must never hold one back (0012).
//!
//! The check reads the market's live counters through a shared handle the authorization
//! carries, so a gateway on another task or thread than the registry's runs it without the
//! registry.
//!
//! The module is `grant`, not `auth`: `src/auth*` is 0009's review path for credential code,
//! and this holds none.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fbc_core::{AccountKey, CancelScope, ClientOrderId, InstrumentId, Side, VenueCommand};

use crate::permit::{Dropped, Hold, Names, Release};
use crate::registry::Instance;
use crate::{CapRefusal, PermittedCommand, Registry};

/// How many times a market's state has changed: the kill switch, an arming call, a disarm or
/// any other move of its order-entry state (0012), or an orphan cooldown beginning to suppress
/// its adding side or an orphan registered on it (decision 0108). An [`Authorization`] carries the value its market had when
/// its command was built.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct StateGeneration(u64);

impl StateGeneration {
    /// The generation as a number, starting at 0 for a market whose state never changed.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// A count per market that only grows, each shared with the commands built under it so that
/// a check at submit reads its current value without the registry.
#[derive(Default, Debug)]
pub(crate) struct Counters {
    by_market: BTreeMap<InstrumentId, Arc<AtomicU64>>,
}

impl Counters {
    /// The market's count: 0 until it first advances.
    pub(crate) fn of(&self, market: InstrumentId) -> u64 {
        self.by_market
            .get(&market)
            .map_or(0, |cell| cell.load(Ordering::SeqCst))
    }

    /// Advances the market's count and returns the new value. A value is never reused: at a
    /// billion changes a second, `u64` lasts five centuries.
    pub(crate) fn advance(&mut self, market: InstrumentId) -> u64 {
        let cell = self.by_market.entry(market).or_default();
        let next = cell
            .load(Ordering::SeqCst)
            .checked_add(1)
            .expect("a market's count never reaches u64::MAX");
        cell.store(next, Ordering::SeqCst);
        next
    }

    /// The market's count now, with the shared handle that tells later whether it moved.
    pub(crate) fn watch(&mut self, market: InstrumentId) -> Watch {
        let cell = Arc::clone(self.by_market.entry(market).or_default());
        let at = cell.load(Ordering::SeqCst);
        Watch { cell, at }
    }
}

/// A market's count as a command was built under it, and the handle to its current value.
#[derive(Debug)]
pub(crate) struct Watch {
    cell: Arc<AtomicU64>,
    at: u64,
}

impl Watch {
    /// The count in `cell` now, with the handle that tells later whether it moved.
    pub(crate) fn on(cell: &Arc<AtomicU64>) -> Watch {
        Watch {
            cell: Arc::clone(cell),
            at: cell.load(Ordering::SeqCst),
        }
    }

    /// The count when the command was built.
    pub(crate) fn at(&self) -> u64 {
        self.at
    }

    /// The count now, when it moved since the command was built.
    fn moved(&self) -> Option<u64> {
        let now = self.cell.load(Ordering::SeqCst);
        (now != self.at).then_some(now)
    }
}

/// Two commands built under the same count compare equal, whichever handle they hold.
impl PartialEq for Watch {
    fn eq(&self, other: &Watch) -> bool {
        self.at == other.at
    }
}

impl Eq for Watch {}

/// Each market's current [`StateGeneration`]. The market states advance a market's generation
/// on every change of its armed flag or state (`src/entry.rs`); nothing outside this crate can.
#[derive(Default, Debug)]
pub(crate) struct Generations {
    counts: Counters,
}

impl Generations {
    /// The market's current generation: 0 until its state first changes.
    pub(crate) fn of(&self, market: InstrumentId) -> StateGeneration {
        StateGeneration(self.counts.of(market))
    }

    /// Records a change of the market's state and returns its new generation.
    pub(crate) fn advance(&mut self, market: InstrumentId) -> StateGeneration {
        StateGeneration(self.counts.advance(market))
    }

    /// The market's generation now, watched for the command about to be built.
    pub(crate) fn watch(&mut self, market: InstrumentId) -> Watch {
        self.counts.watch(market)
    }
}

/// What a built command is re-checked against at submit ([`Handed::check_at_submit`]):
/// nothing for a cancel or a cancel-many, the market's state generation for a place, a batch or
/// an amend, with its position revision too, taken at its build in Exit (decision 0066), under
/// an orphan cooldown (decision 0108) or while an order not ours was shown resting on the
/// market (decision 0158) and else at its authorization (decision 0153), and 0005's I7 inputs
/// for an instrument cancel-all: the changes of the registry's hold of the market's exclusive
/// lease, the foreign orders seen and the order-entry epoch ends reported (decision 0161). The
/// authorization adds what only it watches: the trips to Cancel-only (decision 0139) and the
/// sightings of orders not ours (decision 0158 item 7).
#[derive(Default, Eq, PartialEq, Debug)]
pub(crate) struct Guard {
    /// The market's state generation at build: a place, a batch or an amend.
    pub(crate) state: Option<Watch>,
    /// How many times the market's inventory moved, at build: a place, a batch or an amend
    /// built in Exit, which Exit sized against the position then (decision 0066), while an
    /// orphan cooldown suppressed the market's adding side, which sized it too (decision 0108),
    /// or while an order not ours was shown resting there, which 0158's refusal sized it by.
    /// Any other place, batch or amend has none at build, and its authorization takes it then,
    /// as the caps are judged again against the position (decisions 0082, 0153).
    pub(crate) position: Option<Watch>,
    /// How many times the registry's hold of the market's exclusive lease changed, at build:
    /// an instrument cancel-all.
    pub(crate) lease: Option<Watch>,
    /// The count of events that showed an order not ours on the market, at build: an
    /// instrument cancel-all.
    pub(crate) foreign: Option<Watch>,
    /// The count of order-entry epoch ends the consumer reported for the registry's account
    /// ([`Registry::order_entry_epoch_ended`]), with every live report that cleared the view
    /// ([`Registry::order_entry_stream_live`]), at build: an instrument cancel-all (decisions
    /// 0161, 0165 item 3).
    pub(crate) ends: Option<Watch>,
}

impl Guard {
    /// A place's, a batch's or an amend's guard: the market's state generation, and, when it
    /// was built in Exit or under an orphan cooldown, the market's position revision (decisions
    /// 0066, 0108).
    pub(crate) fn state(state: Watch, position: Option<Watch>) -> Guard {
        Guard {
            state: Some(state),
            position,
            ..Guard::default()
        }
    }

    /// An instrument cancel-all's guard: 0005's I7 inputs, the order-entry epoch ends among
    /// them (decision 0161).
    pub(crate) fn exclusive(lease: Watch, foreign: Watch, ends: Watch) -> Guard {
        Guard {
            state: None,
            position: None,
            lease: Some(lease),
            foreign: Some(foreign),
            ends: Some(ends),
        }
    }
}

/// Why `fbc-oms` issues no authorization for a command.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum IssueRefusal {
    /// Another registry built the command: its caps, not this registry's, judged it, and its
    /// orders are counted there (decision 0082). Nothing here changes; what it reserved there
    /// stays reserved.
    OtherRegistry,
    /// The registry is `bound`'s, and the command was to be authorized for `acct` (decision
    /// 0082). What it reserved is released.
    OtherAccount { acct: AccountKey, bound: AccountKey },
    /// Judged again as it is authorized, the place, batch or amend would take the worst case
    /// on its side past the inventory cap, or what the side has resting past the resting cap,
    /// with the position and our orders as they are now: a fill or another order moved them
    /// since its build (decision 0082). What it reserved is released.
    Capped(CapRefusal),
    /// Judged again as it is authorized, the place, batch item or amend on `side` no longer
    /// reduces the known, non-zero position within its size while an orphan cooldown
    /// suppresses the market's adding side (0005's I7, decision 0108): a fill or a resync moved
    /// the position since its build, or the cooldown began since. What it reserved is released.
    OrphanCooldown { inst: InstrumentId, side: Side },
    /// Judged again as it is authorized, the place, batch item or amend on `side` is refused
    /// beside an order not ours shown resting on the market (decision 0158 item 2): it does not
    /// reduce the known, non-zero position there, or does and, unless every order of the command
    /// on the side carries the venue's reduce-only flag, takes the side's total past the
    /// position's size. An order not ours came to be shown resting since its build, or a fill or
    /// a resync moved the position since. What it reserved is released.
    NotOursResting { inst: InstrumentId, side: Side },
    /// The order `cid` no longer holds what the command's build reserved: it ended since, or,
    /// for an amend, a later command was reported sent over the build (decision 0082). Nothing
    /// of the command is sent; what any other of its orders reserved is released.
    Released(ClientOrderId),
    /// The command affects no order (a query, a fee query, a dead-man refresh, cancel-on-
    /// disconnect): it goes through the gateway's control path, unauthorized.
    NotOrderAffecting,
    /// An account cancel-all: no record admits one (0005's I7 admits only the instrument one).
    AccountCancelAll,
    /// A batch with no item names no market.
    EmptyBatch,
    /// A batch whose items name more than one market: an authorization carries one market's
    /// generation.
    MixedMarkets,
}

impl fmt::Display for IssueRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            IssueRefusal::OtherRegistry => {
                "the command was built by another registry, whose caps judged it"
            }
            IssueRefusal::OtherAccount { acct, bound } => {
                return write!(
                    f,
                    "the registry is bound to account {bound:?}; nothing is authorized through it for {acct:?}"
                );
            }
            IssueRefusal::Capped(refusal) => {
                return write!(f, "refused by a pre-trade cap at authorization: {refusal}");
            }
            IssueRefusal::Released(cid) => {
                return write!(
                    f,
                    "{cid:?} no longer holds what the command's build reserved"
                );
            }
            IssueRefusal::OrphanCooldown { inst, side } => {
                return write!(
                    f,
                    "the adding side of {inst:?} is suppressed for an orphan cooldown, and the \
                     {side:?} order no longer reduces its position within its size"
                );
            }
            IssueRefusal::NotOursResting { inst, side } => {
                return write!(
                    f,
                    "an order not ours is shown resting on {inst:?}, and the {side:?} order does \
                     not reduce its position within its size or carry the venue's reduce-only \
                     flag there"
                );
            }
            IssueRefusal::NotOrderAffecting => "the command affects no order",
            IssueRefusal::AccountCancelAll => "no record admits an account cancel-all",
            IssueRefusal::EmptyBatch => "a batch with no item names no market",
            IssueRefusal::MixedMarkets => "the batch's items name more than one market",
        })
    }
}

impl std::error::Error for IssueRefusal {}

/// Why [`Handed::check_at_submit`] refused an authorization: nothing is written for it.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum StaleAuthorization {
    /// The market's state changed since the command was built: the kill switch, a disarm, an
    /// arming call or lease names given again (0012).
    StateChanged {
        /// The market.
        market: InstrumentId,
        /// The generation the command was built under.
        built: StateGeneration,
        /// The market's generation at submit.
        now: StateGeneration,
    },
    /// An instrument cancel-all's market showed an order not ours since it was built, which
    /// the cancel-all would reach (0005's I7).
    ForeignSeen(InstrumentId),
    /// The registry's hold of an instrument cancel-all's market's exclusive lease changed since
    /// it was built: the market was disarmed (its lease dropped), armed again (a lease taken
    /// since), or lease names given again cover its held leases differently (0005's I7).
    ExclusiveLeaseChanged(InstrumentId),
    /// An order-entry connection epoch of the registry's account ended since an instrument
    /// cancel-all was built, as the consumer reported it
    /// ([`Registry::order_entry_epoch_ended`]): an order not ours placed while the account's
    /// private stream was down is in no view the cancel-all was built under, and it would
    /// reach it (0005's I4 and I7, decision 0161). A live report later than the one the view it
    /// was built under was restored from ([`Registry::order_entry_stream_live`]) refuses it too,
    /// as an end does: on one connection it means an end went unreported (decision 0165 item 3).
    /// Authorized before the end or after it, it stays refused once a trustworthy resync
    /// restores the view. One built after that resync goes through unless, since its build, the
    /// registry's hold of the market's exclusive lease changed, an order not ours was seen on its
    /// market, or another end or a later live report was reported (decision 0161 item 4).
    EpochEnded(InstrumentId),
    /// A fill or a resync moved the market's inventory since a place, a batch or an amend was
    /// built in Exit, which Exit sized against the market's position then (decision 0066),
    /// while an orphan cooldown suppressed the market's adding side, which sized it too
    /// (decision 0108), or while an order not ours was shown resting there (decision 0158): sent,
    /// it could take the position across zero; or since any other was
    /// authorized, its caps judged against the position then (decisions 0082, 0153): sent, it
    /// could take the position past the inventory cap.
    PositionMoved(InstrumentId),
    /// A place, a batch or an amend authorized while its market was in Quoting, and the
    /// registry's [`CancelOnlyTrip`](crate::CancelOnlyTrip) moved every market of it in Quoting
    /// to Cancel-only since: the journal of the shard its orders go out on reached its soft
    /// limit (decision 0139). One tripped between its build and its authorization is refused as
    /// [`StaleAuthorization::StateChanged`]: the authorization applied the trip. One authorized
    /// in Exit is not refused for a trip, which leaves Exit as it is.
    CancelOnly(InstrumentId),
    /// A place, a batch or an amend authorized while no order not ours was shown resting on its
    /// market, which 0158's refusal would have refused beside one, and an order not ours came to
    /// be shown resting there since (decision 0158 item 7): sent, it could add to the position
    /// beside that order. One the refusal admits beside such an order, every order Exit admits
    /// and a crossing intent included, is not refused for it.
    NotOursResting(InstrumentId),
}

impl fmt::Display for StaleAuthorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StaleAuthorization::StateChanged { market, built, now } => write!(
                f,
                "market {} changed state since the command was built (generation {} then, {} now)",
                market.get(),
                built.get(),
                now.get()
            ),
            StaleAuthorization::ForeignSeen(market) => write!(
                f,
                "an order not ours was seen on market {} since the cancel-all was built",
                market.get()
            ),
            StaleAuthorization::ExclusiveLeaseChanged(market) => write!(
                f,
                "the exclusive lease on market {} was dropped, taken again or uncovered since the cancel-all was built",
                market.get()
            ),
            StaleAuthorization::EpochEnded(market) => write!(
                f,
                "an order-entry connection of the account ended since the cancel-all of market {} \
                 was built: an order not ours placed while it was down may rest there",
                market.get()
            ),
            StaleAuthorization::PositionMoved(market) => write!(
                f,
                "the position on market {} moved since the command was judged against it",
                market.get()
            ),
            StaleAuthorization::CancelOnly(market) => write!(
                f,
                "market {} was moved from Quoting to Cancel-only with every Quoting market of its \
                 registry since the command was authorized: the journal reached its soft limit",
                market.get()
            ),
            StaleAuthorization::NotOursResting(market) => write!(
                f,
                "an order not ours came to be shown resting on market {} since the command was \
                 authorized, and the command does not reduce the position beside it",
                market.get()
            ),
        }
    }
}

impl std::error::Error for StaleAuthorization {}

/// An order-affecting command `fbc-oms` admitted, for one account and one market, with that
/// market's state generation when the command was built. Only `fbc-oms` builds one
/// ([`Registry::authorize`]); it cannot be cloned or edited,
/// [`OrderGateway::submit`](crate::OrderGateway::submit) consumes it, and the gateway takes it
/// over ([`Authorization::hand_over`]) before it checks it at submit
/// ([`Handed::check_at_submit`]), encodes it or reports anything of it.
///
/// A place's, a batch's or an amend's holds what its build reserved until a gateway takes it
/// over: dropped before then, wherever and on whatever thread, it hands its orders, or the
/// amend's build, back to the registry that issued it, which releases them at its next mutating
/// call (decision 0152); [`Registry::withdraw`] releases them at once.
///
/// It carries a share of the handle of each order its command names, and its handed form
/// carries them on: while either lives, a retention pass keeps those orders
/// ([`Registry::retain_ended`], decision 0157 item 3d).
#[must_use = "an authorization is spent by submitting it"]
#[derive(Debug)]
pub struct Authorization {
    grant: Grant,
    /// The registry that issued it: only it withdraws it (decision 0152).
    origin: Instance,
    /// For a place or a batch, its hold on its orders, and for an amend on its build, until a
    /// gateway takes it over; nothing for any other command.
    hold: Hold,
}

/// An [`Authorization`] a gateway took over ([`Authorization::hand_over`]): the one form that runs
/// the check at submit ([`Handed::check_at_submit`]), so the one a gateway keeping decision 0060
/// encodes. Dropping it releases nothing: what the gateway reports of it, sent or not sent,
/// settles its orders (decision 0152). While it lives, a retention pass keeps the orders its
/// command names (decision 0157 item 3d): the gateway records the report of an amend, a cancel
/// or a tombstone before it is dropped, or, for a gateway called through
/// [`OrderGateway::submit`](crate::OrderGateway::submit), its caller right after the call.
#[derive(Debug)]
#[must_use = "a handed authorization is settled only by what the gateway reports of it"]
pub struct Handed {
    grant: Grant,
    origin: Instance,
    /// What the authorization held, kept dormant: handed back only by
    /// [`Handed::unencoded`], never by a drop.
    dormant: Option<(std::sync::Arc<Dropped>, Release)>,
}

/// What an authorization carries, held or handed over.
#[derive(Debug)]
struct Grant {
    acct: AccountKey,
    market: InstrumentId,
    generation: StateGeneration,
    cmd: VenueCommand,
    guard: Guard,
    /// How many times the registry was tripped to Cancel-only, as it authorized a place, a
    /// batch or an amend on a market in Quoting, the one state a trip moves (decision 0139).
    trips: Option<Watch>,
    /// How many times an order not ours came to be shown resting on the market with none
    /// before, as it authorized a place, a batch or an amend that 0158's refusal would refuse
    /// beside one while none was (decision 0158 item 7). `None` for any other command, and for
    /// one the refusal admits beside such an order, which a sighting never voids.
    not_ours: Option<Watch>,
    /// A share of the handle of each order the command names, held for its drop alone: while
    /// it lives a retention pass keeps those orders (decision 0157 item 3d).
    _names: Names,
}

impl Registry {
    /// Issues the authorization for `cmd`, a command this registry built: the place or batch
    /// the market's state and the pre-trade caps admitted ([`Registry::place`],
    /// [`Registry::place_batch`]), the amend a [`Live`](crate::Live) permit built, the cancel or
    /// cancel-many a [`Cancellable`](crate::Cancellable) permit built, or the instrument
    /// cancel-all built under 0005's I7 guard ([`Registry::cancel_everything`]), for the
    /// account `acct`. A command a cap or the market's state refused was never built, so it
    /// never receives one.
    ///
    /// It carries the market's [`StateGeneration`] when the command was built (when the
    /// authorization was issued, for a cancel, a cancel-many or an instrument cancel-all, which
    /// no state holds back).
    /// It does not refuse a command whose market changed state since its build: the check at
    /// submit does ([`Handed::check_at_submit`]), so a stale command has one fate, not
    /// sent, whichever comes first (decision 0060).
    ///
    /// Refused for a command another registry built ([`IssueRefusal::OtherRegistry`]),
    /// changing nothing here. Refused for another account than the registry's: the one it was
    /// bound to ([`Registry::bind_account`]), or else the one its first authorization bound it
    /// to ([`IssueRefusal::OtherAccount`]). A place, a batch or an amend is judged again
    /// against the caps: refused once its order no longer holds what its build reserved
    /// ([`IssueRefusal::Released`]), or once the position and our orders as they are now would
    /// take it past a cap ([`IssueRefusal::Capped`]). A command of this registry refused is
    /// never sent, so what it reserved is released: a place or batch item ends not sent
    /// ([`NotSentReason::StaleAuthorization`](fbc_core::NotSentReason::StaleAuthorization)),
    /// an amend's build is withdrawn (decision 0082). An authorization issued spends each place
    /// or batch item's command, so its outcomes then apply ([`Registry::on_outcome`]), and holds
    /// its orders, or the amend's build, until a gateway takes it over (decision 0152).
    ///
    /// A place's, a batch's or an amend's authorization watches its market's position revision
    /// from its issue, unless its build in Exit or under an orphan cooldown already watched it
    /// (decisions 0066, 0108): judged against the position now, it is refused at submit once a
    /// fill or a resync moves the inventory before its encode
    /// ([`StaleAuthorization::PositionMoved`], decision 0153). A cancel, a cancel-many and an
    /// instrument cancel-all watch no position.
    ///
    /// While an order not ours is shown resting on its market, a place, a batch or an amend is
    /// refused unless 0158's refusal admits it beside that order ([`IssueRefusal::NotOursResting`];
    /// a batch's side counts the venue's reduce-only flag only when every order of it on the side
    /// carries it, decision 0112). One authorized while none is, that the refusal would refuse
    /// beside one, watches how many times one came to be shown resting there, and is refused at
    /// submit once one has ([`StaleAuthorization::NotOursResting`], decision 0158 item 7); one
    /// the refusal admits beside such an order takes no such watch, so a sighting never voids it.
    ///
    /// Refused for a command that affects no order, an account cancel-all, an empty batch or a
    /// batch naming more than one market, none of which this crate builds.
    pub fn authorize(
        &mut self,
        acct: AccountKey,
        cmd: PermittedCommand,
    ) -> Result<Authorization, IssueRefusal> {
        // The registry's trips to Cancel-only, watched before the call applies those that came
        // (decision 0139): one that came before is applied to the market's state, which moves
        // the generation a place, batch or amend built in Quoting was built under, and one that
        // comes after moves this count.
        let trips = self.entries.watch_trips();
        self.reap_dropped();
        if cmd.origin() != self.instance() {
            return Err(IssueRefusal::OtherRegistry);
        }
        let market = market_of(cmd.command())?;
        let judged = match self.account() {
            Some(bound) if bound != acct => Err(IssueRefusal::OtherAccount { acct, bound }),
            _ => self.rejudge(&cmd),
        };
        let refused_beside = match judged {
            Ok(refused_beside) => refused_beside,
            Err(refusal) => {
                let mut cmd = cmd;
                self.release(&cmd);
                cmd.spend_hold();
                return Err(refusal);
            }
        };
        self.issued(acct, &cmd);
        // An amend's authorization holds its build until a gateway takes it over (decision
        // 0152); a place's or a batch's holds its orders, as its command did.
        let built = match cmd.command() {
            VenueCommand::Amend(_) => cmd.built(),
            _ => None,
        };
        let generation = self.entries.generation(market);
        // Only a market in Quoting is moved by a trip: a place, batch or amend authorized in
        // Exit, which builds only orders that reduce the position, is never held back by one
        // (decisions 0006, 0139).
        let tripped = self.entries.tripped_from(market);
        let mut auth = Authorization::issue(acct, cmd, generation)?;
        if auth.grant.guard.state.is_some() && tripped {
            auth.grant.trips = Some(trips);
        }
        // A place, a batch or an amend whose build did not watch the position (one built
        // outside Exit and outside an orphan cooldown) watches it from here, where the caps
        // were just judged against it again with nothing written to the inventory since
        // (decision 0082): a fill or a resync that moves the inventory before its encode
        // refuses it at submit (decision 0153). One built in Exit or under an orphan cooldown
        // keeps the watch its build took (decisions 0066, 0108).
        if auth.grant.guard.state.is_some() && auth.grant.guard.position.is_none() {
            auth.grant.guard.position = Some(self.watch_position(market));
        }
        // A place, a batch or an amend 0158's refusal would refuse beside an order not ours,
        // authorized while none is shown resting on its market, is refused at submit once one
        // comes to be (decision 0158 item 7); one the refusal admits beside one is not.
        if refused_beside {
            auth.grant.not_ours = Some(self.foreign.watch_resting(market));
        }
        if let Some((cid, build)) = built {
            auth.hold = Hold::on(self.dropped(), Release::Amend(cid, build));
        }
        Ok(auth)
    }
}

impl Authorization {
    /// Issues an authorization for the command this crate built, carrying the generation of
    /// its build where it was watched, else `current`, and the command's hold.
    pub(crate) fn issue(
        acct: AccountKey,
        cmd: PermittedCommand,
        current: StateGeneration,
    ) -> Result<Authorization, IssueRefusal> {
        let market = market_of(cmd.command())?;
        let origin = cmd.origin();
        let mut cmd = cmd;
        let names = cmd.take_names();
        let (cmd, guard, hold) = cmd.into_parts();
        let generation = guard
            .state
            .as_ref()
            .map_or(current, |w| StateGeneration(w.at()));
        Ok(Authorization {
            grant: Grant {
                acct,
                market,
                generation,
                cmd,
                guard,
                trips: None,
                not_ours: None,
                _names: names,
            },
            origin,
            hold,
        })
    }

    /// The gateway takes the authorization over (decision 0152), before it checks it at submit
    /// ([`Handed::check_at_submit`]), encodes its command or reports anything of it: from now
    /// on its drop releases nothing, and what the gateway reports of it, sent or not sent,
    /// settles its orders.
    pub fn hand_over(mut self) -> Handed {
        let dormant = self.hold.sleep();
        Handed {
            grant: self.grant,
            origin: self.origin,
            dormant,
        }
    }

    /// The account the command is for.
    pub fn account(&self) -> AccountKey {
        self.grant.acct
    }

    /// The market every item of the command names.
    pub fn market(&self) -> InstrumentId {
        self.grant.market
    }

    /// The market's state generation when the command was built (for a cancel, a cancel-many
    /// or an instrument cancel-all, when the authorization was issued).
    pub fn generation(&self) -> StateGeneration {
        self.grant.generation
    }

    /// The command, read only: what it is. A gateway encodes the command of the [`Handed`]
    /// form once checked (decision 0060); one that wrote this one, skipping the check, and then
    /// dropped the authorization would release a written order (decision 0152).
    pub fn command(&self) -> &VenueCommand {
        &self.grant.cmd
    }

    /// The registry that issued it.
    pub(crate) fn origin(&self) -> Instance {
        self.origin
    }

    /// Spends its hold, giving what it held: what its registry releases at once.
    pub(crate) fn into_release(mut self) -> Option<Release> {
        self.hold.take()
    }
}

impl Handed {
    /// The check at submit (decision 0060), which the gateway runs immediately before it
    /// encodes the command, writing nothing when it refuses: a place, a batch or an amend whose
    /// market changed state since the command was built is refused
    /// ([`StaleAuthorization::StateChanged`]), and one built in Exit, or while an orphan
    /// cooldown suppressed its market's adding side, also once a fill or a resync moved its
    /// market's inventory since, and any other once one moved it since its authorization
    /// ([`StaleAuthorization::PositionMoved`], decisions 0066, 0108 and 0153), and one whose
    /// authorization 0158's refusal would have refused beside an order not ours once one came to
    /// be shown resting on its market since ([`StaleAuthorization::NotOursResting`], decision
    /// 0158 item 7); an instrument
    /// cancel-all once the registry's
    /// hold of its market's exclusive lease changed since
    /// ([`StaleAuthorization::ExclusiveLeaseChanged`]) or an order not ours was seen on its
    /// market since ([`StaleAuthorization::ForeignSeen`]), or an order-entry epoch end was
    /// reported since ([`StaleAuthorization::EpochEnded`], decision 0161), and not for any
    /// other change of state; a cancel or a cancel-many always goes through. It reads the
    /// market's live counters without the registry, from any thread. A place, a batch or an
    /// amend authorized while its market was in Quoting is refused first once its registry was
    /// tripped to Cancel-only since ([`StaleAuthorization::CancelOnly`], decision 0139); one
    /// authorized in Exit is not, as a trip leaves Exit as it is. A command that needs a guard
    /// and carries none is refused: it was not built here.
    ///
    /// It runs on the handed form alone, so no gateway checks a command while its authorization
    /// could still release its orders, and one that keeps 0060 writes none then (decision
    /// 0152).
    pub fn check_at_submit(&self) -> Result<(), StaleAuthorization> {
        self.grant.check_at_submit()
    }

    /// The command to encode, once checked ([`Handed::check_at_submit`]).
    pub fn command(&self) -> &VenueCommand {
        &self.grant.cmd
    }

    /// The account the command is for.
    pub fn account(&self) -> AccountKey {
        self.grant.acct
    }

    /// The market every item of the command names.
    pub fn market(&self) -> InstrumentId {
        self.grant.market
    }

    /// The market's state generation when the command was built (for a cancel, a cancel-many
    /// or an instrument cancel-all, when the authorization was issued).
    pub fn generation(&self) -> StateGeneration {
        self.grant.generation
    }

    /// Gives the authorization back, holding again what it held, for a gateway that took it
    /// over and then encoded nothing of it and reports nothing of it (decision 0152): a session
    /// that failed before its codec saw the command, as on a nonce source's refusal, keeping it
    /// for the shard host to hand back unspent. A gateway calls it only then: never once any of
    /// the command reached a codec, and never with an outcome reported for it, since dropped
    /// or withdrawn the authorization it gives back releases its orders.
    pub fn unencoded(self) -> Authorization {
        Authorization {
            grant: self.grant,
            origin: self.origin,
            hold: Hold::wake(self.dormant),
        }
    }
}

impl Grant {
    /// The check at submit ([`Handed::check_at_submit`]).
    fn check_at_submit(&self) -> Result<(), StaleAuthorization> {
        let moved = |watch: &Option<Watch>| watch.as_ref().is_none_or(|w| w.moved().is_some());
        match &self.cmd {
            VenueCommand::Cancel(_) | VenueCommand::CancelMany(_) => Ok(()),
            VenueCommand::CancelAll(_) => {
                if moved(&self.guard.lease) {
                    Err(StaleAuthorization::ExclusiveLeaseChanged(self.market))
                } else if moved(&self.guard.foreign) {
                    Err(StaleAuthorization::ForeignSeen(self.market))
                } else if moved(&self.guard.ends) {
                    // An order not ours placed while the stream was down is in no view it was
                    // built under (decision 0161).
                    Err(StaleAuthorization::EpochEnded(self.market))
                } else {
                    Ok(())
                }
            }
            // A trip to Cancel-only since its authorization refuses it whether or not the
            // registry has applied the trip to the market's state yet (decision 0139).
            _ if self.trips.as_ref().and_then(Watch::moved).is_some() => {
                Err(StaleAuthorization::CancelOnly(self.market))
            }
            _ => match self.guard.state.as_ref().map(Watch::moved) {
                Some(None)
                    if self
                        .guard
                        .position
                        .as_ref()
                        .and_then(Watch::moved)
                        .is_some() =>
                {
                    Err(StaleAuthorization::PositionMoved(self.market))
                }
                // An order not ours came to be shown resting since its authorization, beside
                // which it is refused (decision 0158 item 7); no watch, nothing to refuse.
                Some(None) if self.not_ours.as_ref().and_then(Watch::moved).is_some() => {
                    Err(StaleAuthorization::NotOursResting(self.market))
                }
                Some(None) => Ok(()),
                now => Err(StaleAuthorization::StateChanged {
                    market: self.market,
                    built: self.generation,
                    now: StateGeneration(now.flatten().unwrap_or(self.generation.get())),
                }),
            },
        }
    }
}

/// The one market every item of an order-affecting command names.
fn market_of(cmd: &VenueCommand) -> Result<InstrumentId, IssueRefusal> {
    fn one(mut items: impl Iterator<Item = InstrumentId>) -> Result<InstrumentId, IssueRefusal> {
        let first = items.next().ok_or(IssueRefusal::EmptyBatch)?;
        if items.all(|inst| inst == first) {
            Ok(first)
        } else {
            Err(IssueRefusal::MixedMarkets)
        }
    }
    match cmd {
        VenueCommand::Place(order) => Ok(order.inst),
        VenueCommand::PlaceBatch(orders) => one(orders.iter().map(|o| o.inst)),
        VenueCommand::Amend(amend) => Ok(amend.inst),
        VenueCommand::Cancel(cancel) => Ok(cancel.inst),
        VenueCommand::CancelMany(cancels) => one(cancels.iter().map(|c| c.inst)),
        VenueCommand::CancelAll(CancelScope::Instrument(inst)) => Ok(*inst),
        VenueCommand::CancelAll(CancelScope::Account) => Err(IssueRefusal::AccountCancelAll),
        VenueCommand::ArmCancelOnDisconnect(_)
        | VenueCommand::RefreshDeadMan { .. }
        | VenueCommand::Query(_)
        | VenueCommand::FeeQuery => Err(IssueRefusal::NotOrderAffecting),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fbc_core::{
        AmendOrder, CancelOrder, Channel, DeadManTimer, OrderRef, QueryOrder, Side, Ticks, Tif,
        VenueCommand,
    };

    use crate::common::{cid, lots, placement};

    const ACCT: AccountKey = AccountKey::new(3);

    fn on(inst: InstrumentId, mut order: fbc_core::NewOrder) -> fbc_core::NewOrder {
        order.inst = inst;
        order
    }

    fn cancel(inst: InstrumentId) -> CancelOrder {
        CancelOrder {
            target: OrderRef::Client(cid()),
            inst,
            side: Side::Buy,
            placement_nonce: None,
        }
    }

    fn amend(inst: InstrumentId) -> AmendOrder {
        AmendOrder {
            target: OrderRef::Client(cid()),
            inst,
            side: Side::Buy,
            tif: Tif::Gtc,
            channel: Channel::Public,
            post_only: true,
            reduce_only: false,
            reducing: false,
            px: Ticks(101),
            qty: lots(2),
            cum_filled: lots(0),
        }
    }

    /// Every order-affecting command the OMS authorizes, each naming only `inst`.
    fn order_commands(inst: InstrumentId) -> Vec<VenueCommand> {
        vec![
            VenueCommand::Place(on(inst, placement(cid(), 100, 1))),
            VenueCommand::PlaceBatch(vec![
                on(inst, placement(cid(), 100, 1)),
                on(inst, placement(cid(), 99, 1)),
            ]),
            VenueCommand::Amend(amend(inst)),
            VenueCommand::Cancel(cancel(inst)),
            VenueCommand::CancelMany(vec![cancel(inst), cancel(inst)]),
            VenueCommand::CancelAll(CancelScope::Instrument(inst)),
        ]
    }

    /// The counters a registry keeps per market: its state generation, the changes of its
    /// exclusive lease's hold, and the foreign orders seen; and the one it keeps for its account.
    #[derive(Default)]
    struct Counts {
        generations: Generations,
        lease: Counters,
        seen: Counters,
        /// The order-entry epoch ends reported (decision 0161).
        ends: Arc<AtomicU64>,
    }

    /// Issues `cmd` as this crate builds it: a place, a batch or an amend guarded by the
    /// market's generation, an instrument cancel-all by 0005's I7 inputs (the exclusive lease's
    /// changes, the foreign orders seen and the order-entry epoch ends), a cancel or a
    /// cancel-many unguarded, carrying the generation now.
    fn issue(cmd: VenueCommand, c: &mut Counts) -> Result<Authorization, IssueRefusal> {
        let market = market_of(&cmd).ok();
        let current = market.map_or(StateGeneration(0), |m| c.generations.of(m));
        let guard = match (&cmd, market) {
            (VenueCommand::Cancel(_) | VenueCommand::CancelMany(_), _) | (_, None) => {
                Guard::default()
            }
            (VenueCommand::CancelAll(_), Some(m)) => {
                Guard::exclusive(c.lease.watch(m), c.seen.watch(m), Watch::on(&c.ends))
            }
            (_, Some(m)) => Guard::state(c.generations.watch(m), None),
        };
        Authorization::issue(ACCT, PermittedCommand::for_test(cmd, guard), current)
    }

    #[test]
    fn an_authorization_carries_the_command_as_this_crate_built_it() {
        let mut c = Counts::default();
        for cmd in order_commands(InstrumentId::new(1)) {
            let auth = issue(cmd.clone(), &mut c).unwrap();
            assert_eq!(auth.command(), &cmd);
            assert_eq!(auth.account(), ACCT);
        }
    }

    #[test]
    fn an_authorization_carries_the_state_generation_of_the_market_it_was_issued_for() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut c = Counts::default();
        assert_eq!(c.generations.of(btc).get(), 0);
        // BTC's state changes twice, ETH's once: each market keeps its own count.
        assert_eq!(c.generations.advance(btc).get(), 1);
        assert_eq!(c.generations.advance(eth).get(), 1);
        assert_eq!(c.generations.advance(btc).get(), 2);

        for (market, generation) in [(btc, 2), (eth, 1)] {
            for cmd in order_commands(market) {
                let auth = issue(cmd.clone(), &mut c).unwrap().hand_over();
                assert_eq!(auth.market(), market, "{cmd:?}");
                assert_eq!(auth.generation().get(), generation, "{cmd:?}");
                assert_eq!(auth.check_at_submit(), Ok(()), "{cmd:?}");
            }
        }

        // One built before a state change keeps the generation it was built under, so the
        // check at submit can tell it is stale; one built after carries the new one.
        let place = || VenueCommand::Place(on(btc, placement(cid(), 100, 1)));
        let before = issue(place(), &mut c).unwrap();
        let killed = c.generations.advance(btc);
        let after = issue(place(), &mut c).unwrap();
        assert_eq!(before.generation().get(), 2);
        assert_eq!((after.generation(), killed.get()), (killed, 3));
        assert!(before.generation() < after.generation());
        // ETH's generation did not move with BTC's.
        assert_eq!(c.generations.of(eth).get(), 1);
    }

    #[test]
    fn at_submit_a_place_batch_or_amend_built_before_a_state_change_is_refused() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut c = Counts::default();
        let auths: Vec<Handed> = order_commands(btc)
            .into_iter()
            .map(|cmd| issue(cmd, &mut c).unwrap().hand_over())
            .collect();
        // Another market's change leaves them all standing.
        c.generations.advance(eth);
        assert!(auths.iter().all(|a| a.check_at_submit().is_ok()));

        // A change of state that leaves 0005's I7 inputs as they were (the kill switch, its
        // lift) holds back no cancel and no instrument cancel-all (RB94-1).
        c.generations.advance(btc);
        for auth in &auths {
            let checked = auth.check_at_submit();
            match auth.command() {
                VenueCommand::Cancel(_)
                | VenueCommand::CancelMany(_)
                | VenueCommand::CancelAll(_) => {
                    assert_eq!(checked, Ok(()), "{auth:?}");
                }
                _ => assert_eq!(
                    checked,
                    Err(StaleAuthorization::StateChanged {
                        market: btc,
                        built: StateGeneration(0),
                        now: StateGeneration(1),
                    }),
                    "{auth:?}"
                ),
            }
        }
    }

    #[test]
    fn at_submit_an_instrument_cancel_all_is_refused_once_its_exclusive_lease_hold_changed() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut c = Counts::default();
        let auths: Vec<Handed> = order_commands(btc)
            .into_iter()
            .map(|cmd| issue(cmd, &mut c).unwrap().hand_over())
            .collect();
        c.lease.advance(eth);
        assert!(auths.iter().all(|a| a.check_at_submit().is_ok()));
        // Only the cancel-all depends on the exclusive lease (0005's I7).
        c.lease.advance(btc);
        for auth in &auths {
            let checked = auth.check_at_submit();
            match auth.command() {
                VenueCommand::CancelAll(_) => assert_eq!(
                    checked,
                    Err(StaleAuthorization::ExclusiveLeaseChanged(btc)),
                    "{auth:?}"
                ),
                _ => assert_eq!(checked, Ok(()), "{auth:?}"),
            }
        }
    }

    #[test]
    fn at_submit_an_instrument_cancel_all_is_refused_once_an_order_not_ours_was_seen() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut c = Counts::default();
        let cancel_all = issue(
            VenueCommand::CancelAll(CancelScope::Instrument(btc)),
            &mut c,
        )
        .unwrap()
        .hand_over();
        let place = issue(
            VenueCommand::Place(on(btc, placement(cid(), 100, 1))),
            &mut c,
        )
        .unwrap()
        .hand_over();
        c.seen.advance(eth);
        assert_eq!(cancel_all.check_at_submit(), Ok(()));
        c.seen.advance(btc);
        assert_eq!(
            cancel_all.check_at_submit(),
            Err(StaleAuthorization::ForeignSeen(btc))
        );
        // A place does not reach orders not ours: what is seen does not hold it back.
        assert_eq!(place.check_at_submit(), Ok(()));
    }

    #[test]
    fn at_submit_an_instrument_cancel_all_is_refused_once_an_order_entry_epoch_end_was_reported() {
        let btc = InstrumentId::new(1);
        let mut c = Counts::default();
        let auths: Vec<Handed> = order_commands(btc)
            .into_iter()
            .map(|cmd| issue(cmd, &mut c).unwrap().hand_over())
            .collect();
        c.ends.fetch_add(1, Ordering::SeqCst);
        // Only the cancel-all reaches orders not ours, which an end leaves out of view: every
        // other command goes through (decision 0161 item 5).
        for auth in &auths {
            let checked = auth.check_at_submit();
            match auth.command() {
                VenueCommand::CancelAll(_) => assert_eq!(
                    checked,
                    Err(StaleAuthorization::EpochEnded(btc)),
                    "{auth:?}"
                ),
                _ => assert_eq!(checked, Ok(()), "{auth:?}"),
            }
        }
        // One built after the end carries the count as it then stands.
        let after = issue(
            VenueCommand::CancelAll(CancelScope::Instrument(btc)),
            &mut c,
        )
        .unwrap()
        .hand_over();
        assert_eq!(after.check_at_submit(), Ok(()));
    }

    #[test]
    fn a_cancel_alls_refusals_name_its_lease_then_an_order_not_ours_then_an_epoch_end() {
        // Decision 0161 item 3: the end is checked after 0060's two, so the more specific cause
        // is named.
        let btc = InstrumentId::new(1);
        let mut c = Counts::default();
        let cancel_all = issue(
            VenueCommand::CancelAll(CancelScope::Instrument(btc)),
            &mut c,
        )
        .unwrap()
        .hand_over();
        c.ends.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            cancel_all.check_at_submit(),
            Err(StaleAuthorization::EpochEnded(btc))
        );
        c.seen.advance(btc);
        assert_eq!(
            cancel_all.check_at_submit(),
            Err(StaleAuthorization::ForeignSeen(btc))
        );
        c.lease.advance(btc);
        assert_eq!(
            cancel_all.check_at_submit(),
            Err(StaleAuthorization::ExclusiveLeaseChanged(btc))
        );
    }

    #[test]
    fn at_submit_a_command_that_needs_a_guard_and_carries_none_is_refused() {
        // Fail closed: every place, batch, amend and cancel-all this crate builds is guarded.
        let btc = InstrumentId::new(1);
        let with = |cmd, guard| {
            Authorization::issue(
                ACCT,
                PermittedCommand::for_test(cmd, guard),
                StateGeneration(4),
            )
            .unwrap()
            .hand_over()
        };
        for cmd in order_commands(btc) {
            let checked = with(cmd.clone(), Guard::default()).check_at_submit();
            match cmd {
                VenueCommand::Cancel(_) | VenueCommand::CancelMany(_) => {
                    assert_eq!(checked, Ok(()));
                }
                VenueCommand::CancelAll(_) => {
                    assert_eq!(checked, Err(StaleAuthorization::ExclusiveLeaseChanged(btc)))
                }
                _ => assert_eq!(
                    checked,
                    Err(StaleAuthorization::StateChanged {
                        market: btc,
                        built: StateGeneration(4),
                        now: StateGeneration(4),
                    }),
                    "{cmd:?}"
                ),
            }
        }
        // A cancel-all guarded by only one of I7's inputs, or by the state as a place is, is
        // refused too; so is a place guarded as a cancel-all is.
        let mut c = Counts::default();
        let cancel_all = || VenueCommand::CancelAll(CancelScope::Instrument(btc));
        let lease_only = Guard {
            lease: Some(c.lease.watch(btc)),
            ..Guard::default()
        };
        assert_eq!(
            with(cancel_all(), lease_only).check_at_submit(),
            Err(StaleAuthorization::ForeignSeen(btc))
        );
        let seen_only = Guard {
            foreign: Some(c.seen.watch(btc)),
            ..Guard::default()
        };
        assert_eq!(
            with(cancel_all(), seen_only).check_at_submit(),
            Err(StaleAuthorization::ExclusiveLeaseChanged(btc))
        );
        let state_only = Guard::state(c.generations.watch(btc), Some(c.lease.watch(btc)));
        assert_eq!(
            with(cancel_all(), state_only).check_at_submit(),
            Err(StaleAuthorization::ExclusiveLeaseChanged(btc))
        );
        // Guarded by 0060's two inputs and not the order-entry epoch ends (decision 0161).
        let no_ends = Guard {
            lease: Some(c.lease.watch(btc)),
            foreign: Some(c.seen.watch(btc)),
            ..Guard::default()
        };
        assert_eq!(
            with(cancel_all(), no_ends).check_at_submit(),
            Err(StaleAuthorization::EpochEnded(btc))
        );
        let exclusive = Guard::exclusive(c.lease.watch(btc), c.seen.watch(btc), Watch::on(&c.ends));
        assert_eq!(
            with(
                VenueCommand::Place(on(btc, placement(cid(), 100, 1))),
                exclusive
            )
            .check_at_submit(),
            Err(StaleAuthorization::StateChanged {
                market: btc,
                built: StateGeneration(4),
                now: StateGeneration(4),
            })
        );
    }

    #[test]
    fn at_submit_an_exit_command_is_refused_once_its_market_s_position_moved() {
        // Decision 0066: a place, a batch or an amend built in Exit carries the market's
        // position revision as well as its state generation; the state is judged first.
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut c = Counts::default();
        let mut positions = Counters::default();
        let guarded = |cmd: VenueCommand, c: &mut Counts, positions: &mut Counters| {
            let market = market_of(&cmd).unwrap();
            let guard = Guard::state(c.generations.watch(market), Some(positions.watch(market)));
            Authorization::issue(
                ACCT,
                PermittedCommand::for_test(cmd, guard),
                c.generations.of(market),
            )
            .unwrap()
            .hand_over()
        };
        let exits = |c: &mut Counts, positions: &mut Counters| {
            order_commands(btc)
                .into_iter()
                .filter(|cmd| {
                    matches!(
                        cmd,
                        VenueCommand::Place(_)
                            | VenueCommand::PlaceBatch(_)
                            | VenueCommand::Amend(_)
                    )
                })
                .map(|cmd| guarded(cmd, c, positions))
                .collect::<Vec<_>>()
        };
        let built = exits(&mut c, &mut positions);
        // Another market's position moving leaves them passing.
        positions.advance(eth);
        for auth in &built {
            assert_eq!(auth.check_at_submit(), Ok(()), "{:?}", auth.command());
        }
        positions.advance(btc);
        for auth in &built {
            assert_eq!(
                auth.check_at_submit(),
                Err(StaleAuthorization::PositionMoved(btc)),
                "{:?}",
                auth.command()
            );
        }
        // Both moved: the change of state is named.
        let built = exits(&mut c, &mut positions);
        positions.advance(btc);
        c.generations.advance(btc);
        for auth in &built {
            assert_eq!(
                auth.check_at_submit(),
                Err(StaleAuthorization::StateChanged {
                    market: btc,
                    built: StateGeneration(0),
                    now: StateGeneration(1),
                }),
                "{:?}",
                auth.command()
            );
        }
    }

    #[test]
    fn two_commands_built_under_the_same_count_carry_equal_guards() {
        let btc = InstrumentId::new(1);
        let mut c = Counts::default();
        let first = Guard::state(c.generations.watch(btc), None);
        let second = Guard::state(c.generations.watch(btc), None);
        assert_eq!(first, second);
        c.generations.advance(btc);
        assert_ne!(first, Guard::state(c.generations.watch(btc), None));
    }

    #[test]
    fn refusals_say_what_was_refused() {
        let btc = InstrumentId::new(1);
        let stale = StaleAuthorization::StateChanged {
            market: btc,
            built: StateGeneration(2),
            now: StateGeneration(5),
        };
        assert_eq!(
            stale.to_string(),
            "market 1 changed state since the command was built (generation 2 then, 5 now)"
        );
        assert_eq!(
            StaleAuthorization::ForeignSeen(btc).to_string(),
            "an order not ours was seen on market 1 since the cancel-all was built"
        );
        assert_eq!(
            StaleAuthorization::ExclusiveLeaseChanged(btc).to_string(),
            "the exclusive lease on market 1 was dropped, taken again or uncovered since the cancel-all was built"
        );
        assert_eq!(
            StaleAuthorization::EpochEnded(btc).to_string(),
            "an order-entry connection of the account ended since the cancel-all of market 1 was \
             built: an order not ours placed while it was down may rest there"
        );
        assert_eq!(
            StaleAuthorization::PositionMoved(btc).to_string(),
            "the position on market 1 moved since the command was judged against it"
        );
        for (refusal, text) in [
            (
                IssueRefusal::NotOrderAffecting,
                "the command affects no order",
            ),
            (
                IssueRefusal::AccountCancelAll,
                "no record admits an account cancel-all",
            ),
            (
                IssueRefusal::EmptyBatch,
                "a batch with no item names no market",
            ),
            (
                IssueRefusal::MixedMarkets,
                "the batch's items name more than one market",
            ),
            (
                IssueRefusal::OtherRegistry,
                "the command was built by another registry, whose caps judged it",
            ),
        ] {
            assert_eq!(refusal.to_string(), text);
        }
    }

    #[test]
    fn no_authorization_for_a_command_that_names_no_single_market_or_affects_no_order() {
        let mut c = Counts::default();
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut refused = |cmd| issue(cmd, &mut c).unwrap_err();
        // No record admits an account cancel-all (0005's I7 admits only the instrument one).
        assert_eq!(
            refused(VenueCommand::CancelAll(CancelScope::Account)),
            IssueRefusal::AccountCancelAll
        );
        // A batch carries one market's generation, so it names exactly one market.
        assert_eq!(
            refused(VenueCommand::PlaceBatch(vec![])),
            IssueRefusal::EmptyBatch
        );
        assert_eq!(
            refused(VenueCommand::CancelMany(vec![])),
            IssueRefusal::EmptyBatch
        );
        assert_eq!(
            refused(VenueCommand::PlaceBatch(vec![
                on(btc, placement(cid(), 100, 1)),
                on(eth, placement(cid(), 100, 1)),
            ])),
            IssueRefusal::MixedMarkets
        );
        assert_eq!(
            refused(VenueCommand::CancelMany(vec![cancel(btc), cancel(eth)])),
            IssueRefusal::MixedMarkets
        );
        // Commands that affect no order take the gateway's control path instead.
        let query = QueryOrder {
            target: OrderRef::Client(cid()),
            inst: btc,
            placement_nonce: None,
        };
        for cmd in [
            VenueCommand::Query(query),
            VenueCommand::FeeQuery,
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(btc),
                ttl: core::time::Duration::from_secs(30),
            },
            VenueCommand::ArmCancelOnDisconnect(true),
            VenueCommand::ArmCancelOnDisconnect(false),
        ] {
            assert_eq!(refused(cmd), IssueRefusal::NotOrderAffecting);
        }
    }
}
