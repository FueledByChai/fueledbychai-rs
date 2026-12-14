//! Each market's order-entry state and its armed flag (decision 0012; 0013 rules 1 and 3),
//! held by the [`Registry`] and checked in the one path every place, amend, replace and batch
//! item is built through, before either pre-trade cap.
//!
//! A market is in one of four [`EntryState`]s:
//!
//! - **Killed**: the kill switch is on. No place, amend, replace or batch item is built,
//!   reduce-only, I6-reducing, flatten, force-close and wind-down ones included.
//! - **Cancel-only**: the same for places and amends. Lifting the kill switch leads here and
//!   nowhere else, and a disarm leads here from Exit or Quoting, as does the registry's
//!   [`CancelOnlyTrip`] at the journal's soft limit from Quoting (decision 0139).
//! - **Exit**: entered only by the owner's Flatten or Wind-down. Only exit orders are built: a
//!   place, amend, replace or batch item carrying the venue's reduce-only flag or the OMS's
//!   reducing classification ([`NewOrder::reduces`](fbc_core::NewOrder::reduces)), and on a
//!   market armed under lease names declaring the venue's flag
//!   ([`LeaseKeys::venue_reduce_only`]) only one carrying the flag (one classified reducing
//!   without it refused [`ExitRefusal::Unflagged`], decision 0170), on the side that reduces the
//!   position, sized so that the position plus every order on that side that may still move it,
//!   the new one included, never crosses zero; each still passes both pre-trade caps, judged
//!   after it. Once the position is flat, or while it is unknown, Exit builds nothing
//!   ([`ExitRefusal`], decision 0063). This is an added restriction, never a bypass: the
//!   classification it asks for exempts an order from no check.
//! - **Quoting**: entered only by the owner's Start.
//!
//! A place or amend is built only on a market that is armed and in Exit or Quoting, under
//! leases the registry's current names still cover ([`StateRefusal::Unleased`]); a disarmed
//! market is always Killed or Cancel-only. A fresh registry has every market disarmed and in
//! Cancel-only. Cancels are built in every state.
//!
//! The consumer's calls, each made on the owner's action: [`Registry::start`],
//! [`Registry::flatten`], [`Registry::wind_down`], [`Registry::disarm`], [`Registry::kill`] and
//! [`Registry::lift_kill`]. Start, Flatten and Wind-down arm a disarmed market: they take its
//! [`MarketLease`], and its [`AccountLease`] where the venue's nonce scope is per account
//! ([`NonceScope::PerAccountMonotonic`]), each checked against the names the consumer gave the
//! registry ([`LeaseKeys`]); they are refused for a Killed market and while the market's
//! position is unknown ([`Registry::position`](crate::Registry::position): no trustworthy resync
//! has seeded it yet, or a fill since could not be placed against the seed), and for a market
//! seeded by hand ([`Registry::seed_position`](crate::Registry::seed_position)) unless the
//! registry was built for a declared owner-assisted testnet run ([`Registry::for_testnet_run`],
//! decision 0067) and not for a probe run, or the seed was flat on the one market a declared
//! owner-supervised probe run names ([`Registry::for_cod_probe`], decision 0140 item 6). On
//! that market Start arms the flat seed into Quoting, and Flatten and Wind-down into Exit,
//! whatever a fill since moved the position to (decision 0140 item 6), but under a place stages'
//! declaration ([`CodProbeRun::owner_supervised_places`]) Start arms only while the position is
//! flat, while Flatten and Wind-down still reach Exit (decision 0148 item 3). A refused call
//! changes nothing.
//! The registry holds the leases while the market is armed and drops them when it is disarmed;
//! the account lease while any market is armed. It keeps with them the venue's reduce-only fact
//! the names stated when the market was armed ([`LeaseKeys::venue_reduce_only`]), which Exit
//! judges the market's orders under until it is disarmed (decision 0170 item 3).
//!
//! Every change of a market's armed flag or state advances its [`StateGeneration`], which an
//! [`Authorization`](crate::Authorization) carries; a call that changes nothing does not. Lease
//! names given again advance it too for every armed market whose held leases they cover
//! differently, since what the market admits changed (decision 0060), names stating another
//! reduce-only fact than the one it was armed under included (decision 0170 item 3: it builds
//! no place or amend, and Start, Flatten and Wind-down on it are refused
//! [`ArmRefusal::ReduceOnlyChanged`], until it is disarmed and armed again). Nothing else in the
//! library, and no resync, fill, outcome or ladder timer, changes either, but one move toward
//! Cancel-only that no consumer call makes: the registry's [`CancelOnlyTrip`], which the shard's
//! journal trips when it reaches its soft limit (decision 0139), moves every market in Quoting
//! to Cancel-only, its armed flag unchanged, and leaves a market in Exit as it is: Exit builds
//! only orders that reduce the position, which a full journal never holds back (decision 0006).
//! The market reads Cancel-only and builds no place or amend from the trip on; its generation
//! advances at the registry's next mutating call, which applies the trip before anything else,
//! so a Start, Flatten or Wind-down made after the trip stands; and a place, batch or amend
//! authorized in Quoting before the trip is refused at submit
//! ([`StaleAuthorization::CancelOnly`](crate::StaleAuthorization::CancelOnly)), one built before
//! it and authorized after it as a change of state.
//!
//! A second count per market follows only whether the registry holds the market's exclusive
//! lease under the names it has now (0005's I7, [`Registry::cancel_everything`]): it advances
//! each time that changes, on arming a disarmed market, on disarming an armed one, and on
//! lease names given again that cover its held leases differently. An instrument cancel-all is
//! checked against it at submit, not against the state generation, so the kill switch and its
//! lift, which leave the lease as it was, never hold one back (decision 0060; Reviewer B's
//! RB94-1 on PR #94).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fbc_core::{
    AccountLease, InstrumentId, Lots, MarketLease, NonceScope, OrderCaps, Side, SignedLots,
    VenueSymbol,
};

use crate::caps::{ExitMark, Exposure};
use crate::grant::{Counters, Generations, StateGeneration, Watch};
use crate::registry::Registry;

/// A market's order-entry state (decision 0012).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum EntryState {
    /// The kill switch is on: no place or amend is built.
    Killed,
    /// No place or amend is built; the state a fresh registry, a lifted kill switch, a disarm
    /// and, from Quoting, a trip at the journal's soft limit (decision 0139) leave a market in.
    CancelOnly,
    /// The owner's exit: entered only by [`Registry::flatten`] or [`Registry::wind_down`].
    Exit(ExitKind),
    /// Normal order entry: entered only by [`Registry::start`].
    Quoting,
}

/// Which of the owner's calls put a market in Exit.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ExitKind {
    /// [`Registry::flatten`].
    Flatten,
    /// [`Registry::wind_down`].
    WindDown,
}

/// A market's armed flag, state and state generation ([`Registry::entry`]).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct MarketEntry {
    armed: bool,
    state: EntryState,
    generation: StateGeneration,
}

impl MarketEntry {
    /// Whether the market is armed: the registry holds its market lease.
    pub fn armed(&self) -> bool {
        self.armed
    }

    /// The market's state.
    pub fn state(&self) -> EntryState {
        self.state
    }

    /// How many times the market's armed flag or state changed, an orphan cooldown began
    /// suppressing its adding side or an orphan was registered on it (decision 0108), or, while
    /// it was armed, lease names given again covered its held leases differently (decision
    /// 0060), a reduce-only fact other than the one it was armed under included (decision 0170).
    pub fn generation(&self) -> StateGeneration {
        self.generation
    }
}

/// The stable names the consumer's leases are taken under (decision 0013 rule 3, FBC-hwe), for
/// the registry to check a lease given to an arming call against: the venue
/// ([`VenueFactory::id`](fbc_core::VenueFactory::id)), the consumer's name for the account,
/// the venue's nonce scope and whether the venue declares a reduce-only flag, both taken from
/// the venue's own [`OrderCaps`] (`caps.exec.order`, the caps every cancel, amend and resync
/// is judged against) and never given on their own, and each market's [`VenueSymbol`]. A
/// market it does not name is never armed. Two names are equal only with the same
/// reduce-only fact too (decision 0170 item 3).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct LeaseKeys {
    venue: String,
    account: String,
    nonce_scope: NonceScope,
    /// Whether the venue declares a reduce-only flag ([`OrderCaps::reduce_only`]).
    reduce_only: bool,
    symbols: BTreeMap<InstrumentId, VenueSymbol>,
}

impl LeaseKeys {
    /// The names of `account` on `venue`, whose order caps are `order` (the nonce scope is
    /// theirs: DeepSeek's DS-4 on PR #86; so is the reduce-only fact, decision 0170 item 3),
    /// for no market yet.
    pub fn new(venue: &str, account: &str, order: &OrderCaps) -> LeaseKeys {
        LeaseKeys {
            venue: venue.to_owned(),
            account: account.to_owned(),
            nonce_scope: order.nonce_scope,
            reduce_only: order.reduce_only,
            symbols: BTreeMap::new(),
        }
    }

    /// These names with `market`'s symbol, replacing any it had.
    pub fn with_market(mut self, market: InstrumentId, symbol: VenueSymbol) -> LeaseKeys {
        self.symbols.insert(market, symbol);
        self
    }

    /// The venue.
    pub fn venue(&self) -> &str {
        &self.venue
    }

    /// The account's name.
    pub fn account(&self) -> &str {
        &self.account
    }

    /// The venue's nonce scope, from its order caps.
    pub fn nonce_scope(&self) -> NonceScope {
        self.nonce_scope
    }

    /// Whether the venue declares a reduce-only flag, from its order caps
    /// ([`OrderCaps::reduce_only`]): a market armed under these names builds in Exit only
    /// orders carrying it ([`ExitRefusal::Unflagged`], decision 0170).
    pub fn venue_reduce_only(&self) -> bool {
        self.reduce_only
    }

    /// The symbol of `market`, if named.
    pub fn symbol(&self, market: InstrumentId) -> Option<&VenueSymbol> {
        self.symbols.get(&market)
    }

    /// Whether arming needs the account lease too: the venue's nonces are one sequence per
    /// account.
    fn needs_account_lease(&self) -> bool {
        self.nonce_scope == NonceScope::PerAccountMonotonic
    }

    fn covers_market(&self, market: InstrumentId, lease: &MarketLease) -> bool {
        lease.venue() == self.venue
            && lease.account() == self.account
            && self.symbols.get(&market) == Some(lease.symbol())
    }

    fn covers_account(&self, lease: &AccountLease) -> bool {
        lease.venue() == self.venue && lease.account() == self.account
    }
}

/// The leases given to an arming call. On a market already armed they are not needed, and
/// are dropped (released); so are those given to a refused call.
#[derive(Debug, Default)]
pub struct Leases {
    market: Option<MarketLease>,
    account: Option<AccountLease>,
}

impl Leases {
    /// No lease: enough only for a market already armed.
    pub fn none() -> Leases {
        Leases::default()
    }

    /// The market's lease.
    pub fn market(lease: MarketLease) -> Leases {
        Leases {
            market: Some(lease),
            account: None,
        }
    }

    /// These leases with the account's lease too.
    pub fn with_account(mut self, lease: AccountLease) -> Leases {
        self.account = Some(lease);
        self
    }
}

/// The consumer's declaration that this process is an owner-assisted testnet run, the only
/// run in which a market seeded by hand ([`Registry::seed_position`]) may be armed (decision
/// 0067; the owner's answer C to RB-olg-3). Given to [`Registry::for_testnet_run`] when the
/// registry is built; only the consumer makes one, and a consumer trading a live venue never
/// does.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct TestnetRun {
    _declared: (),
}

impl TestnetRun {
    /// Declares an owner-assisted testnet run: the owner is present, the venue is its testnet,
    /// and positions may be seeded by hand because the venue's snapshot source is not yet
    /// trustworthy (decision 0055).
    pub fn owner_assisted() -> TestnetRun {
        TestnetRun { _declared: () }
    }
}

/// The consumer's declaration that this registry is an owner-supervised cancel-on-disconnect
/// probe's, on one market (decision 0140 item 6, the owner's option B of 2026-10-21): on that
/// market alone a flat hand seed (`Registry::seed_position(market, SignedLots(0))`) may be armed.
/// Given to [`Registry::for_cod_probe`] when the registry is built. It is not a testnet run
/// ([`TestnetRun`]): a hand seed of any other position, or on any other market, is still refused
/// ([`ArmRefusal::SeededByHand`]), on a registry declared a testnet run too. It is neither
/// `Clone` nor `Copy`, so one declaration goes into one registry; a registry keeps the first it
/// is given, so it names one market for its life; and only [`CodProbeRun::owner_supervised`]
/// and [`CodProbeRun::owner_supervised_places`] make one.
///
/// On that market Start, Flatten and Wind-down arm the flat seed whatever the fills since moved
/// the position to (decision 0140 item 6), but under [`CodProbeRun::owner_supervised_places`],
/// the declaration of a probe's place stages (decision 0148 items 3 and 11), Start arms only
/// while the position is flat, while Flatten and Wind-down still reach Exit; a fill leaves a
/// Quoting market Quoting, so a place stage whose position moved there Flattens. fbc-oms names
/// no venue (decision 0003): which declaration a probe makes is the consumer's, and the owner
/// kept Start's rule to the place stages' (decision 0148).
#[derive(Eq, PartialEq, Hash, Debug)]
pub struct CodProbeRun {
    market: InstrumentId,
    /// Whether Start arms only while the position is flat (decision 0148 item 3).
    flat_start: bool,
}

impl CodProbeRun {
    /// Declares an owner-supervised probe run on `market`: the owner is present, the account is
    /// one no other process trades, and its own reads showed no open order on the account and no
    /// position in `market` before the consumer seeds it flat by hand (decision 0140 item 6).
    pub fn owner_supervised(market: InstrumentId) -> CodProbeRun {
        CodProbeRun {
            market,
            flat_start: false,
        }
    }

    /// Declares an owner-supervised probe run's place stages on `market`, as
    /// [`CodProbeRun::owner_supervised`] does, but Start then arms the flat seed only while the
    /// position is flat, while Flatten and Wind-down reach Exit after a fill moved it (decision
    /// 0148 item 3).
    pub fn owner_supervised_places(market: InstrumentId) -> CodProbeRun {
        CodProbeRun {
            market,
            flat_start: true,
        }
    }

    /// The one market the declaration names.
    pub fn market(&self) -> InstrumentId {
        self.market
    }

    /// Whether Start arms the flat seed only while the position is flat: a place stages'
    /// declaration ([`CodProbeRun::owner_supervised_places`], decision 0148 item 3).
    pub fn starts_only_flat(&self) -> bool {
        self.flat_start
    }
}

/// How a market's position stands for arming (decision 0067).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Seeding {
    /// Seeded by a trustworthy resync, by hand in a declared testnet run, or flat by hand on a
    /// declared probe's market (decision 0140 item 6).
    Armable,
    /// Not known ([`ArmRefusal::PositionUnknown`]).
    Unknown,
    /// Seeded by hand otherwise ([`ArmRefusal::SeededByHand`]).
    ByHand,
}

/// Why Start, Flatten or Wind-down was refused: the market's armed flag, state and generation
/// are as they were.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ArmRefusal {
    /// The market's kill switch is on: it is lifted first ([`Registry::lift_kill`]).
    Killed(InstrumentId),
    /// The market's position is not known: no trustworthy resync seeded it yet, or a fill since
    /// could not be placed against the seed (decision 0055).
    PositionUnknown(InstrumentId),
    /// The market's position was seeded by hand ([`Registry::seed_position`]), not by a
    /// trustworthy resync, the registry was not built for a declared owner-assisted testnet
    /// run ([`Registry::for_testnet_run`]) or was declared a probe's too, and the seed is not a
    /// flat one on the market a declared probe names ([`Registry::for_cod_probe`]): a hand seed
    /// never arms a live market otherwise (decisions 0067, 0140 item 6). On that market, under a
    /// place stages' declaration ([`CodProbeRun::owner_supervised_places`]), Start also refuses
    /// it while a fill has moved the position off the flat seed (decision 0148 item 3). A later
    /// resync only compares the seed, so this holds for the process's life.
    SeededByHand(InstrumentId),
    /// The registry has no [`LeaseKeys`] naming the market, so no lease can be checked.
    NotNamed(InstrumentId),
    /// The market is disarmed and the call carried no market lease.
    NoMarketLease(InstrumentId),
    /// The market lease given, or the one an armed market holds, is for another venue, account
    /// or symbol than the names the registry has now.
    WrongMarketLease(InstrumentId),
    /// The venue's nonce scope is per account and neither the call nor the registry has the
    /// account lease.
    NoAccountLease(InstrumentId),
    /// The account lease given, or the one the registry holds for a market armed earlier, is
    /// for another venue or account than the names the registry has now.
    WrongAccountLease(InstrumentId),
    /// The market is armed under lease names whose venue reduce-only fact
    /// ([`LeaseKeys::venue_reduce_only`]) differs from the names the registry has now: it is
    /// disarmed and armed again to take the new fact (decision 0170 item 3).
    ReduceOnlyChanged(InstrumentId),
}

impl fmt::Display for ArmRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArmRefusal::Killed(inst) => {
                write!(f, "the kill switch is on for {inst:?}: lift it first")
            }
            ArmRefusal::PositionUnknown(inst) => write!(
                f,
                "the position on {inst:?} is not known: no trustworthy resync has seeded it"
            ),
            ArmRefusal::SeededByHand(inst) => write!(
                f,
                "the position on {inst:?} was seeded by hand, not by a trustworthy resync: \
                 only a declared owner-assisted testnet run not declared a probe run's, or a \
                 flat seed on the market a declared probe run names, arms such a market, and \
                 under a place stages' declaration Start arms that flat seed only while the \
                 position is still flat"
            ),
            ArmRefusal::NotNamed(inst) => {
                write!(f, "no lease names are configured for {inst:?}")
            }
            ArmRefusal::NoMarketLease(inst) => {
                write!(f, "arming {inst:?} needs its market lease")
            }
            ArmRefusal::WrongMarketLease(inst) => {
                write!(f, "the market lease given is not {inst:?}'s")
            }
            ArmRefusal::NoAccountLease(inst) => write!(
                f,
                "arming {inst:?} needs the account lease: the venue's nonces are per account"
            ),
            ArmRefusal::WrongAccountLease(inst) => {
                write!(
                    f,
                    "the account lease given to arm {inst:?} is not this account's"
                )
            }
            ArmRefusal::ReduceOnlyChanged(inst) => write!(
                f,
                "{inst:?} is armed under lease names whose venue reduce-only flag differs from \
                 the names the registry has now: disarm it and arm it again"
            ),
        }
    }
}

impl std::error::Error for ArmRefusal {}

/// Why a market's state built no place, amend, replace or batch item; checked before either
/// pre-trade cap.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum StateRefusal {
    /// The market's kill switch is on.
    Killed(InstrumentId),
    /// The market is in Cancel-only.
    CancelOnly(InstrumentId),
    /// The market is in Exit, which builds only exit orders, and this is not one, or would
    /// take its side past zero (decision 0012).
    Exit(ExitRefusal),
    /// The market is armed under leases the registry's lease names no longer cover: names
    /// given since ([`Registry::with_lease_keys`]) are for another venue or account, leave the
    /// market out, make the nonces per account while the registry holds no account lease, or
    /// state the venue's reduce-only flag otherwise than the names it was armed under (decision
    /// 0170 item 3). It is disarmed and armed again under the names it has now (Reviewer B's
    /// RB86-1 on PR #86).
    Unleased(InstrumentId),
}

impl fmt::Display for StateRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StateRefusal::Killed(inst) => write!(f, "the kill switch is on for {inst:?}"),
            StateRefusal::CancelOnly(inst) => write!(f, "{inst:?} is cancel-only"),
            StateRefusal::Exit(why) => write!(f, "{why}"),
            StateRefusal::Unleased(inst) => write!(
                f,
                "{inst:?} is armed under leases its lease names no longer cover: disarm it and arm it again"
            ),
        }
    }
}

impl std::error::Error for StateRefusal {}

/// Why a market in Exit built no place, amend, replace or batch item (decisions 0012, 0063,
/// 0170): Exit builds only exit orders (on a market armed under lease names declaring the
/// venue's reduce-only flag, only orders carrying it), on the side that reduces the position,
/// never past zero. Judged after the market's state admitted Exit and before either pre-trade
/// cap.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ExitRefusal {
    /// The market's position is not known (a fill since its seed could not be placed against
    /// it; decision 0055): which side reduces it, and by how much, is not known.
    PositionUnknown(InstrumentId),
    /// The position is flat: Exit builds nothing more.
    Flat(InstrumentId),
    /// The order is on `side`, which adds to the position.
    Increasing { inst: InstrumentId, side: Side },
    /// The order carries neither the venue's reduce-only flag nor the OMS's reducing
    /// classification: an ordinary order, which Exit never builds, even on the side that
    /// reduces the position.
    Ordinary { inst: InstrumentId, side: Side },
    /// The market was armed under lease names declaring the venue's reduce-only flag
    /// ([`LeaseKeys::venue_reduce_only`]), and the order on `side` is classified reducing
    /// without the flag: there Exit builds only orders carrying it (decision 0170 item 2).
    Unflagged { inst: InstrumentId, side: Side },
    /// Our orders on `side` that may still move the position would total `total` lots with
    /// the order (`None` when that does not fit a lot count), more than the position's
    /// `position`: the position would cross zero if they all filled.
    CrossesZero {
        inst: InstrumentId,
        side: Side,
        total: Option<Lots>,
        position: Lots,
    },
}

impl fmt::Display for ExitRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExitRefusal::PositionUnknown(inst) => write!(
                f,
                "{inst:?} is in Exit and its position is not known, so no order reduces it"
            ),
            ExitRefusal::Flat(inst) => {
                write!(f, "{inst:?} is in Exit and flat: nothing more is built")
            }
            ExitRefusal::Increasing { inst, side } => write!(
                f,
                "{inst:?} is in Exit and a {side:?} order adds to its position"
            ),
            ExitRefusal::Ordinary { inst, side } => write!(
                f,
                "{inst:?} is in Exit and the {side:?} order is neither reduce-only nor \
                 classified reducing: Exit builds no ordinary order"
            ),
            ExitRefusal::Unflagged { inst, side } => write!(
                f,
                "{inst:?} is in Exit, armed under lease names declaring the venue's reduce-only \
                 flag, and the {side:?} order is classified reducing without it: Exit builds \
                 only orders carrying it"
            ),
            ExitRefusal::CrossesZero {
                inst,
                side,
                total: Some(total),
                position,
            } => write!(
                f,
                "{inst:?} is in Exit and our {side:?} orders would total {} lots with the \
                 order, past the position's {} lots: it would cross zero",
                total.get(),
                position.get()
            ),
            ExitRefusal::CrossesZero {
                inst,
                side,
                total: None,
                position,
            } => write!(
                f,
                "{inst:?} is in Exit and what our {side:?} orders would total with the order \
                 does not fit a lot count, so it cannot be held within the position's {} lots",
                position.get()
            ),
        }
    }
}

impl std::error::Error for ExitRefusal {}

/// A handle on one registry that moves every market of it in Quoting to Cancel-only, from any
/// thread: the shard's journal trips it when it reaches its soft limit (decision 0139;
/// fbc-runtime's `Journal::cancel_only_at_soft_limit`). Each trip moves Quoting to Cancel-only
/// with the armed flag unchanged, as the kill switch and its lift leave it, and leaves Exit,
/// Killed and Cancel-only as they are: Exit, the owner's Flatten or Wind-down, builds only
/// orders that reduce the position, which a full journal never holds back (decision 0006).
/// Only the owner's Start, Flatten or Wind-down leaves Cancel-only again (decision 0012). It
/// never moves a market toward Exit or Quoting. Only the registry hands one out
/// ([`Registry::cancel_only_trip`]); cloning shares it.
#[derive(Clone, Debug)]
pub struct CancelOnlyTrip {
    count: Arc<AtomicU64>,
}

impl CancelOnlyTrip {
    /// Moves every market of the registry in Quoting to Cancel-only: it reads Cancel-only and
    /// builds no place or amend from now on, and a place, batch or amend authorized in Quoting
    /// before is refused at submit. A market in Exit stays in Exit. Never blocks.
    pub fn trip(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    /// How many times the registry was tripped.
    pub fn trips(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }
}

/// A registry's trips (decision 0139): how many were made through its [`CancelOnlyTrip`], and how
/// many of them its market states reflect.
#[derive(Debug, Default)]
pub(crate) struct Trips {
    count: Arc<AtomicU64>,
    applied: u64,
}

impl Trips {
    fn handle(&self) -> CancelOnlyTrip {
        CancelOnlyTrip {
            count: Arc::clone(&self.count),
        }
    }

    /// Whether a trip came that the market states do not reflect yet.
    fn pending(&self) -> bool {
        self.count.load(Ordering::SeqCst) > self.applied
    }

    /// Whether a trip came since the last take; the states reflect every trip from now on.
    fn take(&mut self) -> bool {
        let now = self.count.load(Ordering::SeqCst);
        let came = now > self.applied;
        self.applied = now;
        came
    }

    /// How many trips came so far, watched for a place, batch or amend about to be authorized.
    fn watch(&self) -> Watch {
        Watch::on(&self.count)
    }
}

/// What a market's state admits once it admits a place or amend at all.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Admits {
    /// Quoting: any order the caps admit.
    Any,
    /// Exit: only exit orders ([`ExitRefusal`]), on a market armed under lease names declaring
    /// the venue's reduce-only flag (`venue_flag`) only those carrying it (decision 0170).
    ExitOnly { venue_flag: bool },
}

impl Admits {
    /// Whether an order on `exposure`'s side, which `marked` says is reduce-only or classified
    /// reducing and `flagged` says carries the venue's reduce-only flag, adding `adds` to what
    /// the side may still move the position by, is admitted by the market's state: anything in
    /// Quoting; in Exit, only an exit order ([`ExitMark`]: on a market armed under names
    /// declaring the flag, one carrying it, decision 0170) on the side that reduces the
    /// position, the side's total within the position's size (decision 0012).
    pub(crate) fn judge(
        self,
        exposure: &Exposure,
        (marked, flagged): (bool, bool),
        adds: Lots,
    ) -> Result<(), StateRefusal> {
        match self {
            Admits::Any => Ok(()),
            Admits::ExitOnly { venue_flag } => exposure
                .admit_exit(ExitMark::of(venue_flag, (marked, flagged)), adds)
                .map_err(StateRefusal::Exit),
        }
    }
}

/// Every market's state and the leases its arming took.
#[derive(Debug, Default)]
pub(crate) struct Entries {
    keys: Option<LeaseKeys>,
    /// A market not listed is in Cancel-only.
    states: HashMap<InstrumentId, EntryState>,
    /// The armed markets' leases: a market is armed exactly when it holds one.
    market_leases: HashMap<InstrumentId, MarketLease>,
    /// Per armed market, the venue's reduce-only fact the names stated when it was armed
    /// ([`LeaseKeys::venue_reduce_only`]), kept until it is disarmed (decision 0170 item 3).
    armed_reduce_only: HashMap<InstrumentId, bool>,
    /// The account lease, while any market is armed.
    account_lease: Option<AccountLease>,
    generations: Generations,
    /// Per market, how many times whether the registry holds its exclusive lease changed.
    exclusive: Counters,
    /// The trips that move every market in Quoting to Cancel-only (decision 0139).
    trips: Trips,
}

impl Entries {
    /// Gives the registry the names `keys`, advancing the generation of every armed market
    /// whose held leases they cover differently from the names before: what it admits changed
    /// (decision 0060; Reviewer B's RB86-3 on PR #86), so a command built before is refused at
    /// submit.
    pub(crate) fn set_keys(&mut self, keys: LeaseKeys) {
        let before = self.exclusive_held();
        self.keys = Some(keys);
        // The armed markets are the same, so each whose exclusive hold changed is one whose
        // held leases the new names cover differently.
        for market in self.exclusive_changed(&before) {
            self.generations.advance(market);
        }
    }

    /// The armed markets, each with whether the registry holds its exclusive lease now.
    fn exclusive_held(&self) -> BTreeMap<InstrumentId, bool> {
        self.market_leases
            .keys()
            .map(|m| (*m, self.holds_exclusive(*m)))
            .collect()
    }

    /// Advances the exclusive-lease count of every market whose exclusive hold changed since
    /// `before` ([`Entries::exclusive_held`]), and returns them in id order.
    fn exclusive_changed(&mut self, before: &BTreeMap<InstrumentId, bool>) -> Vec<InstrumentId> {
        let after = self.exclusive_held();
        let held = |map: &BTreeMap<InstrumentId, bool>, m| map.get(m).copied().unwrap_or(false);
        let mut changed: Vec<InstrumentId> = before
            .keys()
            .chain(after.keys())
            .filter(|m| held(before, m) != held(&after, m))
            .copied()
            .collect();
        changed.sort();
        changed.dedup();
        for market in &changed {
            self.exclusive.advance(*market);
        }
        changed
    }

    /// How many times whether the registry holds `market`'s exclusive lease changed, watched
    /// for an instrument cancel-all about to be built under it (decision 0060).
    pub(crate) fn watch_exclusive(&mut self, market: InstrumentId) -> Watch {
        self.exclusive.watch(market)
    }

    pub(crate) fn keys(&self) -> Option<&LeaseKeys> {
        self.keys.as_ref()
    }

    /// `market`'s state: Cancel-only for a market in Quoting once a trip came that the states
    /// do not reflect yet (decision 0139).
    fn state(&self, market: InstrumentId) -> EntryState {
        match self.states.get(&market).copied() {
            Some(EntryState::Quoting) if self.trips.pending() => EntryState::CancelOnly,
            Some(state) => state,
            None => EntryState::CancelOnly,
        }
    }

    /// The registry's trip (decision 0139).
    pub(crate) fn trip_handle(&self) -> CancelOnlyTrip {
        self.trips.handle()
    }

    /// How many trips came so far, watched for a place, batch or amend about to be authorized,
    /// which its authorization is checked against at submit (decision 0139).
    pub(crate) fn watch_trips(&self) -> Watch {
        self.trips.watch()
    }

    /// Whether a trip moves `market`: it is in Quoting as far as the trips applied so far go,
    /// read from the state the registry holds, so a trip that comes after they were applied
    /// still counts for it (decision 0139).
    pub(crate) fn tripped_from(&self, market: InstrumentId) -> bool {
        self.states.get(&market) == Some(&EntryState::Quoting)
    }

    /// Moves every market in Quoting to Cancel-only, its armed flag unchanged and its
    /// generation advanced, when a trip came since the last time, leaving Exit as it is
    /// (decision 0139).
    pub(crate) fn apply_trips(&mut self) {
        if self.trips.take() {
            self.cancel_only_quoting();
        }
    }

    /// Moves every market held in Quoting to Cancel-only and advances its generation. It does
    /// not go through `set`, which compares with `state`: a trip that comes after `take` makes
    /// `state` read Cancel-only already, so `set` would move the market without advancing its
    /// generation, and a command built in Quoting before would pass its check at submit.
    fn cancel_only_quoting(&mut self) {
        let mut moved: Vec<InstrumentId> = self
            .states
            .iter()
            .filter(|(_, s)| **s == EntryState::Quoting)
            .map(|(m, _)| *m)
            .collect();
        moved.sort();
        for market in moved {
            self.states.insert(market, EntryState::CancelOnly);
            self.generations.advance(market);
        }
    }

    fn armed(&self, market: InstrumentId) -> bool {
        self.market_leases.contains_key(&market)
    }

    pub(crate) fn entry(&self, market: InstrumentId) -> MarketEntry {
        MarketEntry {
            armed: self.armed(market),
            state: self.state(market),
            generation: self.generations.of(market),
        }
    }

    /// `market`'s state generation now.
    pub(crate) fn generation(&self, market: InstrumentId) -> StateGeneration {
        self.generations.of(market)
    }

    /// `market`'s state generation now, watched for a command about to be built under it,
    /// which its authorization is checked against at submit (decision 0060).
    pub(crate) fn watch(&mut self, market: InstrumentId) -> Watch {
        self.generations.watch(market)
    }

    /// Advances `market`'s state generation without changing its state: an orphan cooldown
    /// began suppressing its adding side, or an orphan was registered on it (decision 0108), so
    /// a place or amend built before is refused at submit.
    pub(crate) fn touch(&mut self, market: InstrumentId) {
        self.generations.advance(market);
    }

    /// Whether `market`'s state admits a place or amend at all, before the caps, and which:
    /// any in Quoting, exit orders alone in Exit ([`Admits::judge`]).
    pub(crate) fn admits(&self, market: InstrumentId) -> Result<Admits, StateRefusal> {
        match (self.armed(market), self.state(market)) {
            (_, EntryState::Killed) => Err(StateRefusal::Killed(market)),
            (true, _) if self.held_covered(market).is_err() => Err(StateRefusal::Unleased(market)),
            (true, EntryState::Quoting) => Ok(Admits::Any),
            (true, EntryState::Exit(_)) => Ok(Admits::ExitOnly {
                venue_flag: self.venue_reduce_only(market),
            }),
            _ => Err(StateRefusal::CancelOnly(market)),
        }
    }

    /// Whether `market` is judged in Exit as on a venue declaring the reduce-only flag: the
    /// fact the names stated when it was armed (decision 0170 item 3), and, for a market not
    /// armed, which builds no place or amend, the flag's reading, which fails closed.
    pub(crate) fn venue_reduce_only(&self, market: InstrumentId) -> bool {
        self.armed_reduce_only.get(&market) != Some(&false)
    }

    /// The names the registry has for `market`, if it has any.
    fn named(&self, market: InstrumentId) -> Result<&LeaseKeys, ArmRefusal> {
        self.keys
            .as_ref()
            .filter(|k| k.symbols.contains_key(&market))
            .ok_or(ArmRefusal::NotNamed(market))
    }

    /// Whether the registry holds `market`'s exclusive lease under the names it has now: the
    /// market is armed and its held leases are still covered (0005's I7).
    pub(crate) fn holds_exclusive(&self, market: InstrumentId) -> bool {
        self.armed(market) && self.held_covered(market).is_ok()
    }

    /// The markets in Killed, in id order.
    pub(crate) fn killed(&self) -> Vec<InstrumentId> {
        let mut killed: Vec<InstrumentId> = self
            .states
            .iter()
            .filter(|(_, s)| **s == EntryState::Killed)
            .map(|(m, _)| *m)
            .collect();
        killed.sort();
        killed
    }

    /// Whether the leases armed `market` holds are still covered by the names the registry has
    /// now: its market lease, the venue's reduce-only fact it was armed under (decision 0170
    /// item 3, augmenting 0060), and the account lease where the nonce scope is per account
    /// (Reviewer B's RB86-1 on PR #86). The account lease must be the current names' account,
    /// not merely some account's: a market armed while no account lease was needed never
    /// checked the one the registry holds now (Reviewer B's RB86-5 on PR #86).
    fn held_covered(&self, market: InstrumentId) -> Result<(), ArmRefusal> {
        let keys = self.named(market)?;
        if !self
            .market_leases
            .get(&market)
            .is_some_and(|held| keys.covers_market(market, held))
        {
            return Err(ArmRefusal::WrongMarketLease(market));
        }
        if self.armed_reduce_only.get(&market) != Some(&keys.venue_reduce_only()) {
            return Err(ArmRefusal::ReduceOnlyChanged(market));
        }
        if keys.needs_account_lease() {
            match &self.account_lease {
                None => return Err(ArmRefusal::NoAccountLease(market)),
                Some(held) if !keys.covers_account(held) => {
                    return Err(ArmRefusal::WrongAccountLease(market));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    /// Moves `market` to `state`, armed or not, advancing its generation when either changed.
    fn set(&mut self, market: InstrumentId, state: EntryState, was_armed: bool) -> MarketEntry {
        let changed = was_armed != self.armed(market) || state != self.state(market);
        self.states.insert(market, state);
        if changed {
            self.generations.advance(market);
        }
        self.entry(market)
    }

    /// Arms `market` into `to` (Quoting or Exit), as Start, Flatten and Wind-down do, advancing
    /// the exclusive-lease count of each market whose exclusive hold that changed.
    fn arm(
        &mut self,
        market: InstrumentId,
        to: EntryState,
        leases: Leases,
        seeding: Seeding,
    ) -> Result<MarketEntry, ArmRefusal> {
        let before = self.exclusive_held();
        let armed = self.arm_leased(market, to, leases, seeding);
        self.exclusive_changed(&before);
        armed
    }

    fn arm_leased(
        &mut self,
        market: InstrumentId,
        to: EntryState,
        leases: Leases,
        seeding: Seeding,
    ) -> Result<MarketEntry, ArmRefusal> {
        if self.state(market) == EntryState::Killed {
            return Err(ArmRefusal::Killed(market));
        }
        match seeding {
            Seeding::Armable => {}
            Seeding::Unknown => return Err(ArmRefusal::PositionUnknown(market)),
            Seeding::ByHand => return Err(ArmRefusal::SeededByHand(market)),
        }
        let was_armed = self.armed(market);
        if was_armed {
            // Armed under names given again since, it is disarmed and armed again instead.
            self.held_covered(market)?;
        } else {
            let keys = self.named(market)?;
            let reduce_only = keys.venue_reduce_only();
            let lease = leases.market.ok_or(ArmRefusal::NoMarketLease(market))?;
            if !keys.covers_market(market, &lease) {
                return Err(ArmRefusal::WrongMarketLease(market));
            }
            // The account lease held for a market armed earlier counts only while it is this
            // account's: names given again since cannot let it stand in for another
            // (DeepSeek's DS-1 on PR #86).
            if self
                .account_lease
                .as_ref()
                .is_some_and(|held| !keys.covers_account(held))
            {
                return Err(ArmRefusal::WrongAccountLease(market));
            }
            let account = match leases.account {
                Some(given) if !keys.covers_account(&given) => {
                    return Err(ArmRefusal::WrongAccountLease(market));
                }
                given => self.account_lease.is_none().then_some(given).flatten(),
            };
            if keys.needs_account_lease() && self.account_lease.is_none() && account.is_none() {
                return Err(ArmRefusal::NoAccountLease(market));
            }
            if let Some(account) = account {
                self.account_lease = Some(account);
            }
            self.market_leases.insert(market, lease);
            self.armed_reduce_only.insert(market, reduce_only);
        }
        Ok(self.set(market, to, was_armed))
    }

    /// Disarms `market`: Exit and Quoting become Cancel-only, Killed stays; its market lease is
    /// dropped with the reduce-only fact it was armed under, and the account lease with the
    /// last armed market's.
    fn disarm(&mut self, market: InstrumentId) -> MarketEntry {
        let before = self.exclusive_held();
        let was_armed = self.market_leases.remove(&market).is_some();
        self.armed_reduce_only.remove(&market);
        if self.market_leases.is_empty() {
            self.account_lease = None;
        }
        let state = match self.state(market) {
            EntryState::Killed => EntryState::Killed,
            _ => EntryState::CancelOnly,
        };
        self.exclusive_changed(&before);
        self.set(market, state, was_armed)
    }
}

impl Registry {
    /// This registry with the names its arming calls check leases against: without them no
    /// market is armed ([`ArmRefusal::NotNamed`]). Given once, before any market is armed.
    /// Names given later leave the leases already held held, but an armed market builds no
    /// place or amend while its held leases are not covered by them
    /// ([`StateRefusal::Unleased`]), Start, Flatten and Wind-down on it are refused, and while
    /// an account lease held under other names is held no market is armed
    /// ([`ArmRefusal::WrongAccountLease`]): such a market is disarmed and armed again. Names
    /// that cover an armed market's held leases differently from the names before advance its
    /// [`StateGeneration`], so a command built before is refused at submit (decision 0060).
    /// An armed market keeps the venue's reduce-only fact ([`LeaseKeys::venue_reduce_only`])
    /// the names stated when it was armed: names stating another no longer cover its held
    /// leases, and Start, Flatten and Wind-down on it are refused
    /// [`ArmRefusal::ReduceOnlyChanged`] until it is disarmed and armed again; names stating
    /// the same change nothing there (decision 0170 item 3).
    pub fn with_lease_keys(mut self, keys: LeaseKeys) -> Registry {
        self.reap_dropped();
        self.entries.set_keys(keys);
        self
    }

    /// This registry for a declared owner-assisted testnet run (decision 0067): a market seeded
    /// by hand ([`Registry::seed_position`]) may then be armed by Start, Flatten and Wind-down,
    /// which otherwise refuse it ([`ArmRefusal::SeededByHand`]). Given when the registry is
    /// built, for the owner's testnet runs only (the `testnet_trade` sample, FBC-x69b); it
    /// changes nothing else, and never arms a market whose position is unknown. On a registry
    /// also declared a probe run ([`Registry::for_cod_probe`]) it arms no hand seed: the probe's
    /// narrowing governs, in whichever order the two are given (decision 0140 item 6).
    pub fn for_testnet_run(mut self, run: TestnetRun) -> Registry {
        self.reap_dropped();
        self.testnet_run = Some(run);
        self
    }

    /// Whether the registry was built for a declared testnet run ([`Registry::for_testnet_run`]).
    pub fn testnet_run(&self) -> bool {
        self.testnet_run.is_some()
    }

    /// This registry for a declared owner-supervised cancel-on-disconnect probe (decision 0140
    /// item 6): on the one market `run` names, a flat hand seed
    /// ([`Registry::seed_position`] with `SignedLots(0)`) may then be armed by Start, Flatten and
    /// Wind-down, which otherwise refuse it ([`ArmRefusal::SeededByHand`]). Given when the
    /// registry is built, for the owner's probe runs only. A hand seed of any other position, or
    /// on any other market, is still refused, a declared testnet run's included
    /// ([`Registry::for_testnet_run`]); it changes nothing else, is not a testnet run
    /// ([`Registry::testnet_run`] stays as it was), and never arms a market whose position is
    /// unknown. Given once: a registry already declared a probe's keeps its first declaration,
    /// and a later one, on whatever market, changes nothing ([`Registry::cod_probe`] says which
    /// market it names), so a registry never arms a hand seed on two markets, and keeps that
    /// declaration's Start: Start, Flatten and Wind-down reach their states there after a fill
    /// moved the position off the flat seed, but under a place stages' declaration
    /// ([`CodProbeRun::owner_supervised_places`]) Start arms only while it is flat (decision
    /// 0148 item 3).
    pub fn for_cod_probe(mut self, run: CodProbeRun) -> Registry {
        self.reap_dropped();
        self.cod_probe.get_or_insert(run);
        self
    }

    /// The market a declared probe run names, if the registry was built for one
    /// ([`Registry::for_cod_probe`]).
    pub fn cod_probe(&self) -> Option<InstrumentId> {
        self.cod_probe.as_ref().map(CodProbeRun::market)
    }

    /// How `market`'s position stands for arming: known and seeded by a trustworthy resync, by
    /// hand in a declared testnet run not declared a probe run's (decision 0067), or flat by hand
    /// on the market a declared probe run names (decision 0140 item 6). Start also asks
    /// [`Registry::probe_seed_moved`] (decision 0148 item 3).
    fn seeding(&self, market: InstrumentId) -> Seeding {
        if !self.position_known(market) {
            Seeding::Unknown
        } else if self.seeded_by_hand(market) && !self.hand_seed_armable(market) {
            Seeding::ByHand
        } else {
            Seeding::Armable
        }
    }

    /// Whether `market`'s hand seed may be armed: on a registry declared a probe run's, only when
    /// it is the market the probe names and the seed, as seeded, was flat, whatever the fills
    /// moved it to since, a testnet declaration widening nothing (decision 0140 item 6, "not a
    /// testnet run"); otherwise only in a declared testnet run (decision 0067). Whatever the
    /// fills holds for Start, Flatten and Wind-down; Start also asks
    /// [`Registry::probe_seed_moved`], which refuses a moved seed under a place stages'
    /// declaration alone (decision 0148 item 3).
    fn hand_seed_armable(&self, market: InstrumentId) -> bool {
        match self.cod_probe() {
            Some(probe) => probe == market && self.flat_hand_seed(market),
            None => self.testnet_run(),
        }
    }

    /// The names arming checks leases against, if given.
    pub fn lease_keys(&self) -> Option<&LeaseKeys> {
        self.entries.keys()
    }

    /// `market`'s armed flag, state and state generation: disarmed, Cancel-only and generation
    /// 0 until a call changes it. A Quoting market a trip moved reads Cancel-only from the trip
    /// on, its generation advanced from the registry's next mutating call (decision 0139).
    pub fn entry(&self, market: InstrumentId) -> MarketEntry {
        self.entries.entry(market)
    }

    /// The registry's [`CancelOnlyTrip`]: the handle the consumer gives the journal of the shard
    /// its order entry runs on (fbc-runtime's `Journal::cancel_only_at_soft_limit`), which
    /// trips it when the journal reaches its soft limit, moving every market of the registry in
    /// Quoting to Cancel-only and leaving Exit as it is (decision 0139). Every call hands out
    /// the same trip.
    pub fn cancel_only_trip(&self) -> CancelOnlyTrip {
        self.entries.trip_handle()
    }

    /// The owner's Start (decision 0012): arms a disarmed market with `leases` and moves it to
    /// Quoting; on an armed market, moves it to Quoting. The only call that reaches Quoting.
    /// Refused, changing nothing, for a Killed market, while the market's position is unknown,
    /// for a market seeded by hand outside a declared testnet run (decision 0067) but for a flat
    /// seed on a declared probe's market (decision 0140 item 6), and on that market, under a
    /// place stages' declaration, while its position is not flat ([`ArmRefusal::SeededByHand`],
    /// decision 0148 item 3, on an armed market too), and, on a disarmed market, without the
    /// market's lease, or without the account's lease where the venue's nonce scope is per
    /// account and the registry does not hold it; on an armed market, while the names no longer
    /// cover its held leases ([`ArmRefusal::ReduceOnlyChanged`] where they state another
    /// reduce-only fact, decision 0170 item 3). Arming a disarmed market keeps the names'
    /// reduce-only fact as the one it is armed under.
    pub fn start(
        &mut self,
        market: InstrumentId,
        leases: Leases,
    ) -> Result<MarketEntry, ArmRefusal> {
        self.reap_dropped();
        let seeding = match self.seeding(market) {
            Seeding::Armable if self.probe_seed_moved(market) => Seeding::ByHand,
            seeding => seeding,
        };
        self.entries
            .arm(market, EntryState::Quoting, leases, seeding)
    }

    /// Whether `market` is the one a declared place stages' probe run names
    /// ([`CodProbeRun::owner_supervised_places`]), seeded flat by hand, and its position is not
    /// flat now: Start then arms nothing, while Flatten and Wind-down still reach Exit (decision
    /// 0148 item 3).
    fn probe_seed_moved(&self, market: InstrumentId) -> bool {
        self.cod_probe
            .as_ref()
            .is_some_and(|run| run.market == market && run.flat_start)
            && self.flat_hand_seed(market)
            && self.position(market) != Some(SignedLots(0))
    }

    /// The owner's Flatten (decision 0012): arms a disarmed market straight into Exit, never
    /// through Quoting; moves an armed one to Exit. Refused as [`Registry::start`] is, but under a
    /// place stages' declaration ([`CodProbeRun::owner_supervised_places`]), where Start refuses
    /// a flat hand seed a fill has moved, it still reaches Exit on the declared market (decision
    /// 0148 item 3); under [`CodProbeRun::owner_supervised`] it arms that seed whatever the
    /// fills, as Start does (decision 0140 item 6).
    pub fn flatten(
        &mut self,
        market: InstrumentId,
        leases: Leases,
    ) -> Result<MarketEntry, ArmRefusal> {
        self.reap_dropped();
        let seeding = self.seeding(market);
        self.entries
            .arm(market, EntryState::Exit(ExitKind::Flatten), leases, seeding)
    }

    /// The owner's Wind-down (decision 0012): as [`Registry::flatten`], into Exit.
    pub fn wind_down(
        &mut self,
        market: InstrumentId,
        leases: Leases,
    ) -> Result<MarketEntry, ArmRefusal> {
        self.reap_dropped();
        let seeding = self.seeding(market);
        self.entries.arm(
            market,
            EntryState::Exit(ExitKind::WindDown),
            leases,
            seeding,
        )
    }

    /// The consumer's disarm: the market is disarmed and its leases dropped; Exit and Quoting
    /// become Cancel-only, so arming again takes Start, Flatten or Wind-down. A Killed market
    /// stays Killed. On a disarmed market it changes nothing.
    pub fn disarm(&mut self, market: InstrumentId) -> MarketEntry {
        self.reap_dropped();
        self.entries.disarm(market)
    }

    /// Turns `market`'s kill switch on: Killed from any state, armed or not, the armed flag
    /// unchanged.
    pub fn kill(&mut self, market: InstrumentId) -> MarketEntry {
        self.reap_dropped();
        let armed = self.entries.armed(market);
        self.entries.set(market, EntryState::Killed, armed)
    }

    /// Lifts `market`'s kill switch: Killed becomes Cancel-only and nothing else, so lifting it
    /// never resumes order entry; the armed flag is unchanged. On a market not Killed it
    /// changes nothing.
    pub fn lift_kill(&mut self, market: InstrumentId) -> MarketEntry {
        self.reap_dropped();
        let armed = self.entries.armed(market);
        match self.entries.state(market) {
            EntryState::Killed => self.entries.set(market, EntryState::CancelOnly, armed),
            _ => self.entries.entry(market),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trip_after_the_take_still_advances_the_generation_of_each_market_moved() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut entries = Entries::default();
        entries.states.insert(btc, EntryState::Quoting);
        entries
            .states
            .insert(eth, EntryState::Exit(ExitKind::Flatten));
        let (btc_before, eth_before) = (entries.generation(btc), entries.generation(eth));
        let trip = entries.trip_handle();

        trip.trip();
        assert!(entries.trips.take());
        // Another thread trips between the take and the move: `state` reads Cancel-only now.
        trip.trip();
        assert_eq!(entries.state(btc), EntryState::CancelOnly);
        entries.cancel_only_quoting();

        assert_eq!(entries.states.get(&btc), Some(&EntryState::CancelOnly));
        assert!(entries.generation(btc) > btc_before);
        assert_eq!(
            entries.states.get(&eth),
            Some(&EntryState::Exit(ExitKind::Flatten))
        );
        assert_eq!(entries.generation(eth), eth_before);

        // The trip that came during the move moves nothing more.
        let moved = entries.generation(btc);
        entries.apply_trips();
        assert_eq!(entries.generation(btc), moved);
        assert!(!entries.trips.pending());
    }
}
