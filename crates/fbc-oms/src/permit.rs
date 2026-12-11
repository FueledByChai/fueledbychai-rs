//! Permits (decision 0005): the type-state an amend or a cancel is built through, every field
//! resolved from the order's record, so a codec holds no order registry.
//!
//! A [`Live`] permit is held for an order that rests with nothing in flight (Open or
//! PartiallyFilled, no pending intent, no cancel waiting for its acknowledgement); only it
//! builds an amend. A [`Cancellable`] permit is held for any order that is not terminal
//! (PendingNew, Unknown and orders with a command in flight included); only it builds a cancel.
//! Both come only from the [`Registry`](crate::Registry), which holds our orders alone, so a
//! foreign-namespace or non-canonical order never gets one (0005's I4): it is never cancelled
//! one by one. Neither can be built outside this crate (`tests/ui_permits/`).
//!
//! What a permit builds is a [`PermittedCommand`]: a venue command only this crate makes, which
//! is what an amend, a cancel or a cancel-many is authorized from (decision 0045). It records
//! the registry that built it, and an amend's build token names that registry with its order
//! and build number, so no other registry authorizes it or releases its reservation (decision
//! 0082). A place's or a batch's command holds its orders: dropped unauthorized and not
//! withdrawn, it hands them back to its registry, which ends each not sent ([`Dropped`];
//! decision 0084), so no held place is stranded. The [`Authorization`](crate::Authorization)
//! issued from a place, a batch or an amend holds its orders, or the amend's build, until a
//! gateway takes it over (decision 0152). Every command that names an order (a place, a batch
//! item, an amend, a cancel, a cancel-many item or a tombstone) carries a share of each named
//! order's handle, and so do its authorization and its handed form: while one lives, a
//! retention pass keeps the order (decision 0157 item 3d).
//!
//! A cancel names its order by the reference design §4.9 orders, as the venue's
//! [`OrderCaps`] declare them (0032): the venue id when it is known and a cancel can name it;
//! else the client id when a cancel can name it and the venue acknowledged the order, or
//! accepts a cancel before the acknowledgement (`cancel_before_ack`); else the placement nonce
//! when a cancel can name it and the order has one; else the cancel waits for the
//! acknowledgement ([`CancelChoice::AwaitAck`]) and is due again the moment it lands
//! ([`Registry::cancels_due`](crate::Registry::cancels_due)). The choice is fbc-core's
//! [`CancelOrder::reference`], the one a codec makes from the same command, so the OMS and the
//! codec agree on what is sent; a command always carries our client id, so on a venue that
//! declares both client-id and nonce cancels, an order not acknowledged and without
//! `cancel_before_ack` waits for its acknowledgement rather than be cancelled by its nonce,
//! which the codec would not pick (FBC-03fi).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use fbc_core::{
    AmendOrder, AmendQty, CancelBatch, CancelOrder, ChosenRef, ClientOrderId, InstrumentId, Lots,
    Namespace, OrderCaps, OrderKind, OrderRef, Side, TagSet, Ticks, VenueCommand,
};

use crate::caps::{Adds, CapRefusal, ExitMark, Exposure};
use crate::entry::{Admits, StateRefusal};
use crate::grant::Guard;
use crate::record::{Intent, OrdState, OrderRecord};
use crate::registry::Instance;

/// Why the registry gives no permit for an order.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum PermitRefusal {
    /// The registry holds no order under this client id.
    UnknownCid(ClientOrderId),
    /// The order is terminal: nothing amends or cancels it.
    Terminal(ClientOrderId),
    /// Not resting (PendingNew or Unknown): an amend needs an order the venue holds.
    NotResting(ClientOrderId, OrdState),
    /// A command is in flight on the order, or its cancel waits for the acknowledgement: an
    /// amend waits until it resolves.
    IntentPending(ClientOrderId),
    /// Another namespace's order (another engine on the account): never cancelled one by one
    /// (decision 0005, I4).
    Foreign(Namespace),
    /// An order under a non-canonical client id (another system's): never cancelled one by
    /// one (decision 0005, I4).
    NotCanonical,
    /// An order the venue shows that the registry does not hold, under our namespace's client
    /// id or none: an orphan, which only 0005's I7 cancels, by resync (not modelled here).
    Untracked,
    /// The venue shows our client id `cid` with a venue id our order `by_vid` had: they name
    /// different orders, so neither is cancelled on its word.
    Conflicting {
        cid: ClientOrderId,
        by_vid: ClientOrderId,
    },
    /// The venue shows our order `cid` under a venue id its record has not learnt: the record
    /// would name it by another id, or wait for one. The event showing it is applied first
    /// ([`Registry::apply_update`](crate::Registry::apply_update)), and the record learns it.
    Unlearned(ClientOrderId),
    /// The order is on the Unknown ladder: what the venue holds of it is not known, so it is
    /// never amended until the ladder resolves it (decision 0005, I5; [`Registry::ladder`](crate::Registry::ladder)).
    OnLadder(ClientOrderId),
    /// The order was registered from a resync's snapshot (an earlier run's): its placement's
    /// time in force and channel are not known, so it is never amended, only cancelled
    /// (decision 0055).
    FromSnapshot(ClientOrderId),
}

/// Why a [`Live`] permit builds no amend.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum AmendRefusal {
    /// The venue cannot amend orders (`OrderCaps::amend` is `None`).
    NotAmendable,
    /// The order is a market order: an amend targets a resting limit order.
    NotLimit,
    /// The order is partly filled and the venue cannot amend a partly filled order.
    PartiallyFilled,
    /// The price would change and the venue cannot amend a price.
    PriceNotAmendable,
    /// The total would change and the venue cannot amend a quantity.
    QtyNotAmendable,
    /// The new total is at or below the filled quantity: nothing would rest, which is a
    /// cancel, not an amend.
    NothingToRest,
    /// The order carries no reference the venue's amend can name
    /// ([`AmendCaps::refs`](fbc_core::AmendCaps::refs)).
    NoDeclaredReference,
    /// The market's state refused it before either cap was consulted (decision 0012): Killed,
    /// Cancel-only, or Exit, which amends only exit orders ([`ExitRefusal`](crate::ExitRefusal)).
    State(StateRefusal),
    /// A pre-trade cap refused it (0013 rule 2): the amend would take the worst case on the
    /// order's side past the inventory cap, or what the side has resting past the resting
    /// cap, or its market has no caps configured.
    Capped(CapRefusal),
    /// An orphan cooldown suppresses the market's adding side (0005's I7, decision 0108) and
    /// the order is on `side`, which, at what it may fill once amended, does not reduce the
    /// known, non-zero position within its size.
    OrphanCooldown { inst: InstrumentId, side: Side },
    /// An order not ours is shown resting on the market (decision 0158) and the order is on
    /// `side`, where, at what it may fill once amended, it does not reduce the known, non-zero
    /// position, or does and, placed without the venue's reduce-only flag, takes the side's
    /// total past the position's size.
    NotOursResting { inst: InstrumentId, side: Side },
}

/// A venue command this crate built: an amend, a cancel or a cancel-many of one market from a
/// permit, every field from the order's record, a place or a batch of places the
/// pre-trade caps admitted ([`Registry::place`], [`Registry::place_batch`]), or an instrument
/// cancel-all built under 0005's I7 guard
/// ([`Registry::cancel_everything`](crate::Registry::cancel_everything)). Only this crate
/// builds one; it can be read, not edited, and an authorization for an order-affecting
/// command is issued only from one (0045), only by the registry that built it, which judges a
/// place, a batch or an amend against its caps again then (decision 0082). It has no `Clone`:
/// each one is authorized once.
///
/// A place's or a batch's command holds its orders until an authorization is issued from it or
/// it is withdrawn ([`Registry::place_not_submitted`]). Dropped otherwise, wherever it was
/// dropped (an early return, `let _ =`, passed to [`Registry::amend_not_submitted`], refused by
/// another registry, on another thread), it hands its orders back to the registry that built
/// it, which ends each still held not sent
/// ([`NotSentReason::StaleAuthorization`](fbc_core::NotSentReason::StaleAuthorization)) at
/// its next mutating call, freeing what it counted (decision 0084). The authorization issued
/// from a place, a batch or an amend holds its orders, or the amend's build, until a gateway
/// takes it over ([`Authorization::hand_over`](crate::Authorization::hand_over), decision
/// 0152); an amend's command itself holds nothing, and is withdrawn with
/// [`Registry::amend_not_submitted`](crate::Registry::amend_not_submitted).
#[derive(Eq, PartialEq, Debug)]
pub struct PermittedCommand {
    cmd: VenueCommand,
    /// The registry that built it: only it authorizes the command or releases what the command
    /// reserved (decision 0082).
    origin: Instance,
    /// For an amend, its order and the build's number, by which, with `origin`, alone its
    /// reservation is released ([`Registry::amend_not_submitted`]).
    built: Option<(ClientOrderId, u64)>,
    /// What its authorization is checked against at submit: the market's state generation at
    /// build for a place, a batch or an amend, with its position revision when built in Exit
    /// (decision 0066), 0005's I7 inputs (the exclusive lease's changes
    /// and the foreign orders seen) for an instrument cancel-all (decision 0060); nothing for a
    /// cancel or a cancel-many.
    guard: Guard,
    /// For a place or a batch, its hold on its orders, handed back to its registry when the
    /// command is dropped unauthorized and not withdrawn; nothing for any other command.
    hold: Hold,
    /// A share of the handle of each order it names (decision 0157 item 3d): none for an
    /// instrument cancel-all.
    names: Names,
}

impl PermittedCommand {
    /// The command, read only.
    pub fn command(&self) -> &VenueCommand {
        &self.cmd
    }

    /// The command, its guard and its hold, issued: for the authorization issued from it,
    /// which keeps the hold on a place's or a batch's orders until a gateway takes it over
    /// (decision 0152). Its names go with it unless taken first ([`Self::take_names`]).
    pub(crate) fn into_parts(self) -> (VenueCommand, Guard, Hold) {
        let PermittedCommand {
            cmd, guard, hold, ..
        } = self;
        (cmd, guard, hold.issued())
    }

    /// Takes the shares of the handles of the orders it names, for what is issued from it or
    /// the batch it joins to carry on (decision 0157 item 3d).
    pub(crate) fn take_names(&mut self) -> Names {
        std::mem::take(&mut self.names)
    }

    /// The command, carrying `names`, a share of the handle of each order it names.
    pub(crate) fn naming(mut self, names: Vec<Arc<()>>) -> PermittedCommand {
        self.names = Names::of(names);
        self
    }

    /// Spends its hold on what its build reserved: its registry withdrew or released it itself.
    pub(crate) fn spend_hold(&mut self) {
        self.hold.spend();
    }

    /// A cancel or a cancel-many a [`Cancellable`] permit of the registry `origin` built,
    /// which nothing holds back at submit, carrying `names`, a share of the handle of each
    /// order it names.
    pub(crate) fn cancel(
        cmd: VenueCommand,
        origin: Instance,
        names: Vec<Arc<()>>,
    ) -> PermittedCommand {
        debug_assert!(matches!(
            cmd,
            VenueCommand::Cancel(_) | VenueCommand::CancelMany(_)
        ));
        PermittedCommand {
            cmd,
            origin,
            built: None,
            guard: Guard::default(),
            hold: Hold::default(),
            names: Names::of(names),
        }
    }

    /// A place or a batch of places the market's state and the pre-trade caps of the registry
    /// `origin` admitted, or an instrument cancel-all it built under 0005's I7 guard, checked
    /// at submit against `guard`.
    pub(crate) fn guarded(cmd: VenueCommand, guard: Guard, origin: Instance) -> PermittedCommand {
        PermittedCommand {
            cmd,
            origin,
            built: None,
            guard,
            hold: Hold::default(),
            names: Names::default(),
        }
    }

    /// A place or a batch of places the registry `origin` admitted, as [`Self::guarded`],
    /// holding its orders: dropped unauthorized and not withdrawn, it hands them to `dropped`,
    /// the registry's. Its registry gives it a share of each order's handle
    /// ([`Self::naming`]).
    pub(crate) fn holding(
        cmd: VenueCommand,
        guard: Guard,
        origin: Instance,
        dropped: &Arc<Dropped>,
    ) -> PermittedCommand {
        let cids = places_of(&cmd);
        PermittedCommand {
            hold: Hold::on(dropped, Release::Held(cids)),
            ..PermittedCommand::guarded(cmd, guard, origin)
        }
    }

    /// The registry that built it.
    pub(crate) fn origin(&self) -> Instance {
        self.origin
    }

    /// For an amend, its order and the build's number.
    pub(crate) fn built(&self) -> Option<(ClientOrderId, u64)> {
        self.built
    }

    /// What its authorization is checked against at submit.
    pub(crate) fn guard(&self) -> &Guard {
        &self.guard
    }
}

/// The client ids of the orders a place or a batch of places opens; none for any other command.
pub(crate) fn places_of(cmd: &VenueCommand) -> Vec<ClientOrderId> {
    match cmd {
        VenueCommand::Place(order) => vec![order.cid],
        VenueCommand::PlaceBatch(orders) => orders.iter().map(|o| o.cid).collect(),
        _ => Vec::new(),
    }
}

/// What a dropped command or authorization hands back to its registry (decisions 0084, 0152).
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) enum Release {
    /// The orders of a place or a batch whose command was dropped while it still held them,
    /// neither authorized nor withdrawn: each still held ends not sent.
    Held(Vec<ClientOrderId>),
    /// The orders of a place or a batch whose authorization was dropped before a gateway took
    /// it over: each that nothing was reported for since ends not sent.
    Issued(Vec<ClientOrderId>),
    /// The amend of the order built as the number given, whose authorization was dropped before
    /// a gateway took it over: withdrawn while it is still the build its order holds.
    Amend(ClientOrderId, u64),
}

/// What the commands and authorizations of a registry handed back when they were dropped
/// holding what their build reserved (decisions 0084, 0152): the registry releases it at its
/// next mutating call. Shared by the registry with the commands it builds and the
/// authorizations it issues, which may be dropped on any thread.
#[derive(Debug, Default)]
pub(crate) struct Dropped {
    /// Whether `released` may hold any: read without the lock on every mutating call.
    any: AtomicBool,
    released: Mutex<Vec<Release>>,
}

impl Dropped {
    fn hand_back(&self, release: Release) {
        let mut held = self.released.lock().unwrap_or_else(PoisonError::into_inner);
        held.push(release);
        self.any.store(true, Ordering::Release);
    }

    /// What was handed back since the last call, in the order handed back.
    pub(crate) fn take(&self) -> Vec<Release> {
        if !self.any.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut held = self.released.lock().unwrap_or_else(PoisonError::into_inner);
        self.any.store(false, Ordering::Release);
        std::mem::take(&mut *held)
    }
}

/// A command's or an authorization's hold on what its build reserved: dropped unspent, it hands
/// it back to its registry's [`Dropped`]. It is not part of what the command is: commands
/// compare equal whatever their holds. Boxed, so it adds one pointer to every command.
#[derive(Debug, Default)]
pub(crate) struct Hold(Option<Box<(Arc<Dropped>, Release)>>);

impl Hold {
    /// A hold on `release`, handed back to `dropped` should it be dropped unspent.
    pub(crate) fn on(dropped: &Arc<Dropped>, release: Release) -> Hold {
        Hold(Some(Box::new((Arc::clone(dropped), release))))
    }

    /// Its registry withdrew or released what it holds, or a gateway took it over: it hands
    /// nothing back.
    pub(crate) fn spend(&mut self) {
        self.0 = None;
    }

    /// Spends it, giving what it held: what its registry releases at once.
    pub(crate) fn take(&mut self) -> Option<Release> {
        self.0.take().map(|held| held.1)
    }

    /// Spends it, giving where it hands back and what, for a hold kept dormant
    /// ([`Hold::wake`]).
    pub(crate) fn sleep(&mut self) -> Option<(Arc<Dropped>, Release)> {
        self.0.take().map(|held| *held)
    }

    /// A hold again on what [`Hold::sleep`] gave.
    pub(crate) fn wake(dormant: Option<(Arc<Dropped>, Release)>) -> Hold {
        Hold(dormant.map(Box::new))
    }

    /// The hold the authorization issued from its command keeps: a place's or a batch's orders,
    /// no longer held but issued, or an amend's build as it was.
    fn issued(mut self) -> Hold {
        match self.sleep() {
            Some((dropped, Release::Held(cids))) => Hold::on(&dropped, Release::Issued(cids)),
            other => Hold::wake(other),
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if let Some((dropped, release)) = self.sleep() {
            dropped.hand_back(release);
        }
    }
}

impl PartialEq for Hold {
    fn eq(&self, _: &Hold) -> bool {
        true
    }
}

impl Eq for Hold {}

/// A share of the handle of each order a command names, which its authorization and its handed
/// form carry on (decision 0157 item 3d): while one lives, a retention pass keeps the order. It
/// is not part of what the command is: commands compare equal whatever they carry. Boxed, so it
/// adds one pointer to every command, none for a command that names no order.
#[derive(Default)]
pub(crate) struct Names(Option<Box<Shares>>);

/// The shares a [`Names`] carries.
struct Shares(Vec<Arc<()>>);

impl Names {
    /// The shares `handles`.
    pub(crate) fn of(handles: Vec<Arc<()>>) -> Names {
        Names((!handles.is_empty()).then(|| Box::new(Shares(handles))))
    }

    /// The shares it carries.
    pub(crate) fn into_handles(self) -> Vec<Arc<()>> {
        self.0.map(|shares| shares.0).unwrap_or_default()
    }
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Names({})", self.0.as_ref().map_or(0, |s| s.0.len()))
    }
}

impl PartialEq for Names {
    fn eq(&self, _: &Names) -> bool {
        true
    }
}

impl Eq for Names {}

/// What a [`Cancellable`] permit built.
#[derive(Eq, PartialEq, Debug)]
// The command is kept whole, as the consumer reads it, not boxed: a command's guard carries
// an instrument cancel-all's I7 inputs, the order-entry epoch ends among them (decision 0161).
#[allow(clippy::large_enum_variant)]
pub enum CancelChoice {
    /// A cancel naming the order by the reference chosen.
    Send(PermittedCommand),
    /// No reference the venue's cancel can name is usable yet: the cancel waits for the
    /// order's acknowledgement, and is due again the moment it lands
    /// ([`Registry::cancels_due`](crate::Registry::cancels_due)).
    AwaitAck,
}

/// What [`Registry::cancel_many`](crate::Registry::cancel_many) built.
#[derive(Eq, PartialEq, Debug, Default)]
pub struct CancelPlan {
    /// The commands, in order: a cancel-many per market and per `max_items` of the items
    /// whose reference the venue's batch cancel declares, then a single cancel for each item
    /// that has only a reference the batch does not declare.
    pub commands: Vec<PermittedCommand>,
    /// The orders whose cancel waits for their acknowledgement.
    pub awaiting_ack: Vec<ClientOrderId>,
    /// The orders no cancel was built for, and why.
    pub refused: Vec<(ClientOrderId, PermitRefusal)>,
}

/// What [`Registry::place_batch`] built.
#[derive(Eq, PartialEq, Debug, Default)]
pub struct PlacePlan {
    /// The batch of the items admitted, in the order given; `None` when none was.
    pub command: Option<PermittedCommand>,
    /// The items refused, never built, and why.
    pub refused: Vec<(ClientOrderId, crate::OmsError)>,
}

/// The permit to amend an order: it rests (Open or PartiallyFilled) with nothing in flight.
/// Only the [`Registry`](crate::Registry) gives one ([`Registry::live`](crate::Registry::live)),
/// holding it mutably, with what the order's side holds besides the order, so the amend is
/// judged against the pre-trade caps with every other order as the registry has it.
#[derive(Debug)]
pub struct Live<'r> {
    rec: &'r mut OrderRecord,
    /// The registry that gave the permit, which the amend it builds records.
    origin: Instance,
    /// What the market's state admits, read when the permit was given: nothing changes it
    /// while the permit holds the registry.
    state: Result<Admits, StateRefusal>,
    /// An orphan cooldown suppressed the market's adding side when the permit was given
    /// (decision 0108).
    suppressed: bool,
    /// An order not ours was shown resting on the market when the permit was given (decision
    /// 0158).
    held: bool,
    /// The market's state generation then, and in Exit its position revision, which the
    /// amend's authorization is checked against at submit (decisions 0060, 0066).
    guard: Guard,
    exposure: Exposure,
}

impl<'r> Live<'r> {
    pub(crate) fn check(
        rec: &'r mut OrderRecord,
        origin: Instance,
        state: Result<Admits, StateRefusal>,
        (suppressed, held): (bool, bool),
        guard: Guard,
        exposure: Exposure,
    ) -> Result<Live<'r>, PermitRefusal> {
        live_refusal(rec)?;
        Ok(Live {
            rec,
            origin,
            state,
            suppressed,
            held,
            guard,
            exposure,
        })
    }

    /// The order the permit is for.
    pub fn order(&self) -> &OrderRecord {
        self.rec
    }

    /// Builds the amend of the order to `px` and the total `qty` (filled part included),
    /// every other field from its record: refused where the venue's caps cannot amend it
    /// (no amend at all, a market order, a partly filled order where the venue cannot amend
    /// one, a price or total the venue cannot change, nothing left to rest, or no reference
    /// the amend can name). It names the order without a venue id an earlier amend, not yet
    /// confirmed, may have replaced (on a venue whose amend gives a new id). The amend carries the order's filled quantity
    /// ([`OrderRecord::filled`]) as `cum_filled` (0014 item 5), the venue's reduce-only flag
    /// of the placement, and `reducing`, the caller's classification of the amended order as
    /// one that can only reduce the position, as on [`NewOrder::reducing`](fbc_core::NewOrder):
    /// it chooses the traffic class only and exempts the amend from no check (0013 rule 2).
    ///
    /// Refused, never built, before anything else is judged, when the market's state builds no
    /// amend (Killed or Cancel-only; decision 0012, [`AmendRefusal::State`]), whatever
    /// `reducing` says. In Exit, refused before either cap unless the amended order is an exit
    /// order: reduce-only as placed or `reducing` here, and on a market armed under lease names
    /// declaring the venue's reduce-only flag placed with it, which no amend changes
    /// ([`ExitRefusal::Unflagged`](crate::ExitRefusal::Unflagged) for one `reducing` here
    /// without it, decision 0170), on the side that reduces the position, the side's orders,
    /// this one at what it may fill once amended, within the position's size
    /// ([`ExitRefusal`](crate::ExitRefusal)).
    ///
    /// While an orphan cooldown suppresses the market's adding side (decision 0108), refused
    /// before Exit's admission and either cap unless the order is on the side that reduces the
    /// known, non-zero position and the side's orders, this one at what it may fill once
    /// amended, stay within the position's size ([`AmendRefusal::OrphanCooldown`]).
    ///
    /// While an order not ours is shown resting on the market (decision 0158), refused after
    /// that and before Exit's admission and either cap unless the order is on the side that
    /// reduces the known, non-zero position and, unless placed with the venue's reduce-only
    /// flag, the side's orders, this one at what it may fill once amended, stay within the
    /// position's size ([`AmendRefusal::NotOursResting`]).
    ///
    /// Refused, never built, when the amend would take the worst case on the order's side past
    /// its market's inventory cap (0005's I6; an order placed with the venue's reduce-only flag
    /// passes it whenever the amended order strictly shrinks the side's worst case, decision
    /// 0112), or what the side has resting past its resting
    /// cap (0052), the order counted at the larger of its resting quantity now and the
    /// amend's, as it is while the amend is in flight, or when its market has no caps
    /// configured ([`AmendRefusal::Capped`]). A replace (an amend on a venue whose amend gives
    /// the order a new id) is checked the same way. On a venue whose amend states the
    /// remaining quantity ([`AmendQty::Remaining`]), the amend's wire carries `qty` less the
    /// filled quantity, which the venue rests whole on top of any fills it takes before the
    /// amend applies: the order is counted, for the inventory cap, at what it may add now
    /// plus that wire quantity, and for the resting cap at the larger of its resting quantity
    /// now and that wire quantity ([`OrderRecord::exposure`], [`OrderRecord::resting`];
    /// FBC-w5n, decision 0064). An amend built counts at once
    /// ([`OrderRecord::amend_built`]), so a check after it, of this order or another, sees
    /// it; it becomes the amend in flight when it is reported sent
    /// ([`Registry::amend_sent`](crate::Registry::amend_sent)), and an order whose amend was
    /// built and never sent gets no further Live permit: it can still be cancelled. The
    /// authorization issued from its command holds the build: dropped before a gateway takes it
    /// over, the build is withdrawn at the registry's next mutating call (decision 0152).
    pub fn amend(
        self,
        caps: &OrderCaps,
        px: Ticks,
        qty: Lots,
        reducing: bool,
    ) -> Result<PermittedCommand, AmendRefusal> {
        let (amend, wire) = judge_amend(
            &*self.rec,
            caps,
            (self.state, self.suppressed, self.held),
            &self.exposure,
            (px, qty, reducing),
        )?;
        let cid = self.rec.cid();
        let build = self.rec.set_amend_built(qty, wire);
        if reducing {
            self.rec.set_counted_reducing();
        }
        Ok(PermittedCommand {
            cmd: VenueCommand::Amend(amend),
            origin: self.origin,
            built: Some((cid, build)),
            guard: self.guard,
            hold: Hold::default(),
            names: Names::of(vec![self.rec.handle()]),
        })
    }
}

/// Why our order `rec` gets no [`Live`] permit, if it gets none: it is terminal, PendingNew or
/// Unknown, has a command in flight, an amend built or a cancel waiting for its
/// acknowledgement, is on the unknown-order ladder, or was learnt from a snapshot.
pub(crate) fn live_refusal(rec: &OrderRecord) -> Result<(), PermitRefusal> {
    let cid = rec.cid();
    match rec.state() {
        OrdState::Terminal(_) => return Err(PermitRefusal::Terminal(cid)),
        state @ (OrdState::PendingNew | OrdState::Unknown) => {
            return Err(PermitRefusal::NotResting(cid, state));
        }
        OrdState::Open | OrdState::PartiallyFilled => {}
    }
    if rec.intent() != Intent::None || rec.cancel_awaits_ack() || rec.amend_built().is_some() {
        return Err(PermitRefusal::IntentPending(cid));
    }
    if rec.unknown_since().is_some() {
        return Err(PermitRefusal::OnLadder(cid));
    }
    if rec.from_snapshot() {
        return Err(PermitRefusal::FromSnapshot(cid));
    }
    Ok(())
}

/// Everything [`Live::amend`] judges, changing nothing: the amend of `rec` to `px` and the
/// total `qty` with its wire quantity, as the venue's `caps` shape it, refused when the market's
/// `state` builds no such amend, an orphan cooldown suppresses the market's adding side
/// (`suppressed`) and the amend does not reduce the position within its size (decision 0108),
/// an order not ours is shown resting on the market (`held`) and 0158's refusal refuses the
/// amend, or the amend would take `exposure` (the side's position and our other orders on it)
/// past either pre-trade cap.
pub(crate) fn judge_amend(
    rec: &OrderRecord,
    caps: &OrderCaps,
    (state, suppressed, held): (Result<Admits, StateRefusal>, bool, bool),
    exposure: &Exposure,
    (px, qty, reducing): (Ticks, Lots, bool),
) -> Result<(AmendOrder, Option<Lots>), AmendRefusal> {
    let admits = state.map_err(AmendRefusal::State)?;
    let (amend, wire) = amend_shape(rec, caps, px, qty, reducing)?;
    let adds = rec.exposure_if_amended(qty, wire);
    // While an orphan cooldown suppresses the adding side, only an amend on the side that
    // reduces the position, within its size, is built (decision 0108).
    if suppressed && exposure.admit_exit(ExitMark::Exit, adds).is_err() {
        let placed = rec.placed();
        return Err(AmendRefusal::OrphanCooldown {
            inst: placed.inst,
            side: placed.side,
        });
    }
    // While an order not ours is shown resting, only an amend that reduces the position within
    // its size, or one of an order carrying the venue's reduce-only flag on the reducing side,
    // is built (decision 0158 item 2).
    if held && !exposure.admit_beside_not_ours(adds, rec.placed().reduce_only) {
        let placed = rec.placed();
        return Err(AmendRefusal::NotOursResting {
            inst: placed.inst,
            side: placed.side,
        });
    }
    // Marked by the amend's classification or the placement's flag, which no amend changes:
    // on a venue declaring the flag, only the flag (decision 0170 item 2).
    let flagged = rec.placed().reduce_only;
    admits
        .judge(exposure, (reducing || flagged, flagged), adds)
        .map_err(AmendRefusal::State)?;
    // The amend keeps the placement's venue reduce-only flag (decision 0112).
    exposure
        .admit(
            Adds {
                exposure: adds,
                resting: rec.resting_if_amended(qty, wire),
            },
            rec.placed().reduce_only,
        )
        .map_err(AmendRefusal::Capped)?;
    Ok((amend, wire))
}

/// The amend of `rec` to `px` and the total `qty` the venue's caps admit, with the quantity its
/// wire carries on a venue whose amend states the remaining quantity: everything
/// [`Live::amend`] judges before the market's state and the caps, which it changes nothing to
/// judge, so the planner asks it before choosing an amend over a cancel and replace.
pub(crate) fn amend_shape(
    rec: &OrderRecord,
    caps: &OrderCaps,
    px: Ticks,
    qty: Lots,
    reducing: bool,
) -> Result<(AmendOrder, Option<Lots>), AmendRefusal> {
    let amend_caps = caps.amend.as_ref().ok_or(AmendRefusal::NotAmendable)?;
    let placed = rec.placed();
    if placed.kind == OrderKind::Market {
        return Err(AmendRefusal::NotLimit);
    }
    let filled = rec.filled();
    if filled > Lots::ZERO && !amend_caps.when_partially_filled {
        return Err(AmendRefusal::PartiallyFilled);
    }
    if rec.px() != Some(px) && !amend_caps.price {
        return Err(AmendRefusal::PriceNotAmendable);
    }
    if qty != rec.qty() && !amend_caps.qty {
        return Err(AmendRefusal::QtyNotAmendable);
    }
    if qty <= filled {
        return Err(AmendRefusal::NothingToRest);
    }
    let amend = AmendOrder {
        target: rec.order_ref(caps),
        inst: placed.inst,
        side: placed.side,
        tif: placed.tif,
        channel: placed.channel,
        post_only: placed.post_only,
        reduce_only: placed.reduce_only,
        reducing,
        px,
        qty,
        cum_filled: filled,
    };
    if amend.reference(amend_caps).is_none() {
        return Err(AmendRefusal::NoDeclaredReference);
    }
    // On a venue whose amend states the remaining quantity, what its wire carries (FBC-w5n).
    let wire = match amend_caps.qty_semantics {
        AmendQty::Remaining => Some(
            amend
                .wire_qty(AmendQty::Remaining)
                .ok_or(AmendRefusal::NothingToRest)?,
        ),
        AmendQty::TotalIncludingFilled => None,
    };
    Ok((amend, wire))
}

/// The permit to cancel an order: it is not terminal. Only the
/// [`Registry`](crate::Registry) gives one, and never for a foreign-namespace or
/// non-canonical order (I4).
#[derive(Debug)]
pub struct Cancellable<'r> {
    rec: &'r mut OrderRecord,
    /// The registry that gave the permit, which the cancel it builds records.
    origin: Instance,
}

impl<'r> Cancellable<'r> {
    pub(crate) fn check(
        rec: &'r mut OrderRecord,
        origin: Instance,
    ) -> Result<Cancellable<'r>, PermitRefusal> {
        if rec.state().is_terminal() {
            return Err(PermitRefusal::Terminal(rec.cid()));
        }
        Ok(Cancellable { rec, origin })
    }

    /// The order the permit is for.
    pub fn order(&self) -> &OrderRecord {
        self.rec
    }

    /// Builds the cancel of the order, naming it by the reference the module documentation
    /// gives, from the venue's single-cancel references (`cancel_refs`). When none is usable
    /// yet the cancel waits for the order's acknowledgement and the order is marked so
    /// ([`OrderRecord::cancel_awaits_ack`]); a cancel built clears the mark.
    pub fn cancel(self, caps: &OrderCaps) -> CancelChoice {
        match cancel_of(self.rec, caps, caps.cancel_refs) {
            Some(cancel) => {
                self.rec.set_cancel_awaits_ack(false);
                CancelChoice::Send(self.single(cancel))
            }
            None => {
                self.rec.set_cancel_awaits_ack(true);
                CancelChoice::AwaitAck
            }
        }
    }

    /// The order's cancel in the form [`Registry::cancel_many`](crate::Registry::cancel_many)
    /// builds it ([`choose_cancel`]), clearing any wait for the acknowledgement; `None` when no
    /// reference can name the order yet, which is then marked so.
    pub(crate) fn choose(&mut self, caps: &OrderCaps) -> Option<CancelForm> {
        let form = choose_cancel(self.rec, caps);
        self.rec.set_cancel_awaits_ack(form.is_none());
        form
    }

    /// `cancel`, of the order, as a single cancel.
    pub(crate) fn single(&self, cancel: CancelOrder) -> PermittedCommand {
        PermittedCommand::cancel(
            VenueCommand::Cancel(cancel),
            self.origin,
            vec![self.rec.handle()],
        )
    }

    /// The order's cancel as an item of a batch cancel, when the batch declares a usable
    /// reference for it (clearing any wait for the acknowledgement); `None` otherwise, and the
    /// order is left as it was.
    pub(crate) fn batch_item(
        &mut self,
        caps: &OrderCaps,
        refs: TagSet<fbc_core::RefKind>,
    ) -> Option<CancelOrder> {
        let cancel = cancel_of(self.rec, caps, refs)?;
        self.rec.set_cancel_awaits_ack(false);
        Some(cancel)
    }
}

/// The venue's cancel-many, where it declares one with room for an item.
pub(crate) fn usable_batch(caps: &OrderCaps) -> Option<CancelBatch> {
    caps.batch_cancel.filter(|b| b.max_items > 0)
}

/// A cancel as [`Registry::cancel_many`](crate::Registry::cancel_many) sends it.
pub(crate) enum CancelForm {
    /// An item of the venue's cancel-many ([`usable_batch`]).
    Item(CancelOrder),
    /// A single cancel.
    Single(CancelOrder),
}

/// How [`Registry::cancel_many`](crate::Registry::cancel_many) cancels `rec`: as an item of the
/// venue's cancel-many where one of the references that batch declares can name the order
/// ([`cancel_of`]), otherwise as a single cancel where one of the single cancel's can; `None`
/// when no cancel built now could name it, which
/// [`Registry::cancel_can_name`](crate::Registry::cancel_can_name) says (decision 0172 item 2).
pub(crate) fn choose_cancel(rec: &OrderRecord, caps: &OrderCaps) -> Option<CancelForm> {
    let item = usable_batch(caps).and_then(|b| cancel_of(rec, caps, b.refs));
    item.map(CancelForm::Item)
        .or_else(|| cancel_of(rec, caps, caps.cancel_refs).map(CancelForm::Single))
}

/// The cancel of `rec`, naming it by the first of `declared` the command carries, as a codec
/// chooses it ([`CancelOrder::reference`]); `None` when it carries none of them, or only the
/// client id while the order is not acknowledged and the venue takes no cancel before the
/// acknowledgement. The command carries the record's venue id unless an amend not yet
/// confirmed may have replaced it, on a venue whose amend does not keep the id.
pub(crate) fn cancel_of(
    rec: &OrderRecord,
    caps: &OrderCaps,
    declared: TagSet<fbc_core::RefKind>,
) -> Option<CancelOrder> {
    let placed = rec.placed();
    let cancel = CancelOrder {
        target: rec.order_ref(caps),
        inst: placed.inst,
        side: placed.side,
        placement_nonce: rec.placement_nonce(),
    };
    let usable = match cancel.reference(declared)? {
        ChosenRef::Venue(_) | ChosenRef::PlacementNonce(_) => true,
        ChosenRef::Client(_) => rec.acknowledged() || caps.cancel_before_ack,
    };
    usable.then_some(cancel)
}

/// The Unknown ladder's tombstone cancel of `rec`, naming it by client id alone, whether or
/// not the venue acknowledged it (design §4.9), built by the registry `origin`; `None` when
/// the venue's single cancel cannot name a client id.
pub(crate) fn tombstone_of(
    rec: &OrderRecord,
    caps: &OrderCaps,
    origin: Instance,
) -> Option<PermittedCommand> {
    if !crate::ladder::cancels_by_client(caps) {
        return None;
    }
    let placed = rec.placed();
    Some(PermittedCommand::cancel(
        VenueCommand::Cancel(CancelOrder {
            target: OrderRef::Client(rec.cid()),
            inst: placed.inst,
            side: placed.side,
            placement_nonce: None,
        }),
        origin,
        vec![rec.handle()],
    ))
}

/// Splits `items`, each with a share of its order's handle, into cancel-many commands of one
/// market each, at most `max_items` (above 0) items apiece, markets in id order and items in
/// the order given, built by the registry `origin`; each carries its items' shares.
pub(crate) fn batches(
    items: Vec<(CancelOrder, Arc<()>)>,
    max_items: u16,
    origin: Instance,
) -> Vec<PermittedCommand> {
    let mut by_market: BTreeMap<InstrumentId, Vec<(CancelOrder, Arc<()>)>> = BTreeMap::new();
    for item in items {
        by_market.entry(item.0.inst).or_default().push(item);
    }
    let size = usize::from(max_items);
    by_market
        .into_values()
        .flat_map(|items| {
            items
                .chunks(size)
                .map(|chunk| {
                    let (cancels, names) = chunk.iter().cloned().unzip();
                    PermittedCommand::cancel(VenueCommand::CancelMany(cancels), origin, names)
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

impl OrderRecord {
    /// The reference that names the order in a command: our client id, with the venue's id
    /// once known, unless, on a venue whose amend gives the order a new id, an amend not yet
    /// confirmed may have replaced it ([`OrderRecord::amend_unconfirmed`]) or one confirmed
    /// without naming the new id did ([`OrderRecord::vid_retired`]).
    pub(crate) fn order_ref(&self, caps: &OrderCaps) -> OrderRef {
        match self.vid() {
            Some(vid) if !self.id_may_have_moved(caps) => OrderRef::Both(self.cid(), vid.clone()),
            _ => OrderRef::Client(self.cid()),
        }
    }
}

#[cfg(test)]
impl PermittedCommand {
    /// A permitted command from any command, guarded by `guard`, for the authorization's own
    /// tests.
    pub(crate) fn for_test(cmd: VenueCommand, guard: Guard) -> PermittedCommand {
        PermittedCommand::guarded(cmd, guard, Instance::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{cid, placement};

    #[test]
    fn a_hold_is_no_part_of_what_a_command_is_and_only_an_unspent_one_hands_its_orders_back() {
        let origin = Instance::default();
        let dropped = Arc::new(Dropped::default());
        let order = placement(cid(), 100, 1);
        let c = order.cid;
        let place = VenueCommand::Place(order);
        let holding = PermittedCommand::holding(place.clone(), Guard::default(), origin, &dropped);
        // The same place, held or not, is the same command.
        assert_eq!(
            holding,
            PermittedCommand::guarded(place.clone(), Guard::default(), origin)
        );
        assert!(dropped.take().is_empty());
        drop(holding);
        assert_eq!(dropped.take(), vec![Release::Held(vec![c])]);
        assert!(dropped.take().is_empty());
        // Spent, it hands nothing back.
        let mut spent =
            PermittedCommand::holding(place.clone(), Guard::default(), origin, &dropped);
        spent.spend_hold();
        drop(spent);
        assert!(dropped.take().is_empty());
        // Issued, its hold hands the orders back as issued, once.
        let (_, _, hold) =
            PermittedCommand::holding(place, Guard::default(), origin, &dropped).into_parts();
        assert!(dropped.take().is_empty());
        drop(hold);
        assert_eq!(dropped.take(), vec![Release::Issued(vec![c])]);
    }

    #[test]
    fn an_issued_amend_s_hold_hands_its_build_back_as_it_was_and_a_dormant_one_hands_back_nothing()
    {
        let dropped = Arc::new(Dropped::default());
        let c = cid();
        let hold = Hold::on(&dropped, Release::Amend(c, 3)).issued();
        drop(hold);
        assert_eq!(dropped.take(), vec![Release::Amend(c, 3)]);
        // Asleep, it hands nothing back; woken, it does again.
        let mut hold = Hold::on(&dropped, Release::Amend(c, 4));
        let dormant = hold.sleep();
        drop(hold);
        assert!(dropped.take().is_empty());
        drop(Hold::wake(dormant));
        assert_eq!(dropped.take(), vec![Release::Amend(c, 4)]);
        // A hold on nothing stays one, issued or woken.
        drop(Hold::default().issued());
        drop(Hold::wake(None));
        assert!(dropped.take().is_empty());
    }
}
