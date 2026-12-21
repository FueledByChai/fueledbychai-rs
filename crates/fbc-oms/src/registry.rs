//! The registry of our orders by client id, the routing of venue events and accepted fills to
//! them, the inventory those fills moved, and the pre-trade caps every place, amend and batch
//! item is built under (0013 rule 2: the inventory cap, 0005's I6, and the resting cap,
//! decision 0052).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fbc_core::{
    AccountKey, CidMatch, ClientOrderId, FillOrigin, InstrumentId, ItemRef, Lots, MonoNs,
    Namespace, NewOrder, NotSentReason, OrderCaps, OrderUpdate, RpcId, Side, SignedLots,
    SubmitOutcome, Ticks, VenueCommand, VenueFillKind, VenueOrderId, VenueOrderState,
};

use crate::audit::{Audit, AuditSink};
use crate::caps::{Adds, CapRefusal, ExitMark, Exposure, PreTradeCaps};
use crate::entry::{
    Admits, CodProbeRun, Entries, EntryState, ExitRefusal, StateRefusal, TestnetRun,
};
use crate::grant::{Counters, Guard, IssueRefusal, Watch};
use crate::ladder;
use crate::ledger::AcceptedFill;
use crate::orphans::Orphans;
use crate::permit::{
    self, CancelForm, CancelPlan, Cancellable, Dropped, Live, PermitRefusal, PermittedCommand,
    PlacePlan, Release, places_of,
};
use crate::planner::PlanRefusal;
use crate::record::{
    Applied, FillApplied, OrdState, OrderKey, OrderOp, OrderRecord, OutcomeApplied, TerminalKind,
};
use crate::resync::{MarketState, Placed, Placement, Placing, Seed, VenuePlaced};
use crate::retain::Spans;
use crate::sweep::ForeignView;

/// Our orders, by client id, with an index of every venue id they were known by, the
/// inventory per instrument that the fills the ledger accepted moved, and the Unknown ladder's
/// queries out and orders lost ([`Registry::ladder`]), and the consumer's pre-trade caps.
#[derive(Debug, Default)]
pub struct Registry {
    pub(crate) orders: HashMap<ClientOrderId, OrderRecord>,
    caps: PreTradeCaps,
    by_vid: HashMap<VenueOrderId, ClientOrderId>,
    pub(crate) inventory: HashMap<InstrumentId, SignedLots>,
    /// Each market's position as the registry knows it: not seeded (with the fills accepted
    /// so far), seeded by a resync or by hand, or unsettled; only on a seeded market is the
    /// inventory the position.
    pub(crate) markets: HashMap<InstrumentId, MarketState>,
    /// The ledger whose fills the registry applies: the first one it was given.
    ledger: Option<u64>,
    /// The ladder's queries out, by request.
    pub(crate) queries: HashMap<RpcId, ClientOrderId>,
    /// How many orders ended Lost.
    pub(crate) lost: u64,
    /// Each market's armed flag and order-entry state, and the leases arming took (decision
    /// 0012).
    pub(crate) entries: Entries,
    /// The orders not ours in view, which decide whether the kill switch's cancel everything
    /// may be an instrument cancel-all (0005's I7; [`Registry::cancel_everything`]), and those
    /// shown resting, which hold a market's places and amends that could add to its position
    /// (decision 0158; [`Registry::not_ours_resting`]).
    pub(crate) foreign: ForeignView,
    /// The consumer's declaration of an owner-assisted testnet run, under which a market seeded
    /// by hand may be armed (decision 0067; [`Registry::for_testnet_run`]).
    pub(crate) testnet_run: Option<TestnetRun>,
    /// The consumer's declaration of an owner-supervised probe run, under which a flat hand seed
    /// on the one market it names may be armed (decision 0140 item 6;
    /// [`Registry::for_cod_probe`]), Start only while its position is flat under a place stages'
    /// declaration (decision 0148 item 3).
    pub(crate) cod_probe: Option<CodProbeRun>,
    /// Per market, how many times its inventory moved: a place's, a batch's or an amend's
    /// authorization is refused at submit once it moved since its build in Exit, under an
    /// orphan cooldown or while an order not ours was shown resting there (decisions 0066, 0108,
    /// 0158), or else since its authorization (decision 0153).
    positions: Counters,
    /// Which of the process's registries this is: the execution planner plans each account
    /// through one registry only (decision 0068), and only this registry authorizes or
    /// releases what it built (decision 0082).
    instance: Instance,
    /// The account the registry is for: bound before its first authorization
    /// ([`Registry::bind_account`]) or
    /// bound by its first authorization; every authorization is for it (decision 0082).
    account: Option<AccountKey>,
    /// What the commands it built and the authorizations it issued handed back, dropped while
    /// they held what their build reserved, which the registry releases at its next mutating
    /// call (decisions 0084, 0152).
    dropped: Arc<Dropped>,
    /// The consumer's audit sink and how many raw order events the registry received
    /// (decision 0005, I8; [`Registry::set_audit_sink`]).
    audit: Audit,
    /// The orphans resyncs registered, the markets whose adding side they suppress, and our
    /// client ids live events showed while the registry did not hold them (0005's I7,
    /// decision 0108; [`Registry::cancel_orphans`]).
    pub(crate) orphans: Orphans,
    /// Per namespace, the lowest and highest sequence of the orders this registry built and a
    /// retention pass forgot (decision 0157 item 5): a place or an insert under a client id
    /// within it is refused, and a late fill under one is placed as its held record's would be.
    pub(crate) built_span: Spans,
    /// Per namespace, the lowest and highest sequence of every order a retention pass forgot
    /// (decision 0157 item 5): an outcome or a sent report under a client id within it gets a
    /// terminal record's answer.
    pub(crate) answer_span: Spans,
    /// A trip the next admission of a place or batch item makes right after it, once: the unit
    /// tests' stand-in for another thread tripping the registry between an admission and its
    /// registration (decision 0139).
    #[cfg(test)]
    trip_after_admission: Option<crate::CancelOnlyTrip>,
}

/// One registry among every registry the process built: drawn fresh for each.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub(crate) struct Instance(u64);

impl Default for Instance {
    fn default() -> Instance {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Instance(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Where [`Registry::apply_fill`] sent a fill the ledger accepted.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum FillRouted {
    /// To our order `cid`, with what the order did with it; the inventory moved.
    Ours(ClientOrderId, FillApplied),
    /// Flagged, not counted: it names another namespace's client id (decision 0005, I4).
    Foreign(Namespace),
    /// Flagged, not counted: its client id is not canonical (another system's order).
    NotCanonical,
    /// To no order the registry holds, under our namespace's client id `cid` (an order of an
    /// earlier run, say): the inventory moved.
    OursUntracked(ClientOrderId),
    /// Kept by the ledger and, when the registry holds its order `cid`, counted on it, but not
    /// on the inventory: the position the market's resync seeded already holds it (decision
    /// 0055). The order's record has applied the fill: what it did with it (a completion, say)
    /// is read from the record ([`Registry::get`]).
    InSnapshot(ClientOrderId),
    /// Counted, but it falls between the request and the answer of the resync that seeded its
    /// market and nothing shows on which side: the market's position is unknown from now on
    /// ([`Registry::position`]; decision 0055). As for `InSnapshot`, a held order's record has
    /// applied the fill.
    Unsettled(ClientOrderId),
    /// Flagged, not counted: it routes to our order `cid` but names another instrument or the
    /// other side than the order's placement (a misdecoded or misrouted fill).
    Disagrees(ClientOrderId),
    /// Flagged, not counted: its client id `cid` (ours) and its venue id, held by our order
    /// `by_vid`, name different orders.
    Conflicting {
        cid: ClientOrderId,
        by_vid: ClientOrderId,
    },
    /// Flagged, not counted: it names no client id and no venue id of an order the registry
    /// holds, so nothing shows it is ours (another namespace's order on a venue that echoes no
    /// client id looks the same; decision 0005, I4).
    Unattributed,
    /// A change the venue made itself to the position (a liquidation, a transfer, a settlement
    /// or a block trade; decision 0120), counted on no order: the inventory moved, unless
    /// `in_snapshot`, when the position the market's resync seeded already holds it.
    Venue {
        kind: VenueFillKind,
        in_snapshot: bool,
    },
}

/// Where [`Registry::apply_update`] sent an update.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum Routed {
    /// To our order `cid`, with what the order did with it.
    Ours(ClientOrderId, Applied),
    /// Nowhere: it names another namespace's client id (another engine on the account).
    Foreign(Namespace),
    /// Nowhere: its client id is not canonical (another system's order).
    NotCanonical,
    /// Nowhere: neither its client id nor its venue id names an order the registry holds.
    Untracked,
}

/// What the registry refused.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum OmsError {
    /// The registry already holds an order under this client id, or the client id lies within
    /// the span of the orders it built and a retention pass forgot (decision 0157 item 7): a
    /// client id is never reused, so an order (an Unknown one included) is never placed again
    /// under it. A client id within that span the registry never registered is refused too:
    /// one whose place was refused before its registration and retried after later client ids
    /// were built and forgotten, so a consumer mints afresh for each place.
    DuplicateCid(ClientOrderId),
    /// The registry holds no order under this client id.
    UnknownCid(ClientOrderId),
    /// The outcome was given for `cid`, but its item names `item`.
    ItemNamesAnother {
        cid: ClientOrderId,
        item: ClientOrderId,
    },
    /// Counting the fill would overflow its order's fill sum or the instrument's inventory:
    /// nothing was counted, and the ledger did not record it.
    FillOverflow(InstrumentId),
    /// The fill was accepted by another ledger than the one whose fills the registry applies,
    /// which cannot vouch that the registry never counted it.
    OtherLedger,
    /// The order's placement nonce was already recorded as another value.
    NonceRecorded(ClientOrderId),
    /// The order's placement was already recorded as sent at other instants.
    SentRecorded(ClientOrderId),
    /// A pre-trade cap refused the place or batch item (0013 rule 2): it was never built.
    Capped(CapRefusal),
    /// The market's state refused the place or batch item before either cap was consulted
    /// (decision 0012): it was never built.
    State(StateRefusal),
    /// The batch names more than one market: a batch is one market's command, so none of it
    /// was built.
    MixedMarkets,
    /// The market's position was already seeded.
    PositionSeeded(InstrumentId),
    /// A placement's outcome names an order whose place was built and whose command is still
    /// held, never authorized: nothing of it was sent, so no outcome of it applies (decision
    /// 0082, 0084). Not sent or refused, the order and its command are left as they were,
    /// and it is withdrawn with its command ([`Registry::place_not_submitted`]) or by dropping
    /// it; accepted or unknown, which say the venue may hold an order never authorized, its
    /// command is voided: the order ends not sent and the command is never authorized.
    NotIssued(ClientOrderId),
    /// The registry is already bound to the account `bound`, by [`Registry::bind_account`] or
    /// its first authorization, and was to be bound to `acct`: a binding never changes
    /// (decision 0082).
    AccountBound { acct: AccountKey, bound: AccountKey },
    /// A fill moved the market's inventory before its position was seeded.
    PositionMoved(InstrumentId),
    /// The market's adding side is suppressed for an orphan cooldown (0005's I7, decision
    /// 0108) and the place or batch item is on `side`, which does not reduce the known,
    /// non-zero position within its size: it was never built.
    OrphanCooldown { inst: InstrumentId, side: Side },
    /// An order not ours is shown resting on the market (decision 0158) and the place or batch
    /// item is on `side`, where it does not reduce the known, non-zero position, or does and,
    /// without the venue's reduce-only flag, takes the side's total past the position's size:
    /// it was never built.
    NotOursResting { inst: InstrumentId, side: Side },
}

impl fmt::Display for OmsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OmsError::DuplicateCid(cid) => {
                write!(f, "an order is already registered under client id {cid:?}")
            }
            OmsError::UnknownCid(cid) => write!(f, "no order is registered under {cid:?}"),
            OmsError::ItemNamesAnother { cid, item } => {
                write!(f, "an outcome for {cid:?} names another order, {item:?}")
            }
            OmsError::FillOverflow(inst) => {
                write!(
                    f,
                    "a fill on {inst:?} overflows its order's fill sum or the inventory"
                )
            }
            OmsError::OtherLedger => {
                write!(
                    f,
                    "the fill was accepted by another fill ledger than this registry's"
                )
            }
            OmsError::NonceRecorded(cid) => {
                write!(f, "{cid:?} already has another placement nonce recorded")
            }
            OmsError::SentRecorded(cid) => {
                write!(f, "{cid:?} was already recorded as sent at other instants")
            }
            OmsError::Capped(refusal) => write!(f, "refused by a pre-trade cap: {refusal}"),
            OmsError::State(refusal) => write!(f, "refused by the market's state: {refusal}"),
            OmsError::MixedMarkets => write!(f, "a batch of places names more than one market"),
            OmsError::PositionSeeded(inst) => {
                write!(f, "the position on {inst:?} was already seeded")
            }
            OmsError::AccountBound { acct, bound } => write!(
                f,
                "the registry is already bound to account {bound:?}; it is not bound to {acct:?}"
            ),
            OmsError::NotIssued(cid) => write!(
                f,
                "the place of {cid:?} was never authorized: no outcome of it applies"
            ),
            OmsError::PositionMoved(inst) => write!(
                f,
                "a fill moved the inventory on {inst:?} before its position was seeded"
            ),
            OmsError::OrphanCooldown { inst, side } => write!(
                f,
                "the adding side of {inst:?} is suppressed for an orphan cooldown, and a \
                 {side:?} order does not reduce its position within its size"
            ),
            OmsError::NotOursResting { inst, side } => write!(
                f,
                "an order not ours is shown resting on {inst:?}, and a {side:?} order does not \
                 reduce its position within its size or carry the venue's reduce-only flag there"
            ),
        }
    }
}

impl std::error::Error for OmsError {}

impl Registry {
    /// An empty registry with no pre-trade cap configured: it builds no place or amend until
    /// it is given caps ([`Registry::with_caps`]); cancels need none.
    pub fn new() -> Registry {
        Registry::default()
    }

    /// An empty registry under the consumer's pre-trade caps (0009, 0013 rule 2).
    pub fn with_caps(caps: PreTradeCaps) -> Registry {
        Registry {
            caps,
            ..Registry::default()
        }
    }

    /// Binds the registry to the account `acct`, before its first authorization: every
    /// authorization it issues is then for `acct`, its first included, and one for another
    /// account is refused (decision 0082). A registry never bound is bound to the account of
    /// its first authorization. A binding never changes: binding a registry already bound to
    /// another account is refused ([`OmsError::AccountBound`]) and changes nothing; the same
    /// account again changes nothing.
    pub fn bind_account(&mut self, acct: AccountKey) -> Result<(), OmsError> {
        self.reap_dropped();
        match self.account {
            Some(bound) if bound != acct => Err(OmsError::AccountBound { acct, bound }),
            _ => {
                self.account = Some(acct);
                Ok(())
            }
        }
    }

    /// The account the registry is for: the one it was bound to ([`Registry::bind_account`]),
    /// or else the one its first authorization bound it to; `None` before either.
    pub fn account(&self) -> Option<AccountKey> {
        self.account
    }

    /// The pre-trade caps every place, amend and batch item is checked against.
    pub fn caps(&self) -> &PreTradeCaps {
        &self.caps
    }

    /// Where the commands it builds and the authorizations it issues hand back what they hold
    /// when dropped holding it (decisions 0084, 0152).
    pub(crate) fn dropped(&self) -> &Arc<Dropped> {
        &self.dropped
    }

    /// Which of the process's registries this is (decision 0068).
    pub(crate) fn instance(&self) -> Instance {
        self.instance
    }

    /// The quantity our orders on `inst` and `side` may have resting: each order's
    /// [`OrderRecord::resting`], so PendingNew and Unknown orders count in full, a partly
    /// filled order its remainder until it is terminal, and an amend at the larger of its old
    /// and new quantity from when it is built until it is acknowledged. `None` when the sum
    /// does not fit a lot count. The resting cap bounds this, with the order judged, per side;
    /// the inventory cap counts each order's [`OrderRecord::exposure`]: this, plus the fills
    /// the venue reported that the inventory does not hold yet.
    pub fn resting_on(&self, inst: InstrumentId, side: Side) -> Option<Lots> {
        self.sum_on(inst, side, &[], OrderRecord::resting)
    }

    /// What our orders on `inst` and `side` that reduce the position (the venue's reduce-only
    /// flag or the consumer's reducing classification, at placement or on an amend since;
    /// [`OrderRecord::reduces`]), but those in `except`, may have
    /// resting, each at its [`OrderRecord::resting`]; `None` when the sum does not fit a lot
    /// count. The planner sizes an emulated reduce-only order by it (FBC-01w).
    pub(crate) fn reducers_resting_on(
        &self,
        inst: InstrumentId,
        side: Side,
        except: &[ClientOrderId],
    ) -> Option<Lots> {
        self.sum_on(inst, side, except, |rec| {
            if rec.reduces() {
                rec.resting()
            } else {
                Lots::ZERO
            }
        })
    }

    /// The fills the venue reported on the order updates of our orders on `inst` and `side`
    /// that the ledger has not counted yet (each order's `cum_venue` past its `cum_fills`,
    /// terminal orders included): executions the inventory does not hold until their fill
    /// events arrive. A kept order counts, in their place, the most it may have filled less
    /// the fills counted (its exposure), every lot of which may have filled unheard (decision
    /// 0187 item 1). `None` when the sum does not fit a lot count.
    pub(crate) fn unaccounted_fills_on(&self, inst: InstrumentId, side: Side) -> Option<Lots> {
        self.sum_on(inst, side, &[], OrderRecord::fills_unaccounted)
    }

    /// The sum of `each` over our orders on `inst` and `side` but those in `except`; `None`
    /// when it does not fit a lot count.
    fn sum_on(
        &self,
        inst: InstrumentId,
        side: Side,
        except: &[ClientOrderId],
        each: impl Fn(&OrderRecord) -> Lots,
    ) -> Option<Lots> {
        self.orders
            .values()
            .filter(|rec| {
                let placed = rec.placed();
                placed.inst == inst && placed.side == side && !except.contains(&placed.cid)
            })
            .try_fold(Lots::ZERO, |sum, rec| sum.checked_add(each(rec)))
    }

    /// [`Self::exposure`] with each of our orders in `ending` counted as it will be once
    /// terminal with no further fill: nothing resting, and only the fills the venue reported on
    /// its order updates that the inventory does not hold yet
    /// ([`OrderRecord::exposure_once_ended`]).
    fn exposure_ending(
        &self,
        inst: InstrumentId,
        side: Side,
        except: &[ClientOrderId],
        ending: &[ClientOrderId],
    ) -> Exposure {
        let ends = |rec: &OrderRecord| ending.contains(&rec.cid());
        Exposure {
            others: self.sum_on(inst, side, except, |rec| {
                if ends(rec) {
                    rec.exposure_once_ended()
                } else {
                    rec.exposure()
                }
            }),
            others_resting: self.sum_on(inst, side, except, |rec| {
                if ends(rec) { Lots::ZERO } else { rec.resting() }
            }),
            ..self.exposure(inst, side, except)
        }
    }

    /// The sum of the exposures of our orders on `inst` and `side`, Exit's admission's measure
    /// (decision 0063 rule 4), with each order in `ending` counted as it will be once terminal
    /// with no further fill ([`OrderRecord::exposure_once_ended`]); `None` when it does not fit a
    /// lot count. The execution planner sizes an unflagged crossing order with it (decision 0156
    /// item 3).
    pub(crate) fn exposure_on(
        &self,
        inst: InstrumentId,
        side: Side,
        ending: &[ClientOrderId],
    ) -> Option<Lots> {
        self.exposure_ending(inst, side, &[], ending).others
    }

    /// Whether the market's state and the pre-trade caps would admit the place of `qty` on
    /// `side` of `inst` (reduce-only or classified reducing when `marked`; carrying the venue's
    /// reduce-only flag when `reduce_only`) once each of our
    /// orders in `ending` is terminal with no further fill, judged as [`Self::place`] judges
    /// it; nothing is built or registered. The planner asks it before cancelling the emulated
    /// orders a reducer waits for, so a reducer refused anyway cancels nothing (FBC-01w).
    pub(crate) fn admits_place_once_ended(
        &self,
        inst: InstrumentId,
        side: Side,
        qty: Lots,
        (marked, reduce_only): (bool, bool),
        ending: &[ClientOrderId],
    ) -> Result<(), OmsError> {
        let admits = self.entries.admits(inst).map_err(OmsError::State)?;
        let exposure = self.exposure_ending(inst, side, &[], ending);
        if self.orphan_suppressed(&exposure, Adds::placing(qty).exposure) {
            return Err(OmsError::OrphanCooldown { inst, side });
        }
        if self.not_ours_held(&exposure, qty, reduce_only) {
            return Err(OmsError::NotOursResting { inst, side });
        }
        judge_place(admits, &exposure, qty, (marked, reduce_only))
    }

    /// Whether our order `cid` would get a Live permit and its amend to `px` and the total
    /// `qty` be built ([`Registry::live`], [`Live::amend`](crate::Live::amend)) once each of
    /// our orders in `ending` is terminal with no further fill; nothing is built. The planner
    /// asks it before cancelling the emulated orders a reducer waits for (FBC-01w).
    pub(crate) fn admits_amend_once_ended(
        &self,
        cid: ClientOrderId,
        caps: &OrderCaps,
        (px, qty, reducing): (Ticks, Lots, bool),
        ending: &[ClientOrderId],
    ) -> Result<(), PlanRefusal> {
        let rec = self.orders.get(&cid).ok_or(PermitRefusal::UnknownCid(cid));
        let rec = rec
            .and_then(|rec| permit::live_refusal(rec).map(|()| rec))
            .map_err(PlanRefusal::Permit)?;
        let placed = rec.placed();
        let exposure = self.exposure_ending(placed.inst, placed.side, &[cid], ending);
        let state = self.entries.admits(placed.inst);
        let suppressed = self.orphans.cooldown(placed.inst).is_some();
        let held = self.foreign.resting_on(placed.inst);
        permit::judge_amend(
            rec,
            caps,
            (state, suppressed, held),
            &exposure,
            (px, qty, reducing),
        )
        .map(|_| ())
        .map_err(PlanRefusal::Amend)
    }

    /// What `inst` and `side` hold before an order is judged against the pre-trade caps: the
    /// market's caps, the position, and what our orders on the side but those in `except` (the
    /// order an amend changes, or a command's own orders judged again at authorization) may
    /// add to the position and have resting.
    fn exposure(&self, inst: InstrumentId, side: Side, except: &[ClientOrderId]) -> Exposure {
        Exposure {
            inst,
            side,
            cap: self.caps.market(inst),
            pos: self.position(inst),
            others: self.sum_on(inst, side, except, OrderRecord::exposure),
            others_resting: self.sum_on(inst, side, except, OrderRecord::resting),
        }
    }

    /// Builds the place of `order` when its market's state and pre-trade caps admit it, and
    /// registers it PendingNew, so every later check counts it in full. Refused, never built
    /// and never registered, when the market's state builds no place, or, in Exit, when it is
    /// not an exit order on the side that reduces the position within the position's size
    /// ([`OmsError::State`]); refused, never built and never
    /// registered, when it would take the worst case on its side past the inventory cap, or
    /// what its side has resting past the resting cap, or its market has no caps
    /// ([`OmsError::Capped`]), reducing and reduce-only orders included (an order carrying the
    /// venue's reduce-only flag passes the inventory cap whenever it strictly shrinks the
    /// side's worst case; decision 0112), or when an order is already registered under its
    /// client id. A place built and then not
    /// sent is reported as such ([`Registry::on_outcome`]), which ends the order.
    ///
    /// The command is held until it is authorized ([`Registry::authorize`], which judges it
    /// against the caps again) or withdrawn with [`Registry::place_not_submitted`]; until then
    /// no outcome naming the order by client id applies ([`OmsError::NotIssued`], decision
    /// 0082). Dropped otherwise, the command hands its order back: the registry's next
    /// mutating call ends it not sent
    /// ([`NotSentReason::StaleAuthorization`](fbc_core::NotSentReason::StaleAuthorization)),
    /// freeing what it counted, so a held place is never stranded (decision 0084).
    pub fn place(&mut self, order: NewOrder) -> Result<PermittedCommand, OmsError> {
        self.reap_dropped();
        // The market's generation, watched before the order is admitted, with no trip applied
        // until the place is built: a trip applied later moves it, so a place admitted in
        // Quoting before a trip is refused at submit (decision 0139).
        let guard = self.state_guard(order.inst);
        self.admit_placement(&order)?;
        #[cfg(test)]
        self.after_admission();
        self.register(order.clone())?;
        let names = self.held(order.cid);
        Ok(PermittedCommand::holding(
            VenueCommand::Place(order),
            guard,
            self.instance,
            &self.dropped,
        )
        .naming(names))
    }

    /// Marks the order `cid`'s place built here and its command held (decision 0082), giving a
    /// share of its handle for the command (decision 0157 item 3d).
    fn held(&mut self, cid: ClientOrderId) -> Vec<Arc<()>> {
        let rec = self
            .orders
            .get_mut(&cid)
            .expect("the order was just registered");
        rec.set_unissued(true);
        rec.set_built_here();
        vec![rec.handle()]
    }

    /// Builds a batch of places of one market from the items the pre-trade caps admit, in the
    /// order given, each judged with the earlier items admitted counted as PendingNew; the
    /// items admitted are registered PendingNew, and each item refused, by a cap or for a
    /// client id already registered (an earlier item's included), is never built and listed
    /// in [`PlacePlan::refused`]. Refused whole, nothing registered, when the items name more
    /// than one market. An empty batch, or one whose every item is refused, builds nothing.
    /// The batch's command is held as a place's is ([`Registry::place`]).
    pub fn place_batch(&mut self, orders: Vec<NewOrder>) -> Result<PlacePlan, OmsError> {
        self.reap_dropped();
        if let Some(first) = orders.first()
            && orders.iter().any(|o| o.inst != first.inst)
        {
            return Err(OmsError::MixedMarkets);
        }
        // Watched before any item is admitted, as a place's is ([`Registry::place`]).
        let guard = orders.first().map(|first| self.state_guard(first.inst));
        let mut plan = PlacePlan::default();
        let mut admitted = Vec::new();
        let mut names = Vec::new();
        for order in orders {
            let cid = order.cid;
            match self.admit_placement(&order).and_then(|()| {
                #[cfg(test)]
                self.after_admission();
                self.register(order.clone()).map(|_| ())
            }) {
                Ok(()) => {
                    names.extend(self.held(cid));
                    admitted.push(order);
                }
                Err(refusal) => plan.refused.push((cid, refusal)),
            }
        }
        if let Some(guard) = guard
            && !admitted.is_empty()
        {
            plan.command = Some(
                PermittedCommand::holding(
                    VenueCommand::PlaceBatch(admitted),
                    guard,
                    self.instance,
                    &self.dropped,
                )
                .naming(names),
            );
        }
        Ok(plan)
    }

    /// One batch of the places `places`, each a single place this registry built and still
    /// holding its order, under one guard, in the order given (decision 0111): the batch holds
    /// their orders, as each place did, and is judged again at its authorization with every
    /// item counted, as [`Registry::place_batch`]'s is. The execution planner builds each place
    /// with the earlier ones counted, then batches them.
    pub(crate) fn merge_places(&self, places: Vec<PermittedCommand>) -> PermittedCommand {
        let mut orders = Vec::with_capacity(places.len());
        let mut names = Vec::with_capacity(places.len());
        let mut guard = None;
        for mut place in places {
            debug_assert_eq!(place.origin(), self.instance);
            // Each place's hold is spent: the batch holds its order from now on, and carries
            // the place's share of its handle (decision 0157 item 3d).
            names.extend(place.take_names().into_handles());
            let (cmd, built_under, mut hold) = place.into_parts();
            hold.spend();
            match cmd {
                VenueCommand::Place(order) => orders.push(order),
                other => unreachable!("only places are batched, not {other:?}"),
            }
            debug_assert!(guard.as_ref().is_none_or(|g| *g == built_under));
            guard.get_or_insert(built_under);
        }
        PermittedCommand::holding(
            VenueCommand::PlaceBatch(orders),
            guard.unwrap_or_default(),
            self.instance,
            &self.dropped,
        )
        .naming(names)
    }

    /// The guard of a place, a batch or an amend built now on `market`: its state generation,
    /// checked again at submit (decision 0060), and, in Exit, while an orphan cooldown
    /// suppresses its adding side or while an order not ours is shown resting there, its
    /// position revision (0066, 0108, 0158); any other's authorization watches the revision
    /// instead ([`Registry::authorize`], decision 0153).
    fn state_guard(&mut self, market: InstrumentId) -> Guard {
        let position = self.sized_position_watch(market);
        Guard::state(self.entries.watch(market), position)
    }

    /// `market`'s position revision now, watched for a command about to be built under it,
    /// while its admission is judged against the position: in Exit (decision 0066) and while
    /// an orphan cooldown suppresses the adding side (decision 0108; Reviewer B's RB840-2 on
    /// PR #171), and while an order not ours is shown resting on the market (decision 0158 item
    /// 2). Such a command is refused at submit once a fill or a resync moved the inventory
    /// since. `None` otherwise, when the position does not size the build: the command's
    /// authorization watches it then (decision 0153).
    fn sized_position_watch(&mut self, market: InstrumentId) -> Option<Watch> {
        (matches!(self.entries.admits(market), Ok(Admits::ExitOnly { .. }))
            || self.orphans.cooldown(market).is_some()
            || self.foreign.resting_on(market))
        .then(|| self.positions.watch(market))
    }

    /// `market`'s position revision now, watched for a place, a batch or an amend being
    /// authorized whose build did not watch it ([`Registry::authorize`], decision 0153).
    pub(crate) fn watch_position(&mut self, market: InstrumentId) -> Watch {
        self.positions.watch(market)
    }

    /// Sets the inventory on `inst` to `pos`, advancing the market's position revision when it
    /// moved (decision 0066): the only way the inventory is written.
    pub(crate) fn set_inventory(&mut self, inst: InstrumentId, pos: SignedLots) {
        if self.inventory.insert(inst, pos).unwrap_or(SignedLots(0)) != pos {
            self.positions.advance(inst);
        }
    }

    /// The one pre-trade path of a place and a batch item: the market's state first (decision
    /// 0012), then an orphan cooldown's suppression of the adding side (decision 0108), then
    /// the refusal beside an order not ours shown resting (decision 0158), then, in Exit, Exit's
    /// admission, then both caps (0013 rule 2).
    fn admit_placement(&self, order: &NewOrder) -> Result<(), OmsError> {
        let admits = self.entries.admits(order.inst).map_err(OmsError::State)?;
        if self.orders.contains_key(&order.cid) || self.forgot_here(order.cid) {
            return Err(OmsError::DuplicateCid(order.cid));
        }
        let exposure = self.exposure(order.inst, order.side, &[]);
        if self.orphan_suppressed(&exposure, Adds::placing(order.qty).exposure) {
            return Err(OmsError::OrphanCooldown {
                inst: order.inst,
                side: order.side,
            });
        }
        if self.not_ours_held(&exposure, order.qty, order.reduce_only) {
            return Err(OmsError::NotOursResting {
                inst: order.inst,
                side: order.side,
            });
        }
        judge_place(
            admits,
            &exposure,
            order.qty,
            (order.reduces(), order.reduce_only),
        )
    }

    /// Registers a placement about to be sent, PendingNew, without building its command (an
    /// order learnt otherwise, say). Refused when an order is already registered under its
    /// client id, or its client id lies within the span of the orders this registry built and
    /// a retention pass forgot ([`OmsError::DuplicateCid`], decision 0157 item 7). A place is
    /// built only through [`Registry::place`] or [`Registry::place_batch`], under the pre-trade
    /// caps.
    pub fn insert(&mut self, placed: NewOrder) -> Result<&OrderRecord, OmsError> {
        self.reap_dropped();
        self.register(placed)
    }

    /// Registers `placed` PendingNew, as [`Registry::insert`] does, without reaping first: a
    /// place or batch item is registered after its admission with no trip applied between, so
    /// the generation its build watched before the admission is the one a trip moves (decision
    /// 0139).
    fn register(&mut self, placed: NewOrder) -> Result<&OrderRecord, OmsError> {
        let cid = placed.cid;
        if self.forgot_here(cid) {
            return Err(OmsError::DuplicateCid(cid));
        }
        match self.orders.entry(cid) {
            std::collections::hash_map::Entry::Occupied(_) => Err(OmsError::DuplicateCid(cid)),
            std::collections::hash_map::Entry::Vacant(slot) => {
                Ok(slot.insert(OrderRecord::new(placed)))
            }
        }
    }

    /// The order registered under `cid`.
    pub fn get(&self, cid: ClientOrderId) -> Option<&OrderRecord> {
        self.orders.get(&cid)
    }

    /// The order the venue knows (or knew, before an amend replaced it) as `vid`.
    pub fn cid_of(&self, vid: &VenueOrderId) -> Option<ClientOrderId> {
        self.by_vid.get(vid).copied()
    }

    /// Whether the registry holds `vid` as an order of ours not ended Lost or never sent: such
    /// an order is that order, whatever client id an event or a row carries, and no order not
    /// ours is shown resting under it (decision 0158 item 1).
    ///
    /// The index names the order that learnt `vid` first. When that order counts on neither
    /// cap (of the resting cap alone while one ended Lost is kept, decision 0187 item 6), a live
    /// order of ours that learnt `vid` since holds it all the same, as it did when it learnt it
    /// (item 4).
    pub(crate) fn held_live(&self, vid: &VenueOrderId) -> bool {
        match self.cid_of(vid).and_then(|cid| self.orders.get(&cid)) {
            None => false,
            Some(rec) if !counts_on_neither(rec.state()) => true,
            Some(_) => self
                .orders
                .values()
                .any(|rec| !counts_on_neither(rec.state()) && rec.known_vids().any(|v| v == vid)),
        }
    }

    /// Whether an order not ours is shown resting on the market of our order `rec` and `rec`,
    /// as it rests, would be refused beside it (decision 0158 item 2): the planner cancels such
    /// an order the consumer moves, and places it again once it has ended.
    pub(crate) fn not_ours_pulls(&self, rec: &OrderRecord) -> bool {
        let placed = rec.placed();
        self.foreign.resting_on(placed.inst)
            && !self
                .exposure(placed.inst, placed.side, &[placed.cid])
                .admit_beside_not_ours(rec.exposure(), placed.reduce_only)
    }

    /// Why Exit's admission would refuse our order `cid` as it rests (decision 0168): its market
    /// is in Exit, and 0063's rules, judged on the order's mark ([`OrderRecord::reduces`]; on a
    /// market armed under lease names declaring the venue's reduce-only flag, the flag it was
    /// placed with alone, decision 0170 item 6), its own [`OrderRecord::exposure`] and every
    /// other order of ours on its side at its exposure, refuse it. `None` otherwise, or when the
    /// registry does not hold it.
    pub(crate) fn exit_refuses(&self, cid: ClientOrderId) -> Option<ExitRefusal> {
        let rec = self.orders.get(&cid)?;
        let placed = rec.placed();
        let venue_flag = self.entries.venue_reduce_only(placed.inst);
        let mark = ExitMark::of(venue_flag, (rec.reduces(), placed.reduce_only));
        matches!(self.entries.entry(placed.inst).state(), EntryState::Exit(_))
            .then(|| self.exposure(placed.inst, placed.side, &[cid]))
            .and_then(|side| side.admit_exit(mark, rec.exposure()).err())
    }

    /// Every order of ours on `inst`, not terminal, that Exit's admission refuses as it rests,
    /// with why, in client id order (decision 0172 item 2): judged as the planner judges the
    /// orders it holds (decision 0168 item 1), the planner's own included. Empty while `inst` is
    /// not in Exit. It sends nothing, takes no lease and needs no arming; like every mutating
    /// call it first applies a trip of the registry's markets to Cancel-only that came since
    /// (decision 0139) and releases what dropped commands and authorizations held (decisions
    /// 0084, 0152). fbc-live's Exit path cancels those of them no planner holds
    /// ([`ExecutionPlanner::holds`](crate::ExecutionPlanner::holds)).
    pub fn exit_refused_on(&mut self, inst: InstrumentId) -> Vec<(ClientOrderId, ExitRefusal)> {
        self.reap_dropped();
        let on = |rec: &&OrderRecord| rec.placed().inst == inst && !rec.state().is_terminal();
        let mut refused: Vec<(ClientOrderId, ExitRefusal)> = self
            .orders
            .values()
            .filter(on)
            .filter_map(|rec| Some((rec.cid(), self.exit_refuses(rec.cid())?)))
            .collect();
        refused.sort_by_key(|(cid, _)| *cid);
        refused
    }

    /// Whether a place or batch item on `exposure`'s side bringing `qty` (carrying the venue's
    /// reduce-only flag when `flagged`) is refused while an order not ours is shown resting on
    /// its market (decision 0158 item 2).
    fn not_ours_held(&self, exposure: &Exposure, qty: Lots, flagged: bool) -> bool {
        self.foreign.resting_on(exposure.inst)
            && !exposure.admit_beside_not_ours(Adds::placing(qty).exposure, flagged)
    }

    /// Every venue id the registry knows the order `cid` by.
    pub(crate) fn vids_of(&self, cid: ClientOrderId) -> impl Iterator<Item = &VenueOrderId> {
        self.by_vid
            .iter()
            .filter(move |(_, held)| **held == cid)
            .map(|(vid, _)| vid)
    }

    /// Removes every venue id the index maps to an order in `gone`, which a retention pass at
    /// `now` forgets (decision 0157 item 4): ids a fill taught included, so no index names a
    /// record that is gone. Each such id of an order in `kept`, on the market it names, is kept
    /// as ended among the orders not ours, stamped `now` (decision 0158 item 6).
    pub(crate) fn unindex(
        &mut self,
        gone: &HashSet<ClientOrderId>,
        kept: &HashMap<ClientOrderId, InstrumentId>,
        now: MonoNs,
    ) {
        let foreign = &mut self.foreign;
        self.by_vid.retain(|vid, cid| {
            if !gone.contains(cid) {
                return true;
            }
            if let Some(&market) = kept.get(cid) {
                foreign.forgotten(market, vid, now);
            }
            false
        });
    }

    /// How many orders the registry holds: those a retention pass forgot are not among them
    /// ([`Registry::retain_ended`]).
    pub fn len(&self) -> usize {
        self.orders.len()
    }

    /// Whether the registry holds no order.
    pub fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    /// Routes a venue order update to its order and applies it there
    /// ([`OrderRecord::apply_update`]). One of our client ids the registry holds names the
    /// order; otherwise the venue id does, current or superseded. Another namespace's or a
    /// non-canonical client id names none of ours. An update of an order not ours (another
    /// namespace's, a non-canonical client id, or no client id and a venue id no order of ours
    /// had) moves that order into or out of view ([`Registry::foreign_in_view`]).
    ///
    /// Apart from the view, an update under another namespace's, a non-canonical or no client
    /// id, under no venue id or one no order the registry holds had or one of an order it holds
    /// as ended Lost or never sent, shows that order resting when it is open or amended, and an
    /// end shows it gone ([`Registry::not_ours_resting`], decision 0158 items 1 and 4); an end or
    /// an amend under a new id of an order shown resting does so whatever client id it carries,
    /// and an end under a venue id no order of ours not ended Lost or never sent holds keeps that
    /// id as ended (item 6).
    ///
    /// Every update is a raw order event for the audit sink (decision 0005, I8;
    /// [`Registry::set_audit_sink`]): it reaches the sink before any of it is applied, and the
    /// verdict this returns follows it there, whatever it is (ignored late, stale or for a
    /// superseded venue id, or routed to no order of ours). The consumer calls this in the
    /// order it receives the events, so the sink holds them in receive order; one that has the
    /// event's receive time calls [`Self::apply_update_at`], which records it as the order's
    /// acknowledgement time.
    pub fn apply_update(&mut self, u: &OrderUpdate, key: OrderKey) -> Routed {
        let seq = self.audit.received(u, key);
        let routed = self.route_update(u, key);
        self.shown_by_update(u);
        // The consumer's tag and removal reason of the order it went to (0098).
        let rec = match &routed {
            Routed::Ours(cid, _) => self.orders.get(cid),
            _ => None,
        };
        let (tag, removal) = (
            rec.and_then(OrderRecord::tag),
            rec.and_then(OrderRecord::removal),
        );
        self.audit.verdict(seq, &routed, tag, removal);
        routed
    }

    /// [`Self::apply_update`] of an event received at `now`, on the shard's monotonic clock:
    /// applied to our order (not ignored), it records `now` as when the order's placement was
    /// acknowledged unless a time is already ([`OrderRecord::acked_at`]), which the execution
    /// planner measures a venue's risk-reject window from (decision 0156 item 5). A consumer
    /// with the event's receive time applies it this way.
    pub fn apply_update_at(&mut self, u: &OrderUpdate, key: OrderKey, now: MonoNs) -> Routed {
        let routed = self.apply_update(u, key);
        if let Routed::Ours(cid, Applied::Advanced | Applied::Amended) = &routed
            && let Some(rec) = self.orders.get_mut(cid)
        {
            rec.note_acked(now);
        }
        routed
    }

    /// Sets the consumer's audit sink, handing back the one it replaces (decision 0005, I8):
    /// from now on every raw order event [`Registry::apply_update`] receives is handed to it,
    /// in receive order and before any of it is applied, as an
    /// [`AuditEntry::Received`](crate::AuditEntry::Received), followed by its
    /// [`AuditEntry::Verdict`](crate::AuditEntry::Verdict) before the next event is received.
    /// Entries are numbered by every event the registry received, the ones before a sink was
    /// set included, so a sink set late sees how many it missed. Writing them to the
    /// consumer's `order_audit` table and backfilling gaps from the journal are the
    /// consumer's (decision 0001). A registry with no sink applies events the same way.
    pub fn set_audit_sink(&mut self, sink: Box<dyn AuditSink>) -> Option<Box<dyn AuditSink>> {
        self.audit.set(sink)
    }

    /// [`Registry::apply_update`]'s routing and application, after its receipt is audited.
    fn route_update(&mut self, u: &OrderUpdate, key: OrderKey) -> Routed {
        self.reap_dropped();
        let cid = match u.cid {
            Some(CidMatch::Foreign(ns)) => {
                self.foreign.update(u);
                return Routed::Foreign(ns);
            }
            Some(CidMatch::Unparseable) => {
                self.foreign.update(u);
                return Routed::NotCanonical;
            }
            Some(CidMatch::Ours(cid)) if self.orders.contains_key(&cid) => cid,
            Some(CidMatch::Ours(_)) | None => match u.vid.as_ref().and_then(|v| self.cid_of(v)) {
                Some(cid) => cid,
                None => {
                    match u.cid {
                        // Ours, not held: a live sighting an untrustworthy snapshot's orphan
                        // needs (0005's I7).
                        Some(CidMatch::Ours(cid)) => self.orphans.seen_event(cid, &u.state),
                        _ => self.foreign.update(u),
                    }
                    return Routed::Untracked;
                }
            },
        };
        let applied = self.with_record(cid, |rec| rec.apply_update(u, key));
        Routed::Ours(cid, applied)
    }

    /// What `u`, already routed, shows of an order not ours resting (decision 0158 items 1, 4
    /// and 6).
    fn shown_by_update(&mut self, u: &OrderUpdate) {
        let live = u.vid.as_ref().is_some_and(|v| self.held_live(v));
        let not_ours = !matches!(u.cid, Some(CidMatch::Ours(_)));
        let terminal = !matches!(
            u.state,
            VenueOrderState::Open | VenueOrderState::Amended { .. }
        );
        let moves = terminal || matches!(u.state, VenueOrderState::Amended { new_vid: Some(_) });
        if not_ours && !live {
            self.not_ours_update(u);
        } else if moves
            && u.vid
                .as_ref()
                .is_some_and(|v| self.foreign.has_sighting(u.inst, v))
        {
            // An end or a move of an order shown resting, under our client id: one of an order
            // ended Lost or never sent, or one the registry does not hold (item 4).
            self.not_ours_update(u);
        } else if terminal && !live {
            // An end under a venue id no order of ours holds live: kept as ended (item 6).
            self.foreign.ended(u.inst, u.vid.as_ref());
        }
    }

    /// An order event of an order not ours (decision 0158 item 1): open or amended in place, it
    /// is shown resting, stamped again; amended under a new id, it moves there unless an order of
    /// ours not ended Lost or never sent holds that id or its old id is kept as ended (item 6);
    /// ended, it is shown gone.
    fn not_ours_update(&mut self, u: &OrderUpdate) {
        match &u.state {
            VenueOrderState::Open | VenueOrderState::Amended { new_vid: None } => {
                self.foreign.shown(u.inst, u.vid.as_ref());
            }
            VenueOrderState::Amended { new_vid: Some(new) } => {
                // An amend of an order kept as ended shows nothing resting, under either id
                // (item 6).
                let kept_ended = u
                    .vid
                    .as_ref()
                    .is_some_and(|v| self.foreign.kept_ended(u.inst, v));
                self.foreign.ended(u.inst, u.vid.as_ref());
                if !kept_ended && !self.held_live(new) {
                    self.foreign.shown(u.inst, Some(new));
                }
            }
            VenueOrderState::Filled
            | VenueOrderState::Canceled(_)
            | VenueOrderState::Rejected(_)
            | VenueOrderState::Expired => self.foreign.ended(u.inst, u.vid.as_ref()),
        }
    }

    /// Seeds the position on `inst` by hand, from which the fills the ledger accepts then all
    /// move it: a resync seeds a market from its snapshot instead ([`Registry::resync`]), and
    /// places the fills that straddle it. Until a market is seeded its position is unknown and
    /// the pre-trade caps admit no place or amend on it ([`CapRefusal::PositionUnknown`]).
    /// Refused once the market is seeded, and once a fill moved its inventory before it was
    /// seeded: only a resync's snapshot can place such a fill, so the market stays unknown.
    ///
    /// For tests, fixtures, an owner-assisted testnet run and an owner-supervised probe run's
    /// flat seed only: a hand seed is never a way around the rule that nothing is sent after a
    /// restart until the first trustworthy resync (decision 0055's Consequences, Reviewer B's
    /// RB80-10 on PR #80). Enforced at arming: Start,
    /// Flatten and Wind-down refuse a market seeded by hand ([`ArmRefusal::SeededByHand`])
    /// unless the registry was built for a declared testnet run ([`Registry::for_testnet_run`],
    /// decision 0067), or the seed is flat on the one market a declared probe run names
    /// ([`Registry::for_cod_probe`], decision 0140 item 6), so nothing is placed or amended on
    /// it. On that market, under a place stages' declaration
    /// ([`CodProbeRun::owner_supervised_places`]), Start also refuses while a fill has moved the
    /// position off the flat seed, while Flatten and Wind-down still reach Exit (decision 0148
    /// item 3).
    ///
    /// [`ArmRefusal::SeededByHand`]: crate::ArmRefusal::SeededByHand
    pub fn seed_position(&mut self, inst: InstrumentId, pos: SignedLots) -> Result<(), OmsError> {
        self.reap_dropped();
        match self.markets.get(&inst) {
            Some(MarketState::Seeded(_) | MarketState::Unsettled) => {
                return Err(OmsError::PositionSeeded(inst));
            }
            Some(MarketState::Unseeded(_)) => return Err(OmsError::PositionMoved(inst)),
            None => {}
        }
        self.set_inventory(inst, pos);
        self.markets
            .insert(inst, MarketState::Seeded(Seed::by_hand(pos)));
        Ok(())
    }

    /// Whether the position on `inst` is known ([`Registry::position`]).
    pub fn position_known(&self, inst: InstrumentId) -> bool {
        self.position(inst).is_some()
    }

    /// The inventory on `inst`: the position seeded from the venue, moved by the accepted
    /// fills the seed does not hold; positive is long. Before the market is seeded, the sum of
    /// the fills accepted so far, which is not the position ([`Registry::position`]).
    pub fn inventory(&self, inst: InstrumentId) -> SignedLots {
        self.inventory.get(&inst).copied().unwrap_or(SignedLots(0))
    }

    /// Applies a fill the [`FillLedger`](crate::FillLedger) accepted, consuming it, so each
    /// accepted fill is applied once: the only path by which the inventory and an order's fill
    /// sum move (decision 0005, I3).
    ///
    /// Routed first by its origin. A change the venue made itself (a liquidation, a transfer, a
    /// settlement or a block trade; decision 0120) moves the inventory only, on no order, even
    /// one its venue id names: it indexes no venue id, puts nothing in view, and is reported by
    /// its kind ([`FillRouted::Venue`]), placed against the market's seed by its arrival and
    /// time alone ([`Registry::resync`]). An order's execution is routed as
    /// [`Registry::apply_update`] routes an order update. A fill of our order counts
    /// on it ([`FillApplied`]), moves the inventory and indexes the venue id it names; one under our namespace's client id
    /// for no order the registry holds moves the inventory only; another namespace's, a
    /// non-canonical or an unattributed one, one whose client id and venue id name different
    /// orders, or one whose instrument or side is not its order's, moves nothing and is
    /// flagged; the first three put their order in view ([`Registry::foreign_in_view`]). Only
    /// the origin the codec declares exempts a fill naming no client id from that flag, never
    /// the absence of one (decision 0005, I4). None
    /// of this depends on the market's state: a fill in Killed or Cancel-only counts as in
    /// any other (decision 0012). The ledger records
    /// only a fill that counted, once it is applied: a flagged fill is not kept, so it never
    /// moves the retention horizon, and delivered again it is routed again (an unattributed
    /// fill reaches its order once the registry knows the order's venue id). Refused, counting
    /// nothing and leaving the ledger as it was, when the order's fill sum or the inventory
    /// would overflow, or when the fill comes from another ledger than the first one the
    /// registry took a fill from.
    ///
    /// A fill under the client id of an order this registry built and a retention pass forgot
    /// (within its namespace's built span) is placed against its market's seed as its held
    /// record's fill would be, and records no live sighting; it is reported
    /// [`FillRouted::OursUntracked`] when it moves the inventory (decision 0157 item 6). It is
    /// not checked against the order's instrument and side, which are gone, and the cumulative
    /// fill it reports is not kept.
    pub fn apply_fill(&mut self, accepted: AcceptedFill<'_, '_>) -> Result<FillRouted, OmsError> {
        self.reap_dropped();
        let ledger = accepted.ledger_id();
        if self.ledger.is_some_and(|ours| ours != ledger) {
            return Err(OmsError::OtherLedger);
        }
        self.ledger = Some(ledger);
        let fill = accepted.fill();
        let named = match fill.origin {
            FillOrigin::Venue { kind, .. } => return self.apply_venue_fill(accepted, kind),
            FillOrigin::Order { cid, .. } => cid,
        };
        let by_vid = fill.vid().and_then(|v| self.cid_of(v));
        let (cid, ours) = match named {
            Some(CidMatch::Foreign(ns)) => {
                self.foreign.open(fill.inst, fill.vid());
                return Ok(FillRouted::Foreign(ns));
            }
            Some(CidMatch::Unparseable) => {
                self.foreign.open(fill.inst, fill.vid());
                return Ok(FillRouted::NotCanonical);
            }
            Some(CidMatch::Ours(cid)) => match by_vid {
                Some(other) if other != cid => {
                    return Ok(FillRouted::Conflicting { cid, by_vid: other });
                }
                _ if self.orders.contains_key(&cid) => (Some(cid), cid),
                _ => (None, cid),
            },
            None => match by_vid {
                Some(cid) => (Some(cid), cid),
                None => {
                    self.foreign.open(fill.inst, fill.vid());
                    return Ok(FillRouted::Unattributed);
                }
            },
        };
        if let Some(cid) = cid {
            let placed = self.orders[&cid].placed();
            if placed.inst != fill.inst || placed.side != fill.side {
                return Ok(FillRouted::Disagrees(cid));
            }
        }
        let placed = Placed::of(
            ours,
            fill.vid().cloned(),
            fill.qty,
            fill.cum_after(),
            accepted.time(),
            accepted.arrived(),
        );
        // An order this registry built and forgot was held: its fill is placed as its record's
        // would be (decision 0157 item 6).
        let forgot = cid.is_none() && self.forgot_here(ours);
        let placement = self.placement(fill.inst, cid.is_some() || forgot, &placed);
        let overflow = OmsError::FillOverflow(fill.inst);
        let signed = SignedLots::of(fill.side, fill.qty);
        let inventory = match placement {
            Placement::InSnapshot { .. } => self.inventory(fill.inst),
            Placement::After | Placement::Unsettled => self
                .inventory(fill.inst)
                .checked_add(signed)
                .ok_or(overflow.clone())?,
        };
        let cum = match cid {
            Some(cid) if placement == (Placement::InSnapshot { shown: true }) => {
                Some(self.orders[&cid].cum_fills())
            }
            Some(cid) => Some(self.orders[&cid].cum_fills_with(fill.qty).ok_or(overflow)?),
            None => None,
        };
        accepted.commit();
        self.set_inventory(fill.inst, inventory);
        if cid.is_none() && matches!(placement, Placement::InSnapshot { .. }) {
            // Counted on the inventory if a later snapshot shows its order open (0108).
            self.untracked_in_snapshot(fill.inst, &placed, signed);
        }
        self.fill_counted(
            fill.inst,
            fill.key(),
            Placing::Order(placed),
            signed,
            placement,
        );
        let routed = match (cid, cum) {
            (Some(cid), Some(cum)) => {
                let applied =
                    self.with_record(cid, |rec| rec.apply_fill(fill.vid(), fill.cum_after(), cum));
                // The fill's venue id names this order even when the record knows it by
                // another (an amend's new id, before the Amended update), so a later update
                // naming only that id still reaches it.
                if let Some(v) = fill.vid() {
                    self.index_vid(cid, v);
                }
                FillRouted::Ours(cid, applied)
            }
            _ => {
                // A live sighting an untrustworthy snapshot's orphan needs (0005's I7), unless
                // the registry built and forgot the order (decision 0157 item 6).
                if !forgot {
                    self.orphans.seen_fill(ours);
                }
                FillRouted::OursUntracked(ours)
            }
        };
        Ok(match placement {
            Placement::After => routed,
            Placement::InSnapshot { .. } => FillRouted::InSnapshot(ours),
            Placement::Unsettled => FillRouted::Unsettled(ours),
        })
    }

    /// Applies `accepted`, a change the venue made itself of `kind` (decision 0120), through
    /// the fill path every fill takes: the inventory moves by its signed size unless the
    /// market's seed holds it ([`Registry::venue_placement`]), the ledger records it, and the
    /// market's position revision advances when the inventory moved. It counts on no order,
    /// even one its venue id names, so no order's fill count, lattice or venue ids move, it
    /// puts nothing in view and it is no orphan's sighting. Refused, nothing counted or
    /// recorded, when the inventory would overflow.
    fn apply_venue_fill(
        &mut self,
        accepted: AcceptedFill<'_, '_>,
        kind: VenueFillKind,
    ) -> Result<FillRouted, OmsError> {
        let fill = accepted.fill();
        let placed = VenuePlaced::of(accepted.time(), accepted.arrived());
        let placement = self.venue_placement(fill.inst, &placed);
        let signed = SignedLots::of(fill.side, fill.qty);
        let in_snapshot = matches!(placement, Placement::InSnapshot { .. });
        let inventory = if in_snapshot {
            self.inventory(fill.inst)
        } else {
            self.inventory(fill.inst)
                .checked_add(signed)
                .ok_or(OmsError::FillOverflow(fill.inst))?
        };
        accepted.commit();
        self.set_inventory(fill.inst, inventory);
        self.fill_counted(
            fill.inst,
            fill.key(),
            Placing::Venue(placed),
            signed,
            placement,
        );
        Ok(FillRouted::Venue { kind, in_snapshot })
    }

    /// Applies the outcome of one command item to the order `cid` it was sent for
    /// ([`OrderRecord::on_outcome`]): `item` is the item as the reply names it. Refused when
    /// no order is registered under `cid`, or when the item names another client id.
    ///
    /// Refused for a placement whose place was built and whose command is still held, never
    /// authorized ([`OmsError::NotIssued`]): nothing of it was sent, since only an
    /// authorization reaches a gateway (0045), so no outcome of it applies. Not sent or
    /// refused, it changes nothing: ending the order by client id would free what it counts
    /// while its command could still be authorized, so such a place is withdrawn with its
    /// command ([`Registry::place_not_submitted`], or by dropping it; decision 0082). Accepted
    /// or unknown, which say the venue may hold an order never authorized, it voids the
    /// command, so it is never sent on top of what the report claims: the order ends not sent
    /// ([`NotSentReason::StaleAuthorization`]), freeing what it counts, and its command, or
    /// its batch's, is refused at authorization ([`IssueRefusal::Released`]; decision 0084).
    ///
    /// For a client id within the span of the orders a retention pass forgot, which the
    /// registry no longer holds, it changes nothing ([`OutcomeApplied::Unchanged`], as for a
    /// terminal record; decision 0157 item 6).
    pub fn on_outcome(
        &mut self,
        cid: ClientOrderId,
        op: OrderOp,
        item: &ItemRef,
        outcome: &SubmitOutcome,
        now: MonoNs,
    ) -> Result<OutcomeApplied, OmsError> {
        self.reap_dropped();
        if let Some(named) = item.cid
            && named != cid
        {
            return Err(OmsError::ItemNamesAnother { cid, item: named });
        }
        if self.forgot_any(cid) {
            return Ok(OutcomeApplied::Unchanged);
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        if op == OrderOp::Place && rec.unissued() {
            match outcome {
                SubmitOutcome::NotSent(_) | SubmitOutcome::Rejected(_) => {}
                SubmitOutcome::Accepted { .. } | SubmitOutcome::Unknown => {
                    rec.withdraw_place(NotSentReason::StaleAuthorization);
                }
            }
            return Err(OmsError::NotIssued(cid));
        }
        let applied = self.with_record(cid, |rec| {
            rec.on_outcome(op, item.vid.as_ref(), outcome, now)
        });
        if ladder::is_lost(self.orders[&cid].state())
            && applied == OutcomeApplied::TombstoneResolved
        {
            self.lost += 1;
        }
        Ok(applied)
    }

    /// Records the nonce the placement of `cid` was sent with (from its encode receipt), for
    /// venues that cancel by it. The same nonce again changes nothing; another is refused. For
    /// a client id within the span of the orders a retention pass forgot, nothing is recorded
    /// and nothing refused (decision 0157 item 6).
    pub fn placement_nonce_used(&mut self, cid: ClientOrderId, nonce: u64) -> Result<(), OmsError> {
        self.reap_dropped();
        if self.forgot_any(cid) {
            return Ok(());
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        match rec.placement_nonce() {
            Some(known) if known != nonce => Err(OmsError::NonceRecorded(cid)),
            _ => {
                rec.set_placement_nonce(nonce);
                Ok(())
            }
        }
    }

    /// Records the amend of `cid` to `px` and `qty` sent at `now` under `rpc`
    /// ([`OrderRecord::amend_sent`]): false once the order is terminal, and for a client id
    /// within the span of the orders a retention pass forgot (decision 0157 item 6). Whatever
    /// the order's state, its record then owes the request's outcome, which a retention pass
    /// keeps it for (item 3d).
    pub fn amend_sent(
        &mut self,
        cid: ClientOrderId,
        px: Ticks,
        qty: Lots,
        rpc: RpcId,
        now: MonoNs,
    ) -> Result<bool, OmsError> {
        self.reap_dropped();
        if self.forgot_any(cid) {
            return Ok(false);
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        rec.owe(rpc);
        Ok(rec.amend_sent(px, qty, rpc, now))
    }

    /// Releases the reservation of an amend [`Live::amend`] built and never handed to a
    /// gateway, consuming its command, so it can no longer be submitted: it no longer counts
    /// as resting, and the order may be amended again. False, the command dropped all the same,
    /// when it is not an amend, or not the one its order has built and not yet reported sent.
    /// An amend a gateway took is reported with [`Registry::amend_sent`] instead, under the
    /// request the gateway gave it, and its outcome resolves it, a not-sent one included.
    ///
    /// Only this registry's amend releases anything: its build token names the registry with
    /// the order and the build's number, so another registry's amend of an order under the
    /// same client id, at the same build number, releases nothing here (decision 0082).
    pub fn amend_not_submitted(&mut self, cmd: PermittedCommand) -> bool {
        self.reap_dropped();
        if cmd.origin() != self.instance {
            return false;
        }
        cmd.built().is_some_and(|(cid, build)| {
            self.orders
                .get_mut(&cid)
                .is_some_and(|rec| rec.withdraw_built(build))
        })
    }

    /// Withdraws a place or a batch of places this registry built and that was never handed
    /// to a gateway, consuming its command, so it can no longer be authorized: each of its
    /// orders whose command was still held ends not sent for `reason`
    /// ([`TerminalKind::NotSent`](crate::TerminalKind::NotSent)) and no longer counts. True
    /// when one did; false, the command dropped all the same, when it is not a place or a batch
    /// this registry built, or none of its orders still held its command. A place a gateway
    /// took, its command spent by the authorization, is reported with
    /// [`Registry::on_outcome`] instead (decision 0082).
    pub fn place_not_submitted(
        &mut self,
        mut cmd: PermittedCommand,
        reason: NotSentReason,
    ) -> bool {
        self.reap_dropped();
        if cmd.origin() != self.instance {
            return false;
        }
        cmd.spend_hold();
        let cids = places_of(cmd.command());
        let mut any = false;
        for cid in cids {
            if let Some(rec) = self.orders.get_mut(&cid) {
                any |= rec.withdraw_place(reason);
            }
        }
        any
    }

    /// Judges `cmd`, a command this registry built, again as it is authorized (decision
    /// 0082): a place or a batch item must still hold its command, and an amend must still be
    /// the build its order holds ([`IssueRefusal::Released`]); then, on each side the
    /// command's orders take, the position and our other orders on the side as they are now,
    /// with what the command's orders may add and have resting as their records count them
    /// now, must stay within both caps ([`IssueRefusal::Capped`]), and, while an orphan
    /// cooldown suppresses the market's adding side, reduce the known, non-zero position
    /// within its size as at build ([`IssueRefusal::OrphanCooldown`]; decision 0108, Reviewer
    /// B's RB840-2 on PR #171), and, while an order not ours is shown resting on the market,
    /// pass 0158's refusal as at build ([`IssueRefusal::NotOursResting`]). Cancels and
    /// cancel-alls pass, as they pass at build.
    ///
    /// Admitted, it says whether 0158's refusal would refuse the place, batch or amend if an
    /// order not ours came to be shown resting on its market (decision 0158 item 7); false for
    /// a cancel or a cancel-all.
    pub(crate) fn rejudge(&self, cmd: &PermittedCommand) -> Result<bool, IssueRefusal> {
        let cids = match (cmd.command(), cmd.built()) {
            (VenueCommand::Amend(_), Some((cid, build))) => {
                if !self.orders.get(&cid).is_some_and(|r| r.holds_build(build)) {
                    return Err(IssueRefusal::Released(cid));
                }
                vec![cid]
            }
            (VenueCommand::Place(_) | VenueCommand::PlaceBatch(_), _) => {
                let cids = places_of(cmd.command());
                if let Some(&cid) = cids
                    .iter()
                    .find(|c| !self.orders.get(c).is_some_and(OrderRecord::unissued))
                {
                    return Err(IssueRefusal::Released(cid));
                }
                cids
            }
            _ => return Ok(false),
        };
        let mut beside = true;
        for side in [Side::Buy, Side::Sell] {
            let ours: Vec<&OrderRecord> = cids
                .iter()
                .map(|c| &self.orders[c])
                .filter(|r| r.placed().side == side)
                .collect();
            let Some(first) = ours.first() else {
                continue;
            };
            // A sum past a lot count is judged as the largest one, which no cap admits.
            let sum = |each: fn(&OrderRecord) -> Lots| {
                ours.iter()
                    .try_fold(Lots::ZERO, |sum, r| sum.checked_add(each(r)))
                    .unwrap_or(Lots::new(i64::MAX).expect("non-negative"))
            };
            let adds = Adds {
                exposure: sum(OrderRecord::exposure),
                resting: sum(OrderRecord::resting),
            };
            let inst = first.placed().inst;
            let exposure = self.exposure(inst, side, &cids);
            // The venue's reduce-only exemption holds for the side only when every order of
            // the command on it carries the flag (decision 0112), for 0158's refusal too.
            let flagged = ours.iter().all(|r| r.placed().reduce_only);
            if self.orphan_suppressed(&exposure, adds.exposure) {
                return Err(IssueRefusal::OrphanCooldown { inst, side });
            }
            let admitted = exposure.admit_beside_not_ours(adds.exposure, flagged);
            if !admitted && self.foreign.resting_on(inst) {
                return Err(IssueRefusal::NotOursResting { inst, side });
            }
            beside &= admitted;
            exposure
                .admit(adds, flagged)
                .map_err(IssueRefusal::Capped)?;
        }
        Ok(!beside)
    }

    /// Releases what `cmd`, a command this registry built and refused at authorization,
    /// reserved, as it is never sent: each place or batch item still holding its command ends
    /// not sent ([`NotSentReason::StaleAuthorization`]); an amend still the build its order
    /// holds is withdrawn.
    pub(crate) fn release(&mut self, cmd: &PermittedCommand) {
        if let (VenueCommand::Amend(_), Some((cid, build))) = (cmd.command(), cmd.built()) {
            if let Some(rec) = self.orders.get_mut(&cid) {
                rec.withdraw_built(build);
            }
            return;
        }
        for cid in places_of(cmd.command()) {
            if let Some(rec) = self.orders.get_mut(&cid) {
                rec.withdraw_place(NotSentReason::StaleAuthorization);
            }
        }
    }

    /// Records the authorization issued for `cmd` for `acct`: the registry is bound to `acct`
    /// from now on, and each place or batch item's command is spent, so its outcomes apply.
    pub(crate) fn issued(&mut self, acct: AccountKey, cmd: &PermittedCommand) {
        self.account = Some(acct);
        for cid in places_of(cmd.command()) {
            if let Some(rec) = self.orders.get_mut(&cid) {
                rec.set_unissued(false);
                // An outcome of its place is owed from now on (decision 0157 item 3d).
                rec.set_place_owed();
            }
        }
    }

    /// Records the cancel of `cid` sent at `now` under `rpc` ([`OrderRecord::cancel_sent`]):
    /// false once the order is terminal, and for a client id within the span of the orders a
    /// retention pass forgot (decision 0157 item 6). Whatever the order's state, its record then
    /// owes the request's outcome, which a retention pass keeps it for (item 3d).
    pub fn cancel_sent(
        &mut self,
        cid: ClientOrderId,
        rpc: RpcId,
        now: MonoNs,
    ) -> Result<bool, OmsError> {
        self.reap_dropped();
        if self.forgot_any(cid) {
            return Ok(false);
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        rec.owe(rpc);
        Ok(rec.cancel_sent(rpc, now))
    }

    /// The permit to amend our order `cid`: it rests (Open or PartiallyFilled) with no command
    /// in flight, no amend built and not yet reported sent, and no cancel waiting for its
    /// acknowledgement. It holds the registry mutably, so nothing changes the orders the
    /// amend is judged against until it is built.
    pub fn live(&mut self, cid: ClientOrderId) -> Result<Live<'_>, PermitRefusal> {
        self.reap_dropped();
        let placed = self
            .orders
            .get(&cid)
            .ok_or(PermitRefusal::UnknownCid(cid))?
            .placed();
        let exposure = self.exposure(placed.inst, placed.side, &[cid]);
        let state = self.entries.admits(placed.inst);
        let suppressed = self.orphans.cooldown(placed.inst).is_some();
        let held = self.foreign.resting_on(placed.inst);
        let guard = self.state_guard(placed.inst);
        let origin = self.instance;
        let rec = self
            .orders
            .get_mut(&cid)
            .expect("the order was found above");
        Live::check(rec, origin, state, (suppressed, held), guard, exposure)
    }

    /// The permit to cancel our order `cid`: it is not terminal (PendingNew, Unknown and an
    /// order with a command in flight included).
    pub fn cancellable(&mut self, cid: ClientOrderId) -> Result<Cancellable<'_>, PermitRefusal> {
        self.reap_dropped();
        let origin = self.instance;
        let rec = self
            .orders
            .get_mut(&cid)
            .ok_or(PermitRefusal::UnknownCid(cid))?;
        Cancellable::check(rec, origin)
    }

    /// The permit to cancel an order the venue shows (an update, a fill or a snapshot), named
    /// by the client id the venue echoed (`None` when it echoes none) and its venue id. Another
    /// namespace's or a non-canonical client id gets none (decision 0005, I4); nor does an
    /// order the registry does not hold (an orphan, which only I7's resync cancels), nor one
    /// whose client id and venue id name different orders of ours, nor one shown under a venue
    /// id its record has not learnt (the event showing it is applied first). Our registered
    /// client id, or with none echoed a venue id our order had, names the order.
    pub fn cancellable_seen(
        &mut self,
        cid: Option<CidMatch>,
        vid: Option<&VenueOrderId>,
    ) -> Result<Cancellable<'_>, PermitRefusal> {
        self.reap_dropped();
        let cid = match cid {
            Some(CidMatch::Foreign(ns)) => return Err(PermitRefusal::Foreign(ns)),
            Some(CidMatch::Unparseable) => return Err(PermitRefusal::NotCanonical),
            Some(CidMatch::Ours(cid)) if self.orders.contains_key(&cid) => {
                match vid.and_then(|v| self.cid_of(v)) {
                    Some(by_vid) if by_vid != cid => {
                        return Err(PermitRefusal::Conflicting { cid, by_vid });
                    }
                    None if vid.is_some() => return Err(PermitRefusal::Unlearned(cid)),
                    _ => cid,
                }
            }
            Some(CidMatch::Ours(_)) => return Err(PermitRefusal::Untracked),
            None => vid
                .and_then(|v| self.cid_of(v))
                .ok_or(PermitRefusal::Untracked)?,
        };
        self.cancellable(cid)
    }

    /// Builds the cancels of our orders `cids` (each once, in the order given), each through
    /// its [`Cancellable`] permit: an item whose reference the venue's batch cancel declares
    /// (`OrderCaps::batch_cancel`) goes in a cancel-many of its market, at most `max_items`
    /// apiece; an item with only a reference the batch does not declare goes as a single
    /// cancel (on a venue whose batch cancel takes venue ids only, a client-id cancel carrying
    /// its market); one with no usable reference yet waits for its acknowledgement
    /// ([`CancelChoice::AwaitAck`](crate::CancelChoice::AwaitAck)); one with no permit is
    /// refused. Whether an item waits is what [`Registry::cancel_can_name`] answers before.
    pub fn cancel_many(&mut self, cids: &[ClientOrderId], caps: &OrderCaps) -> CancelPlan {
        self.reap_dropped();
        let batch = permit::usable_batch(caps);
        let mut plan = CancelPlan::default();
        let mut items = Vec::new();
        let mut singles = Vec::new();
        let mut seen = HashSet::new();
        for &cid in cids {
            if !seen.insert(cid) {
                continue;
            }
            let mut permit = match self.cancellable(cid) {
                Ok(permit) => permit,
                Err(refusal) => {
                    plan.refused.push((cid, refusal));
                    continue;
                }
            };
            match permit.choose(caps) {
                Some(CancelForm::Item(item)) => items.push((item, permit.order().handle())),
                Some(CancelForm::Single(cancel)) => singles.push(permit.single(cancel)),
                None => plan.awaiting_ack.push(cid),
            }
        }
        if let Some(b) = batch {
            plan.commands = permit::batches(items, b.max_items, self.instance);
        }
        plan.commands.extend(singles);
        plan
    }

    /// Whether a cancel of our order `cid` built now under `caps` could name it, as
    /// [`Registry::cancel_many`] would build it (decision 0172 item 2): as an item of the venue's
    /// cancel-many, where it declares one with room for an item, or as a single cancel. False for
    /// an order the registry does not hold or that is terminal. It marks nothing, where
    /// `cancel_many` marks an order no reference can name yet as waiting for its acknowledgement
    /// ([`OrderRecord::cancel_awaits_ack`]).
    pub fn cancel_can_name(&self, cid: ClientOrderId, caps: &OrderCaps) -> bool {
        self.orders.get(&cid).is_some_and(|rec| {
            !rec.state().is_terminal() && permit::choose_cancel(rec, caps).is_some()
        })
    }

    /// Our orders whose cancel waited for their acknowledgement and can now be built: a
    /// reference the venue's single cancel names is usable. Asked after every event, a
    /// deferred cancel is due the moment the acknowledgement lands; in client id order.
    pub fn cancels_due(&self, caps: &OrderCaps) -> Vec<ClientOrderId> {
        let mut due: Vec<ClientOrderId> = self
            .orders
            .values()
            .filter(|rec| {
                rec.cancel_awaits_ack() && permit::cancel_of(rec, caps, caps.cancel_refs).is_some()
            })
            .map(OrderRecord::cid)
            .collect();
        due.sort();
        due
    }

    /// Releases what the commands this registry built and the authorizations it issued handed
    /// back when they were dropped holding it (decisions 0084, 0152): ends not sent
    /// ([`NotSentReason::StaleAuthorization`]) each order whose place or batch command was
    /// dropped while it still held it, neither authorized nor withdrawn, and each whose
    /// authorization was dropped before a gateway took it over while nothing was reported for
    /// it since; and withdraws each amend's build whose authorization was dropped so, while it
    /// is still the build its order holds; freeing what each counted. Every mutating
    /// call, the consuming builders included, runs it first, so a dropped command's or
    /// authorization's orders count in no build, judgement, plan or event after its drop; a read
    /// of the registry before its next mutating call still shows them held. It applies a trip
    /// of the registry's markets to Cancel-only that came since first (decision 0139).
    pub(crate) fn reap_dropped(&mut self) {
        // A trip of the registry's markets to Cancel-only first (decision 0139): whatever the
        // call does comes after it, so a Start, Flatten or Wind-down made since stands.
        self.entries.apply_trips();
        for release in self.dropped.take() {
            self.release_held(release);
        }
    }

    /// Releases what `release` names (the [`Release`] variants say how); whether anything was.
    fn release_held(&mut self, release: Release) -> bool {
        let mut any = false;
        match release {
            Release::Held(cids) => {
                for cid in cids {
                    if let Some(rec) = self.orders.get_mut(&cid) {
                        any |= rec.withdraw_place(NotSentReason::StaleAuthorization);
                    }
                }
            }
            Release::Issued(cids) => {
                for cid in cids {
                    if let Some(rec) = self.orders.get_mut(&cid) {
                        any |= rec.withdraw_unsent(NotSentReason::StaleAuthorization);
                    }
                }
            }
            Release::Amend(cid, build) => {
                if let Some(rec) = self.orders.get_mut(&cid) {
                    any = rec.withdraw_built(build);
                }
            }
        }
        any
    }

    /// Releases at once what `auth`, an authorization this registry issued and no gateway took
    /// over, reserved, consuming it, so it can no longer be submitted (decision 0152): each
    /// order of a place or a batch that nothing was reported for since ends not sent
    /// ([`NotSentReason::StaleAuthorization`]) and no longer counts, and an amend's build, while
    /// it is still the one its order holds, is withdrawn, so the order may be amended again.
    /// True when anything was released; false for a cancel, a cancel-many or an instrument
    /// cancel-all, which reserve nothing, and for one whose orders or build were released
    /// already. Another registry's authorization releases nothing here and is dropped, handing
    /// what it holds back to its own registry. What the shard host hands back unsubmitted, or
    /// a consumer decides not to submit, is withdrawn this way; dropping it releases the same
    /// at the registry's next mutating call.
    pub fn withdraw(&mut self, auth: crate::Authorization) -> bool {
        self.reap_dropped();
        if auth.origin() != self.instance {
            return false;
        }
        auth.into_release()
            .is_some_and(|release| self.release_held(release))
    }

    /// Runs `change` on the registered order `cid`, then indexes every venue id it has; unless
    /// it ended Lost or never sent, no order not ours is shown resting under any of them from
    /// then on (decision 0158 item 4).
    pub(crate) fn with_record<R>(
        &mut self,
        cid: ClientOrderId,
        change: impl FnOnce(&mut OrderRecord) -> R,
    ) -> R {
        let rec = self
            .orders
            .get_mut(&cid)
            .expect("the caller checked the order is registered");
        let out = change(rec);
        for vid in rec.known_vids() {
            self.by_vid.entry(vid.clone()).or_insert(cid);
        }
        // Defensive: no `change` today gives a record ended Lost or never sent a venue id it did
        // not know (a terminal record absorbs every update; the fill path and a kept order's
        // query answer index one apart, under their own guard, `index_vid`), but should one, it
        // lifts nothing (item 4).
        if !counts_on_neither(rec.state()) {
            for vid in rec.known_vids() {
                self.foreign.learnt(vid);
            }
        }
        out
    }

    /// Indexes `vid` as naming the registered order `cid` from now on, unless another order of
    /// ours learnt it first, without giving the record that id: a fill's venue id, or the one a
    /// kept order's query answer names (decision 0187 item 4), even for a terminal record, so a
    /// later fill or update naming only that id reaches the order. Held as ours from then on,
    /// unless the order ended Lost or never sent (decision 0158 item 4): no order not ours rests
    /// under it.
    pub(crate) fn index_vid(&mut self, cid: ClientOrderId, vid: &VenueOrderId) {
        let held = *self.by_vid.entry(vid.clone()).or_insert(cid);
        if held == cid && !counts_on_neither(self.orders[&cid].state()) {
            self.foreign.learnt(vid);
        }
    }
}

/// Whether an order in `state` counts on neither cap though the registry holds it: ended Lost
/// or never sent (decision 0158 item 1). While an order ended Lost is kept, that holds of the
/// resting cap alone: it keeps what it may have filled unheard on its exposure, which the
/// inventory cap reads through [`OrderRecord::exposure`], until a query's answer or its fills
/// release it (decision 0187 item 6). It reads the state alone, so the rule decision 0158 sets
/// is unchanged.
fn counts_on_neither(state: OrdState) -> bool {
    matches!(
        state,
        OrdState::Terminal(TerminalKind::Lost | TerminalKind::NotSent(_))
    )
}

/// Whether a place of `qty` on `exposure`'s side (reduce-only or classified reducing when
/// `marked`; carrying the venue's reduce-only flag when `reduce_only`) is admitted by the
/// market's state, `admits`, then by both pre-trade caps.
fn judge_place(
    admits: Admits,
    exposure: &Exposure,
    qty: Lots,
    (marked, reduce_only): (bool, bool),
) -> Result<(), OmsError> {
    let adds = Adds::placing(qty);
    admits
        .judge(exposure, (marked, reduce_only), adds.exposure)
        .map_err(OmsError::State)?;
    exposure.admit(adds, reduce_only).map_err(OmsError::Capped)
}

#[cfg(test)]
impl Registry {
    /// Trips `trip` right after the next admission of a place or batch item, once.
    fn trip_after_next_admission(&mut self, trip: crate::CancelOnlyTrip) {
        self.trip_after_admission = Some(trip);
    }

    /// What [`Registry::place`] and [`Registry::place_batch`] call right after each admission.
    fn after_admission(&mut self) {
        if let Some(trip) = self.trip_after_admission.take() {
            trip.trip();
        }
    }
}

#[cfg(test)]
mod tests {
    use fbc_core::{MarketLease, NonceScope};

    use super::*;
    use crate::common::{cid, lease_dir, lots, order_caps, placement, symbol};
    use crate::{
        EntryState, Handed, LeaseKeys, Leases, MarketCapsConfig, StaleAuthorization,
        StateGeneration,
    };

    const INST: InstrumentId = InstrumentId::new(1);
    const ACCT: AccountKey = AccountKey::new(1);

    /// A registry with `INST` flat, armed and Quoting: seeded by hand in a declared testnet run,
    /// under lease names of its own whose nonces are not per account, so Start takes the
    /// market's lease alone.
    fn quoting() -> Registry {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let account = format!("registry-unit-{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let wire = symbol("SYN-1-PERP");
        let caps = OrderCaps {
            nonce_scope: NonceScope::Random,
            ..order_caps()
        };
        let keys = LeaseKeys::new("synthetic", &account, &caps).with_market(INST, wire.clone());
        let limits = MarketCapsConfig {
            inventory: Some(lots(1_000)),
            resting: Some(lots(1_000)),
        };
        let mut reg = Registry::with_caps(PreTradeCaps::new().with_market(INST, limits).unwrap())
            .with_lease_keys(keys)
            .for_testnet_run(TestnetRun::owner_assisted());
        reg.seed_position(INST, SignedLots(0)).unwrap();
        let lease = MarketLease::acquire(&lease_dir(), "synthetic", &account, &wire).unwrap();
        reg.start(INST, Leases::market(lease)).unwrap();
        assert_eq!(reg.entry(INST).state(), EntryState::Quoting);
        reg
    }

    /// Authorizes `cmd`, built while `INST` was Quoting at generation `quoting` and a trip
    /// landed right after its admission, and checks it at submit: the authorization applied the
    /// trip, which moved the market to Cancel-only and its generation past `quoting`, so the
    /// command is refused as a change of state.
    fn checked_after_trip(
        reg: &mut Registry,
        quoting: StateGeneration,
        cmd: PermittedCommand,
    ) -> Handed {
        let auth = reg.authorize(ACCT, cmd).unwrap().hand_over();
        let now = reg.entry(INST);
        assert_eq!(now.state(), EntryState::CancelOnly);
        assert_eq!(
            auth.check_at_submit(),
            Err(StaleAuthorization::StateChanged {
                market: INST,
                built: quoting,
                now: now.generation(),
            })
        );
        assert_eq!(now.generation().get(), quoting.get() + 1);
        auth
    }

    #[test]
    fn a_place_admitted_in_quoting_and_tripped_before_its_registration_is_refused_at_submit() {
        let mut reg = quoting();
        let built = reg.entry(INST).generation();
        let trip = reg.cancel_only_trip();
        reg.trip_after_next_admission(trip.clone());
        let place = reg.place(placement(cid(), 100, 1)).unwrap();
        assert_eq!(trip.trips(), 1);
        drop(checked_after_trip(&mut reg, built, place));
    }

    #[test]
    fn a_batch_with_an_item_admitted_in_quoting_and_tripped_before_its_registration_is_refused_at_submit()
     {
        let mut reg = quoting();
        let built = reg.entry(INST).generation();
        let trip = reg.cancel_only_trip();
        reg.trip_after_next_admission(trip.clone());
        let (first, second) = (placement(cid(), 100, 1), placement(cid(), 99, 1));
        let plan = reg
            .place_batch(vec![first.clone(), second.clone()])
            .unwrap();
        assert_eq!(trip.trips(), 1);
        // The second item is admitted after the trip: Cancel-only, never built.
        assert_eq!(
            plan.refused,
            vec![(second.cid, OmsError::State(StateRefusal::CancelOnly(INST)))]
        );
        let auth = checked_after_trip(&mut reg, built, plan.command.unwrap());
        assert_eq!(auth.command(), &VenueCommand::PlaceBatch(vec![first]));
    }

    /// Decisions 0111 and 0152: places merged into one batch hand nothing back, since the batch
    /// holds their orders from then on, and the batch, dropped, hands them back held. An
    /// unspent place's hold would hand its order back as issued, which the next mutating call
    /// finds still held by the batch and leaves: it shows only here, before that call.
    #[test]
    fn places_merged_into_a_batch_hand_nothing_back_and_the_batch_holds_their_orders() {
        let mut reg = quoting();
        let (first, second) = (placement(cid(), 100, 1), placement(cid(), 99, 1));
        let places = vec![
            reg.place(first.clone()).unwrap(),
            reg.place(second.clone()).unwrap(),
        ];
        let batch = reg.merge_places(places);
        assert_eq!(reg.dropped().take(), Vec::new());
        assert_eq!(
            batch.command(),
            &VenueCommand::PlaceBatch(vec![first.clone(), second.clone()])
        );
        drop(batch);
        assert_eq!(
            reg.dropped().take(),
            vec![Release::Held(vec![first.cid, second.cid])]
        );
    }
}
