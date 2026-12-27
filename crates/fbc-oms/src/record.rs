//! One order's record and the lattice it moves through (decision 0005; design §4.9 with 0014's
//! refinements).

use std::sync::Arc;
use std::time::Duration;

use fbc_core::{
    AckLevel, CancelReason, Channel, ClientOrderId, Lots, MonoNs, NewOrder, NotSentReason,
    OrderCaps, OrderKind, OrderUpdate, RejectKind, RpcId, SubmitOutcome, Ticks, Tif, VenueOrderId,
    VenueOrderSnapshot, VenueOrderState, WallNs,
};

use crate::ladder;
use crate::retain::{self, PinReason};

/// Where an order stands. The states are ranked ([`OrdState::rank`]) and a record's rank never
/// falls; a terminal state is absorbing.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum OrdState {
    /// Sent (or about to be), with no answer yet.
    PendingNew,
    /// Sent with no answer before its deadline, or not known to the venue: counted as fully
    /// resting and resolved by the Unknown ladder, never resent (decision 0005, I5).
    Unknown,
    /// Resting with nothing filled.
    Open,
    /// Resting with part of it filled.
    PartiallyFilled,
    /// Done: nothing can move it again.
    Terminal(TerminalKind),
}

impl OrdState {
    /// The state's rank: PendingNew and Unknown 0, Open 1, PartiallyFilled 2, Terminal 3.
    pub const fn rank(self) -> u8 {
        match self {
            OrdState::PendingNew | OrdState::Unknown => 0,
            OrdState::Open => 1,
            OrdState::PartiallyFilled => 2,
            OrdState::Terminal(_) => 3,
        }
    }

    /// Whether the state is terminal.
    pub const fn is_terminal(self) -> bool {
        matches!(self, OrdState::Terminal(_))
    }
}

/// How an order ended.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum TerminalKind {
    /// Filled completely.
    Filled,
    /// Cancelled, for the reason given.
    Canceled(CancelReason),
    /// Refused by the venue: the order never rested.
    Rejected(RejectKind),
    /// Expired.
    Expired,
    /// Never sent: no byte of the placement reached a socket buffer.
    NotSent(NotSentReason),
    /// Ended without our seeing how: the Unknown ladder found it absent from the configured
    /// number of trustworthy snapshots taken after it was sent and settled, or its tombstone
    /// cancel was refused because it had already ended (design §4.9). Counted
    /// ([`Registry::lost`](crate::Registry::lost)); a late fill still counts.
    Lost,
}

/// The order an update arrived in: the venue's ordering key when the venue gives one
/// ([`OrderingKey`](fbc_core::OrderingKey)), with the shard's ingest order as tiebreak. It
/// orders only non-terminal updates; a terminal update applies whatever its key.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct OrderKey {
    /// The venue's ordering key, `None` when the venue gives none.
    pub venue: Option<u64>,
    /// The shard's ingest order.
    pub ingest: u64,
}

impl OrderKey {
    /// Whether `self` is strictly older than `than`: by the venue keys when both have one, the
    /// ingest order breaking a tie; by the ingest order alone otherwise.
    pub fn is_older_than(self, than: OrderKey) -> bool {
        match (self.venue, than.venue) {
            (Some(a), Some(b)) => (a, self.ingest) < (b, than.ingest),
            _ => self.ingest < than.ingest,
        }
    }
}

/// A command in flight on a live order, until an event or outcome resolves it.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Intent {
    /// Nothing in flight.
    None,
    /// A cancel was sent.
    PendingCancel {
        /// The cancel's request.
        rpc: RpcId,
        /// When it was sent.
        since: MonoNs,
    },
    /// An amend to `px` and `qty` (the total, filled part included) was sent.
    PendingAmend {
        px: Ticks,
        qty: Lots,
        /// The amend's request.
        rpc: RpcId,
        /// When it was sent.
        since: MonoNs,
    },
}

/// What [`OrderRecord::apply_update`] did with an update.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Applied {
    /// Applied: the state may have moved.
    Advanced,
    /// An amended update applied: the price, total and venue id may have changed.
    Amended,
    /// The order is terminal; nothing moves it.
    IgnoredLate,
    /// A non-terminal update strictly older than the last one applied.
    IgnoredStale,
    /// The update names a venue id an amend replaced.
    IgnoredSupersededVid,
}

/// The kind of command an outcome answers, with the request an amend or cancel was sent under.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum OrderOp {
    Place,
    Amend(RpcId),
    Cancel(RpcId),
}

impl OrderOp {
    /// The request an amend or cancel was sent under; `None` for a placement.
    pub fn rpc(self) -> Option<RpcId> {
        match self {
            OrderOp::Place => None,
            OrderOp::Amend(rpc) | OrderOp::Cancel(rpc) => Some(rpc),
        }
    }
}

/// What [`OrderRecord::on_outcome`] did with an item's outcome. None of these is a command:
/// an outcome never makes the OMS send anything, and an Unknown order is never resent.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum OutcomeApplied {
    /// The placement was accepted: the order rests, Open (or PartiallyFilled when an update
    /// already reported a fill).
    Opened,
    /// The placement was not sent or was refused: the order is terminal.
    Ended,
    /// The placement went unanswered (or the venue does not know it): the order is Unknown.
    MovedToUnknown,
    /// The amend or cancel went unanswered, or the venue does not know the order: the order is
    /// left to the Unknown ladder ([`OrderRecord::unknown_since`]).
    AwaitingLadder,
    /// The amend or cancel was not sent or was refused: the order is as it was, nothing in
    /// flight; Filled if its fills then cover every total the venue may hold.
    IntentCleared,
    /// Nothing changed: the order is terminal, the outcome waits for an order event, or it
    /// refuses an amend or cancel that is not the command in flight (an earlier one's, late).
    Unchanged,
    /// The Unknown ladder's tombstone cancel was answered: accepted for good, the order ended
    /// Canceled; refused because the order had already ended, it ended Lost.
    TombstoneResolved,
}

/// The kind of an amend or cancel whose fate the Unknown ladder waits on
/// ([`OrderRecord::fate_unanswered`]).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
enum Fate {
    Amend,
    Cancel,
}

/// Where an order on the Unknown ladder stands (design §4.9): entered, it is queried; a query
/// that cannot be built, is not answered or finds nothing conclusive leaves it to resyncs.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum LadderStep {
    /// A query is due at the ladder's next pass.
    Query,
    /// Its query was built and is out.
    Querying,
    /// The query was inconclusive, or the venue's queries name no reference the order has:
    /// resyncs decide, a resync is asked for on every pass.
    Resync,
}

/// What a fill the ledger accepted did to its order
/// ([`Registry::apply_fill`](crate::Registry::apply_fill)).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum FillApplied {
    /// Counted; the order rests, PartiallyFilled (a PendingNew or Unknown order is promoted).
    Live,
    /// Counted, and the fills alone now cover the order's total: it is Filled.
    Completed,
    /// Counted on an order already terminal, whose state does not move.
    AfterEnd,
}

/// An amend built and not yet reported sent: its total, the build's number, and, on a venue
/// whose amend states the remaining quantity, the quantity its wire carries.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
struct Built {
    qty: Lots,
    build: u64,
    wire: Option<Lots>,
}

/// What an order that ended with no final fill count from the venue (Lost by absence, Lost by
/// a tombstone refused as already ended, or Canceled by a tombstone accepted) may have filled
/// unheard keeps on its exposure until it is released (decision 0187 items 1 to 4): as it
/// ended, the largest total the venue may have held ([`OrderRecord::ceiling`]) and the wire
/// quantities of its remaining-quantity amends not settled ([`OrderRecord::wire_sum`]), which
/// ending the order clears from its record; whether, as it ended, an amend of it was
/// unconfirmed or one confirmed had named no new venue id, so that on a venue whose amend gives
/// the order a new id its venue id may name a leg the amend retired
/// ([`OrderRecord::id_may_have_moved`], item 4), which ending the order clears too; the
/// ending's stamp, `None` until the Unknown ladder's first pass after an absence sets it; when
/// the ladder last planned a query of it, and whether that query is still to be reported sent;
/// and the request of the query of it awaited.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
struct Unheard {
    ceiling: Lots,
    wires: Lots,
    moved: bool,
    stamp: Option<MonoNs>,
    planned: Option<MonoNs>,
    unsent: bool,
    awaited: Option<RpcId>,
}

/// A record's handle (decision 0157 items 3d and 3e): every command fbc-oms builds that names
/// the order, the authorization and the handed form issued from it, and the execution planner's
/// slot holding the order carry a share of it, and while one does the retention pass keeps the
/// record ([`Registry::retain_ended`](crate::Registry::retain_ended)). A clone of the record
/// takes a fresh handle, which nothing shares, so a clone pins nothing.
#[derive(Debug)]
struct Handle(Arc<()>);

impl Clone for Handle {
    fn clone(&self) -> Handle {
        Handle(Arc::new(()))
    }
}

/// One of our orders, as the OMS knows it.
///
/// The fields are private and change only through [`apply_update`](OrderRecord::apply_update),
/// [`on_outcome`](OrderRecord::on_outcome), the sent intents and the fills the ledger accepted
/// ([`Registry::apply_fill`](crate::Registry::apply_fill)), so the lattice only moves forward.
/// A clone shares no handle with the record cloned (decision 0157).
#[derive(Clone, Debug)]
pub struct OrderRecord {
    placed: NewOrder,
    vid: Option<VenueOrderId>,
    /// Which venue id an amend replaced with which: every source is superseded.
    replaced: Vec<(VenueOrderId, VenueOrderId)>,
    /// The venue ids fills named other than the current one: the order's too.
    taught: Vec<VenueOrderId>,
    px: Option<Ticks>,
    qty: Lots,
    cum_venue: Lots,
    cum_fills: Lots,
    /// The largest total of the amends a later command replaced in flight, before anything
    /// tied a confirmation to them: any of them may rest at the venue.
    unsettled: Option<Lots>,
    /// The wire quantities of the remaining-quantity amends ([`AmendQty::Remaining`](fbc_core::AmendQty::Remaining)) a later
    /// command replaced in flight, before anything tied a confirmation to them: the venue may
    /// rest any of them on top of fills it took before applying it (FBC-w5n, decision 0064).
    unsettled_wires: Vec<Lots>,
    /// The amend built ([`Live::amend`](crate::Live::amend)) and not yet reported sent:
    /// counted as resting from when it is built, so a later check sees it.
    built: Option<Built>,
    /// How many amends were built for the order: the next build's number.
    builds: u64,
    /// Its place was built ([`Registry::place`](crate::Registry::place),
    /// [`Registry::place_batch`](crate::Registry::place_batch)) and its command is held: no
    /// authorization was issued for it and it was not withdrawn. Until then nothing was sent,
    /// so no outcome naming it by client id ends it; only its command does (decision 0082).
    unissued: bool,
    /// The latest venue ordering key applied when an amend was replaced in flight, or since
    /// while a command was in flight: only a total stated under a later key, with no command
    /// in flight, settles `unsettled`.
    unsettled_bar: Option<u64>,
    state: OrdState,
    intent: Intent,
    /// The wire quantity of the amend in flight when it states the remaining quantity
    /// ([`AmendQty::Remaining`](fbc_core::AmendQty::Remaining)); `None` for an amend stating the total, or no amend.
    intent_wire: Option<Lots>,
    /// The command in flight's fate is answered though it stays in flight (a cancel or amend
    /// the venue does not know, an amend accepted for good): replaced, it is not awaited
    /// (Codex r4228627001 on PR #146).
    intent_answered: bool,
    /// The largest cumulative fill an amended update applied to the record stated: a later
    /// delivery of one of them (a duplicate or a delayed one) states no more, so only an
    /// amended update stating more is surely new (FBC-w5n, RA102-1 and RB-w5n-1 on PR #102).
    amended_cum: Option<Lots>,
    last_key: Option<OrderKey>,
    unknown_since: Option<MonoNs>,
    /// The nonce the placement was sent with, for venues that cancel by it.
    placement_nonce: Option<u64>,
    /// A cancel was asked for and waits for the order's acknowledgement (design §4.9).
    cancel_awaits_ack: bool,
    /// How many cancels were reported sent for the order ([`Self::cancel_sent`]).
    cancels_sent: u64,
    /// An amended update named no new venue id: on a venue whose amend gives a new id, the
    /// current id may be retired, and the record does not know the new one. Kept until the
    /// order ends: a later replacement may arrive out of order.
    vid_retired: bool,
    /// When the placement was sent, on the shard's monotonic clock and on the wall clock a
    /// snapshot's watermark is aligned to.
    sent: Option<(MonoNs, WallNs)>,
    /// When the placement's acknowledgement arrived, on the shard's monotonic clock
    /// ([`Self::acked_at`]; decision 0156 item 5).
    acked_at: Option<MonoNs>,
    /// The ladder step, while [`Self::unknown_since`] is set.
    ladder: LadderStep,
    /// How many trustworthy snapshots in a row, past its sent time and the settle time, did not
    /// show the order while it was on the ladder.
    absent: u8,
    /// When the ladder last built a tombstone cancel for the order.
    tombstone_at: Option<MonoNs>,
    /// The requests of the tombstone cancels sent while the order is on the ladder: any of
    /// them may answer.
    tombstones: Vec<RpcId>,
    /// The amends and cancels whose fate the ladder waits on ([`Self::fate_unanswered`]):
    /// every tombstone cancel sent, every amend or cancel whose outcome went unanswered (an
    /// amend only while it can still land: in flight, or replaced and not yet settled), and
    /// every one replaced in flight while the order is on the ladder. While one is, it may
    /// still remove or change the order, so the order stays on the ladder whatever the venue
    /// shows of it, even once a later command's refusal cleared the command in flight
    /// (FBC-e90m, FBC-tjey).
    unanswered: Vec<(RpcId, Fate)>,
    /// When the ladder built the order's query: an acknowledged query clears its request's
    /// deadline, so the ladder keeps its own.
    queried_at: Option<MonoNs>,
    /// The request the ladder's query was sent under, while its result is awaited.
    query_rpc: Option<RpcId>,
    /// The amend or cancel whose fate put the resting order on the ladder: only its settling
    /// takes the order off. `None` when the placement's fate did.
    ladder_cause: Option<RpcId>,
    /// Registered from a resync's snapshot (an earlier run's order): its placement's time in
    /// force and channel are not known, so it is never amended.
    from_snapshot: bool,
    /// The consumer's tag of the last place or amend the execution planner built for the order
    /// (its level's, decision 0098); `None` for an order the planner did not place.
    tag: Option<u16>,
    /// The consumer's removal reason of the last cancel the execution planner built for the
    /// order (its side's, when the book no longer wanted its level), while that cancel may
    /// still end it.
    removal: Option<u16>,
    /// An amend classified reducing was built for the order ([`Live::amend`](crate::Live::amend)),
    /// or the planner kept it for a quote that reduces the position: from then on it counts as
    /// an order that reduces the position, whatever its placement said ([`Self::reduces`]).
    counted_reducing: bool,
    /// The venue ids the venue itself said ended: a terminal update naming one arrived, or a
    /// cancel naming one was refused because the order had already ended (Reviewer B's
    /// RB840-11 on PR #171). A snapshot showing the order open under one of them lags the
    /// venue, so it is no orphan (decision 0108).
    venue_ended: Vec<VenueOrderId>,
    /// When the retention pass first saw the order terminal, on the shard's monotonic clock:
    /// its age runs from there (decision 0157 item 2). Ending the order clears none of the
    /// fields below.
    ended_seen: Option<MonoNs>,
    /// This registry built its place ([`Registry::place`](crate::Registry::place),
    /// [`Registry::place_batch`](crate::Registry::place_batch)); kept when a snapshot
    /// registers it again (decision 0157 item 5).
    built_here: bool,
    /// The Unknown ladder's tombstone cancel, accepted for good, ended it Canceled: no final
    /// cumulative fill came with that end (decision 0157 item 3b).
    tombstone_end: bool,
    /// What it may have filled unheard, kept on its exposure: set as it ended with no final
    /// fill count from the venue, until a query's answer or the fills heard release it
    /// (decision 0187).
    unheard: Option<Unheard>,
    /// Its place was authorized and not released unsent, and no outcome of the place has come
    /// (decision 0157 item 3d).
    place_owed: bool,
    /// The amends, cancels and tombstones reported sent for it that no outcome names yet
    /// (decision 0157 item 3d).
    owed: Vec<RpcId>,
    /// What its commands and its planner slot carry (decision 0157 items 3d and 3e).
    handle: Handle,
}

impl OrderRecord {
    /// The record of a placement about to be sent: PendingNew, at the placement's price and
    /// quantity.
    pub fn new(placed: NewOrder) -> OrderRecord {
        let px = match placed.kind {
            OrderKind::Limit { px } => Some(px),
            OrderKind::Market => None,
        };
        OrderRecord {
            qty: placed.qty,
            placed,
            vid: None,
            replaced: Vec::new(),
            taught: Vec::new(),
            px,
            cum_venue: Lots::ZERO,
            cum_fills: Lots::ZERO,
            unsettled: None,
            unsettled_wires: Vec::new(),
            built: None,
            builds: 0,
            unissued: false,
            unsettled_bar: None,
            state: OrdState::PendingNew,
            intent: Intent::None,
            intent_wire: None,
            intent_answered: false,
            amended_cum: None,
            last_key: None,
            unknown_since: None,
            placement_nonce: None,
            cancel_awaits_ack: false,
            cancels_sent: 0,
            vid_retired: false,
            sent: None,
            acked_at: None,
            ladder: LadderStep::Query,
            absent: 0,
            tombstone_at: None,
            tombstones: Vec::new(),
            unanswered: Vec::new(),
            queried_at: None,
            query_rpc: None,
            ladder_cause: None,
            from_snapshot: false,
            tag: None,
            removal: None,
            counted_reducing: false,
            venue_ended: Vec::new(),
            ended_seen: None,
            built_here: false,
            tombstone_end: false,
            unheard: None,
            place_owed: false,
            owed: Vec::new(),
            handle: Handle(Arc::new(())),
        }
    }

    /// The record of our order `cid` an earlier run placed, as a resync's snapshot shows it:
    /// PendingNew until the snapshot applies as its update. Its placement is the snapshot's
    /// side, total, price and the flags it echoes (false when it does not); its time in force
    /// and channel are not known, so the order is never amended
    /// ([`PermitRefusal::FromSnapshot`](crate::PermitRefusal::FromSnapshot)). It was at the
    /// venue by the resync's request, so it counts as sent then: `at` on the monotonic clock and
    /// `wall`, the snapshot's watermark, from which the Unknown ladder's settle time runs.
    pub(crate) fn seeded_from(
        cid: ClientOrderId,
        o: &VenueOrderSnapshot,
        at: MonoNs,
        wall: WallNs,
    ) -> OrderRecord {
        let mut rec = OrderRecord::new(NewOrder {
            cid,
            inst: o.inst,
            side: o.side,
            qty: o.qty,
            kind: o.px.map_or(OrderKind::Market, |px| OrderKind::Limit { px }),
            tif: Tif::Gtc,
            channel: Channel::Public,
            post_only: o.post_only.unwrap_or(false),
            reduce_only: o.reduce_only.unwrap_or(false),
            reducing: false,
        });
        rec.from_snapshot = true;
        rec.sent = Some((at, wall));
        rec
    }

    /// Whether the order was registered from a resync's snapshot, not placed by this process.
    pub fn from_snapshot(&self) -> bool {
        self.from_snapshot
    }

    /// Sets the fills counted on the order to `cum` as a resync seeds its market: the
    /// cumulative fill the snapshot showed, which the seeded position holds, plus the fills
    /// after it. Ends a live order Filled when they cover it.
    pub(crate) fn set_cum_fills(&mut self, cum: Lots) {
        self.cum_fills = cum;
        self.release_if_heard();
        self.complete_if_covered();
    }

    /// Takes on what `ended`, the record this one replaces as a resync registers it again
    /// from its snapshot under the venue id `live`, counted and knew (Reviewer B's RB840-8,
    /// Codex's r4315681141, r4315910340 and r4316124597 on PR #171): the fills counted on it,
    /// which the inventory already holds, the largest cumulative fill the venue reported (a
    /// lagging snapshot may show less), the venue ids an amend replaced, and every other id `indexed`
    /// names it by (its current one, one a fill taught), each now replaced by `live`, so a
    /// delayed update naming only one of them does not reach this order. `live` is no id an
    /// amend of it replaced. It also takes on whether this registry built it, the answers it
    /// owes and its handle, so the commands and the planner slot that held the ended record
    /// hold this one (decision 0157 item 5).
    pub(crate) fn carry_over(
        &mut self,
        ended: &OrderRecord,
        live: &VenueOrderId,
        indexed: impl IntoIterator<Item = VenueOrderId>,
    ) {
        self.replaced.clone_from(&ended.replaced);
        for old in indexed {
            if &old != live && !self.is_superseded(&old) {
                self.replaced.push((old, live.clone()));
            }
        }
        self.cum_venue = self.cum_venue.max(ended.cum_venue);
        self.set_cum_fills(ended.cum_fills());
        self.venue_ended.clone_from(&ended.venue_ended);
        self.built_here = ended.built_here;
        self.place_owed = ended.place_owed;
        self.owed.clone_from(&ended.owed);
        self.handle = Handle(Arc::clone(&ended.handle.0));
    }

    /// Stamps the order with `now`, the time the retention pass first saw it terminal; a later
    /// pass leaves the stamp as it is (decision 0157 item 2).
    pub(crate) fn stamp_ended(&mut self, now: MonoNs) {
        self.ended_seen.get_or_insert(now);
    }

    /// When the retention pass first saw the order terminal.
    pub(crate) fn ended_seen(&self) -> Option<MonoNs> {
        self.ended_seen
    }

    /// Records that this registry built the order's place.
    pub(crate) fn set_built_here(&mut self) {
        self.built_here = true;
    }

    /// Whether this registry built the order's place (decision 0157 item 5).
    pub(crate) fn built_here(&self) -> bool {
        self.built_here
    }

    /// Records that the order's place was authorized: an outcome of it is owed.
    pub(crate) fn set_place_owed(&mut self) {
        self.place_owed = true;
    }

    /// Records that an amend, a cancel or a tombstone of the order was reported sent under
    /// `rpc`: an outcome of it is owed, whatever the order's state.
    pub(crate) fn owe(&mut self, rpc: RpcId) {
        if !self.owed.contains(&rpc) {
            self.owed.push(rpc);
        }
    }

    /// A share of the order's handle, for a command naming it or a planner slot holding it.
    pub(crate) fn handle(&self) -> Arc<()> {
        Arc::clone(&self.handle.0)
    }

    /// Why the retention pass keeps the order whatever its market (decision 0157 item 3, a to
    /// e): the first that applies of ended Lost, ended by an accepted tombstone, owing a fill,
    /// owing an answer, and named by a command or a planner slot; `None` when none does.
    pub(crate) fn pin(&self) -> Option<PinReason> {
        if ladder::is_lost(self.state) {
            Some(PinReason::Lost)
        } else if self.tombstone_end {
            Some(PinReason::Tombstoned)
        } else if self.cum_venue > self.cum_fills {
            Some(PinReason::FillsOwed)
        } else if self.place_owed || !self.owed.is_empty() {
            Some(PinReason::AnswerOwed)
        } else if Arc::strong_count(&self.handle.0) > 1 {
            Some(PinReason::Named)
        } else {
            None
        }
    }

    /// Whether the venue itself said the order ended under `vid`: a terminal update naming it,
    /// or a cancel naming it refused because the order had already ended (Reviewer B's
    /// RB840-11 on PR #171).
    pub(crate) fn venue_ended(&self, vid: &VenueOrderId) -> bool {
        self.venue_ended.contains(vid)
    }

    /// Records that the venue said the order ended under `vid`, or under its current venue id
    /// when `vid` is `None`; nothing when neither is known.
    fn note_venue_ended(&mut self, vid: Option<&VenueOrderId>) {
        if let Some(v) = vid.or(self.vid.as_ref())
            && !self.venue_ended.contains(v)
        {
            self.venue_ended.push(v.clone());
        }
    }

    /// The consumer's opaque tag of the last place or amend the execution planner built for
    /// the order: its level's [`DesiredQuote::tag`](crate::DesiredQuote::tag) (decision 0098).
    /// `None` for an order the planner did not place. fbc-oms gives it no meaning
    /// (decision 0001).
    pub fn tag(&self) -> Option<u16> {
        self.tag
    }

    /// The consumer's opaque removal reason of the last cancel the execution planner built for
    /// the order: its side's [`DesiredBook::removal`](crate::DesiredBook::removal) when the
    /// book no longer wanted its level, otherwise `None` (decision 0098). Cleared once that
    /// cancel ends no order: not sent or refused, or, never reported sent, when a pass wants
    /// the level again with no cancel in flight. fbc-oms gives it no meaning (decision 0001).
    pub fn removal(&self) -> Option<u16> {
        self.removal
    }

    /// Whether the order may reduce the position by the OMS's account: placed reduce-only or
    /// classified reducing ([`NewOrder::reduces`]), amended with the reducing classification
    /// since, which stays counted even if that amend never applies, or kept by the planner for
    /// a quote that reduces it (an emulated reduce-only one's included). An emulated
    /// reduce-only order is sized against every such order on its side (decision 0106).
    pub fn reduces(&self) -> bool {
        self.placed.reduces() || self.counted_reducing
    }

    /// Records that the order reduces the position from now on: an amend classified reducing
    /// was built for it, or the planner kept it for a quote that reduces it.
    pub(crate) fn set_counted_reducing(&mut self) {
        self.counted_reducing = true;
    }

    /// Records the tag of a place or amend the planner built for the order.
    pub(crate) fn set_tag(&mut self, tag: u16) {
        self.tag = Some(tag);
    }

    /// Records the removal reason of a cancel the planner built for the order.
    pub(crate) fn set_removal(&mut self, removal: Option<u16>) {
        self.removal = removal;
    }

    /// Our id for the order.
    pub fn cid(&self) -> ClientOrderId {
        self.placed.cid
    }

    /// The placement as it was sent.
    pub fn placed(&self) -> &NewOrder {
        &self.placed
    }

    /// The venue's current id for the order, once known.
    pub fn vid(&self) -> Option<&VenueOrderId> {
        self.vid.as_ref()
    }

    /// The venue ids an amend replaced.
    pub fn superseded_vids(&self) -> impl Iterator<Item = &VenueOrderId> {
        self.replaced.iter().map(|(old, _)| old)
    }

    /// Every venue id the order is or was known by: its current one and both ends of every
    /// replacement (an id a fill taught the registry included, once an amend replaced it).
    pub fn known_vids(&self) -> impl Iterator<Item = &VenueOrderId> {
        self.vid
            .iter()
            .chain(self.replaced.iter().flat_map(|(old, new)| [old, new]))
    }

    /// Whether an amend replaced `vid`.
    pub fn is_superseded(&self, vid: &VenueOrderId) -> bool {
        self.replaced.iter().any(|(old, _)| old == vid)
    }

    /// The limit price (`None` for a market order the venue has not priced).
    pub fn px(&self) -> Option<Ticks> {
        self.px
    }

    /// The total quantity, filled part included.
    pub fn qty(&self) -> Lots {
        self.qty
    }

    /// The largest cumulative fill the venue reported on an order update.
    pub fn cum_venue(&self) -> Lots {
        self.cum_venue
    }

    /// The sum of the order's fills the ledger accepted: each fill counted once.
    pub fn cum_fills(&self) -> Lots {
        self.cum_fills
    }

    /// The filled quantity: the larger of the venue's cumulative count and the deduplicated
    /// fill sum, never their sum, since both count the same executions (decision 0005, I3).
    pub fn filled(&self) -> Lots {
        self.cum_venue.max(self.cum_fills)
    }

    /// The quantity still resting: nothing once terminal; otherwise the largest total the
    /// venue may hold less the filled part, so a PendingNew or Unknown order counts as fully
    /// resting, and an amend to a larger total counts from when it is built
    /// ([`Live::amend`](crate::Live::amend)), then sent, until the venue
    /// confirms an amend sent at or after it, or states the total once no command is in flight
    /// under a venue ordering key later than any applied while the amend was on its way, or the
    /// amend is refused while it is the only one unconfirmed, or the order ends (I6).
    ///
    /// On a venue whose amend states the remaining quantity
    /// ([`AmendQty::Remaining`](fbc_core::AmendQty::Remaining)), the venue rests the whole
    /// quantity the amend's wire carries whatever filled before it applied, so until the same
    /// events settle such an amend the order counts at least that wire quantity, however many
    /// fills arrive meanwhile (FBC-w5n, decision 0064).
    pub fn resting(&self) -> Lots {
        if self.state.is_terminal() {
            Lots::ZERO
        } else {
            self.ceiling()
                .checked_sub(self.filled())
                .unwrap_or(Lots::ZERO)
                .max(self.wire_floor())
        }
    }

    /// What the order may still add to the position beyond what the inventory counts, for the
    /// inventory cap (0005's I6): its [`Self::resting`] quantity, plus the fills the venue
    /// reported on its order updates (`cum_venue`) that the ledger has not counted yet, which
    /// the inventory does not hold until their fill events arrive; a terminal order keeps
    /// those until then. That is the largest total the venue may hold, or the venue's
    /// cumulative fill when larger, less the fills counted (`cum_fills`).
    ///
    /// Plus, in full, the wire quantity of every remaining-quantity amend not yet settled
    /// ([`Self::resting`]): before one applies, fills the record has not seen may take all
    /// but the last lot of what rests, and the venue then rests the whole wire quantity on
    /// top of them, so the order may still add what rests now and every such wire quantity
    /// (FBC-w5n, decision 0064).
    ///
    /// An order that ended with no final fill count from the venue (Lost by absence, Lost by a
    /// tombstone refused as already ended, or Canceled by a tombstone accepted) rests nothing,
    /// but is kept: it keeps counting what it may have filled unheard as a resting order's
    /// exposure counts it, the largest total the venue may have held as it ended, or the
    /// venue's cumulative fill when larger, plus the wire quantities of the remaining-quantity
    /// amends not settled as it ended, less the fills counted. Each fill counted takes as much
    /// off it as it adds to the inventory. It is released, and drops to what the venue reported,
    /// once the answer to a query of it shows it ended with its cumulative fill, under a venue
    /// id it never held when an amend may have moved its id ([`Self::kept_id_may_have_moved`])
    /// ([`Registry::on_query_answer`](crate::Registry::on_query_answer)), or once the fills
    /// counted, or the venue's cumulative fill, reach that most it may have filled (decision 0187
    /// items 1 and 2). No order event after its end, snapshot, position check or time releases
    /// it, but a trustworthy resync showing an order ended Lost open again registers it as a
    /// live order of ours, counting its whole total on both caps (decision 0108). The inventory
    /// cap, Exit's admission and the planner's sizing read it until then.
    pub fn exposure(&self) -> Lots {
        let (held, wires) = if let Some(kept) = self.unheard {
            (self.kept_total(kept), Lots::ZERO)
        } else if self.state.is_terminal() {
            (self.cum_venue, self.wire_sum())
        } else {
            (self.ceiling().max(self.cum_venue), self.wire_sum())
        };
        plus(
            held.checked_sub(self.cum_fills).unwrap_or(Lots::ZERO),
            wires,
        )
    }

    /// The most a kept order may have filled (decision 0187 item 1): the larger of the largest
    /// total the venue may have held as it ended and the venue's cumulative fill, plus the wire
    /// quantities of the remaining-quantity amends not settled as it ended.
    fn kept_total(&self, kept: Unheard) -> Lots {
        plus(kept.ceiling.max(self.cum_venue), kept.wires)
    }

    /// What [`Self::exposure`] will be once the order is terminal with no further fill: the
    /// fills the venue reported on its order updates that the ledger has not counted yet. An
    /// order already terminal is counted as it is, so a kept one keeps what it may have filled
    /// unheard (decision 0187 item 1).
    pub(crate) fn exposure_once_ended(&self) -> Lots {
        if self.state.is_terminal() {
            return self.exposure();
        }
        self.cum_venue
            .checked_sub(self.cum_fills)
            .unwrap_or(Lots::ZERO)
    }

    /// What the order may have filled that the inventory does not hold yet, beyond what it
    /// rests: the fills the venue reported on its order updates that the ledger has not counted
    /// yet, or, while it is kept, its whole [`Self::exposure`], every lot of which it may have
    /// filled unheard (decision 0187 item 1).
    pub(crate) fn fills_unaccounted(&self) -> Lots {
        if self.unheard.is_some() {
            return self.exposure();
        }
        self.cum_venue
            .checked_sub(self.cum_fills)
            .unwrap_or(Lots::ZERO)
    }

    /// Keeps what the order may have filled unheard as it ends with no final fill count from
    /// the venue, stamped `stamp` (decision 0187 items 1 and 3), unless the fills already
    /// cover it; called before [`Self::end`], which clears the amends it reads.
    fn keep_unheard(&mut self, stamp: Option<MonoNs>) {
        self.unheard = Some(Unheard {
            ceiling: self.ceiling(),
            wires: self.wire_sum(),
            moved: self.id_may_move(),
            stamp,
            planned: None,
            unsent: false,
            awaited: None,
        });
        self.release_if_heard();
    }

    /// Whether a kept order's venue id may name a leg an amend retired (decision 0187 item 4):
    /// on a venue whose amend gives the order a new id, an amend of it was unconfirmed as it
    /// ended, or one confirmed had named no new id ([`Self::id_may_have_moved`], read as it
    /// ended, before ending it cleared the amends). False when it is not kept.
    pub(crate) fn kept_id_may_have_moved(&self, caps: &OrderCaps) -> bool {
        self.unheard.is_some_and(|kept| kept.moved) && caps.amend.is_some_and(|a| !a.keeps_venue_id)
    }

    /// Releases a kept order once the fills counted, or the venue's cumulative fill, reach the
    /// most it may have filled: it keeps nothing beyond what the venue reported (decision 0187
    /// items 2 and 5). Every change to either count calls it, so a kept order always keeps
    /// something.
    fn release_if_heard(&mut self) {
        if let Some(kept) = self.unheard
            && self.cum_fills.max(self.cum_venue) >= self.kept_total(kept)
        {
            self.unheard = None;
        }
    }

    /// Stamps a kept absence not yet stamped with `now`, the Unknown ladder's pass's time; a
    /// later pass leaves the stamp as it is (decision 0187 item 3).
    pub(crate) fn stamp_unheard(&mut self, now: MonoNs) {
        if let Some(kept) = &mut self.unheard {
            kept.stamp.get_or_insert(now);
        }
    }

    /// Whether the Unknown ladder's pass at `now` plans a query of the order (decision 0187 item
    /// 4): kept and stamped, with no query of it awaited, and either none planned yet and the
    /// stamp at least `bound`, the venue's snapshot lag bound, before `now`, or the last
    /// planned at least `every`, the ladder's maximum time unknown, before it. Each it returns
    /// true for is recorded planned at `now` and still to be reported sent. Any query of it
    /// still unanswered at least `give_up`, the ladder's intent timeout, after its planning is
    /// given up first, acknowledged or not, as the ladder gives up an order's query on it, so
    /// that pass may plan the next; one never reported sent awaits nothing, and the next
    /// planned replaces it.
    pub(crate) fn plan_unheard_query(
        &mut self,
        bound: Duration,
        (every, give_up): (Duration, Duration),
        now: MonoNs,
    ) -> bool {
        let Some(kept) = &mut self.unheard else {
            return false;
        };
        if kept.awaited.is_some()
            && kept
                .planned
                .is_some_and(|planned| retain::reached(now, planned, give_up))
        {
            kept.awaited = None;
        }
        let due = kept.awaited.is_none()
            && match (kept.planned, kept.stamp) {
                (Some(planned), _) => retain::reached(now, planned, every),
                (None, Some(stamp)) => retain::reached(now, stamp, bound),
                (None, None) => false,
            };
        if due {
            kept.planned = Some(now);
            kept.unsent = true;
        }
        due
    }

    /// Records `rpc` as the request of the query of a kept order awaited, against the query the
    /// Unknown ladder last planned of it and not yet reported sent (decision 0187 item 4).
    /// Whether it did: not for an order that is not kept, nor for one with no such query, as
    /// for a query planned before it ended and reported before a pass planned the kept one, or
    /// once the kept one was reported sent. Queries of one order are told apart by the order of
    /// their reports alone, so a query planned before it ended and reported after a pass
    /// planned the kept one is taken as the kept one.
    pub(crate) fn unheard_query_sent(&mut self, rpc: RpcId) -> bool {
        match &mut self.unheard {
            Some(kept) if kept.unsent => {
                kept.unsent = false;
                kept.awaited = Some(rpc);
                true
            }
            _ => false,
        }
    }

    /// Whether the order awaits the query `rpc`: the Unknown ladder's query of it, or, kept, the
    /// query of what it may have filled unheard (decision 0187 item 4).
    pub(crate) fn awaits_query(&self, rpc: RpcId) -> bool {
        self.query_rpc == Some(rpc) || self.unheard.is_some_and(|kept| kept.awaited == Some(rpc))
    }

    /// Takes the query `rpc` of a kept order as answered or spent: no longer awaited. Whether
    /// the order is kept and awaited it.
    pub(crate) fn spend_unheard_query(&mut self, rpc: RpcId) -> bool {
        match &mut self.unheard {
            Some(kept) if kept.awaited == Some(rpc) => {
                kept.awaited = None;
                true
            }
            _ => false,
        }
    }

    /// Whether the order is kept: it ended with no final fill count from the venue and still
    /// keeps what it may have filled unheard (decision 0187).
    pub(crate) fn is_kept(&self) -> bool {
        self.unheard.is_some()
    }

    /// Applies to a kept order the answer to its query, showing it as `snap` (decision 0187
    /// item 2): shown ended (filled, canceled, rejected or expired), its cumulative fill raises
    /// `cum_venue`, its ending unchanged, and it is released. Whether it was; shown open or
    /// amended, nothing applies. When its venue id may name a leg an amend retired
    /// ([`Self::kept_id_may_have_moved`], item 4), an answer showing it ended under a venue id
    /// it held ([`Self::known_vids`]) may be that retired leg's: its cumulative fill counts
    /// ([`Self::count_venue_fill`]), which releases the order only once it reaches the most the
    /// order may have filled, and nothing else applies.
    pub(crate) fn release_on_answer(
        &mut self,
        caps: &OrderCaps,
        snap: &VenueOrderSnapshot,
    ) -> bool {
        if terminal_kind(&snap.state).is_none() {
            return false;
        }
        // Counted first: a count that reaches the most it may have filled releases it, after
        // which it is no longer kept and the answer releases it whatever venue id it names.
        self.count_venue_fill(snap.cum_filled);
        if self.kept_id_may_have_moved(caps) && self.known_vids().any(|held| *held == snap.vid) {
            return false;
        }
        self.unheard = None;
        true
    }

    /// What a kept order keeps on its exposure beyond the fills the venue reported that the
    /// ledger has not counted yet: the most it may have filled less the larger of the fills
    /// counted and the venue's cumulative fill, never zero, since reaching it releases the
    /// order (decision 0187 items 2 and 5); `None` when it is not kept.
    pub(crate) fn held_unheard(&self) -> Option<Lots> {
        self.unheard.and_then(|kept| {
            self.kept_total(kept)
                .checked_sub(self.cum_fills.max(self.cum_venue))
        })
    }

    /// What [`Self::exposure`] would be once an amend to the total `qty` is built: the larger
    /// of the order's total now and the amend's, until it is acknowledged; for an amend whose
    /// wire carries the remaining quantity `wire`, the exposure now plus that quantity.
    pub(crate) fn exposure_if_amended(&self, qty: Lots, wire: Option<Lots>) -> Lots {
        match wire {
            Some(wire) => plus(self.exposure(), wire),
            None => plus(
                self.ceiling()
                    .max(qty)
                    .max(self.cum_venue)
                    .checked_sub(self.cum_fills)
                    .unwrap_or(Lots::ZERO),
                self.wire_sum(),
            ),
        }
    }

    /// What [`Self::resting`] would be once an amend to the total `qty` is built, for an order
    /// that is not terminal: the larger of the order's total now and the amend's, less the
    /// filled part, until it is acknowledged; for an amend whose wire carries the remaining
    /// quantity `wire`, the larger of the resting quantity now and that quantity.
    pub(crate) fn resting_if_amended(&self, qty: Lots, wire: Option<Lots>) -> Lots {
        match wire {
            Some(wire) => self.resting().max(wire),
            None => self
                .ceiling()
                .max(qty)
                .checked_sub(self.filled())
                .unwrap_or(Lots::ZERO)
                .max(self.wire_floor()),
        }
    }

    /// The total of the amend built and not yet reported sent ([`Self::amend_sent`]), if any.
    pub fn amend_built(&self) -> Option<Lots> {
        self.built.map(|b| b.qty)
    }

    /// Records an amend to the total `qty` built, its wire carrying `wire` on a venue whose
    /// amend states the remaining quantity, and returns the build's number.
    pub(crate) fn set_amend_built(&mut self, qty: Lots, wire: Option<Lots>) -> u64 {
        let build = self.builds;
        self.builds += 1;
        self.built = Some(Built { qty, build, wire });
        build
    }

    /// Whether the amend built as number `build` is the one built and not yet reported sent:
    /// it still holds the reservation its build made.
    pub(crate) fn holds_build(&self, build: u64) -> bool {
        self.built.is_some_and(|b| b.build == build)
    }

    /// Whether its place was built and its command is held, neither authorized nor withdrawn
    /// (decision 0082).
    pub(crate) fn unissued(&self) -> bool {
        self.unissued
    }

    /// Marks its place built and its command held, or, `false`, the command spent by the
    /// authorization issued for it.
    pub(crate) fn set_unissued(&mut self, unissued: bool) {
        self.unissued = unissued;
    }

    /// Ends the order not sent for `reason`, its place built and its command, never handed to
    /// a gateway, withdrawn or refused at authorization; whether its command was still held.
    pub(crate) fn withdraw_place(&mut self, reason: NotSentReason) -> bool {
        let held = self.unissued;
        if held {
            self.end(TerminalKind::NotSent(reason));
        }
        held
    }

    /// Ends the order not sent for `reason`, its place authorized and its authorization never
    /// taken over by a gateway (decision 0152), while nothing was reported for it since: it is
    /// PendingNew with no venue id, no send, no command in flight, no cancel sent, no fill and
    /// no Unknown ladder. Whether it ended. An order anything was reported for keeps what it
    /// counts, which fails closed: a gateway reports only what it took over.
    pub(crate) fn withdraw_unsent(&mut self, reason: NotSentReason) -> bool {
        let untouched = !self.unissued
            && self.state == OrdState::PendingNew
            && self.vid.is_none()
            && self.sent.is_none()
            && self.intent == Intent::None
            && self.cancels_sent == 0
            && self.cum_venue == Lots::ZERO
            && self.cum_fills == Lots::ZERO
            && self.unknown_since.is_none();
        if untouched {
            self.end(TerminalKind::NotSent(reason));
            // Released unsent: no outcome of its place can come (decision 0157 item 3d).
            self.place_owed = false;
        }
        untouched
    }

    /// Releases the amend built as number `build` and never handed to a gateway; whether it
    /// was the one built and not yet reported sent.
    pub(crate) fn withdraw_built(&mut self, build: u64) -> bool {
        let ours = self.built.is_some_and(|b| b.build == build);
        if ours {
            self.built = None;
        }
        ours
    }

    /// The largest total the venue may hold: the order's total, the amend in flight's, an
    /// amend built and not yet reported sent, and those of the amends replaced in flight
    /// before they were confirmed. A remaining-quantity amend's total is not among them: what
    /// the venue holds once it applies is counted by its wire quantity instead
    /// ([`Self::wire_floor`], [`Self::wire_sum`]).
    fn ceiling(&self) -> Lots {
        let pending = match self.intent {
            Intent::PendingAmend { qty, .. } if self.intent_wire.is_none() => qty,
            _ => Lots::ZERO,
        };
        let built = self
            .built
            .filter(|b| b.wire.is_none())
            .map_or(Lots::ZERO, |b| b.qty);
        self.qty
            .max(pending)
            .max(built)
            .max(self.unsettled.unwrap_or(Lots::ZERO))
    }

    /// The wire quantities of the remaining-quantity amends not yet settled: the one in
    /// flight, the one built and not yet reported sent, and those replaced in flight.
    fn wires(&self) -> impl Iterator<Item = Lots> + '_ {
        self.intent_wire
            .into_iter()
            .chain(self.built.and_then(|b| b.wire))
            .chain(self.unsettled_wires.iter().copied())
    }

    /// The least the order rests while a remaining-quantity amend is not settled: the largest
    /// of their wire quantities, any of which the venue may rest whole.
    fn wire_floor(&self) -> Lots {
        self.wires().max().unwrap_or(Lots::ZERO)
    }

    /// What the remaining-quantity amends not yet settled may add to the position beyond
    /// what rests now: the sum of their wire quantities.
    fn wire_sum(&self) -> Lots {
        self.wires().fold(Lots::ZERO, plus)
    }

    /// Whether an amend replaced in flight is not yet settled.
    fn has_unsettled(&self) -> bool {
        self.unsettled.is_some() || !self.unsettled_wires.is_empty()
    }

    /// Where the order stands.
    pub fn state(&self) -> OrdState {
        self.state
    }

    /// The command in flight on it, if any.
    pub fn intent(&self) -> Intent {
        self.intent
    }

    /// The key of the last update applied.
    pub fn last_key(&self) -> Option<OrderKey> {
        self.last_key
    }

    /// When the order, or the command in flight on it, became unknown, or the command in
    /// flight outlived the intent timeout: the Unknown ladder's starting point, and the order
    /// is on the ladder while it is set. Cleared when the order leaves Unknown, when the ladder
    /// resolves it, or when it ends.
    pub fn unknown_since(&self) -> Option<MonoNs> {
        self.unknown_since
    }

    /// Where the order stands on the Unknown ladder; `None` when it is not on it.
    pub fn ladder_step(&self) -> Option<LadderStep> {
        self.unknown_since.map(|_| self.ladder)
    }

    /// How many trustworthy snapshots in a row, each taken at least the settle time after the
    /// order was sent, did not show it while it was on the ladder.
    pub fn absent_snapshots(&self) -> u8 {
        self.absent
    }

    /// When the placement was sent, on the monotonic and the wall clock, once recorded
    /// ([`Registry::placement_sent`](crate::Registry::placement_sent)); for an order a resync
    /// registered from its snapshot, that resync's request and watermark.
    pub fn sent_at(&self) -> Option<(MonoNs, WallNs)> {
        self.sent
    }

    /// When the placement's acknowledgement arrived, on the shard's monotonic clock, once
    /// recorded: the first accepted outcome of the place ([`Self::on_outcome`]), or the first
    /// order event of ours the registry applied at its receive time
    /// ([`Registry::apply_update_at`](crate::Registry::apply_update_at)), whichever came first.
    /// For a crossing intent's venue IOC on a venue with no reduce-only flag, the execution
    /// planner records the pass's time in its place when it sees the order acknowledged with
    /// nothing filled and none recorded (an event applied with no time), and measures the
    /// venue's risk-reject window from it (decision 0156 item 5).
    pub fn acked_at(&self) -> Option<MonoNs> {
        self.acked_at
    }

    /// Records `now` as when the placement's acknowledgement arrived, unless a time is already
    /// recorded ([`Self::acked_at`]).
    pub(crate) fn note_acked(&mut self, now: MonoNs) {
        self.acked_at.get_or_insert(now);
    }

    /// The nonce the placement was sent with, once recorded
    /// ([`Registry::placement_nonce_used`](crate::Registry::placement_nonce_used)).
    pub fn placement_nonce(&self) -> Option<u64> {
        self.placement_nonce
    }

    /// Whether the venue acknowledged the order: it rests, or ended, or the venue named it by
    /// its own id. A PendingNew or Unknown order without a venue id is not acknowledged.
    pub fn acknowledged(&self) -> bool {
        self.state.rank() > 0 || self.vid.is_some()
    }

    /// Whether an amend is in flight, or one replaced in flight is not yet confirmed: on a venue
    /// whose amend gives the order a new id, the venue may already know it by an id the record
    /// has not learnt.
    pub fn amend_unconfirmed(&self) -> bool {
        matches!(self.intent, Intent::PendingAmend { .. })
            || self.has_unsettled()
            || self.built.is_some()
    }

    /// Whether an amended update named no new venue id ([`VenueOrderState::Amended`] with
    /// `new_vid: None`): on a venue whose amend gives the order a new id, the record's id may
    /// be retired, so commands leave it out.
    pub fn vid_retired(&self) -> bool {
        self.vid_retired
    }

    /// Whether, on a venue whose amend gives the order a new id, the venue may know it by an id
    /// the record has not learnt: an amend of it is unconfirmed ([`Self::amend_unconfirmed`]),
    /// or one confirmed named no new id ([`Self::vid_retired`]).
    pub(crate) fn id_may_move(&self) -> bool {
        self.amend_unconfirmed() || self.vid_retired()
    }

    /// Whether a cancel was asked for and waits for the order's acknowledgement, since no
    /// reference its venue's cancel can name was usable ([`crate::CancelChoice::AwaitAck`]).
    pub fn cancel_awaits_ack(&self) -> bool {
        self.cancel_awaits_ack
    }

    /// How many cancels were reported sent for the order ([`Self::cancel_sent`]): a count
    /// that moved past one taken when a cancel was built means a cancel was sent since, so a
    /// live order with none in flight had it answered without ending (not sent, or refused).
    pub fn cancels_sent(&self) -> u64 {
        self.cancels_sent
    }

    pub(crate) fn set_cancel_awaits_ack(&mut self, awaits: bool) {
        self.cancel_awaits_ack = awaits;
    }

    pub(crate) fn set_placement_nonce(&mut self, nonce: u64) {
        self.placement_nonce = Some(nonce);
    }

    /// Records an amend to `px` and `qty` sent at `now` under `rpc`. Refused (false) once the
    /// order is terminal. When it is the amend built and not yet reported sent (the same total),
    /// it is counted as that build was: on a venue whose amend states the remaining quantity,
    /// by the quantity its wire carries ([`Self::resting`]).
    pub fn amend_sent(&mut self, px: Ticks, qty: Lots, rpc: RpcId, now: MonoNs) -> bool {
        self.set_intent(Intent::PendingAmend {
            px,
            qty,
            rpc,
            since: now,
        })
    }

    /// Records a cancel sent at `now` under `rpc`, which no longer waits for the order's
    /// acknowledgement. Refused (false) once the order is terminal.
    pub fn cancel_sent(&mut self, rpc: RpcId, now: MonoNs) -> bool {
        let sent = self.set_intent(Intent::PendingCancel { rpc, since: now });
        if sent {
            self.cancel_awaits_ack = false;
            self.cancels_sent += 1;
        }
        sent
    }

    fn set_intent(&mut self, intent: Intent) -> bool {
        if self.state.is_terminal() {
            return false;
        }
        // An amend built and not reported sent becomes the amend in flight when this is it;
        // otherwise, like an amend replaced in flight, it may still reach the venue.
        let (sent, built): (Option<Built>, Option<Built>) = match self.built.take() {
            Some(b) if matches!(intent, Intent::PendingAmend { qty, .. } if qty == b.qty) => {
                (Some(b), None)
            }
            other => (None, other),
        };
        let replaced = match self.intent {
            Intent::PendingAmend { qty, .. } => Some((qty, self.intent_wire)),
            _ => None,
        };
        // Replaced in flight while the order is on the ladder, the command may still land:
        // its fate is the ladder's to settle (FBC-tjey; Codex r4228419870 on PR #146).
        if self.unknown_since.is_some() && !self.intent_answered {
            match self.intent {
                Intent::PendingAmend { rpc, .. } => self.await_answer(rpc, Fate::Amend),
                Intent::PendingCancel { rpc, .. } => self.await_answer(rpc, Fate::Cancel),
                Intent::None => {}
            }
        }
        let mut totals = None;
        let mut any = false;
        for (qty, wire) in replaced.into_iter().chain(built.map(|b| (b.qty, b.wire))) {
            any = true;
            match wire {
                Some(wire) => self.unsettled_wires.push(wire),
                None => totals = totals.max(Some(qty)),
            }
        }
        if let Some(qty) = totals {
            // Replaced before anything confirmed it: the amend may still reach the venue.
            self.unsettled = Some(self.unsettled.map_or(qty, |u| u.max(qty)));
        }
        if any {
            self.unsettled_bar = self.unsettled_bar.max(self.last_key.and_then(|k| k.venue));
        }
        self.intent = intent;
        self.intent_wire = sent.and_then(|b| b.wire);
        self.intent_answered = false;
        true
    }

    /// Counts the cumulative fill `cum` the venue reported for the order on a snapshot that
    /// applies nothing else ([`Registry::on_query_answer`](crate::Registry::on_query_answer),
    /// [`Registry::on_resync`](crate::Registry::on_resync)): `cum_venue` keeps the largest, as
    /// an order update's does, and an Open order something has filled is PartiallyFilled, as
    /// a fill would leave it (Codex r4225165100 on PR #134), and a kept order it brings to the
    /// most it may have filled is released (decision 0187 item 2). Nothing else moves: an amend
    /// in flight stays in flight and the order stays on the ladder.
    pub(crate) fn count_venue_fill(&mut self, cum: Lots) {
        self.cum_venue = self.cum_venue.max(cum);
        self.release_if_heard();
        if self.state == OrdState::Open {
            self.state = self.live_state();
        }
    }

    /// Nothing is in flight any more.
    fn clear_intent(&mut self) {
        self.intent = Intent::None;
        self.intent_wire = None;
        self.intent_answered = false;
    }

    /// Applies one venue order update arriving under `key`.
    ///
    /// A terminal order ignores it. An update naming a superseded venue id is ignored. A
    /// terminal update applies whatever its key, and names the order's last venue id. A
    /// non-terminal update strictly older than the last applied ([`OrderKey::is_older_than`])
    /// is ignored, though an amend's replacement of one venue id by another, a fact whenever
    /// it arrives, is still recorded; it supersedes the current id too when it replaces one a
    /// fill named, or arrives under a later venue ordering key. The venue's price and total
    /// apply when the update states them, except a total below any the venue may hold
    /// ([`Self::resting`]) while a command is in flight, or a price other than the order's
    /// while an amend is in flight from an update that is not an amended one, either from an
    /// update without a venue ordering key later than the last applied's: it may be a delayed
    /// or duplicate one from before an earlier amend, so neither applies, and the amend in
    /// flight stays in flight, counted. `cum_venue` keeps the largest cumulative fill. An Open update moves the order to
    /// Open, or PartiallyFilled once something is filled; an amended update moves no state.
    /// An update stating a price or total that applies, and leaving the order at the price and
    /// total of the amend in flight, confirms it; the record already at those values confirms
    /// nothing.
    /// An amended update stating neither also confirms it, the amend's price and total then
    /// standing, when it is tied to that amend: no earlier amend was replaced in flight
    /// unconfirmed, and it carries a venue ordering key later than the last update's. Without
    /// that it may be a duplicate, or a late notice, of an older amend's confirmation (a new
    /// venue id first seen here included), and the amend stays in flight, counted
    /// ([`Self::resting`]). A remaining-quantity amend ([`AmendQty::Remaining`](fbc_core::AmendQty::Remaining))
    /// is confirmed only by an amended update: one tied to it so, or one stating a total whose
    /// remainder at its cumulative fill is the amend's wire quantity, when nothing replaced in
    /// flight is unsettled and its cumulative fill is larger than any amended update applied
    /// before it stated; an equal one may repeat an earlier amend's (FBC-w5n, decision 0064).
    /// A total stated while no command is in flight settles the amends
    /// replaced in flight before it, but only under a venue ordering key later than every one
    /// applied when they were replaced or while a command was in flight since: a delayed or
    /// duplicate update, or one on a feed without venue keys, may predate them. Either kind of update ends the order Filled when its
    /// fills alone then cover every total the venue may hold.
    pub fn apply_update(&mut self, u: &OrderUpdate, key: OrderKey) -> Applied {
        if self.state.is_terminal() {
            if terminal_kind(&u.state).is_some() {
                // The venue's own ending of an order the registry ended already (Lost, say):
                // a snapshot showing it open under this id later lags the venue (RB840-11).
                self.note_venue_ended(u.vid.as_ref());
            }
            return Applied::IgnoredLate;
        }
        if u.vid.as_ref().is_some_and(|v| self.is_superseded(v)) {
            return Applied::IgnoredSupersededVid;
        }
        if let (None, Some(v)) = (&self.vid, &u.vid) {
            self.vid = Some(self.follow(v));
        }
        let later = key.venue.is_some_and(|k| {
            self.last_key
                .is_none_or(|last| last.venue.is_some_and(|l| k > l))
        });
        match &u.state {
            VenueOrderState::Amended { new_vid: Some(nv) } => {
                let taught = u.vid.as_ref().is_some_and(|v| self.taught.contains(v));
                self.replace(u.vid.as_ref(), nv, later || taught);
            }
            VenueOrderState::Amended { new_vid: None } => self.vid_retired = true,
            _ => {}
        }
        let ends = terminal_kind(&u.state);
        if ends.is_none() && self.last_key.is_some_and(|last| key.is_older_than(last)) {
            return Applied::IgnoredStale;
        }
        self.cum_venue = self.cum_venue.max(u.cum_filled);
        // A total below any the venue may hold (the order's, the amend in flight's or an
        // unsettled one's), with a command in flight, from an update nothing shows is later
        // than the last applied, may be a delayed or duplicate one from before an amend that
        // raised the total: neither its price nor its total applies (a terminal update ends
        // the order whatever it states). Nor do they from such an update moving the price
        // while an amend is in flight, unless it is an amended one: an Open or other update
        // may be a delayed or duplicate one from before an earlier amend, and would confirm a
        // price-only amend the venue may yet refuse.
        let unordered = self.intent != Intent::None && !later && ends.is_none();
        let stale_px = matches!(self.intent, Intent::PendingAmend { .. })
            && !matches!(u.state, VenueOrderState::Amended { .. })
            && u.px.is_some_and(|p| Some(p) != self.px);
        let stale_lower = unordered && (u.qty.is_some_and(|q| q < self.ceiling()) || stale_px);
        // Whether the update stated a price or total that applied: only such an update, or an
        // amended one tied to the amend in flight, can show the order at the amend's values;
        // the record matching them already shows nothing new.
        let mut stated = !stale_lower && (u.px.is_some() || u.qty.is_some());
        if !stale_lower {
            if let Some(px) = u.px {
                self.px = Some(px);
            }
            if let Some(qty) = u.qty {
                self.qty = qty;
                if self.intent == Intent::None
                    && key
                        .venue
                        .is_some_and(|k| self.unsettled_bar.is_some_and(|bar| k > bar))
                {
                    // The venue states the total with no command in flight, under a key later
                    // than any applied while the amends replaced in flight could still be on
                    // their way: they are behind this total. An update under an earlier key,
                    // or none, may predate them (a delayed or duplicate one), and settles
                    // nothing.
                    self.settle();
                }
            }
        }
        if self.has_unsettled() && self.intent != Intent::None {
            self.unsettled_bar = self.unsettled_bar.max(key.venue);
        }
        self.last_key = Some(key);
        if let Some(kind) = ends {
            if let Some(v) = &u.vid {
                self.vid = Some(v.clone());
            }
            self.end(kind);
            return Applied::Advanced;
        }
        if let VenueOrderState::Amended { .. } = u.state {
            // Whether the update is the remaining-quantity amend in flight's: tied to it, or
            // stating a total whose remainder at the update's cumulative fill is its wire, from
            // an update no other amend can have produced. An amend replaced in flight before it
            // may leave the same remainder (none is unsettled), and a duplicate or delayed
            // delivery of an earlier amend's update states no larger cumulative fill than one
            // already applied: such an update leaves the amend in flight, counted (RA102-1,
            // RB-w5n-1 on PR #102). A remaining-quantity amend is not idempotent at the venue,
            // so a wrong confirmation would drop its wire quantity while it may still rest.
            let fresh = self.amended_cum.is_none_or(|c| u.cum_filled > c);
            self.amended_cum = self.amended_cum.max(Some(u.cum_filled));
            let mut ties = stated
                && fresh
                && !self.has_unsettled()
                && self.intent_wire.is_some()
                && u.qty.and_then(|q| q.checked_sub(u.cum_filled)) == self.intent_wire;
            if let Intent::PendingAmend { px, qty, .. } = self.intent
                && !self.has_unsettled()
                && later
            {
                // Tied to the amend in flight: what the venue does not echo is what was sent.
                // A remaining-quantity amend rests its wire quantity on top of what had filled
                // when it applied, which the update's cumulative fill counts (FBC-w5n): the
                // total is at most what the record holds filled now plus the wire.
                self.px = Some(u.px.unwrap_or(px));
                self.qty = match self.intent_wire {
                    Some(wire) => u.qty.unwrap_or(plus(self.filled(), wire)),
                    None => u.qty.unwrap_or(qty),
                };
                stated = true;
                ties = true;
            }
            self.confirm_if_stated(stated, ties);
            self.complete_if_covered();
            return Applied::Amended;
        }
        self.placement_settled();
        self.state = self.live_state();
        self.confirm_if_stated(stated, false);
        self.complete_if_covered();
        Applied::Advanced
    }

    /// Applies a row of a resync the consumer asked mid-epoch that shows this order, the
    /// snapshot delivered under `key` (decision 0171 item 9).
    ///
    /// A terminal order ignores it, noting the venue's own ending under its id as an update would.
    /// A row naming a venue id an amend replaced is ignored, as an update naming one is. A terminal
    /// row ends the order, as an order update does whatever its key. Any other row sets the order's
    /// venue id where it has none, following the ids its amends superseded, and raises `cum_venue`;
    /// an Open row also moves a PendingNew order to Open, or PartiallyFilled once something is
    /// filled, and an Open one to PartiallyFilled once the raised `cum_venue` shows a fill, as an
    /// update showing it resting would, and an amended row moves no state and records no amend,
    /// though an amended update may record the amend's venue ids or end the order Filled once the
    /// fills counted on it cover every total the venue may hold. It moves nothing else: not the
    /// order's price or total, not its last applied key, not a command in flight. A row may have
    /// been read before an amend the stream has since confirmed, and a venue-less key would untie
    /// the order's later updates ([`Self::apply_update`]). An Unknown order never reaches it: it is
    /// on the Unknown ladder, whose rows `Registry::on_resync` applies.
    pub(crate) fn apply_shown(&mut self, snap: &VenueOrderSnapshot, key: OrderKey) -> Applied {
        if self.state.is_terminal() {
            if terminal_kind(&snap.state).is_some() {
                self.note_venue_ended(Some(&snap.vid));
            }
            return Applied::IgnoredLate;
        }
        if self.is_superseded(&snap.vid) {
            return Applied::IgnoredSupersededVid;
        }
        if terminal_kind(&snap.state).is_some() {
            return self.apply_update(&ladder::update_of(snap), key);
        }
        if self.vid.is_none() {
            self.vid = Some(self.follow(&snap.vid));
        }
        self.cum_venue = self.cum_venue.max(snap.cum_filled);
        if snap.state == VenueOrderState::Open {
            self.placement_settled();
            self.state = self.live_state();
        }
        Applied::Advanced
    }

    /// Applies the outcome of one command item for this order: `op` is the command's kind,
    /// `vid` the venue id the item names (for an accepted placement, the id the venue
    /// assigned), `now` when the outcome arrived.
    ///
    /// A terminal order is unchanged. A placement not sent ends the order
    /// ([`TerminalKind::NotSent`]); accepted, it opens a PendingNew or Unknown order under the
    /// item's venue id, and `now` is recorded as when its acknowledgement arrived unless a time
    /// is already ([`Self::acked_at`]); refused, it ends it ([`TerminalKind::Rejected`]), unless
    /// the venue says it does not know the order (`NotFound`), which, like no answer, moves a
    /// PendingNew order to Unknown. An amend or cancel not sent or refused leaves the order as
    /// it was with nothing in flight, except a cancel refused because the order already ended,
    /// which waits for the order's terminal event (on an order registered from a snapshot, whose
    /// terminal event may have come before it was, it goes on the Unknown ladder instead), and an outcome naming another request than the
    /// command in flight's, which leaves that command in flight; unanswered or not known to the venue, it is left
    /// to the Unknown ladder, its fate awaited ([`Self::fate_unanswered`]). The ladder's
    /// tombstone cancel, accepted for good, ends the order Canceled, and refused because the
    /// order already ended, ends it Lost; either end keeps what the order may have filled
    /// unheard on its [`exposure`](Self::exposure), stamped `now` (decision 0187).
    pub fn on_outcome(
        &mut self,
        op: OrderOp,
        vid: Option<&VenueOrderId>,
        outcome: &SubmitOutcome,
        now: MonoNs,
    ) -> OutcomeApplied {
        // Whatever the order's state, this is the answer its request owed (decision 0157 item
        // 3d): the order has ended or the outcome applies below.
        match op.rpc() {
            Some(rpc) => self.owed.retain(|owed| *owed != rpc),
            None => self.place_owed = false,
        }
        let closed = matches!(outcome, SubmitOutcome::Rejected(r)
            if matches!(r.kind, RejectKind::AlreadyTerminal(_)));
        if closed && matches!(op, OrderOp::Cancel(_)) {
            // The venue says the order it names ended (Reviewer B's RB840-11 on PR #171).
            self.note_venue_ended(vid);
        }
        if self.state.is_terminal() {
            return OutcomeApplied::Unchanged;
        }
        if let Some(rpc) = op.rpc() {
            // Not sent or refused, the command changed nothing; an amend accepted for good
            // changed the order but removed nothing: either way its fate is answered.
            // Unanswered, accepted only provisionally, a cancel accepted (not the order ended:
            // a fill may race it, 0080) or refused as already ended, it is not: the order's
            // terminal event, or the ladder, settles that.
            let answered = match outcome {
                SubmitOutcome::NotSent(_) => true,
                SubmitOutcome::Rejected(r) => !matches!(r.kind, RejectKind::AlreadyTerminal(_)),
                SubmitOutcome::Accepted {
                    ack: AckLevel::Final,
                } => matches!(op, OrderOp::Amend(_)),
                _ => false,
            };
            if answered {
                self.unanswered.retain(|(t, _)| *t != rpc);
                if self.answers_intent(op) {
                    self.intent_answered = true;
                }
            }
        }
        if let OrderOp::Cancel(rpc) = op
            && self.tombstones.contains(&rpc)
        {
            let ended = match outcome {
                SubmitOutcome::Accepted {
                    ack: AckLevel::Final,
                } => Some(TerminalKind::Canceled(CancelReason::Requested)),
                SubmitOutcome::Rejected(r) if matches!(r.kind, RejectKind::AlreadyTerminal(_)) => {
                    Some(TerminalKind::Lost)
                }
                _ => None,
            };
            if let Some(kind) = ended {
                // Ended with no final cumulative fill from the venue (decision 0157 item 3b):
                // what it may have filled unheard stays counted, stamped now (decision 0187).
                self.tombstone_end = kind != TerminalKind::Lost;
                self.keep_unheard(Some(now));
                self.end(kind);
                return OutcomeApplied::TombstoneResolved;
            }
        }
        match (op, outcome) {
            (OrderOp::Place, SubmitOutcome::NotSent(reason)) => {
                self.end(TerminalKind::NotSent(*reason));
                OutcomeApplied::Ended
            }
            (OrderOp::Place, SubmitOutcome::Accepted { .. }) => {
                self.note_acked(now);
                if let (None, Some(v)) = (&self.vid, vid) {
                    self.vid = Some(self.follow(v));
                }
                if self.state.rank() > 0 {
                    return OutcomeApplied::Unchanged;
                }
                self.placement_settled();
                self.state = self.live_state();
                OutcomeApplied::Opened
            }
            (OrderOp::Place, SubmitOutcome::Rejected(r)) if r.kind != RejectKind::NotFound => {
                self.end(TerminalKind::Rejected(r.kind));
                OutcomeApplied::Ended
            }
            (OrderOp::Place, SubmitOutcome::Rejected(_) | SubmitOutcome::Unknown) => {
                if self.state != OrdState::PendingNew {
                    return OutcomeApplied::Unchanged;
                }
                self.state = OrdState::Unknown;
                self.enter_ladder(now, None);
                OutcomeApplied::MovedToUnknown
            }
            (_, SubmitOutcome::Accepted { .. }) => OutcomeApplied::Unchanged,
            (OrderOp::Cancel(_), SubmitOutcome::Rejected(r))
                if matches!(r.kind, RejectKind::AlreadyTerminal(_)) =>
            {
                if self.from_snapshot {
                    // Registered from a snapshot, its terminal event may have come before it
                    // was, so none may come now: the Unknown ladder settles it, a trustworthy
                    // absence ending it Lost (Reviewer B's RB840-11 on PR #171).
                    return self.await_ladder(op, now);
                }
                OutcomeApplied::Unchanged
            }
            (_, SubmitOutcome::Rejected(r)) if r.kind == RejectKind::NotFound => {
                self.await_ladder(op, now)
            }
            (_, SubmitOutcome::NotSent(_) | SubmitOutcome::Rejected(_)) => {
                if !self.answers_intent(op) {
                    // A cancel not sent or refused while no cancel is in flight or awaited (its
                    // submit failed before it was reported sent, RB163-5 on PR #163) removed
                    // nothing: the order keeps no removal reason (0098).
                    if matches!(op, OrderOp::Cancel(_))
                        && !matches!(self.intent, Intent::PendingCancel { .. })
                        && !self.unanswered.iter().any(|(_, f)| *f == Fate::Cancel)
                    {
                        self.removal = None;
                    }
                    // An earlier command's: the command in flight is still unanswered.
                    return OutcomeApplied::Unchanged;
                }
                self.clear_intent();
                // A cancel not sent or refused removed nothing: the order rests with no
                // removal reason (0098).
                if matches!(op, OrderOp::Cancel(_)) {
                    self.removal = None;
                }
                self.intent_settled(op.rpc());
                self.complete_if_covered();
                OutcomeApplied::IntentCleared
            }
            (_, SubmitOutcome::Unknown) => {
                match op {
                    // An amend only while it can still land: the amend in flight, or one
                    // replaced in flight not yet settled. One an update confirmed, itself or
                    // by a later amend's total settling it, is answered (RB-tjey-1 on PR #146).
                    OrderOp::Amend(rpc) if self.answers_intent(op) || self.has_unsettled() => {
                        self.await_answer(rpc, Fate::Amend);
                    }
                    OrderOp::Amend(_) => {}
                    OrderOp::Cancel(rpc) => self.await_answer(rpc, Fate::Cancel),
                    OrderOp::Place => {}
                }
                self.await_ladder(op, now)
            }
        }
    }

    /// Whether `op` is the command in flight: an amend or cancel under the intent's request.
    fn answers_intent(&self, op: OrderOp) -> bool {
        match (op, self.intent) {
            (OrderOp::Amend(r), Intent::PendingAmend { rpc, .. })
            | (OrderOp::Cancel(r), Intent::PendingCancel { rpc, .. }) => r == rpc,
            _ => false,
        }
    }

    /// The order's fill sum once a fill of `qty` is counted; `None` when that overflows.
    pub(crate) fn cum_fills_with(&self, qty: Lots) -> Option<Lots> {
        self.cum_fills.checked_add(qty)
    }

    /// Counts a fill the ledger accepted, naming the venue id `vid` and reporting the order's
    /// cumulative quantity `cum_after`, the order's fill sum then being `cum_fills` (checked by
    /// [`Self::cum_fills_with`]).
    ///
    /// The fill counts whatever the order's state, and `cum_after`, when reported, raises
    /// `cum_venue`; a kept order whose counts then reach the most it may have filled is
    /// released (decision 0187 item 2). A terminal order does not move otherwise. Otherwise
    /// the record learns the fill's venue id when it has none; a PendingNew or Unknown order is
    /// promoted; and the order is Filled only when the fills alone cover every total the venue
    /// may hold (an amend's in flight included), never on the venue's cumulative count alone.
    pub(crate) fn apply_fill(
        &mut self,
        vid: Option<&VenueOrderId>,
        cum_after: Option<Lots>,
        cum_fills: Lots,
    ) -> FillApplied {
        self.cum_fills = cum_fills;
        if let Some(cum) = cum_after {
            self.cum_venue = self.cum_venue.max(cum);
        }
        self.release_if_heard();
        if self.state.is_terminal() {
            return FillApplied::AfterEnd;
        }
        match (&self.vid, vid) {
            (None, Some(v)) => self.vid = Some(self.follow(v)),
            (Some(current), Some(v)) if v != current && !self.taught.contains(v) => {
                self.taught.push(v.clone());
            }
            _ => {}
        }
        if self.complete_if_covered() {
            return FillApplied::Completed;
        }
        self.placement_settled();
        self.state = self.live_state();
        FillApplied::Live
    }

    /// Resolves the amend in flight once an update that `stated` values leaves the order at its
    /// price and total: the venue applied it, and with it every amend sent before it. A
    /// remaining-quantity amend's total is the venue's to state, so such an amend is resolved
    /// at its price by an amended update that `ties` to it instead: tied by ordering, or
    /// stating its wire quantity as the remainder with nothing replaced in flight unsettled
    /// and a cumulative fill larger than any amended update applied before it stated.
    fn confirm_if_stated(&mut self, stated: bool, ties: bool) {
        if let Intent::PendingAmend { px, qty, rpc, .. } = self.intent
            && stated
            && self.px == Some(px)
            && if self.intent_wire.is_some() {
                ties
            } else {
                self.qty == qty
            }
        {
            self.clear_intent();
            self.settle();
            self.intent_settled(Some(rpc));
        }
    }

    /// The command in flight, sent under `rpc`, was settled (confirmed or refused), so its
    /// fate is answered: when it is the one whose fate put a resting order on the Unknown
    /// ladder, nothing about the order is unknown any more and it leaves. A later command
    /// settled (a safety cancel failing, a tombstone refused) leaves the first one's fate open,
    /// and an Unknown or PendingNew order stays while its placement is the ladder's. An amend
    /// or cancel whose fate is still unanswered, a tombstone included, keeps the order on the
    /// ladder either way ([`Self::fate_unanswered`]).
    fn intent_settled(&mut self, rpc: Option<RpcId>) {
        if let Some(rpc) = rpc {
            self.unanswered.retain(|(t, _)| *t != rpc);
        }
        if self.state.rank() > 0
            && !self.state.is_terminal()
            && rpc.is_some()
            && self.ladder_cause == rpc
            && !self.fate_unanswered()
        {
            self.leave_ladder();
        }
    }

    /// Retires the totals and wire quantities of the amends replaced in flight.
    /// Their fates are settled with them: the venue's total is past them.
    fn settle(&mut self) {
        self.unanswered.retain(|(_, fate)| *fate == Fate::Cancel);
        self.unsettled = None;
        self.unsettled_wires.clear();
        self.unsettled_bar = None;
    }

    /// Ends a live order Filled when its fills alone cover every total the venue may hold
    /// (its own, the amend in flight's and any unconfirmed earlier amend's); whether it did.
    /// Never while a remaining-quantity amend is not settled: the venue may rest its whole
    /// wire quantity whatever has filled. Checked whenever the fills, the total or the amends
    /// in flight change.
    fn complete_if_covered(&mut self) -> bool {
        let covered = !self.state.is_terminal()
            && self.cum_fills >= self.ceiling()
            && self.wires().next().is_none();
        if covered {
            self.end(TerminalKind::Filled);
        }
        covered
    }

    /// The state of an order the venue shows resting: PartiallyFilled once something is
    /// filled, Open before.
    fn live_state(&self) -> OrdState {
        if self.filled() > Lots::ZERO {
            OrdState::PartiallyFilled
        } else {
            OrdState::Open
        }
    }

    fn await_ladder(&mut self, op: OrderOp, now: MonoNs) -> OutcomeApplied {
        self.enter_ladder(now, op.rpc());
        OutcomeApplied::AwaitingLadder
    }

    /// Called as the venue shows a PendingNew or Unknown order resting: it leaves the Unknown
    /// ladder, unless a cancel is in flight on it, or an amend or cancel (a tombstone included)
    /// is not yet answered, whose fate is still the ladder's to settle (its tombstone clock
    /// running on).
    fn placement_settled(&mut self) {
        if self.state.rank() == 0 && self.intent == Intent::None && !self.fate_unanswered() {
            self.leave_ladder();
        }
    }

    /// Puts the order on the Unknown ladder at `now`, unless it is on it already, `cause` the
    /// amend or cancel whose fate put it there (`None` for the placement's).
    pub(crate) fn enter_ladder(&mut self, now: MonoNs, cause: Option<RpcId>) {
        if self.unknown_since.is_none() {
            self.unknown_since = Some(now);
            self.ladder_cause = cause;
        }
    }

    /// Takes the order off the Unknown ladder: a later entry starts afresh.
    pub(crate) fn leave_ladder(&mut self) {
        self.unknown_since = None;
        self.ladder = LadderStep::Query;
        self.absent = 0;
        self.tombstone_at = None;
        self.tombstones.clear();
        self.unanswered.clear();
        self.queried_at = None;
        self.query_rpc = None;
        self.ladder_cause = None;
    }

    /// The request the ladder's query was sent under, while its result is awaited.
    pub(crate) fn query_rpc(&self) -> Option<RpcId> {
        self.query_rpc
    }

    pub(crate) fn set_query_rpc(&mut self, rpc: Option<RpcId>) {
        self.query_rpc = rpc;
    }

    pub(crate) fn set_ladder_step(&mut self, step: LadderStep) {
        self.ladder = step;
    }

    /// When the ladder built the order's query.
    pub(crate) fn queried_at(&self) -> Option<MonoNs> {
        self.queried_at
    }

    pub(crate) fn set_queried_at(&mut self, now: MonoNs) {
        self.queried_at = Some(now);
    }

    pub(crate) fn set_sent(&mut self, at: MonoNs, wall: WallNs) {
        self.sent = Some((at, wall));
    }

    /// Moves a PendingNew order, sent and unanswered past its deadline, to Unknown at `now`.
    pub(crate) fn time_out_placement(&mut self, now: MonoNs) {
        self.state = OrdState::Unknown;
        self.enter_ladder(now, None);
    }

    /// Counts one more trustworthy snapshot that did not show the order; whether that makes
    /// `needed` in a row, which ends it Lost, keeping what it may have filled unheard,
    /// unstamped until the Unknown ladder's next pass (decision 0187 items 1 and 3).
    pub(crate) fn absent_from_snapshot(&mut self, needed: u8) -> bool {
        self.absent = self.absent.saturating_add(1);
        let lost = self.absent >= needed;
        if lost {
            self.keep_unheard(None);
            self.end(TerminalKind::Lost);
        }
        lost
    }

    /// A snapshot showed the order: the absences in a row start again.
    pub(crate) fn shown_in_snapshot(&mut self) {
        self.absent = 0;
    }

    /// When the ladder last built a tombstone cancel for the order.
    pub(crate) fn tombstone_at(&self) -> Option<MonoNs> {
        self.tombstone_at
    }

    pub(crate) fn set_tombstone_at(&mut self, now: MonoNs) {
        self.tombstone_at = Some(now);
    }

    /// Records the tombstone cancel sent at `now` under `rpc`, as any cancel
    /// ([`Self::cancel_sent`]); false once the order is terminal.
    pub(crate) fn tombstone_sent(&mut self, rpc: RpcId, now: MonoNs) -> bool {
        let sent = self.cancel_sent(rpc, now);
        if sent {
            self.tombstones.push(rpc);
            self.await_answer(rpc, Fate::Cancel);
        }
        sent
    }

    /// Records that the fate of the amend or cancel sent under `rpc` is not known: it went
    /// unanswered, was replaced in flight while the order is on the ladder, or is a tombstone
    /// just sent ([`Self::fate_unanswered`]).
    fn await_answer(&mut self, rpc: RpcId, fate: Fate) {
        if !self.unanswered.iter().any(|(t, _)| *t == rpc) {
            self.unanswered.push((rpc, fate));
        }
    }

    /// Whether an amend or cancel whose fate is unknown is not yet answered: a tombstone sent,
    /// one whose outcome went unanswered, or one replaced in flight while the order is on the
    /// ladder. Each is answered when it is not sent, refused other than as already ended,
    /// confirmed by an update, or, an amend, accepted for good or settled by a total the venue
    /// states later ([`Self::settle`]); a tombstone also when it ends the order. While one is
    /// not, the order stays on the ladder (FBC-e90m, FBC-tjey): a later command's refusal
    /// clears the command in flight, but this one may still remove the order, so neither the
    /// venue showing it resting nor a command settling takes it off. A cancel's acceptance is
    /// not the order ended (a fill may race it, 0080): the order's terminal event, a trustworthy
    /// resync's absence or a tombstone ends it.
    pub(crate) fn fate_unanswered(&self) -> bool {
        !self.unanswered.is_empty()
    }

    fn end(&mut self, kind: TerminalKind) {
        self.state = OrdState::Terminal(kind);
        self.clear_intent();
        self.built = None;
        self.unissued = false;
        self.cancel_awaits_ack = false;
        self.settle();
        self.leave_ladder();
    }

    /// Records that an amend replaced `old` (the record's current id when the update names
    /// none) by `new`, unless that would make the replacements circular, and moves the
    /// current id to the end of its chain of replacements. When `old` is another id than the
    /// current one and `advance` holds (a fill named `old`, or the update carries a venue
    /// ordering key later than the last applied's, so the current id is no newer than `old`),
    /// the current id is replaced by `new` too, unless that would be circular: the order rests
    /// as `new`, so a delayed update naming the old current id is ignored rather than ending
    /// the order while `new` may rest. Without either, a delayed amend of an id older than the
    /// current one looks the same, so the current id stays.
    fn replace(&mut self, old: Option<&VenueOrderId>, new: &VenueOrderId, advance: bool) {
        let current = self.vid.clone();
        let also = if advance { current.clone() } else { None };
        for from in [old.cloned().or(current.clone()), also]
            .into_iter()
            .flatten()
        {
            if !self.is_superseded(&from) && self.follow(new) != from {
                self.replaced.push((from, new.clone()));
            }
        }
        let current = current.as_ref().unwrap_or(new);
        self.vid = Some(self.follow(current));
    }

    /// The id `vid` was last replaced by, through every recorded replacement; `vid` itself
    /// when nothing replaced it. The replacements never form a cycle ([`Self::replace`]), and
    /// each id is replaced at most once, since an update naming a replaced id is ignored.
    fn follow(&self, vid: &VenueOrderId) -> VenueOrderId {
        let mut at = vid;
        while let Some((_, next)) = self.replaced.iter().find(|(old, _)| old == at) {
            at = next;
        }
        at.clone()
    }
}

/// The largest lot count.
const MAX_LOTS: Lots = match Lots::new(i64::MAX) {
    Some(max) => max,
    None => Lots::ZERO,
};

/// `a + b`, or the largest lot count when that overflows: a count that errs only upward.
fn plus(a: Lots, b: Lots) -> Lots {
    a.checked_add(b).unwrap_or(MAX_LOTS)
}

/// The terminal kind an update's state ends an order with, `None` for a live state.
fn terminal_kind(state: &VenueOrderState) -> Option<TerminalKind> {
    match state {
        VenueOrderState::Open | VenueOrderState::Amended { .. } => None,
        VenueOrderState::Filled => Some(TerminalKind::Filled),
        VenueOrderState::Canceled(reason) => Some(TerminalKind::Canceled(*reason)),
        VenueOrderState::Rejected(reject) => Some(TerminalKind::Rejected(reject.kind())),
        VenueOrderState::Expired => Some(TerminalKind::Expired),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use fbc_core::{
        AccountKey, Channel, CidMint, InstrumentId, Namespace, NamespaceLease, NotAmendable,
        Reject, Side, Tif, WallNs,
    };

    use super::*;

    fn lots(n: i64) -> Lots {
        Lots::new(n).unwrap()
    }

    fn key(ingest: u64) -> OrderKey {
        OrderKey {
            venue: None,
            ingest,
        }
    }

    /// A venue update in `state` with cumulative fill `cum`, naming no ids.
    fn update(state: VenueOrderState, cum: i64) -> OrderUpdate {
        OrderUpdate {
            cid: None,
            vid: None,
            inst: InstrumentId::new(1),
            side: Side::Buy,
            state,
            cum_filled: lots(cum),
            px: None,
            qty: None,
            post_only: None,
            reduce_only: None,
        }
    }

    /// A pending limit buy of `qty`, under a client id minted in a lease of its own.
    fn order(qty: i64) -> OrderRecord {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir: PathBuf =
            std::env::temp_dir().join(format!("fbc-oms-record-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(1), Namespace::new(3)).unwrap();
        let cid = CidMint::new(lease, fbc_core::ClientIdFormat::Uuid, 0, 0, WallNs(0))
            .mint()
            .unwrap();
        OrderRecord::new(NewOrder {
            cid,
            inst: InstrumentId::new(1),
            side: Side::Buy,
            qty: lots(qty),
            kind: OrderKind::Limit { px: Ticks(100) },
            tif: Tif::Gtc,
            channel: Channel::Public,
            post_only: true,
            reduce_only: false,
            reducing: false,
        })
    }

    /// Decision 0152: `withdraw_unsent` ends an issued place nothing was reported for, and
    /// neither one whose command is still held nor one with fills counted while PendingNew.
    /// The registry reaches neither: a fill moves an order off PendingNew, and an issued place
    /// is never held again. Both guards are defensive, held here.
    #[test]
    fn withdraw_unsent_ends_neither_a_held_place_nor_a_pending_new_order_with_fills() {
        let reason = NotSentReason::StaleAuthorization;
        let mut untouched = order(4);
        assert!(untouched.withdraw_unsent(reason));
        assert_eq!(
            untouched.state(),
            OrdState::Terminal(TerminalKind::NotSent(reason))
        );
        let mut held = order(4);
        held.set_unissued(true);
        assert!(!held.withdraw_unsent(reason));
        assert_eq!(held.state(), OrdState::PendingNew);
        let mut filled = order(4);
        filled.cum_fills = lots(1);
        assert!(!filled.withdraw_unsent(reason));
        assert_eq!(filled.state(), OrdState::PendingNew);
    }

    #[test]
    fn an_amend_to_a_larger_total_in_flight_keeps_a_covered_order_resting() {
        let mut rec = order(4);
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        assert_eq!(rec.apply_fill(None, None, lots(4)), FillApplied::Live);
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        // The amend may already rest at the venue: its four more lots count as resting.
        assert_eq!(rec.resting(), lots(4));
        // Once the fills cover the amended total too, the order is filled.
        assert_eq!(rec.apply_fill(None, None, lots(8)), FillApplied::Completed);
        assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Filled));
    }

    #[test]
    fn a_covered_order_is_filled_once_the_larger_amend_fails() {
        let refusal = Reject {
            kind: RejectKind::NotAmendable(NotAmendable::Other),
            venue_code: None,
            raw: "refused".into(),
        };
        let fails = [
            SubmitOutcome::NotSent(NotSentReason::Unencodable),
            SubmitOutcome::Rejected(refusal),
        ];
        for outcome in fails {
            let mut rec = order(5);
            assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
            assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
            rec.on_outcome(OrderOp::Amend(RpcId(3)), None, &outcome, MonoNs(3));
            assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Filled));
            assert_eq!(rec.resting(), Lots::ZERO);
        }
    }

    #[test]
    fn a_covered_order_is_filled_once_an_update_resolves_the_amend_at_or_below_its_fills() {
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        // The venue amended it to eight: still resting three.
        let mut amended = update(VenueOrderState::Amended { new_vid: None }, 5);
        (amended.px, amended.qty) = (Some(Ticks(101)), Some(lots(8)));
        rec.apply_update(&amended, key(1));
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        assert_eq!(rec.resting(), lots(3));
        // A later update reports a total the fills already cover.
        let mut open = update(VenueOrderState::Open, 5);
        open.qty = Some(lots(5));
        rec.apply_update(&open, key(2));
        assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Filled));
    }

    fn keyed(venue: u64, ingest: u64) -> OrderKey {
        OrderKey {
            venue: Some(venue),
            ingest,
        }
    }

    fn refused() -> SubmitOutcome {
        SubmitOutcome::Rejected(Reject {
            kind: RejectKind::NotAmendable(NotAmendable::Other),
            venue_code: None,
            raw: "refused".into(),
        })
    }

    #[test]
    fn an_amend_confirmed_later_than_anything_applied_takes_the_values_that_were_sent() {
        let mut rec = order(5);
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        // The venue confirms the amend under a newer ordering key, echoing neither price nor
        // total.
        let amended = update(VenueOrderState::Amended { new_vid: None }, 5);
        assert_eq!(rec.apply_update(&amended, keyed(2, 2)), Applied::Amended);
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(8)));
        assert_eq!(rec.resting(), lots(3));
        assert_eq!(rec.intent(), Intent::None);
    }

    #[test]
    fn an_amend_confirmed_with_nothing_to_tie_it_to_the_amend_in_flight_counts_the_larger_total() {
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        // No venue ordering key, no new venue id, no price or total: this may be a duplicate
        // of an older confirmation, so the amend stays in flight and its total counts.
        let amended = update(VenueOrderState::Amended { new_vid: None }, 5);
        assert_eq!(rec.apply_update(&amended, key(1)), Applied::Amended);
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(100)), lots(5)));
        assert!(matches!(rec.intent(), Intent::PendingAmend { .. }));
        assert_eq!(rec.resting(), lots(3));
        // An update stating the amend's price and total resolves it.
        let mut stated = update(VenueOrderState::Amended { new_vid: None }, 5);
        (stated.px, stated.qty) = (Some(Ticks(101)), Some(lots(8)));
        assert_eq!(rec.apply_update(&stated, key(2)), Applied::Amended);
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.resting(), lots(3));
    }

    #[test]
    fn a_duplicate_of_an_older_amend_confirmation_does_not_resolve_a_newer_amend() {
        // Codex r4182353444: the venue keeps its order id.
        let mut rec = order(5);
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(6), RpcId(3), MonoNs(2)));
        let a1 = update(VenueOrderState::Amended { new_vid: None }, 0);
        assert_eq!(rec.apply_update(&a1, keyed(2, 2)), Applied::Amended);
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(6)));
        assert!(rec.amend_sent(Ticks(102), lots(9), RpcId(4), MonoNs(3)));
        // A1's confirmation again: same venue key, later ingest.
        assert_eq!(rec.apply_update(&a1, keyed(2, 3)), Applied::Amended);
        assert!(matches!(
            rec.intent(),
            Intent::PendingAmend { qty, .. } if qty == lots(9)
        ));
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(6)));
        assert_eq!(rec.resting(), lots(9), "A2 may rest");
        // A2 is refused: the order is A1's.
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(101)), lots(6)));
        assert_eq!(rec.resting(), lots(6));
    }

    #[test]
    fn an_amend_replaced_in_flight_counts_until_a_later_amend_is_confirmed() {
        let mut rec = order(5);
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(1, 1));
        // A1 to nine, then A2 to seven before anything answers A1.
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.amend_sent(Ticks(102), lots(7), RpcId(4), MonoNs(3)));
        assert_eq!(rec.resting(), lots(9), "A1 may rest");
        // A newer bare confirmation could be A1's: it resolves neither.
        let bare = update(VenueOrderState::Amended { new_vid: None }, 0);
        assert_eq!(rec.apply_update(&bare, keyed(2, 2)), Applied::Amended);
        assert_eq!((rec.px(), rec.qty()), (Some(Ticks(100)), lots(5)));
        assert_eq!(rec.resting(), lots(9));
        // A2 is refused: A1 may still rest, so its total still counts, and fills short of
        // it do not complete the order.
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.resting(), lots(9));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        assert_eq!(rec.resting(), lots(4));
        // A3 to six, confirmed with its values: the venue applied it after A1.
        assert!(rec.amend_sent(Ticks(103), lots(6), RpcId(5), MonoNs(5)));
        let mut a3 = update(VenueOrderState::Amended { new_vid: None }, 5);
        (a3.px, a3.qty) = (Some(Ticks(103)), Some(lots(6)));
        assert_eq!(rec.apply_update(&a3, keyed(3, 3)), Applied::Amended);
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.resting(), lots(1));
    }

    #[test]
    fn a_total_stated_later_once_no_amend_is_in_flight_settles_the_amends_replaced_in_flight() {
        // Codex r4182657487, under r4182986303's rule.
        let mut rec = order(5);
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.amend_sent(Ticks(102), lots(7), RpcId(4), MonoNs(3)));
        // An update applied while A2 is in flight raises the bar to its key.
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(2, 2));
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.resting(), lots(9), "A1 may rest");
        // A total stated under the bar's key may predate A1: it settles nothing.
        let mut open = update(VenueOrderState::Open, 0);
        (open.px, open.qty) = (Some(Ticks(100)), Some(lots(5)));
        assert_eq!(rec.apply_update(&open, keyed(2, 3)), Applied::Advanced);
        assert_eq!(rec.resting(), lots(9));
        // An update stating no total settles nothing.
        assert_eq!(
            rec.apply_update(&update(VenueOrderState::Open, 0), keyed(3, 4)),
            Applied::Advanced
        );
        assert_eq!(rec.resting(), lots(9));
        // Stated under a later key: A1 did not take.
        assert_eq!(rec.apply_update(&open, keyed(4, 5)), Applied::Advanced);
        assert_eq!(rec.resting(), lots(5));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Completed);
    }

    #[test]
    fn a_total_stated_after_an_amend_replaced_with_no_venue_key_applied_settles_nothing() {
        // No venue key was applied when A1 was replaced, so nothing shows a total is later.
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.amend_sent(Ticks(102), lots(7), RpcId(4), MonoNs(3)));
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        let mut open = update(VenueOrderState::Open, 0);
        open.qty = Some(lots(5));
        rec.apply_update(&open, keyed(1, 1));
        assert_eq!(rec.resting(), lots(9));
        // The order's end retires it.
        rec.apply_update(&update(VenueOrderState::Filled, 9), keyed(2, 2));
        assert_eq!(rec.resting(), Lots::ZERO);
    }

    #[test]
    fn a_total_stated_while_an_amend_is_in_flight_settles_nothing_replaced_before_it() {
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.amend_sent(Ticks(102), lots(7), RpcId(4), MonoNs(3)));
        // Stating the original total while A2 is in flight: A1 may yet reach the venue.
        let mut open = update(VenueOrderState::Open, 0);
        open.qty = Some(lots(5));
        rec.apply_update(&open, key(1));
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.resting(), lots(9));
    }

    #[test]
    fn a_cancel_sent_over_an_amend_in_flight_keeps_the_amends_total_counted() {
        let mut rec = order(5);
        rec.apply_update(&update(VenueOrderState::Open, 0), keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.cancel_sent(RpcId(4), MonoNs(3)));
        assert_eq!(rec.resting(), lots(9));
        // Codex r4182907131: a total stated while the cancel is in flight may predate the
        // amend; it settles nothing, and five fills do not complete the order.
        let mut open = update(VenueOrderState::Open, 0);
        open.qty = Some(lots(5));
        rec.apply_update(&open, keyed(2, 2));
        assert_eq!(rec.resting(), lots(9));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        assert_eq!(rec.resting(), lots(4));
        // The cancel is refused; then the venue states the total under a later key than any
        // applied while the cancel was in flight: the amend is behind it.
        rec.on_outcome(OrderOp::Cancel(RpcId(4)), None, &refused(), MonoNs(4));
        rec.apply_update(&open, keyed(3, 3));
        assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Filled));
    }

    #[test]
    fn a_stale_total_after_a_refused_cancel_does_not_settle_the_amend_it_replaced() {
        // Codex r4182986303: the amend to nine is replaced by a cancel, the cancel is refused,
        // and a duplicate of the update from before the amend states five.
        let mut rec = order(5);
        let mut open = update(VenueOrderState::Open, 0);
        (open.px, open.qty) = (Some(Ticks(100)), Some(lots(5)));
        rec.apply_update(&open, keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.cancel_sent(RpcId(4), MonoNs(3)));
        rec.on_outcome(OrderOp::Cancel(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.apply_update(&open, keyed(1, 2)), Applied::Advanced);
        assert_eq!(rec.resting(), lots(9), "the amend may rest");
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        assert_eq!(rec.resting(), lots(4));
        // Nor does a total on a feed without venue ordering keys: it may be as old.
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.cancel_sent(RpcId(4), MonoNs(3)));
        rec.on_outcome(OrderOp::Cancel(RpcId(4)), None, &refused(), MonoNs(4));
        rec.apply_update(&open, key(1));
        assert_eq!(rec.resting(), lots(9));
    }

    #[test]
    fn a_stale_update_echoing_a_price_only_amend_in_flight_does_not_confirm_it() {
        // Codex r4185208110: 5@100 amended to 5@101, then an amend back to 5@100 is in flight
        // and a duplicate of the original Open, stating 5@100, arrives without a venue key.
        let mut rec = order(5);
        let mut open = update(VenueOrderState::Open, 0);
        (open.px, open.qty) = (Some(Ticks(100)), Some(lots(5)));
        rec.apply_update(&open, key(1));
        assert!(rec.amend_sent(Ticks(101), lots(5), RpcId(3), MonoNs(2)));
        let mut a1 = update(VenueOrderState::Amended { new_vid: None }, 0);
        (a1.px, a1.qty) = (Some(Ticks(101)), Some(lots(5)));
        rec.apply_update(&a1, key(2));
        assert_eq!(rec.intent(), Intent::None);
        assert!(rec.amend_sent(Ticks(100), lots(5), RpcId(4), MonoNs(3)));
        assert_eq!(rec.apply_update(&open, key(3)), Applied::Advanced);
        assert_eq!(
            rec.px(),
            Some(Ticks(101)),
            "the echo's price does not apply"
        );
        assert!(matches!(rec.intent(), Intent::PendingAmend { px, .. } if px == Ticks(100)));
        // The amend is refused: the order still rests at 101.
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.px(), Some(Ticks(101)));
        // The same update under a venue key later than any applied is no echo: it confirms.
        let mut rec = order(5);
        rec.apply_update(&open, keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(5), RpcId(3), MonoNs(2)));
        let mut moved = open.clone();
        moved.px = Some(Ticks(101));
        rec.apply_update(&moved, keyed(2, 2));
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.px(), Some(Ticks(101)));
    }

    #[test]
    fn a_stale_update_echoing_a_smaller_amend_in_flight_does_not_confirm_it() {
        // Codex r4183252333: 5@100 amended to 9@101, then an amend back to 5@100 is in flight
        // and a duplicate of the original Open, stating 5@100, arrives.
        let mut rec = order(5);
        let mut open = update(VenueOrderState::Open, 0);
        (open.px, open.qty) = (Some(Ticks(100)), Some(lots(5)));
        rec.apply_update(&open, key(1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        let mut a1 = update(VenueOrderState::Amended { new_vid: None }, 0);
        (a1.px, a1.qty) = (Some(Ticks(101)), Some(lots(9)));
        rec.apply_update(&a1, key(2));
        // Confirming a larger total lowers nothing, so it needs no ordering key.
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.qty(), lots(9));
        assert!(rec.amend_sent(Ticks(100), lots(5), RpcId(4), MonoNs(3)));
        rec.apply_update(&open, key(3));
        assert!(matches!(rec.intent(), Intent::PendingAmend { qty, .. } if qty == lots(5)));
        assert_eq!(rec.resting(), lots(9), "nine may still rest");
        // The amend is refused: the order is nine, and five fills do not complete it.
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.qty(), lots(9));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        assert_eq!(rec.resting(), lots(4));
        // Under a venue ordering key later than any applied, the echo confirms the smaller
        // amend.
        let mut rec = order(5);
        rec.apply_update(&open, keyed(1, 1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        rec.apply_update(&a1, keyed(2, 2));
        assert!(rec.amend_sent(Ticks(100), lots(5), RpcId(4), MonoNs(3)));
        rec.apply_update(&open, keyed(2, 3));
        assert!(matches!(rec.intent(), Intent::PendingAmend { .. }));
        rec.apply_update(&open, keyed(3, 4));
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!(rec.resting(), lots(5));
    }

    #[test]
    fn a_stale_update_echoing_an_amend_that_replaced_a_larger_one_does_not_confirm_it() {
        // Codex r4183571332: A raises 5@100 to 9@101 and is replaced in flight by B back to
        // 5@100; a duplicate of the original Open states 5@100.
        let mut rec = order(5);
        let mut open = update(VenueOrderState::Open, 0);
        (open.px, open.qty) = (Some(Ticks(100)), Some(lots(5)));
        rec.apply_update(&open, key(1));
        assert!(rec.amend_sent(Ticks(101), lots(9), RpcId(3), MonoNs(2)));
        assert!(rec.amend_sent(Ticks(100), lots(5), RpcId(4), MonoNs(3)));
        rec.apply_update(&open, key(2));
        assert!(matches!(rec.intent(), Intent::PendingAmend { qty, .. } if qty == lots(5)));
        assert_eq!(rec.resting(), lots(9), "A may rest");
        // Nor does an update stating neither price nor total, though the record is at B's.
        rec.apply_update(&update(VenueOrderState::Open, 0), key(3));
        assert!(matches!(rec.intent(), Intent::PendingAmend { .. }));
        rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(4));
        assert_eq!(rec.resting(), lots(9));
        assert_eq!(rec.apply_fill(None, None, lots(5)), FillApplied::Live);
        assert_eq!(rec.resting(), lots(4));
    }

    #[test]
    fn an_outcome_for_a_command_no_longer_in_flight_leaves_the_intent() {
        // Codex r4183252345: A1 to eight confirmed, A2 to ten in flight, fills reach eight,
        // then a delayed refusal of A1 arrives.
        let mut rec = order(5);
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        let mut a1 = update(VenueOrderState::Amended { new_vid: None }, 0);
        (a1.px, a1.qty) = (Some(Ticks(101)), Some(lots(8)));
        rec.apply_update(&a1, key(1));
        assert!(rec.amend_sent(Ticks(102), lots(10), RpcId(4), MonoNs(3)));
        assert_eq!(rec.apply_fill(None, None, lots(8)), FillApplied::Live);
        for op in [OrderOp::Amend(RpcId(3)), OrderOp::Cancel(RpcId(3))] {
            assert_eq!(
                rec.on_outcome(op, None, &refused(), MonoNs(4)),
                OutcomeApplied::Unchanged
            );
            assert_eq!(
                rec.on_outcome(
                    op,
                    None,
                    &SubmitOutcome::NotSent(NotSentReason::Unencodable),
                    MonoNs(4)
                ),
                OutcomeApplied::Unchanged
            );
        }
        assert!(matches!(rec.intent(), Intent::PendingAmend { qty, .. } if qty == lots(10)));
        assert_eq!(rec.state(), OrdState::PartiallyFilled);
        assert_eq!(rec.resting(), lots(2));
        // A2's own refusal clears it, and the fills cover the order.
        assert_eq!(
            rec.on_outcome(OrderOp::Amend(RpcId(4)), None, &refused(), MonoNs(5)),
            OutcomeApplied::IntentCleared
        );
        assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Filled));
    }

    #[test]
    fn an_amend_to_a_smaller_total_in_flight_does_not_hold_a_covered_order_open() {
        let mut rec = order(6);
        assert!(rec.amend_sent(Ticks(101), lots(3), RpcId(3), MonoNs(2)));
        assert_eq!(rec.apply_fill(None, None, lots(6)), FillApplied::Completed);
        assert_eq!(rec.intent(), Intent::None);
    }

    /// Decision 0187: an order ended with no final fill count keeps the largest total the venue
    /// may have held as it ended, an amend in flight's included, though ending it clears the
    /// amend; the ladder plans its query from the lag bound after its first stamp, never
    /// unstamped, then each maximum time unknown after the last planned, never while one is
    /// awaited but one given up at the intent timeout; it is released once its fills reach that
    /// total; and the planner's measure of an order already terminal is its exposure as it
    /// stands.
    #[test]
    fn an_order_ended_with_no_final_fill_count_keeps_the_largest_total_it_may_have_held() {
        let mut rec = order(4);
        assert!(rec.amend_sent(Ticks(101), lots(8), RpcId(3), MonoNs(2)));
        assert_eq!(rec.exposure(), lots(8));
        assert!(rec.absent_from_snapshot(1));
        assert_eq!(rec.state(), OrdState::Terminal(TerminalKind::Lost));
        assert_eq!(rec.intent(), Intent::None);
        assert_eq!((rec.resting(), rec.exposure()), (Lots::ZERO, lots(8)));
        assert_eq!(rec.exposure_once_ended(), lots(8));
        assert_eq!(rec.fills_unaccounted(), lots(8));
        assert_eq!(rec.held_unheard(), Some(lots(8)));
        let (bound, every, give_up) = (
            Duration::from_nanos(5),
            Duration::from_nanos(100),
            Duration::from_nanos(50),
        );
        let plan = |rec: &mut OrderRecord, at: u64| {
            rec.plan_unheard_query(bound, (every, give_up), MonoNs(at))
        };
        assert!(!plan(&mut rec, u64::MAX));
        rec.stamp_unheard(MonoNs(10));
        rec.stamp_unheard(MonoNs(20));
        assert!(!plan(&mut rec, 14));
        assert!(plan(&mut rec, 15));
        assert!(!plan(&mut rec, 114));
        assert!(plan(&mut rec, 115));
        assert!(rec.unheard_query_sent(RpcId(9)));
        assert!(rec.awaits_query(RpcId(9)));
        // Awaited: none planned, until it is given up the intent timeout after its planning.
        assert!(!plan(&mut rec, 164));
        assert!(rec.awaits_query(RpcId(9)));
        assert!(!plan(&mut rec, 165));
        assert!(!rec.awaits_query(RpcId(9)));
        assert!(plan(&mut rec, 215));
        assert!(rec.unheard_query_sent(RpcId(10)));
        assert!(!rec.spend_unheard_query(RpcId(9)));
        assert!(rec.spend_unheard_query(RpcId(10)));
        assert!(!rec.spend_unheard_query(RpcId(10)));
        assert!(!plan(&mut rec, 314));
        assert!(plan(&mut rec, 315));
        // Fills heard take as much off what it keeps, and reaching its total release it.
        assert_eq!(rec.apply_fill(None, None, lots(7)), FillApplied::AfterEnd);
        assert_eq!(
            (rec.exposure(), rec.held_unheard()),
            (lots(1), Some(lots(1)))
        );
        assert_eq!(rec.apply_fill(None, None, lots(8)), FillApplied::AfterEnd);
        assert_eq!(
            (
                rec.exposure(),
                rec.exposure_once_ended(),
                rec.fills_unaccounted(),
                rec.held_unheard(),
                rec.is_kept()
            ),
            (Lots::ZERO, Lots::ZERO, Lots::ZERO, None, false)
        );
        assert!(!plan(&mut rec, u64::MAX));
        assert!(!rec.unheard_query_sent(RpcId(11)));
        assert!(!rec.awaits_query(RpcId(10)));
        // A remaining-quantity amend in flight as it ends: its wire quantity, which the venue
        // may rest whole on top of what it filled, stays counted too.
        let mut wired = order(4);
        wired.set_amend_built(lots(6), Some(lots(6)));
        assert!(wired.amend_sent(Ticks(101), lots(6), RpcId(3), MonoNs(2)));
        assert_eq!(wired.exposure(), lots(10));
        assert!(wired.absent_from_snapshot(1));
        assert_eq!(
            (wired.resting(), wired.exposure(), wired.held_unheard()),
            (Lots::ZERO, lots(10), Some(lots(10)))
        );
        // A fill heard after the end whose cumulative states more than any total the order
        // was known by: the venue's count is the larger, so it states the order's whole fill,
        // which releases it, and it stays counted beyond the fills as the venue reported it.
        let mut over = order(4);
        assert!(over.absent_from_snapshot(1));
        assert_eq!(
            over.apply_fill(None, Some(lots(6)), lots(2)),
            FillApplied::AfterEnd
        );
        assert_eq!(
            (over.exposure(), over.held_unheard(), over.is_kept()),
            (lots(4), None, false)
        );
        // So does a fill the venue reported on its order updates before the end covering the
        // order: it ends kept with nothing to keep, so it is not kept at all.
        let mut covered = order(4);
        assert_eq!(
            covered.apply_update(&update(VenueOrderState::Open, 4), key(1)),
            Applied::Advanced
        );
        assert!(covered.absent_from_snapshot(1));
        assert_eq!(
            (
                covered.exposure(),
                covered.held_unheard(),
                covered.is_kept()
            ),
            (lots(4), None, false)
        );
        // As does a seed setting the fills counted to its total.
        let mut seeded = order(4);
        assert!(seeded.absent_from_snapshot(1));
        seeded.set_cum_fills(lots(3));
        assert_eq!(seeded.held_unheard(), Some(lots(1)));
        seeded.set_cum_fills(lots(4));
        assert_eq!(
            (seeded.exposure(), seeded.held_unheard()),
            (Lots::ZERO, None)
        );
        // The venue's count alone, raised after the end as a query's answer raises it, releases
        // it once it reaches the most the order may have filled.
        let mut counted = order(4);
        assert!(counted.absent_from_snapshot(1));
        counted.count_venue_fill(lots(3));
        assert_eq!(counted.held_unheard(), Some(lots(1)));
        counted.count_venue_fill(lots(4));
        assert_eq!(
            (counted.exposure(), counted.held_unheard()),
            (lots(4), None)
        );
        // An order ended any other way keeps nothing of the kind.
        let mut never_sent = order(4);
        never_sent.on_outcome(
            OrderOp::Place,
            None,
            &SubmitOutcome::NotSent(NotSentReason::Disconnected),
            MonoNs(1),
        );
        assert!(never_sent.state().is_terminal());
        assert_eq!(
            (
                never_sent.exposure(),
                never_sent.exposure_once_ended(),
                never_sent.held_unheard()
            ),
            (Lots::ZERO, Lots::ZERO, None)
        );
    }
}
