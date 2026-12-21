//! Resync snapshots (decision 0013 rule 1, 0005's I3; the rules are decision 0055's): the
//! venue's open orders and positions, re-read without breaking I3 (inventory changes only
//! through deduplicated fills).
//!
//! **The seed.** A market's position is unknown until a resync seeds it, once per process
//! ([`Registry::resync`]): until then [`Registry::position`] is `None` and the pre-trade caps
//! admit no place or amend on it. Only a resync from a trustworthy snapshot source seeds; one
//! that can be stale or incomplete, or none, seeds nothing ([`ResyncReport::untrustworthy`]).
//! Nor does one seed a market on which its snapshot shows an open order with no client id under
//! a venue id no order the registry holds had (an earlier run's the venue lists by venue id
//! alone, one placed in the venue's UI, or one of ours a retention pass forgot, decision 0157
//! item 9): nothing counts it on the caps, so the market waits for a resync that does not show
//! one, and each is reported ([`ResyncReport::without_cid`], decision 0154).
//! Every resync registers our namespace's open orders the snapshot shows on a market not
//! seeded yet that the registry does not hold (an earlier run's; never amended, only
//! cancelled: their placement is not known), whether or not it seeds the market, so a cancel
//! of every order the registry holds reaches them. The seed sets the position to the
//! snapshot's, plus the fills accepted before the seed that the snapshot does not hold.
//!
//! **A fill straddling the snapshot** (executed after the request, reported before or after the
//! answer) is counted exactly once. The snapshot holds a fill when:
//! 1. the fill arrived before the resync was requested;
//! 2. the snapshot shows the fill's order with a cumulative fill at least the fill's
//!    `cum_after` (when the fill reports none: its matching-engine time is at or before the
//!    watermark);
//! 3. the snapshot does not show the fill's order, and its matching-engine time is at or before
//!    the watermark, or the order was at the venue before the request: it was not open when
//!    the venue read the account, so every fill of it came before. An order the registry held
//!    before the seed, unless a resync registered it from its snapshot, may have reached the
//!    venue after the read, so only its time places it (one an earlier snapshot showed too:
//!    stricter than needed, on the safe side); an earlier run's order the registry does not
//!    hold, or one a resync registered from its snapshot, was there (0013's
//!    cancel-on-disconnect ends an earlier run's orders in flight).
//!
//! An orphan a later resync registered from its snapshot (0005's I7, decision 0108) was open
//! after the seed read the account, so on either read mode the seed holds a fill of it only by
//! rule 1 or its matching-engine time at or before the watermark; any other fill of it comes
//! after the seed and moves the inventory. The fills of it applied before it was registered
//! that rule 3 alone placed in a one-read seed (not shown, its time after the watermark) move
//! the inventory as it is registered, once. A snapshot requested before a resync that already
//! compared the market, or not after the seed's request, may have been read before the seed, so
//! it registers no orphan there and drops nothing kept; the orphans are acted on before the
//! positions are compared.
//!
//! Rules 2 and 3 judge a fill by the open orders and trust the position read beside them, so
//! they need the snapshot's open orders and positions read at one instant. The venue declares
//! it (`OrderCaps::snapshot_reads`, decision 0095): on [`SnapshotReads::Separate`] a fill can
//! land between the two reads, in the order's cumulative fill and not in the position, or the
//! reverse, so neither the order's shown cumulative fill nor its absence places a fill; only
//! its arrival before the request (rule 1) or its matching-engine time at or before the
//! watermark does, both reads coming after the request.
//!
//! It does not hold a fill of an order it shows with a cumulative fill below the fill's
//! `cum_after`, nor any fill of an order placed after the seed. A fill none of these rules
//! places is unsettled: before the seed, the market is not seeded and stays unknown until a
//! later resync places it (requested after the fill arrived, rule 1 does); after the seed, the
//! market's position is unknown for the rest of the process ([`FillRouted::Unsettled`](crate::FillRouted::Unsettled)).
//! A fill the seed holds is kept in the ledger and counted on its order (an order the snapshot
//! shows already counts the cumulative fill it showed), never on the inventory
//! ([`FillRouted::InSnapshot`](crate::FillRouted::InSnapshot)).
//!
//! **A change the venue made itself** (a liquidation, a transfer, a settlement or a block trade;
//! decision 0120) belongs to no order of ours, so no order the snapshot shows, or leaves out,
//! places it: on either read mode the seed holds it only by its arrival before the request
//! (rule 1) or its time at or before the watermark, its matching-engine time or its publish
//! time, an upper bound on its execution. Before the seed, one neither places leaves the market
//! unseeded, as above. After a snapshot seed it counts on the inventory, never leaving the
//! position unknown, and a later resync folds it by its arrival or that time
//! ([`FillRouted::Venue`](crate::FillRouted::Venue)). One the seed's read already held, timed
//! after the watermark or not timed, and delivered after the seed is then counted twice: a fill
//! in flight while the seed was taken, which may have executed before the request since a
//! publish time bounds the execution only from above. That is the residual decision 0120
//! accepts, which the next resync reports ([`PositionCheck::Desync`]).
//!
//! **Later resyncs** never seed or overwrite the inventory: each seeded market's position is
//! compared with the inventory as of the snapshot's watermark (the fills that arrived before the
//! request, and those after it with a matching-engine time, or for a venue's own fill a publish
//! time, at or before the watermark), and a
//! difference is reported ([`PositionCheck::Desync`]). Every resync reconciles the orders the
//! registry holds as order updates (the snapshot's cumulative fill raises `cum_venue` only),
//! the Unknown ladder's included ([`Registry::on_resync`]), and acts on the orphans it finds on a
//! seeded market (0005's I7, decision 0108; `src/orphans.rs`). A later resync may come
//! mid-epoch, asked by the consumer ([`Registry::resync_on_demand`], decision 0171 item 9): it
//! views nothing, and its rows of the orders the registry holds off the Unknown ladder set no
//! price, total or ordering key unless they end the order or register it again as an orphan
//! (one ended Lost that a row shows open, decision 0108) (`OrderRecord::apply_shown`), since a
//! row read before an amend the stream has since confirmed would set the order back.

use std::collections::{HashMap, HashSet};
use std::fmt;

use fbc_core::{
    CidMatch, ClientOrderId, ExchTsKind, FillKey, InstrumentId, Lots, MonoNs, OrderCaps,
    SignedLots, SnapshotReads, SnapshotSource, VenueOrderId, VenueOrderSnapshot, VenueOrderState,
    WallNs,
};

use crate::ladder::{LadderConfig, ResyncApplied, is_lost, update_of};
use crate::ledger::FillTime;
use crate::record::{OrderKey, OrderRecord};
use crate::registry::Registry;

/// One resync's answer, as the consumer collected it from the `Resync*` events.
///
/// The seed compares an order's shown cumulative fill, or its absence, with the position read
/// beside it (rules 2 and 3 in the module documentation; decision 0055), which is sound only
/// when its open orders and positions are one read of the account, at one instant. The venue
/// declares which (`OrderCaps::snapshot_reads`, decision 0095): from separate reads, where a
/// fill can land between them, shown in the one and not in the other, only a fill's arrival
/// and matching-engine time place it.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct ResyncSnapshot {
    /// `ResyncBegin`'s watermark: the request's `EncodeCtx.wall` (decision 0014).
    pub watermark: WallNs,
    /// The request's `EncodeCtx.mono`, on the shard's monotonic clock the fill ledger's `now`
    /// is on: every fill applied at or before it reached us before the resync was asked.
    ///
    /// For the account's view (decision 0165) and the lift of an order not ours shown resting
    /// (decision 0158), a value earlier than the request's `EncodeCtx.mono` only fails closed;
    /// its other uses keep decisions 0055 and 0157 item 8 (decision 0165 item 6). fbc-live's
    /// link takes the receive time of the order connection's authentication that preceded the
    /// request (decision 0165 item 5), and for a resync the consumer asked mid-epoch the ask's
    /// own `EncodeCtx.mono` (decision 0171 item 10).
    pub requested_at: MonoNs,
    /// The open orders (`ResyncOrder`).
    pub orders: Vec<VenueOrderSnapshot>,
    /// The positions (`ResyncPosition`); an instrument not listed is flat (decision 0049).
    pub positions: Vec<(InstrumentId, SignedLots)>,
}

/// A resync the registry refused: nothing of it applied.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum ResyncError {
    /// The snapshot lists this instrument's position twice.
    DuplicatePosition(InstrumentId),
    /// The snapshot lists our order under this client id twice.
    DuplicateOrder(ClientOrderId),
    /// Seeding this market overflows its position or an order's fill count.
    Overflow(InstrumentId),
}

impl fmt::Display for ResyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResyncError::DuplicatePosition(inst) => {
                write!(f, "the resync lists the position on {inst:?} twice")
            }
            ResyncError::DuplicateOrder(cid) => write!(f, "the resync lists {cid:?} twice"),
            ResyncError::Overflow(inst) => {
                write!(f, "seeding {inst:?} overflows its position or a fill count")
            }
        }
    }
}

impl std::error::Error for ResyncError {}

/// How a seeded market's position compares with the snapshot of a later resync.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum PositionCheck {
    /// The venue's position is the inventory as of the watermark.
    Agrees {
        inst: InstrumentId,
        position: SignedLots,
    },
    /// They differ: reported, the inventory unchanged. A fill executed between the request and
    /// the venue's read, or one still on its way, shows here too, so the consumer judges a
    /// desync over more than one resync.
    /// `ledger` is `None` when the inventory as of the watermark does not fit a lot count.
    Desync {
        inst: InstrumentId,
        venue: SignedLots,
        ledger: Option<SignedLots>,
    },
    /// Not compared: the resync was requested before one the registry already compared, so
    /// the inventory as of its watermark is no longer kept.
    Stale(InstrumentId),
    /// Not compared: a fill after the seed could not be placed against it, so the market's
    /// position is unknown.
    Unsettled(InstrumentId),
}

/// What a resync did ([`Registry::resync`]).
#[derive(Clone, Eq, PartialEq, Debug, Default)]
pub struct ResyncReport {
    /// What it did to the orders on the Unknown ladder.
    pub ladder: ResyncApplied,
    /// The markets it seeded, with their position.
    pub seeded: Vec<(InstrumentId, SignedLots)>,
    /// Our open orders it registered from the snapshot, on markets not seeded before it,
    /// whether it seeded them or not.
    pub registered: Vec<ClientOrderId>,
    /// The markets it could not seed, each with a fill accepted before the seed that the
    /// snapshot neither holds nor shows to be after it: they stay unknown.
    pub unsettled: Vec<(InstrumentId, FillKey)>,
    /// Each market seeded before it, compared.
    pub checks: Vec<PositionCheck>,
    /// Open orders under our namespace on a market seeded before it that the registry did not
    /// hold, or held as ended Lost (0005's I7 orphans; Reviewer B's RB840-8 on PR #171), in
    /// client id order. The resync registers each it acts on
    /// (decision 0108; [`Registry::cancel_orphans`](crate::Registry::cancel_orphans)): every
    /// open one from a trustworthy snapshot source, from any other only those a live order
    /// event or fill under its client id also showed while the registry did not hold them, and
    /// none whose client id or venue id another order of ours holds (one held as ended Lost is
    /// acted on, from a trustworthy source), nor any on a market the
    /// snapshot was requested before a resync that compared it, or not after its seed's
    /// request (it may have been read before the seed). One the registry still does not hold
    /// by its client id after the resync, or still holds as ended, was not acted on.
    pub untracked: Vec<(ClientOrderId, VenueOrderId)>,
    /// The markets holding orphans that are not terminal after it, in id order (0005's I7,
    /// decision 0108): each one's adding side is suppressed until the cooldown the consumer's
    /// cancel of its orphans starts runs out, and its orphans are cancelled again
    /// ([`Registry::cancel_orphans`](crate::Registry::cancel_orphans)), on each resync.
    pub orphans: Vec<InstrumentId>,
    /// The open orders the snapshot shows with no client id, under a venue id no order the
    /// registry holds had, on any market, by instrument then venue id (decision 0154): an
    /// earlier run's order the venue lists by venue id alone, or one placed in the venue's UI.
    /// Nothing counts one on the caps, so the resync seeds no market not seeded before it on
    /// which it shows one; a later resync not showing one there seeds it. On a market seeded
    /// before, one is reported and, as before, put in the view of orders not ours, and the caps
    /// still do not count it; it holds the market's places and amends that could add to its
    /// position while it is shown resting (decision 0158; [`Registry::not_ours_resting`]).
    pub without_cid: Vec<(InstrumentId, VenueOrderId)>,
    /// The orders not ours shown resting that this resync showed gone, by instrument then venue
    /// id, one shown with no venue id first as `None` (decision 0158 items 4 and 8): from a
    /// trustworthy snapshot source, requested at or after each one's stamp plus the venue's
    /// snapshot lag bound, not listing its venue id open.
    pub not_ours_lifted: Vec<(InstrumentId, Option<VenueOrderId>)>,
    /// The venue's snapshot source is not trustworthy (it can be stale or incomplete, or the
    /// venue offers none): the resync seeded no market, so their positions stay unknown and
    /// nothing is built on them (decision 0055).
    pub untrustworthy: bool,
    /// The markets in Killed, in id order: the kill switch's cancel everything goes out again
    /// for each ([`Registry::cancel_everything`]), repeated on each resync (decision 0012).
    pub cancel_everything: Vec<InstrumentId>,
    /// It was a resync the consumer asked mid-epoch, applied by [`Registry::resync_on_demand`]
    /// (decision 0171 item 9): it viewed nothing, and its rows of the orders the registry held
    /// off the Unknown ladder set no price, total or ordering key unless they ended the order or
    /// registered it again as an orphan (one ended Lost that a row showed open, decision 0108).
    pub on_demand: bool,
}

/// A market's position, as the registry knows it.
#[derive(Debug)]
pub(crate) enum MarketState {
    /// Not seeded: the fills accepted so far, for the seed to place.
    Unseeded(Vec<Held>),
    /// Seeded.
    Seeded(Seed),
    /// Seeded, and then a fill could not be placed against the seed: unknown.
    Unsettled,
}

/// A fill accepted before its market was seeded.
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) key: FillKey,
    pub(crate) fill: Placing,
    pub(crate) signed: SignedLots,
}

/// What places a fill against a seed: an order's execution by its order, or a change the venue
/// made itself by its arrival and time alone (decision 0120).
#[derive(Debug)]
pub(crate) enum Placing {
    Order(Placed),
    Venue(VenuePlaced),
}

impl Placing {
    /// When it arrived.
    fn arrived(&self) -> MonoNs {
        match self {
            Placing::Order(f) => f.arrived,
            Placing::Venue(v) => v.arrived,
        }
    }

    /// The latest instant on the local wall clock it can have executed at, when known: an
    /// order's matching-engine time, or a venue fill's matching-engine or publish time.
    fn by(&self) -> Option<WallNs> {
        match self {
            Placing::Order(f) => f.exec,
            Placing::Venue(v) => v.by,
        }
    }
}

/// What places a change the venue made itself against a seed (decision 0120): when it arrived,
/// and the latest instant it can have executed at, its matching-engine time or its publish time
/// (an upper bound on its execution, as the fill ledger holds it), on the local wall clock. No
/// order shows it or leaves it out, so nothing else places it.
#[derive(Copy, Clone, Debug)]
pub(crate) struct VenuePlaced {
    pub(crate) arrived: MonoNs,
    pub(crate) by: Option<WallNs>,
}

impl VenuePlaced {
    pub(crate) fn of(time: Option<FillTime>, arrived: MonoNs) -> VenuePlaced {
        VenuePlaced {
            arrived,
            by: time
                .filter(|t| matches!(t.kind, ExchTsKind::MatchingEngine | ExchTsKind::Publish))
                .map(|t| t.aligned),
        }
    }
}

/// What places a fill against a seed: its order (our client id, and the venue id it names),
/// its cumulative fill, its matching-engine time and when it arrived.
#[derive(Clone, Debug)]
pub(crate) struct Placed {
    pub(crate) cid: ClientOrderId,
    pub(crate) vid: Option<VenueOrderId>,
    pub(crate) qty: Lots,
    pub(crate) cum_after: Option<Lots>,
    pub(crate) exec: Option<WallNs>,
    pub(crate) arrived: MonoNs,
}

impl Placed {
    pub(crate) fn of(
        cid: ClientOrderId,
        vid: Option<VenueOrderId>,
        qty: Lots,
        cum_after: Option<Lots>,
        time: Option<FillTime>,
        arrived: MonoNs,
    ) -> Placed {
        Placed {
            cid,
            vid,
            qty,
            cum_after,
            exec: time
                .filter(|t| t.kind == ExchTsKind::MatchingEngine)
                .map(|t| t.aligned),
            arrived,
        }
    }
}

/// A seeded market.
#[derive(Debug)]
pub(crate) struct Seed {
    /// The snapshot that seeded it; `None` when the consumer seeded it by hand
    /// ([`Registry::seed_position`]), so every later fill counts.
    reference: Option<Box<SeedRef>>,
    /// The position the consumer seeded by hand, as it was seeded: `Some` exactly when
    /// `reference` is `None` (decisions 0067, 0140 item 6).
    hand: Option<SignedLots>,
    /// The inventory as of `folded_to`.
    base: i128,
    /// Every fill counted on the inventory since then arrived after it.
    folded_to: MonoNs,
    /// The fills counted on the inventory since `folded_to`: when each arrived, the time that
    /// places it (an order fill's matching-engine time, or a venue fill's matching-engine or
    /// publish time, decision 0120) and what it moved.
    log: Vec<(MonoNs, Option<WallNs>, i128)>,
}

impl Seed {
    pub(crate) fn by_hand(pos: SignedLots) -> Seed {
        Seed {
            reference: None,
            hand: Some(pos),
            base: i128::from(pos.0),
            folded_to: MonoNs(0),
            log: Vec::new(),
        }
    }
}

/// What a seed's snapshot showed.
#[derive(Debug)]
struct SeedRef {
    watermark: WallNs,
    requested_at: MonoNs,
    /// How the venue read the account (decision 0095): only on one read do the orders it
    /// showed, or did not show, place a fill against the position.
    reads: SnapshotReads,
    /// The orders the registry held on the market before the seed, except those a resync
    /// registered from its snapshot: one may have reached the venue after it read the account,
    /// so the snapshot not showing it does not place its fills (Reviewer B's P1 on PR #80).
    /// One an earlier snapshot showed is among them too: stricter than needed, the safe side.
    unsure: HashSet<ClientOrderId>,
    /// Our orders it showed, with their cumulative fill.
    shown: HashMap<ClientOrderId, Lots>,
    /// Every order it showed, by venue id, with its cumulative fill: an order shown without
    /// our client id (under a non-canonical or another namespace's one, or ended with none) is
    /// still shown. None is open with no client id under a venue id no order held had: a
    /// snapshot showing one seeds nothing there (decision 0154), so a fill of ours is never
    /// placed against what it showed of such an order.
    shown_vids: HashMap<VenueOrderId, Lots>,
    /// The orders the registry held on the market when it was seeded: any other was placed
    /// after it.
    known: HashSet<ClientOrderId>,
    /// The orphans a later resync registered on the market from its snapshot (0005's I7,
    /// decision 0108): shown open after the seed read the account, so the seed holds a fill of
    /// one only when it arrived before the seed was requested or executed at or before its
    /// watermark (Reviewer B's RB840-1 on PR #171). One the seed showed without our client id
    /// is in `known` instead (Codex's r4316124604).
    later: HashSet<ClientOrderId>,
    /// Fills of our orders the registry did not hold that the seed holds only because it did
    /// not show their order (rule 3), not by their arrival or time: each as it was placed, and
    /// what it moved. Registering the order as an orphan, once a later snapshot shows it open,
    /// places them again: those after the seed move the inventory (Codex's r4310559340 on PR
    /// #171), those what the seed showed of its venue id holds do not (Codex's r4317320917); a
    /// trustworthy resync not showing it open drops them.
    absent_only: HashMap<ClientOrderId, Vec<(Placed, i128)>>,
}

/// Where a fill stands against a seed.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Placement {
    /// Count it on the inventory.
    After,
    /// The seeded position holds it; `shown` when the snapshot showed its order, whose fill
    /// count already holds it too.
    InSnapshot { shown: bool },
    /// Nothing places it.
    Unsettled,
}

impl SeedRef {
    /// Whether the seed holds `v`, a change the venue made itself (decision 0120): it arrived
    /// at or before the request, or its time (a matching-engine time, or a publish time
    /// bounding its execution from above) is at or before the watermark. Only those place it,
    /// on either read mode: no order the snapshot shows, or leaves out, says anything of it.
    /// The time is the venue's aligned to the local wall clock (decision 0014), so an alignment
    /// error misplaces `v` in either direction, which the next resync reports as a `Desync`.
    fn holds_venue(&self, v: &VenuePlaced) -> bool {
        v.arrived <= self.requested_at || v.by.is_some_and(|t| t <= self.watermark)
    }

    /// Whether the seed holds `f`, a fill it placed in the snapshot, only because it did not
    /// show the fill's order: neither its arrival, its time nor a shown fill count places it.
    fn by_absence_only(&self, f: &Placed) -> bool {
        self.reads == SnapshotReads::OneInstant
            && f.arrived > self.requested_at
            && !f.exec.is_some_and(|t| t <= self.watermark)
            && !self.shown.contains_key(&f.cid)
            && !f
                .vid
                .as_ref()
                .is_some_and(|v| self.shown_vids.contains_key(v))
    }

    fn place(&self, f: &Placed) -> Placement {
        let before_watermark = f.exec.is_some_and(|t| t <= self.watermark);
        if self.later.contains(&f.cid) {
            // Open after the seed's read, on either read mode: only its arrival or its time
            // places a fill of it before; any other came after (decision 0108).
            return if f.arrived <= self.requested_at || before_watermark {
                Placement::InSnapshot { shown: false }
            } else {
                Placement::After
            };
        }
        let shown = self
            .shown
            .get(&f.cid)
            .or_else(|| f.vid.as_ref().and_then(|v| self.shown_vids.get(v)));
        let held = f.arrived <= self.requested_at
            || match (shown, f.cum_after) {
                // Rules 2 and 3 need the orders and the position read at one instant; on
                // separate reads only the time places the fill (decision 0095).
                _ if self.reads == SnapshotReads::Separate => before_watermark,
                (Some(&shown), Some(cum)) => {
                    if cum > shown {
                        return Placement::After;
                    }
                    true
                }
                (Some(_), None) => before_watermark,
                (None, _) => before_watermark || !self.unsure.contains(&f.cid),
            };
        if held {
            Placement::InSnapshot {
                shown: shown.is_some(),
            }
        } else {
            Placement::Unsettled
        }
    }
}

impl Registry {
    /// The position on `inst`: `None` until a resync seeds it ([`Registry::resync`]), and once a
    /// fill after the seed could not be placed against it.
    pub fn position(&self, inst: InstrumentId) -> Option<SignedLots> {
        match self.markets.get(&inst) {
            Some(MarketState::Seeded(_)) => Some(self.inventory(inst)),
            _ => None,
        }
    }

    /// Whether `inst` is seeded by hand ([`Registry::seed_position`]), not by a resync's
    /// snapshot (decision 0067).
    pub(crate) fn seeded_by_hand(&self, inst: InstrumentId) -> bool {
        matches!(
            self.markets.get(&inst),
            Some(MarketState::Seeded(Seed { hand: Some(_), .. }))
        )
    }

    /// Whether `inst` was seeded flat by hand ([`Registry::seed_position`] with `SignedLots(0)`),
    /// as it was seeded, whatever the fills moved it to since (decision 0140 item 6).
    pub(crate) fn flat_hand_seed(&self, inst: InstrumentId) -> bool {
        matches!(
            self.markets.get(&inst),
            Some(MarketState::Seeded(Seed {
                hand: Some(SignedLots(0)),
                ..
            }))
        )
    }

    /// Whether `inst` is seeded (by a resync or by hand) or unsettled: a retention pass forgets
    /// no record on a market not yet seeded, whose seed's sets read every record there
    /// (decision 0157 item 3f).
    pub(crate) fn market_seeded(&self, inst: InstrumentId) -> bool {
        matches!(
            self.markets.get(&inst),
            Some(MarketState::Seeded(_) | MarketState::Unsettled)
        )
    }

    /// Whether `inst` is seeded by a resync whose seed holds `cid` neither as an order held when
    /// it seeded the market nor as an orphan a later resync registered there: an order an
    /// insert registered after the seed, whose fills count after the seed only while its record
    /// is held (decision 0157 item 3g).
    pub(crate) fn seed_lacks(&self, inst: InstrumentId, cid: ClientOrderId) -> bool {
        matches!(
            self.markets.get(&inst),
            Some(MarketState::Seeded(Seed { reference: Some(r), .. }))
                if !r.known.contains(&cid) && !r.later.contains(&cid)
        )
    }

    /// Where a fill of `inst` the ledger accepted stands, `registered` when its order is one
    /// the registry holds, or one it built and forgot (decision 0157 item 6).
    pub(crate) fn placement(&self, inst: InstrumentId, registered: bool, f: &Placed) -> Placement {
        match self.markets.get(&inst) {
            Some(MarketState::Seeded(Seed {
                reference: Some(r), ..
            })) if !registered || r.known.contains(&f.cid) || r.later.contains(&f.cid) => {
                r.place(f)
            }
            _ => Placement::After,
        }
    }

    /// Where a change the venue made itself on `inst` stands (decision 0120): in the snapshot
    /// that seeded the market when the seed holds it by its arrival or time
    /// ([`SeedRef::holds_venue`]); otherwise after it, so it counts on the inventory, never
    /// leaving the position unknown (the owner's decision of 2026-10-20). A fill the seed's
    /// read already held, timed after the watermark or not timed, and delivered after the seed
    /// is then counted twice (decision 0120's residual), which the next resync's check reports
    /// ([`PositionCheck::Desync`]). On a market seeded by hand, not seeded or unsettled, after.
    pub(crate) fn venue_placement(&self, inst: InstrumentId, v: &VenuePlaced) -> Placement {
        match self.markets.get(&inst) {
            Some(MarketState::Seeded(Seed {
                reference: Some(r), ..
            })) if r.holds_venue(v) => Placement::InSnapshot { shown: false },
            _ => Placement::After,
        }
    }

    /// Keeps `f`, a fill of our order the registry does not hold, which moved the inventory
    /// by `signed` had the seed not held it, when the seed holds it only because it did not
    /// show the order ([`SeedRef::by_absence_only`]): a later snapshot showing the order open
    /// counts it on the inventory as the orphan is registered (decision 0108).
    pub(crate) fn untracked_in_snapshot(
        &mut self,
        inst: InstrumentId,
        f: &Placed,
        signed: SignedLots,
    ) {
        if let Some(MarketState::Seeded(Seed {
            reference: Some(r), ..
        })) = self.markets.get_mut(&inst)
            && r.by_absence_only(f)
        {
            r.absent_only
                .entry(f.cid)
                .or_default()
                .push((f.clone(), i128::from(signed.0)));
        }
    }

    /// Registers `cid`, an orphan on `inst` under `vid`, against the market's seed: the seed
    /// holds a later fill of it only by the fill's arrival or time (Reviewer B's RB840-1 on PR
    /// #171), unless the seed showed it, by `cid` or `vid`, when what it showed places them as
    /// for an order the seed held (Codex's r4316124604); and
    /// the fills of it the seed held only because it did not show it are placed again so: those
    /// after the seed move the inventory now, once (Codex's r4310559340), those what the seed
    /// showed of `vid` holds stay held (Codex's r4317320917), and one nothing places leaves the
    /// position unknown. Should they overflow the inventory, the market's position
    /// is unknown from now on. On a market seeded by hand every fill counted already.
    fn seed_orphan(&mut self, inst: InstrumentId, cid: ClientOrderId, vid: &VenueOrderId) {
        let Some(MarketState::Seeded(Seed {
            reference: Some(r),
            log,
            ..
        })) = self.markets.get_mut(&inst)
        else {
            return;
        };
        if r.shown.contains_key(&cid) || r.shown_vids.contains_key(vid) {
            // The seed showed it under `vid` without our client id: open under a non-canonical
            // or another namespace's client id, or ended (one open with none seeds nothing,
            // decision 0154). What it showed places its fills, as for an order the seed held
            // (Codex's r4316124604 on PR #171), a fill naming only our client id included
            // (Codex's r4316366360).
            r.known.insert(cid);
            if let Some(&cum) = r.shown_vids.get(vid) {
                r.shown.entry(cid).or_insert(cum);
            }
        } else {
            r.later.insert(cid);
        }
        // Each fill the seed held only for not showing the order is placed again, now that the
        // seed's view of it is known: one shown after the seed moves the inventory, one what the
        // seed showed of its venue id holds stays held (Codex's r4317320917 on PR #171), and
        // one nothing places leaves the position unknown.
        let mut moved: i128 = 0;
        let mut unsettled = false;
        for (f, signed) in r.absent_only.remove(&cid).unwrap_or_default() {
            match r.place(&f) {
                Placement::After => {
                    moved += signed;
                    log.push((f.arrived, f.exec, signed));
                }
                Placement::InSnapshot { .. } => {}
                Placement::Unsettled => unsettled = true,
            }
        }
        if unsettled {
            self.markets.insert(inst, MarketState::Unsettled);
            return;
        }
        if moved == 0 {
            return;
        }
        let now = i128::from(self.inventory(inst).0) + moved;
        match i64::try_from(now) {
            Ok(pos) => self.set_inventory(inst, SignedLots(pos)),
            Err(_) => {
                self.markets.insert(inst, MarketState::Unsettled);
            }
        }
    }

    /// Records a fill of `inst` counted as `placement` says, moving the inventory by `signed`
    /// unless the seed holds it: before the seed, held for the seed to place; after it, logged
    /// with its arrival and the latest instant it can have executed at, for a later resync to
    /// fold.
    pub(crate) fn fill_counted(
        &mut self,
        inst: InstrumentId,
        key: FillKey,
        f: Placing,
        signed: SignedLots,
        placement: Placement,
    ) {
        let state = self
            .markets
            .entry(inst)
            .or_insert_with(|| MarketState::Unseeded(Vec::new()));
        match (state, placement) {
            (MarketState::Unseeded(held), _) => held.push(Held {
                key,
                fill: f,
                signed,
            }),
            (state, Placement::Unsettled) => *state = MarketState::Unsettled,
            (MarketState::Seeded(seed), Placement::After) => {
                seed.log.push((f.arrived(), f.by(), i128::from(signed.0)));
            }
            _ => {}
        }
    }

    /// Applies a resync's snapshot, delivered under `key` (decision 0055; the module
    /// documentation gives the rules).
    ///
    /// The Unknown ladder's orders apply first ([`Registry::on_resync`], with `cfg` and
    /// `caps`; call this instead of it, not beside it), then every other order of ours the
    /// snapshot shows as its order update would. Our open orders it shows on a market not yet
    /// seeded that the registry does not hold are registered. From a trustworthy snapshot
    /// source, each market not yet seeded that the caps configure, the snapshot names or a fill
    /// moved is then seeded, unless a fill it holds is unsettled (on a venue whose resync is
    /// separate reads, `caps.snapshot_reads`, every fill not placed by its arrival or time); from any other, none is
    /// ([`ResyncReport::untrustworthy`]). None is seeded on which the snapshot shows an open
    /// order with no client id under a venue id no order the registry holds had, one of ours a
    /// retention pass forgot included ([`ResyncReport::without_cid`], decisions 0154, 0157).
    /// Each market seeded before is compared. Refused whole, nothing applied, when the snapshot
    /// lists a position or one of our orders twice, or a seed overflows.
    ///
    /// From a trustworthy source, every order not ours shown resting, stamped at least the
    /// venue's snapshot lag bound (`caps.snapshot_lag_bound`) before the request, whose venue id
    /// the snapshot does not list open, is shown gone ([`ResyncReport::not_ours_lifted`]); then,
    /// from any source, each open row under another namespace's, a non-canonical or no client id,
    /// under a venue id no order of ours not ended Lost or never sent holds, shows its order
    /// resting, unless its venue id is kept as ended and the row is not from a trustworthy
    /// snapshot requested at least the lag bound after the end's stamp (decision 0158).
    ///
    /// From a trustworthy source requested at least the venue's lag bound after the latest
    /// report that the account's private stream is live ([`Registry::order_entry_stream_live`])
    /// since the latest order-entry epoch end, it views the account's open orders; from any
    /// other, or with no such report, it does not ([`Registry::account_view`], decision 0165).
    pub fn resync(
        &mut self,
        cfg: &LadderConfig,
        caps: &OrderCaps,
        snap: &ResyncSnapshot,
        key: OrderKey,
    ) -> Result<ResyncReport, ResyncError> {
        self.apply_resync(cfg, caps, snap, key, false)
    }

    /// Applies the snapshot of a resync the consumer asked mid-epoch, delivered under `key`
    /// (decision 0171 item 9), as [`Registry::resync`] applies one: 0055's compare at its
    /// watermark, the Unknown ladder, the orphans, the sightings of orders not ours, the seed of
    /// a market not seeded yet, and the report. It differs in three ways:
    /// - it never views the account's open orders (decision 0165): its `requested_at` may lie
    ///   the lag bound after a live report the venue does not yet back (0165 item 4), so a view
    ///   comes only from an epoch's own resync;
    /// - a row of an order the registry holds that is not on the Unknown ladder, unless it is an
    ///   orphan's on a market the snapshot is no evidence of orphans on (it may have been read
    ///   before that market's seed or a resync it was compared with), is applied by
    ///   `OrderRecord::apply_shown`: one of an order already ended, or naming a venue id the
    ///   order's amends superseded, is ignored, as an order update would be; otherwise one showing
    ///   the order ended ends it, as an order update would whatever its key; any other sets the
    ///   order's venue id where it has none, raises its venue cumulative fill and, showing it open
    ///   (an amended row moves no state), moves it to Open, or PartiallyFilled once something is
    ///   filled, as an update showing it open would, but moves nothing else: no price, total,
    ///   ordering key or command in flight. A row read before an amend the stream has since
    ///   confirmed would set the order back, and a venue-less key would untie its later updates.
    ///   The Unknown ladder's rows, such an orphan's rows (which count only the fill they report)
    ///   and the rows that register an order are applied as [`Registry::resync`] applies them;
    /// - its report says it was one ([`ResyncReport::on_demand`]).
    ///
    /// fbc-live applies it with `requested_at` the ask's own time (decision 0171 item 10).
    pub fn resync_on_demand(
        &mut self,
        cfg: &LadderConfig,
        caps: &OrderCaps,
        snap: &ResyncSnapshot,
        key: OrderKey,
    ) -> Result<ResyncReport, ResyncError> {
        self.apply_resync(cfg, caps, snap, key, true)
    }

    /// [`Registry::resync`], or [`Registry::resync_on_demand`] when `on_demand`.
    fn apply_resync(
        &mut self,
        cfg: &LadderConfig,
        caps: &OrderCaps,
        snap: &ResyncSnapshot,
        key: OrderKey,
        on_demand: bool,
    ) -> Result<ResyncReport, ResyncError> {
        self.reap_dropped();
        let mut positions = HashMap::new();
        for &(inst, pos) in &snap.positions {
            if positions.insert(inst, pos).is_some() {
                return Err(ResyncError::DuplicatePosition(inst));
            }
        }
        let mut ours: HashMap<ClientOrderId, &VenueOrderSnapshot> = HashMap::new();
        for o in &snap.orders {
            if let Some(CidMatch::Ours(cid)) = o.cid
                && ours.insert(cid, o).is_some()
            {
                return Err(ResyncError::DuplicateOrder(cid));
            }
        }
        let mut report = ResyncReport {
            without_cid: self.without_cid(snap),
            untrustworthy: caps.snapshot_source != SnapshotSource::Trustworthy,
            cancel_everything: self.entries.killed(),
            on_demand,
            ..ResyncReport::default()
        };
        let seeds = if report.untrustworthy {
            Vec::new()
        } else {
            self.plan_seeds(snap, caps.snapshot_reads, &positions, &ours, &mut report)?
        };

        let ladder: HashSet<ClientOrderId> = self
            .orders
            .iter()
            .filter(|(_, rec)| rec.unknown_since().is_some())
            .map(|(cid, _)| *cid)
            .collect();
        report.ladder = self.on_resync(cfg, caps, snap.watermark, &snap.orders, key);
        let stale = self.stale_markets(snap);
        for o in &snap.orders {
            if let Some(cid) = self.held_order(o)
                && !ladder.contains(&cid)
            {
                if stale.contains(&o.inst) && self.orphans.holds(o.inst, cid) {
                    // A snapshot that may have been read before the one that registered the
                    // orphan, or last showed it, says nothing of what it rests now: only the
                    // fill it reports counts (Codex's r4317320908 on PR #171).
                    self.with_record(cid, |rec| rec.count_venue_fill(o.cum_filled));
                    continue;
                }
                if on_demand {
                    self.with_record(cid, |rec| rec.apply_shown(o, key));
                } else {
                    let u = update_of(o);
                    self.with_record(cid, |rec| rec.apply_update(&u, key));
                }
            }
        }

        for (&cid, o) in &ours {
            if (self.held_order(o).is_none() || self.lost_shown_open(cid, o))
                && matches!(
                    self.markets.get(&o.inst),
                    Some(MarketState::Seeded(_) | MarketState::Unsettled)
                )
            {
                report.untracked.push((cid, o.vid.clone()));
            }
        }
        report.untracked.sort_by_key(|(cid, _)| *cid);
        // The orphans first, so each market's check counts the fills an orphan it registers
        // took before (Codex's r4310661291 on PR #171).
        self.act_on_orphans(snap, &ours, key, &stale, &mut report);

        let mut checked: Vec<InstrumentId> = self
            .markets
            .iter()
            .filter(|(_, s)| !matches!(s, MarketState::Unseeded(_)))
            .map(|(inst, _)| *inst)
            .collect();
        checked.sort();
        for inst in checked {
            let venue = positions.get(&inst).copied().unwrap_or(SignedLots(0));
            report.checks.push(self.check(inst, snap, venue));
        }

        // The orders not ours it shows open come into view, from any source; only a
        // trustworthy one shows the account's open orders (FBC-gzm), and only when requested at
        // least the venue's lag bound after the latest live report since the latest order-entry
        // epoch end (decision 0165), and never one the consumer asked mid-epoch (decision 0171
        // item 9).
        for o in &snap.orders {
            if o.state == VenueOrderState::Open && self.not_ours(o) {
                self.foreign.open(o.inst, Some(&o.vid));
            }
        }
        self.shown_by_snapshot(caps, snap, &mut report);
        if !report.untrustworthy && !on_demand {
            self.foreign
                .viewed(snap.requested_at, caps.snapshot_lag_bound);
        }

        self.register_shown(snap, key, &mut report);
        for plan in seeds {
            self.seed(plan, &mut report);
        }
        report.registered.sort();
        Ok(report)
    }

    /// What `snap` shows of the orders not ours resting (decision 0158 items 1, 4 and 6): from a
    /// trustworthy source, every sighting stamped at least the venue's lag bound before its
    /// request whose venue id it does not list open, under any client id or none, is lifted and
    /// reported; then every open row under another namespace's, a non-canonical or no client id,
    /// under a venue id no order of ours not ended Lost or never sent holds, is shown resting.
    fn shown_by_snapshot(
        &mut self,
        caps: &OrderCaps,
        snap: &ResyncSnapshot,
        report: &mut ResyncReport,
    ) {
        let trustworthy = !report.untrustworthy;
        if trustworthy {
            let listed: HashSet<(InstrumentId, VenueOrderId)> = snap
                .orders
                .iter()
                .filter(|o| o.state == VenueOrderState::Open)
                .map(|o| (o.inst, o.vid.clone()))
                .collect();
            report.not_ours_lifted =
                self.foreign
                    .lift(snap.requested_at, caps.snapshot_lag_bound, &listed);
        }
        for o in &snap.orders {
            if o.state == VenueOrderState::Open
                && !matches!(o.cid, Some(CidMatch::Ours(_)))
                && !self.held_live(&o.vid)
            {
                self.foreign.shown_row(
                    o.inst,
                    &o.vid,
                    snap.requested_at,
                    trustworthy,
                    caps.snapshot_lag_bound,
                );
            }
        }
    }

    /// The seeded markets `snap` is no evidence of orphans on (Codex's r4310661297 on PR #171):
    /// requested before a resync the registry already compared the market with (its check is
    /// [`PositionCheck::Stale`]), or not after the seed's own request. The venue may have read
    /// the account before the seed did, so an order it shows open, or does not show, says
    /// nothing of what the seed held.
    fn stale_markets(&self, snap: &ResyncSnapshot) -> HashSet<InstrumentId> {
        self.markets
            .iter()
            .filter(|(_, state)| match state {
                MarketState::Seeded(seed) => {
                    snap.requested_at < seed.folded_to
                        || seed
                            .reference
                            .as_ref()
                            .is_some_and(|r| snap.requested_at <= r.requested_at)
                }
                _ => false,
            })
            .map(|(inst, _)| *inst)
            .collect()
    }

    /// Acts on the orphans the resync found (0005's I7, decision 0108): registers each open one
    /// from a trustworthy source, or from any other one a live account event also showed,
    /// unless its client id or venue id is another order's of ours or the snapshot is `stale`
    /// for its market ([`Registry::stale_markets`]); then suppresses the adding side of every
    /// market holding orphans that are not terminal, advancing the state generation of each,
    /// and names those markets.
    fn act_on_orphans(
        &mut self,
        snap: &ResyncSnapshot,
        ours: &HashMap<ClientOrderId, &VenueOrderSnapshot>,
        key: OrderKey,
        stale: &HashSet<InstrumentId>,
        report: &mut ResyncReport,
    ) {
        for (cid, vid) in &report.untracked {
            let o = ours[cid];
            let lost = self.lost_shown_open(*cid, o);
            if o.state != VenueOrderState::Open
                || stale.contains(&o.inst)
                || (!lost && (self.orders.contains_key(cid) || self.cid_of(vid).is_some()))
            {
                continue;
            }
            if report.untrustworthy && !self.orphans.seen_live(*cid) {
                continue;
            }
            let mut rec = OrderRecord::seeded_from(*cid, o, snap.requested_at, snap.watermark);
            if let Some(ended) = self.orders.get(cid) {
                // Ended Lost: its fills were counted on it and on the inventory already, and
                // every other id it is indexed by is replaced by the one shown (Reviewer B's
                // RB840-8, Codex's r4315681141 and r4315910340 on PR #171).
                let indexed: Vec<VenueOrderId> = ended
                    .known_vids()
                    .cloned()
                    .chain(self.vids_of(*cid).cloned())
                    .collect();
                rec.carry_over(ended, &o.vid, indexed);
            }
            self.orders.insert(*cid, rec);
            let u = update_of(o);
            self.with_record(*cid, |rec| rec.apply_update(&u, key));
            if !lost {
                // Shown open after the seed: its fills are placed by their arrival and time.
                self.seed_orphan(o.inst, *cid, &o.vid);
            }
            self.orphans.add(o.inst, *cid);
        }
        if !report.untrustworthy {
            self.orphans.forget_live();
            // An order a trustworthy snapshot read after the seed does not show open is no
            // orphan to come.
            for (inst, state) in &mut self.markets {
                if let MarketState::Seeded(Seed {
                    reference: Some(r), ..
                }) = state
                    && !stale.contains(inst)
                {
                    r.absent_only.retain(|cid, _| {
                        ours.get(cid)
                            .is_some_and(|o| o.state == VenueOrderState::Open)
                    });
                }
            }
        }
        report.orphans = self.orphan_markets();
        for &market in &report.orphans {
            // Every resync of a market holding orphans voids what was authorized before: a
            // suppression beginning, an orphan registered (Codex's r4310559351 on PR #171), or
            // an orphan the snapshot shows grown (Codex's r4317002497) changes what the
            // suppression and the caps admit.
            self.orphans.suppress(market);
            self.entries.touch(market);
        }
    }

    /// Whether `o`, a snapshot order under our client id `cid`, shows open an order the registry
    /// holds as ended Lost (Reviewer B's RB840-8 on PR #171): the Unknown ladder ended it on
    /// snapshots that lagged it, so it rests at the venue while it counts on neither cap (of the
    /// resting cap alone while it is kept, decision 0187 item 6). Only one whose venue id names
    /// no other order of ours, is no id an amend of it replaced (Codex's r4315681141 on PR #171),
    /// and is no id the venue itself said ended (Reviewer B's RB840-11), is one; it is an orphan
    /// like any other.
    fn lost_shown_open(&self, cid: ClientOrderId, o: &VenueOrderSnapshot) -> bool {
        o.state == VenueOrderState::Open
            && self.held_order(o) == Some(cid)
            && self.orders.get(&cid).is_some_and(|rec| {
                is_lost(rec.state()) && !rec.is_superseded(&o.vid) && !rec.venue_ended(&o.vid)
            })
    }

    /// The order of ours the registry holds that a snapshot order names: by our client id, or
    /// by a venue id it had; `None` when they name different orders, or another namespace's
    /// or a non-canonical client id names it.
    fn held_order(&self, o: &VenueOrderSnapshot) -> Option<ClientOrderId> {
        let by_vid = self.cid_of(&o.vid);
        match o.cid {
            Some(CidMatch::Foreign(_) | CidMatch::Unparseable) => None,
            Some(CidMatch::Ours(cid)) if self.orders.contains_key(&cid) => {
                by_vid.is_none_or(|v| v == cid).then_some(cid)
            }
            Some(CidMatch::Ours(_)) | None => by_vid,
        }
    }

    /// The open orders `snap` shows with no client id under a venue id no order the registry
    /// holds had, one of ours a retention pass forgot included, by instrument then venue id,
    /// each once ([`ResyncReport::without_cid`], decisions 0154, 0157 item 9).
    fn without_cid(&self, snap: &ResyncSnapshot) -> Vec<(InstrumentId, VenueOrderId)> {
        let mut found: Vec<(InstrumentId, VenueOrderId)> = snap
            .orders
            .iter()
            .filter(|o| {
                o.cid.is_none() && o.state == VenueOrderState::Open && self.cid_of(&o.vid).is_none()
            })
            .map(|o| (o.inst, o.vid.clone()))
            .collect();
        found.sort_by(|(a, x), (b, y)| (a, x.as_str()).cmp(&(b, y.as_str())));
        found.dedup();
        found
    }

    /// Whether a snapshot order is not ours: another namespace's or a non-canonical client id,
    /// or none and a venue id no order the registry holds had.
    fn not_ours(&self, o: &VenueOrderSnapshot) -> bool {
        match o.cid {
            Some(CidMatch::Foreign(_) | CidMatch::Unparseable) => true,
            Some(CidMatch::Ours(_)) => false,
            None => self.cid_of(&o.vid).is_none(),
        }
    }

    /// Registers our open orders the snapshot shows on a market not seeded yet that the
    /// registry does not hold (an earlier run's), whether this resync seeds the market or not,
    /// so a cancel of every order the registry holds reaches them (Reviewer B's P2 on PR #80).
    /// Each counts as sent at the resync's request, so the Unknown ladder's settle and absence
    /// rules apply to it (Reviewer B's RB80-9). One whose venue id names another order of ours
    /// is not registered.
    fn register_shown(&mut self, snap: &ResyncSnapshot, key: OrderKey, report: &mut ResyncReport) {
        for o in &snap.orders {
            if let Some(CidMatch::Ours(cid)) = o.cid
                && o.state == VenueOrderState::Open
                && !self.orders.contains_key(&cid)
                && self.cid_of(&o.vid).is_none()
                && matches!(
                    self.markets.get(&o.inst),
                    None | Some(MarketState::Unseeded(_))
                )
            {
                self.orders.insert(
                    cid,
                    OrderRecord::seeded_from(cid, o, snap.requested_at, snap.watermark),
                );
                let u = update_of(o);
                self.with_record(cid, |rec| rec.apply_update(&u, key));
                report.registered.push(cid);
            }
        }
    }

    /// The seeds this resync makes from a trustworthy snapshot, decided before anything
    /// applies: each market not yet seeded that the caps configure, the snapshot names or a
    /// fill moved, on which it shows no order of `report.without_cid`, whose held fills the
    /// snapshot places.
    fn plan_seeds(
        &self,
        snap: &ResyncSnapshot,
        reads: SnapshotReads,
        positions: &HashMap<InstrumentId, SignedLots>,
        ours: &HashMap<ClientOrderId, &VenueOrderSnapshot>,
        report: &mut ResyncReport,
    ) -> Result<Vec<SeedPlan>, ResyncError> {
        let mut markets: Vec<InstrumentId> = self
            .caps()
            .markets()
            .chain(positions.keys().copied())
            .chain(ours.values().map(|o| o.inst))
            .chain(self.markets.keys().copied())
            .filter(|inst| {
                matches!(
                    self.markets.get(inst),
                    None | Some(MarketState::Unseeded(_))
                )
            })
            .collect();
        markets.sort();
        markets.dedup();
        let mut plans = Vec::new();
        'market: for inst in markets {
            if report.without_cid.iter().any(|(at, _)| *at == inst) {
                // An open order nothing counts on the caps rests there (decision 0154): not
                // seeded, so nothing is built on it, and no fill is placed against what the
                // snapshot showed of that order.
                continue;
            }
            let mut reference = SeedRef {
                watermark: snap.watermark,
                requested_at: snap.requested_at,
                reads,
                unsure: self
                    .orders
                    .values()
                    .filter(|rec| rec.placed().inst == inst && !rec.from_snapshot())
                    .map(OrderRecord::cid)
                    .collect(),
                shown: HashMap::new(),
                shown_vids: HashMap::new(),
                known: HashSet::new(),
                later: HashSet::new(),
                absent_only: HashMap::new(),
            };
            // Our orders it shows: one the registry holds by its id (an order shown under our
            // client id and another order's venue id by neither), or one to register.
            for o in snap.orders.iter().filter(|o| o.inst == inst) {
                reference.shown_vids.insert(o.vid.clone(), o.cum_filled);
                if let Some(cid) = self.held_order(o) {
                    reference.shown.insert(cid, o.cum_filled);
                } else if let Some(CidMatch::Ours(cid)) = o.cid
                    && !self.orders.contains_key(&cid)
                {
                    reference.shown.insert(cid, o.cum_filled);
                }
            }
            let overflow = ResyncError::Overflow(inst);
            let mut pos = i128::from(positions.get(&inst).map_or(0, |p| p.0));
            let mut folded_to = snap.requested_at;
            let mut after: HashMap<ClientOrderId, i128> = HashMap::new();
            let held: &[Held] = match self.markets.get(&inst) {
                Some(MarketState::Unseeded(held)) => held,
                _ => &[],
            };
            for h in held {
                let f = match &h.fill {
                    Placing::Order(f) => f,
                    // Only its arrival or its time places a venue fill in the snapshot, and no
                    // order shows one to be after it (decision 0120).
                    Placing::Venue(v) if reference.holds_venue(v) => continue,
                    Placing::Venue(_) => {
                        report.unsettled.push((inst, h.key.clone()));
                        continue 'market;
                    }
                };
                match reference.place(f) {
                    Placement::Unsettled => {
                        report.unsettled.push((inst, h.key.clone()));
                        continue 'market;
                    }
                    Placement::InSnapshot { .. } => {}
                    Placement::After => {
                        pos += i128::from(h.signed.0);
                        folded_to = folded_to.max(f.arrived);
                        *after.entry(f.cid).or_insert(0) += i128::from(f.qty.get());
                    }
                }
            }
            let pos = i64::try_from(pos).map_err(|_| overflow.clone())?;
            let mut baselines = Vec::new();
            for (&cid, &cum) in &reference.shown {
                let extra = after.get(&cid).copied().unwrap_or(0);
                let total = i64::try_from(i128::from(cum.get()) + extra)
                    .ok()
                    .and_then(Lots::new)
                    .ok_or(overflow.clone())?;
                baselines.push((cid, total));
            }
            baselines.sort();
            plans.push(SeedPlan {
                inst,
                pos: SignedLots(pos),
                folded_to,
                baselines,
                reference,
            });
        }
        Ok(plans)
    }

    /// Applies one planned seed: sets the fill count of each order it shows that the registry
    /// holds (those [`Registry::register_shown`] registered included) to the cumulative fill it
    /// showed plus the fills after it, and the position.
    fn seed(&mut self, plan: SeedPlan, report: &mut ResyncReport) {
        let SeedPlan {
            inst,
            pos,
            folded_to,
            baselines,
            mut reference,
        } = plan;
        for (cid, cum) in baselines {
            if self.orders.contains_key(&cid) {
                self.with_record(cid, |rec| rec.set_cum_fills(cum));
            }
        }
        reference.known = self
            .orders
            .values()
            .filter(|rec| rec.placed().inst == inst)
            .map(OrderRecord::cid)
            .collect();
        self.set_inventory(inst, pos);
        self.markets.insert(
            inst,
            MarketState::Seeded(Seed {
                reference: Some(Box::new(reference)),
                hand: None,
                base: i128::from(pos.0),
                folded_to,
                log: Vec::new(),
            }),
        );
        report.seeded.push((inst, pos));
    }

    /// Compares a seeded market's position with the venue's `venue` in `snap`.
    fn check(
        &mut self,
        inst: InstrumentId,
        snap: &ResyncSnapshot,
        venue: SignedLots,
    ) -> PositionCheck {
        let Some(MarketState::Seeded(seed)) = self.markets.get_mut(&inst) else {
            return PositionCheck::Unsettled(inst);
        };
        if snap.requested_at < seed.folded_to {
            return PositionCheck::Stale(inst);
        }
        let mut kept = Vec::new();
        for (arrived, by, signed) in seed.log.drain(..) {
            if arrived <= snap.requested_at {
                seed.base += signed;
            } else {
                kept.push((arrived, by, signed));
            }
        }
        seed.log = kept;
        seed.folded_to = snap.requested_at;
        let as_of = seed.base
            + seed
                .log
                .iter()
                .filter(|(_, by, _)| by.is_some_and(|t| t <= snap.watermark))
                .map(|(_, _, signed)| signed)
                .sum::<i128>();
        if as_of == i128::from(venue.0) {
            PositionCheck::Agrees {
                inst,
                position: venue,
            }
        } else {
            PositionCheck::Desync {
                inst,
                venue,
                ledger: i64::try_from(as_of).ok().map(SignedLots),
            }
        }
    }
}

/// A seed decided before anything applies.
struct SeedPlan {
    inst: InstrumentId,
    pos: SignedLots,
    folded_to: MonoNs,
    baselines: Vec<(ClientOrderId, Lots)>,
    reference: SeedRef,
}
