//! The Unknown ladder (decision 0005's I5 and I9; design §4.9): how the OMS resolves an order
//! whose fate it does not know, without ever placing or amending it again.
//!
//! An order goes on the ladder when it is Unknown (an unanswered placement, one the venue does
//! not know, or a per-item Unknown; [`OrderRecord::on_outcome`](crate::OrderRecord::on_outcome)),
//! when an amend or cancel on it goes unanswered or the venue does not know it, or when the
//! ladder's pass finds a command on it older than the intent timeout: a placement sent and
//! unanswered that long moves to Unknown, and an amend or cancel in flight that long escalates.
//! While on the ladder, an order counts as fully resting for every cap (an Unknown order's
//! [`resting`](crate::OrderRecord::resting) is its whole unfilled total), gets no
//! [`Live`](crate::Live) permit, so it is never amended, and its client id is never placed
//! again ([`Registry::insert`]).
//!
//! On the ladder:
//! 1. It is queried once, by the reference the venue's `query_refs` declare, and the answer
//!    is awaited for the intent timeout at most
//!    ([`QueryOrder::reference`]); a client id always exists. An answer showing the order
//!    resting with nothing in flight and no amend or cancel whose fate is unanswered (step 3),
//!    or ended, resolves it ([`LadderResolution::Resolved`]), an open order still counting
//!    against the caps; one naming another order than the one queried applies nothing
//!    ([`LadderResolution::TargetMismatch`]). An Unknown order shown resting with a cancel
//!    still in flight stays on the ladder.
//! 2. A query that cannot be built, goes unanswered or is inconclusive (the venue does not
//!    find the order, or shows it with a command still in flight) leaves it to resyncs, and the
//!    ladder asks for one on every pass ([`LadderPlan::resync`]). A resync showing the order
//!    applies there as the query's answer would. An order whose venue id an unconfirmed amend
//!    may have replaced, on a venue whose amend gives a new id, shown resting under another
//!    id than the one its record holds, is not settled by it: only the snapshot's cumulative
//!    fill counts, since its price and total would confirm the amend while the record kept
//!    the retired id, and a tombstone by client id follows. With a [`SnapshotSource::Trustworthy`] source, an order absent from
//!    the configured number of snapshots in a row, each with a watermark at least its sent
//!    time plus the settle time (or the venue's snapshot lag bound when longer:
//!    [`LadderConfig::absence_settle`], decision 0109), ends [`TerminalKind::Lost`] and is counted
//!    ([`Registry::lost`]). Lost so, it rests nothing, which frees the resting cap, but no final
//!    fill count came with its end: it is kept, keeping what it may have filled unheard on its
//!    [`exposure`](crate::OrderRecord::exposure), so the inventory cap, Exit's admission and
//!    the planner's sizing still count it ([`Registry::held_unheard`]). The ladder's next pass
//!    stamps it, and plans a query of it once that stamp is at least the venue's snapshot lag
//!    bound before the pass, then again each maximum time unknown after the last planned, never
//!    while one is awaited, any still unanswered the intent timeout after its planning given
//!    up, acknowledged or not ([`LadderPlan::queries`]); by its client id alone when an amend
//!    unanswered as it ended, or one confirmed naming no new id, may have moved its venue id.
//!    Only a query a pass planned of it kept is its query: one planned while it was on the
//!    ladder and sent after it ended is recorded nowhere ([`Registry::query_sent`]). An answer
//!    showing it ended with its cumulative fill releases it ([`LadderResolution::Released`]),
//!    leaving only what the venue reported, but when an amend may have moved its venue id only
//!    one under a venue id it never held does: one under an id it held may be the retired
//!    leg's, and only its fill counts. So do its fills once heard up to the most it may have
//!    filled; nothing else does, no order event after its end, snapshot, position check or time
//!    among them, but a trustworthy resync showing an order ended Lost open again, which
//!    registers it as a live order of ours counting its whole total on both caps (decision
//!    0108; decision 0187). An order whose sent time was never recorded
//!    ([`Registry::placement_sent`]), or whose venue id an unconfirmed amend may have replaced
//!    on a venue whose amend gives a new id, is never found absent: a snapshot may show it
//!    under an id the record does not know.
//! 3. Still on the ladder after the configured maximum, a tombstone cancel names it by client
//!    id, and again each maximum after; accepted for good it ends the order Canceled, refused
//!    because the order already ended, Lost ([`Registry::tombstone_sent`]). Neither end carries
//!    a final fill count: as after an absence, the order rests nothing but is kept, queried and
//!    released as step 2 says, the stamp being the time given with the answer (decision 0187).
//!    Until every
//!    tombstone sent, every amend or cancel whose outcome went unanswered (the one that put
//!    the order on the ladder among them), and every one replaced in flight while the order is
//!    on the ladder, is answered (not sent, refused other than as already ended, confirmed,
//!    or, an amend, accepted for good or settled by a later total), the order stays on the
//!    ladder whatever a query answer or resync shows of it: an earlier command, unanswered,
//!    may still remove it after a later one is refused (FBC-e90m, FBC-tjey). A cancel's
//!    acceptance is not the order ended (a fill may race it, 0080): its terminal event, a
//!    trustworthy resync's absence or a tombstone ends it. A venue whose cancels cannot name
//!    a client id gets none ([`LadderPlan::no_tombstone`]).
//!
//! Every number is the consumer's ([`LadderConfig`], decision 0009). The OMS reads no clock:
//! the consumer runs [`Registry::ladder`] on its journaled timer with the timer's time.

use std::fmt;
use std::time::Duration;

use fbc_core::{
    CidMatch, ClientOrderId, InstrumentId, Lots, MonoNs, OrderCaps, OrderRef, OrderUpdate,
    QueryAnswer, QueryOrder, RefKind, RpcId, Side, SnapshotSource, SubmitOutcome, VenueOrderId,
    VenueOrderSnapshot, VenueOrderState, WallNs,
};

use crate::gateway::ControlCommand;
use crate::permit::{self, PermittedCommand};
use crate::record::{Intent, LadderStep, OrdState, OrderKey, OrderRecord, TerminalKind};
use crate::registry::{OmsError, Registry};

/// The Unknown ladder's numbers: the consumer's configuration, with no defaults.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct LadderConfig {
    intent_timeout: Duration,
    settle: Duration,
    max_unknown: Duration,
    absent_snapshots: u8,
}

/// A [`LadderConfig`] the OMS refuses.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum LadderConfigError {
    /// The intent timeout is zero: every command would escalate the moment it is sent.
    ZeroIntentTimeout,
    /// The maximum time on the ladder is zero: every order would be tombstoned at once.
    ZeroMaxUnknown,
    /// No snapshot would be needed to declare an order lost.
    ZeroAbsentSnapshots,
}

impl fmt::Display for LadderConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LadderConfigError::ZeroIntentTimeout => {
                write!(f, "the ladder's intent timeout is zero")
            }
            LadderConfigError::ZeroMaxUnknown => {
                write!(f, "the ladder's maximum time unknown is zero")
            }
            LadderConfigError::ZeroAbsentSnapshots => {
                write!(
                    f,
                    "the ladder needs no absent snapshot to declare an order lost"
                )
            }
        }
    }
}

impl std::error::Error for LadderConfigError {}

impl LadderConfig {
    /// The ladder's numbers: how long a command may stay in flight before it escalates
    /// (`intent_timeout`), how long after an order was sent a snapshot's watermark must be for
    /// its absence to count (`settle`; never shorter, in effect, than the venue's snapshot lag
    /// bound: [`LadderConfig::absence_settle`]), how long an order stays on the ladder before a
    /// tombstone cancel (`max_unknown`), and how many such snapshots in a row must miss it
    /// before it is lost (`absent_snapshots`). Refused when one of them would make the ladder
    /// act at once.
    pub fn new(
        intent_timeout: Duration,
        settle: Duration,
        max_unknown: Duration,
        absent_snapshots: u8,
    ) -> Result<LadderConfig, LadderConfigError> {
        if intent_timeout.is_zero() {
            return Err(LadderConfigError::ZeroIntentTimeout);
        }
        if max_unknown.is_zero() {
            return Err(LadderConfigError::ZeroMaxUnknown);
        }
        if absent_snapshots == 0 {
            return Err(LadderConfigError::ZeroAbsentSnapshots);
        }
        Ok(LadderConfig {
            intent_timeout,
            settle,
            max_unknown,
            absent_snapshots,
        })
    }

    /// How long a command may stay in flight before it escalates to the ladder.
    pub fn intent_timeout(&self) -> Duration {
        self.intent_timeout
    }

    /// How long after an order was sent a snapshot's watermark must be for its absence to
    /// count.
    pub fn settle(&self) -> Duration {
        self.settle
    }

    /// How long an order stays on the ladder before a tombstone cancel, and between them.
    pub fn max_unknown(&self) -> Duration {
        self.max_unknown
    }

    /// How many trustworthy snapshots in a row must miss an order before it is lost.
    pub fn absent_snapshots(&self) -> u8 {
        self.absent_snapshots
    }

    /// How long after an order was sent a snapshot's watermark must be for its absence to count
    /// on the venue `caps` describe: the settle time, or the venue's declared snapshot lag
    /// bound when that is longer (`OrderCaps::snapshot_lag_bound`, decision 0109). A snapshot
    /// within the bound may not yet show an order the venue holds, so no settle shorter than
    /// it, zero included, ends a resting order Lost early.
    pub fn absence_settle(&self, caps: &OrderCaps) -> Duration {
        self.settle.max(caps.snapshot_lag_bound)
    }
}

/// What one pass of the ladder ([`Registry::ladder`]) asks the consumer to send: queries and
/// tombstone cancels, and whether a resync is wanted. Nothing in it places or amends an order.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LadderPlan {
    /// The orders this pass put on the ladder: a placement or a command in flight past the
    /// intent timeout.
    pub escalated: Vec<ClientOrderId>,
    /// One query per order newly on the ladder, and one per kept order due one (decision 0187
    /// item 4; [`Registry::held_unheard`]), by a reference the venue's `query_refs` declare:
    /// its request is recorded with [`Registry::query_sent`].
    pub queries: Vec<(ClientOrderId, ControlCommand)>,
    /// An order on the ladder waits for a resync.
    pub resync: bool,
    /// The tombstone cancels due, each naming its order by client id: each is recorded with
    /// [`Registry::tombstone_sent`] once sent.
    pub tombstones: Vec<(ClientOrderId, PermittedCommand)>,
    /// The orders a tombstone is due for, on a venue whose single cancel cannot name a client
    /// id: none is built.
    pub no_tombstone: Vec<ClientOrderId>,
}

/// What an answer to a ladder query did.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum LadderResolution {
    /// The order left the ladder, in this state: the venue showed it resting with nothing in
    /// flight and no tombstone, amend or cancel whose fate is unanswered, or ended.
    Resolved(OrdState),
    /// The venue did not settle it: resyncs decide ([`LadderPlan::resync`]). For a kept order's
    /// query (decision 0187 item 4), the answer showed the order open or did not find it, or,
    /// when an amend may have moved its venue id, showed it ended under a venue id it held (its
    /// cumulative fill counted), or the query went unanswered, was not sent or was refused: the
    /// query is spent, the order stays kept, and the ladder plans the next a maximum time
    /// unknown after this one was planned.
    Inconclusive,
    /// The answer carries the query's request but names another order than the one queried
    /// (another client id, or a venue id another order of ours holds, in the query's target or
    /// in the snapshot answering a query by client id alone): nothing of it applies to either
    /// order, the query is spent and resyncs decide.
    TargetMismatch,
    /// Not the answer to a ladder query the registry holds, or its order is no longer on the
    /// ladder nor kept awaiting it: nothing changed.
    Ignored,
    /// The answer to a kept order's query showed it ended, filled, canceled, rejected or
    /// expired, with its cumulative fill, which raised the fill the venue reported on it, under
    /// a venue id it never held when an amend may have moved its id, or under one it held that
    /// brought the venue's count to the most it may have filled: the order is released and
    /// keeps only what the venue reported, its ending unchanged (decision 0187 items 2 and 4).
    Released,
}

/// An order of ours that ended with no final fill count from the venue and keeps what it may
/// have filled unheard on the inventory cap ([`Registry::held_unheard`], decision 0187 item 5).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct HeldUnheard {
    /// The order.
    pub cid: ClientOrderId,
    /// Its market.
    pub inst: InstrumentId,
    /// Its side, whose inventory headroom it holds.
    pub side: Side,
    /// What it keeps beyond the fills the venue reported that the inventory does not hold yet:
    /// the most it may still have filled unheard.
    pub qty: Lots,
}

/// What a resync did to the orders on the ladder ([`Registry::on_resync`]).
#[derive(Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct ResyncApplied {
    /// The orders the snapshot resolved, with their state.
    pub resolved: Vec<(ClientOrderId, OrdState)>,
    /// The orders it ended Lost.
    pub lost: Vec<ClientOrderId>,
}

impl Registry {
    /// Records when the placement of `cid` was sent: `at` on the shard's monotonic clock (the
    /// intent timeout runs from it) and `wall` on the wall clock snapshot watermarks are
    /// aligned to (the settle time runs from it). The same instants again change nothing;
    /// others are refused. For a client id within the span of the orders a retention pass
    /// forgot, nothing is recorded and nothing refused (decision 0157 item 6).
    pub fn placement_sent(
        &mut self,
        cid: ClientOrderId,
        at: MonoNs,
        wall: WallNs,
    ) -> Result<(), OmsError> {
        self.reap_dropped();
        if self.forgot_any(cid) {
            return Ok(());
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        match rec.sent_at() {
            Some(known) if known != (at, wall) => Err(OmsError::SentRecorded(cid)),
            _ => {
                rec.set_sent(at, wall);
                Ok(())
            }
        }
    }

    /// One pass of the Unknown ladder at `now`, the consumer's journaled timer's time.
    ///
    /// A PendingNew order sent at least the intent timeout ago moves to Unknown, and an order
    /// with an amend or cancel in flight that long goes on the ladder ([`LadderPlan::escalated`]).
    /// Each order on the ladder then takes its step: a query when one is due, a resync while
    /// resyncs decide, and a tombstone cancel by client id once it has been on the ladder the
    /// maximum time, and again each maximum after. Orders in client id order.
    ///
    /// The pass also stamps with `now` each kept order an absence ended Lost since the last
    /// pass, then, in client id order, plans a query of each kept order by a reference the
    /// venue's `query_refs` declare and the order has: the first once its stamp is at least the
    /// venue's snapshot lag bound (`caps.snapshot_lag_bound`) before `now`, then each maximum time
    /// unknown after the last planned, never while one of its queries is awaited (decision 0187
    /// items 3 and 4; [`Registry::held_unheard`]). Any still unanswered at a pass at least the
    /// intent timeout after its planning is given up there, acknowledged or not, as an order's
    /// query on the ladder is, so the next comes the maximum time unknown after it was planned;
    /// one never reported sent ([`Registry::query_sent`]) awaits nothing, and the next planned
    /// replaces it. An order whose venue id may name a leg an amend retired (an amend of it
    /// unanswered as it ended, or one confirmed naming no new id, on a venue whose amend gives
    /// the order a new id) is queried by its client id alone, so not at all where the venue's
    /// queries name no client id; an order no declared reference names is never queried.
    pub fn ladder(&mut self, cfg: &LadderConfig, caps: &OrderCaps, now: MonoNs) -> LadderPlan {
        self.reap_dropped();
        let mut plan = LadderPlan::default();
        // Forget the queries no order awaits any more: it left the ladder (an event resolved
        // it, or it ended) or gave its query up, and the result may never come.
        let orders = &self.orders;
        self.queries
            .retain(|rpc, cid| orders[cid].awaits_query(*rpc));
        let mut kept: Vec<ClientOrderId> = self
            .orders
            .iter()
            .filter(|(_, rec)| rec.is_kept())
            .map(|(cid, _)| *cid)
            .collect();
        kept.sort();
        let times = (cfg.max_unknown, cfg.intent_timeout);
        for cid in kept {
            let rec = self.orders.get_mut(&cid).expect("listed above");
            rec.stamp_unheard(now);
            let query = kept_query_of(rec, caps);
            if query.reference(caps.query_refs).is_some()
                && rec.plan_unheard_query(caps.snapshot_lag_bound, times, now)
            {
                plan.queries.push((cid, ControlCommand::Query(query)));
            }
        }
        let mut cids: Vec<ClientOrderId> = self
            .orders
            .iter()
            .filter(|(_, rec)| !rec.state().is_terminal())
            .map(|(cid, _)| *cid)
            .collect();
        cids.sort();
        let origin = self.instance();
        for cid in cids {
            let rec = self.orders.get_mut(&cid).expect("listed above");
            if rec.unknown_since().is_none() {
                if !escalate(rec, cfg, now) {
                    continue;
                }
                plan.escalated.push(cid);
            }
            step(rec, cfg, caps, now, &mut plan);
            let since = rec
                .tombstone_at()
                .or(rec.unknown_since())
                .expect("the order is on the ladder");
            if now >= since + cfg.max_unknown {
                rec.set_tombstone_at(now);
                match permit::tombstone_of(rec, caps, origin) {
                    Some(cmd) => plan.tombstones.push((cid, cmd)),
                    None => plan.no_tombstone.push(cid),
                }
            }
        }
        plan
    }

    /// Each kept order of ours, one that ended with no final fill count from the venue (Lost by
    /// absence, Lost by a tombstone refused as already ended, or Canceled by a tombstone
    /// accepted) and still keeps what it may have filled unheard on its
    /// [`exposure`](crate::OrderRecord::exposure), with its market, side and the quantity it
    /// keeps beyond what the venue reported, in client id order (decision 0187 item 5). Each
    /// leaves the list once released: by the answer to a query of it showing it ended with its
    /// cumulative fill, under a venue id it never held when an amend may have moved its id
    /// ([`Registry::on_query_answer`], [`LadderResolution::Released`]), or by its fills, or the
    /// venue's cumulative fill, reaching the most it may have filled, which leaves it nothing to
    /// keep. A fill of it heard meanwhile takes its quantity off. No order event after its end,
    /// snapshot, position check or time releases it, but a trustworthy resync showing an order
    /// ended Lost open again registers it as a live order of ours, counting its whole total on
    /// both caps, and it leaves the list (decision 0108).
    ///
    /// The consumer shows it as why that side's inventory headroom is smaller than its position
    /// and resting orders explain, and keeps running the ladder's passes and sending the queries
    /// they plan ([`LadderPlan::queries`]) so the answer that releases it comes. One the venue
    /// cannot be asked about (no reference its `query_refs` declare names it) stays until its
    /// fills reach that most or the process ends.
    pub fn held_unheard(&self) -> Vec<HeldUnheard> {
        let mut held: Vec<HeldUnheard> = self
            .orders
            .values()
            .filter_map(|rec| {
                let placed = rec.placed();
                rec.held_unheard().map(|qty| HeldUnheard {
                    cid: placed.cid,
                    inst: placed.inst,
                    side: placed.side,
                    qty,
                })
            })
            .collect();
        held.sort_by_key(|h| h.cid);
        held
    }

    /// Records the request the ladder's query for `cid` was sent under, which its answer or
    /// outcome names: the query of an order on the ladder in the step that queries it, awaited
    /// until answered or given up, or the query a pass planned of a kept order and not yet
    /// reported sent, awaited until answered, spent or given up (decision 0187 item 4). Any
    /// other query is recorded nowhere, so the registry awaits nothing of it and ignores its
    /// answer and outcome ([`LadderResolution::Ignored`]): one planned while the order was on
    /// the ladder that it left before the query was reported sent, as when it ended kept (but
    /// reported after a pass planned the kept order's query and before that query's own report,
    /// it is taken as that query, since the queries of one order are told apart by the order
    /// of their reports alone, and the kept order's own query, reported next, is recorded
    /// nowhere) or was resolved, one the ladder gave up for resyncs before it was reported
    /// sent, and one planned of a kept order released before it was reported sent. Nor is
    /// anything recorded for a client id within the span of the orders a retention pass
    /// forgot: the order has left the ladder (decision 0157 item 6). An error only for a client
    /// id the registry never held.
    pub fn query_sent(&mut self, cid: ClientOrderId, rpc: RpcId) -> Result<(), OmsError> {
        self.reap_dropped();
        if self.forgot_any(cid) {
            return Ok(());
        }
        let rec = self.orders.get_mut(&cid).ok_or(OmsError::UnknownCid(cid))?;
        if !rec.unheard_query_sent(rpc) {
            if rec.ladder_step() != Some(LadderStep::Querying) {
                return Ok(());
            }
            rec.set_query_rpc(Some(rpc));
        }
        self.queries.insert(rpc, cid);
        Ok(())
    }

    /// Whether the registry awaits the answer to the query `rpc` it recorded
    /// ([`Registry::query_sent`]): its order is on the ladder waiting for it, or is kept and
    /// awaits it (decision 0187 item 4). The ladder's pass forgets one no longer awaited.
    pub fn awaits_query(&self, rpc: RpcId) -> bool {
        self.queries
            .get(&rpc)
            .is_some_and(|cid| self.orders[cid].awaits_query(rpc))
    }

    /// Applies the answer to a ladder query, under the key the consumer gives its envelope, on
    /// the venue `caps` describe. The order the venue shows applies as its order update would
    /// ([`OrderRecord::apply_update`](crate::OrderRecord::apply_update)); resting with nothing
    /// in flight, or ended, the order leaves the ladder. Not found, or shown with a command
    /// still in flight, or with a tombstone, amend or cancel whose fate is not yet answered
    /// (it may still remove the order; FBC-e90m, FBC-tjey), it is left to resyncs; so it is,
    /// only the answer's cumulative fill
    /// counting, when shown resting under another venue id than the record's while, on a
    /// venue whose amend gives the order a new id, an unconfirmed amend may have replaced the
    /// record's (FBC-wua8). An
    /// answer naming another order than the one queried (another client id, or a venue id
    /// another order of ours holds, in its target or in its snapshot) applies nothing to
    /// either order: the query is spent and resyncs decide
    /// ([`LadderResolution::TargetMismatch`]).
    ///
    /// The answer to a kept order's query (decision 0187 items 2 and 4) is judged by the same
    /// guards. Showing the order ended (filled, canceled, rejected or expired), its cumulative
    /// fill raises the fill the venue reported on the order, its ending unchanged, and the
    /// order is released ([`LadderResolution::Released`]). But when an amend may have moved its
    /// venue id (an amend of it unanswered as it ended, or one confirmed naming no new id, on a
    /// venue whose amend gives the order a new id), one showing it ended under a venue id it
    /// held may be the retired leg's: its cumulative fill counts and releases the order only by
    /// reaching the most it may have filled, and otherwise the query is spent and the order
    /// stays kept ([`LadderResolution::Inconclusive`]). Showing it open, not finding it, or
    /// naming another order, it releases nothing and applies nothing to the record: the query is
    /// spent and the order stays kept, queried again a maximum time unknown after this query was
    /// planned. Whatever an answer naming the order shows, ended, open or amended, its venue id
    /// names the order from then on, as a fill's does ([`Registry::apply_fill`]), so a later
    /// fill or update naming only that id reaches it, a fill counting on it and toward its
    /// release; the record's own venue id is unchanged.
    pub fn on_query_answer(
        &mut self,
        caps: &OrderCaps,
        answer: &QueryAnswer,
        key: OrderKey,
    ) -> LadderResolution {
        self.reap_dropped();
        let Some((cid, asked)) = self.take_query(answer.rpc()) else {
            return LadderResolution::Ignored;
        };
        // Our queries always name the order by our client id, with a venue id it has. A venue
        // id another order of ours holds names that order, whether the query or the snapshot
        // carries it: a query by client id alone accepts a snapshot under any venue id
        // ([`QueryAnswer::new`]), and applying one held by another order would hand the
        // queried record that order's id and state (FBC-k2w9). As in a resync, it is refused.
        let target = answer.target();
        let ours_or_free = |v: &VenueOrderId| self.cid_of(v).is_none_or(|by_vid| by_vid == cid);
        let names_it = target.client() == Some(cid)
            && target.venue().is_none_or(ours_or_free)
            && answer.found().is_none_or(|snap| ours_or_free(&snap.vid));
        if !names_it {
            if asked == Asked::Ladder {
                self.with_record(cid, |rec| rec.set_ladder_step(LadderStep::Resync));
            }
            return LadderResolution::TargetMismatch;
        }
        if asked == Asked::Kept {
            let Some(snap) = answer.found() else {
                return LadderResolution::Inconclusive;
            };
            // Judged against the venue ids the order held before this answer, then its venue id
            // names the order, as a fill's does, whatever it shows: the guard above refused one
            // another order of ours holds.
            let released = self.with_record(cid, |rec| rec.release_on_answer(caps, snap));
            self.index_vid(cid, &snap.vid);
            return if released {
                LadderResolution::Released
            } else {
                LadderResolution::Inconclusive
            };
        }
        match answer.found() {
            Some(snap) => {
                let u = update_of(snap);
                self.with_record(cid, |rec| {
                    if rec.shown_elsewhere(caps, snap) {
                        rec.count_venue_fill(snap.cum_filled);
                        rec.set_ladder_step(LadderStep::Resync);
                        return LadderResolution::Inconclusive;
                    }
                    rec.apply_update(&u, key);
                    resolve(rec).map_or(LadderResolution::Inconclusive, LadderResolution::Resolved)
                })
            }
            None => self.with_record(cid, |rec| {
                rec.set_ladder_step(LadderStep::Resync);
                LadderResolution::Inconclusive
            }),
        }
    }

    /// Applies the outcome of a ladder query's request: unanswered, not sent or refused, the
    /// query was inconclusive and resyncs decide; accepted, its answer is still to come. A kept
    /// order's query so answered is spent and releases nothing: the order stays kept, queried
    /// again a maximum time unknown after this query was planned (decision 0187 item 4).
    pub fn on_query_outcome(&mut self, rpc: RpcId, outcome: &SubmitOutcome) -> LadderResolution {
        self.reap_dropped();
        if matches!(outcome, SubmitOutcome::Accepted { .. }) {
            return LadderResolution::Ignored;
        }
        let Some((cid, asked)) = self.take_query(rpc) else {
            return LadderResolution::Ignored;
        };
        if asked == Asked::Ladder {
            self.with_record(cid, |rec| rec.set_ladder_step(LadderStep::Resync));
        }
        LadderResolution::Inconclusive
    }

    /// Applies a resync snapshot of the venue's open orders, taken at `watermark` and
    /// delivered under `key`, to the orders on the ladder.
    ///
    /// An order on the ladder the snapshot shows (by our client id, or by a venue id it had)
    /// applies there as an order update would; resting with nothing in flight and no
    /// tombstone, amend or cancel whose fate is unanswered (FBC-e90m, FBC-tjey), or ended, it
    /// leaves the ladder. An order whose client id and venue id the snapshot names apart is
    /// only counted as shown; so is one it shows resting under another venue id than the
    /// record's while an unconfirmed amend may have replaced the record's on a venue whose
    /// amend gives a new id, its cumulative fill counted too. With a [`SnapshotSource::Trustworthy`] source, an order on the ladder the
    /// snapshot does not show, sent at least the settle time before the watermark (or the
    /// venue's snapshot lag bound when that is longer: [`LadderConfig::absence_settle`],
    /// decision 0109), counts one absence, and the configured number in a row ends it Lost,
    /// counted; a snapshot showing it starts the count again. An order with no recorded sent time, or
    /// whose venue id an unconfirmed amend may have replaced, never counts as absent.
    pub fn on_resync(
        &mut self,
        cfg: &LadderConfig,
        caps: &OrderCaps,
        watermark: WallNs,
        orders: &[VenueOrderSnapshot],
        key: OrderKey,
    ) -> ResyncApplied {
        self.reap_dropped();
        let mut applied = ResyncApplied::default();
        let mut shown = std::collections::HashSet::new();
        for snap in orders {
            let by_vid = self.cid_of(&snap.vid);
            let by_cid = match snap.cid {
                // Another namespace's or a non-canonical client id names no order of ours, as
                // for an order update: nothing of it applies by its venue id, though an order
                // of ours holding that id is not counted absent.
                Some(CidMatch::Foreign(_) | CidMatch::Unparseable) => {
                    shown.extend(by_vid);
                    continue;
                }
                Some(CidMatch::Ours(cid)) if self.orders.contains_key(&cid) => Some(cid),
                Some(CidMatch::Ours(_)) | None => None,
            };
            shown.extend(by_cid);
            shown.extend(by_vid);
            let cid = match (by_cid, by_vid) {
                (Some(a), Some(b)) if a != b => continue,
                (Some(cid), _) | (None, Some(cid)) => cid,
                (None, None) => continue,
            };
            let rec = self
                .orders
                .get_mut(&cid)
                .expect("held, by client or venue id");
            if rec.unknown_since().is_none() {
                continue;
            }
            if rec.shown_elsewhere(caps, snap) {
                rec.count_venue_fill(snap.cum_filled);
                continue;
            }
            let u = update_of(snap);
            if let Some(state) = self.with_record(cid, |rec| {
                rec.apply_update(&u, key);
                resolve(rec)
            }) {
                applied.resolved.push((cid, state));
            }
        }
        let mut cids: Vec<ClientOrderId> = self.orders.keys().copied().collect();
        cids.sort();
        for cid in cids {
            let rec = self.orders.get_mut(&cid).expect("listed above");
            if rec.unknown_since().is_none() || rec.state().is_terminal() {
                continue;
            }
            if shown.contains(&cid) {
                rec.shown_in_snapshot();
                continue;
            }
            let settled = rec.sent_at().is_some_and(|(_, sent)| {
                let settle = cfg.absence_settle(caps);
                let settle = i64::try_from(settle.as_nanos()).unwrap_or(i64::MAX);
                watermark >= WallNs(sent.0.saturating_add(settle))
            });
            if caps.snapshot_source == SnapshotSource::Trustworthy
                && settled
                && !rec.id_may_have_moved(caps)
                && rec.absent_from_snapshot(cfg.absent_snapshots)
            {
                self.lost += 1;
                applied.lost.push(cid);
            }
        }
        applied
    }

    /// Records the tombstone cancel of `cid` the ladder built, sent at `now` under `rpc`, as
    /// [`Registry::cancel_sent`] records a cancel: its outcome then resolves the order
    /// ([`OutcomeApplied::TombstoneResolved`](crate::OutcomeApplied::TombstoneResolved)).
    /// False once the order is terminal, and for a client id within the span of the orders a
    /// retention pass forgot (decision 0157 item 6). Whatever the order's state, its record then
    /// owes the request's outcome, which a retention pass keeps it for (item 3d).
    pub fn tombstone_sent(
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
        Ok(rec.tombstone_sent(rpc, now))
    }

    /// How many orders ended Lost: absent from the trustworthy snapshots, or their tombstone
    /// refused because they had already ended.
    pub fn lost(&self) -> u64 {
        self.lost
    }

    /// The order the ladder query `rpc` was for, and whether it asked as the order's step on
    /// the ladder or as a kept order's query, forgotten once answered; `None` when it is no
    /// query of ours the order still awaits.
    fn take_query(&mut self, rpc: RpcId) -> Option<(ClientOrderId, Asked)> {
        let cid = self.queries.remove(&rpc)?;
        let rec = self
            .orders
            .get_mut(&cid)
            .expect("a query is recorded for a held order");
        if rec.spend_unheard_query(rpc) {
            return Some((cid, Asked::Kept));
        }
        if rec.unknown_since().is_none() || rec.query_rpc() != Some(rpc) {
            return None;
        }
        rec.set_query_rpc(None);
        Some((cid, Asked::Ladder))
    }

    /// How many ladder queries are awaited: sent, and their order still on the ladder, or kept,
    /// waiting for them. A query whose order left the ladder, or was given up or released, is
    /// forgotten at the ladder's next pass.
    pub fn queries_awaited(&self) -> usize {
        self.queries.len()
    }
}

/// What a query recorded with [`Registry::query_sent`] asked as.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Asked {
    /// The order's step on the Unknown ladder.
    Ladder,
    /// A kept order's query of what it may have filled unheard (decision 0187 item 4).
    Kept,
}

/// Puts on the ladder at `now` an order whose placement, sent and unanswered, or whose amend or
/// cancel in flight, is at least the intent timeout old: a placement moves it to Unknown.
/// Whether it did.
fn escalate(rec: &mut OrderRecord, cfg: &LadderConfig, now: MonoNs) -> bool {
    let (since, cause) = match (rec.state(), rec.intent(), rec.sent_at()) {
        (
            _,
            Intent::PendingAmend { since, rpc, .. } | Intent::PendingCancel { since, rpc, .. },
            _,
        ) => (since, Some(rpc)),
        (OrdState::PendingNew, Intent::None, Some((at, _))) => (at, None),
        _ => return false,
    };
    if now < since + cfg.intent_timeout {
        return false;
    }
    if rec.state() == OrdState::PendingNew {
        rec.time_out_placement(now);
    } else {
        rec.enter_ladder(now, cause);
    }
    true
}

/// The step an order on the ladder takes in a pass at `now`: its query when one is due (or
/// straight to resyncs when the venue's queries name no reference it has), a resync while
/// they decide. A query built the intent timeout ago and still unanswered (an acknowledgement
/// clears its request's deadline, and the result may never come) is given up for resyncs.
fn step(
    rec: &mut OrderRecord,
    cfg: &LadderConfig,
    caps: &OrderCaps,
    now: MonoNs,
    plan: &mut LadderPlan,
) {
    match rec.ladder_step() {
        Some(LadderStep::Query) => {
            let query = query_of(rec, caps);
            if query.reference(caps.query_refs).is_some() {
                rec.set_ladder_step(LadderStep::Querying);
                rec.set_queried_at(now);
                plan.queries.push((rec.cid(), ControlCommand::Query(query)));
            } else {
                rec.set_ladder_step(LadderStep::Resync);
                plan.resync = true;
            }
        }
        Some(LadderStep::Querying)
            if rec
                .queried_at()
                .is_some_and(|built| now >= built + cfg.intent_timeout) =>
        {
            // No longer awaited: a late result is ignored, resyncs decide.
            rec.set_ladder_step(LadderStep::Resync);
            rec.set_query_rpc(None);
            plan.resync = true;
        }
        Some(LadderStep::Resync) => plan.resync = true,
        Some(LadderStep::Querying) | None => {}
    }
}

/// The query of `rec` by the references it has on the venue `caps` describe; it names a
/// reference the venue's `query_refs` declare only where [`QueryOrder::reference`] finds one.
fn query_of(rec: &OrderRecord, caps: &OrderCaps) -> QueryOrder {
    QueryOrder {
        target: rec.order_ref(caps),
        inst: rec.placed().inst,
        placement_nonce: rec.placement_nonce(),
    }
}

/// The query of a kept order `rec` (decision 0187 item 4): [`query_of`]'s, but by its client id
/// alone, with no venue id or placement nonce, when its venue id may name a leg an amend retired
/// as it ended ([`OrderRecord::kept_id_may_have_moved`]), so none is built where the venue's
/// `query_refs` declare no client id.
fn kept_query_of(rec: &OrderRecord, caps: &OrderCaps) -> QueryOrder {
    if !rec.kept_id_may_have_moved(caps) {
        return query_of(rec, caps);
    }
    QueryOrder {
        target: OrderRef::Client(rec.cid()),
        inst: rec.placed().inst,
        placement_nonce: None,
    }
}

/// Takes `rec` off the ladder when what the venue showed settles it: ended, or resting with
/// nothing in flight and no tombstone, amend or cancel whose fate is unanswered; otherwise
/// resyncs decide. The state it was resolved in, if it was.
fn resolve(rec: &mut OrderRecord) -> Option<OrdState> {
    let state = rec.state();
    // Resting is Open or PartiallyFilled: a PendingNew order (a cancel of it unanswered) is
    // no more settled than an Unknown one. An amend or cancel whose fate is unknown (a
    // tombstone, or the one that put the order on the ladder) and not yet answered may still
    // remove or change the order, even once a later command's refusal cleared the command in
    // flight (FBC-e90m, FBC-tjey).
    let settled = state.is_terminal()
        || (state.rank() > 0 && rec.intent() == Intent::None && !rec.fate_unanswered());
    if settled {
        rec.leave_ladder();
        Some(state)
    } else {
        rec.set_ladder_step(LadderStep::Resync);
        None
    }
}

/// The order update a snapshot of an order states.
pub(crate) fn update_of(snap: &VenueOrderSnapshot) -> OrderUpdate {
    OrderUpdate {
        cid: snap.cid,
        vid: Some(snap.vid.clone()),
        inst: snap.inst,
        side: snap.side,
        state: snap.state.clone(),
        cum_filled: snap.cum_filled,
        px: snap.px,
        qty: Some(snap.qty),
        post_only: snap.post_only,
        reduce_only: snap.reduce_only,
    }
}

impl OrderRecord {
    /// Whether, on a venue whose amend gives the order a new id, an amend not yet confirmed may
    /// have replaced its venue id, or one confirmed without naming the new id did: a snapshot
    /// may then show it under an id the record does not know.
    pub(crate) fn id_may_have_moved(&self, caps: &OrderCaps) -> bool {
        caps.amend.is_some_and(|a| !a.keeps_venue_id) && self.id_may_move()
    }

    /// Whether `snap` shows the order resting under another venue id than the one the record
    /// holds, while an unconfirmed amend, or one confirmed without naming the new id, may
    /// have retired the record's ([`Self::id_may_have_moved`]). Applied, its price and total
    /// could confirm the amend and settle the order while the record keeps the retired id,
    /// which later commands would name (FBC-wua8). Such a snapshot is inconclusive: only its
    /// cumulative fill counts ([`Self::count_venue_fill`]), the order stays on the ladder,
    /// and a tombstone by client id follows. A record holding no venue id has none to retire:
    /// the snapshot teaches it one as an update would (Codex r4224963871 on PR #134); nor does
    /// one showing the order ended leave an id for a later command: it ends the order as its
    /// update would (Codex r4225065388).
    fn shown_elsewhere(&self, caps: &OrderCaps, snap: &VenueOrderSnapshot) -> bool {
        let resting = matches!(
            snap.state,
            VenueOrderState::Open | VenueOrderState::Amended { .. }
        );
        resting && self.id_may_have_moved(caps) && self.vid().is_some_and(|held| *held != snap.vid)
    }
}

/// Whether the venue's single cancel can name our client id.
pub(crate) fn cancels_by_client(caps: &OrderCaps) -> bool {
    caps.cancel_refs.contains(RefKind::Client)
}

/// Whether `state` is the Lost ending the registry counts.
pub(crate) fn is_lost(state: OrdState) -> bool {
    state == OrdState::Terminal(TerminalKind::Lost)
}
