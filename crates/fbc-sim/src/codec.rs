//! SimVenue's codec: an [`ExecCodec`] like any venue's (decision 0014, unchanged), whose
//! stream is the simulated one its [`SimEngine`](crate::SimEngine) reads (decision 0046).

use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;

use fbc_core::{
    AckLevel, AmendOrder, AssetSym, CancelOnDisconnect, CancelOrder, CancelScope, Channel,
    ChosenRef, CidMatch, ConnState, CtxCall, DeadManTimer, DecodeError, DecodeScope, Effect,
    Effects, EncodeCtx, EncodeReceipt, ExchNs, ExchTsKind, ExecCaps, ExecCodec, ExecEvent,
    ExecSink, Feature, FillCaps, FillEvent, FillIdent, FillOrigin, HttpFailure, HttpResponse,
    HttpTag, Inbound, InboundSpans, InstrumentId, ItemRef, Liquidity, Liquidity3, MatchingCaps,
    Money, NotSentReason, OpKind, OrderCaps, OrderKindTag, OrderRef, OrderUpdate, OrderingKey,
    PathStamps, QueryAnswer, RateCharge, RawFrame, Reject, RpcCall, RpcId, SignedLots, SpecTable,
    StreamId, SubmitOutcome, Support, TerminalReject, TifTag, TimerTag, TrafficClass, VenueCommand,
    VenueMeta, VenueOrderSnapshot, VenueOrderState, WallNs, WireSlice, encode_cid,
};

use crate::config::SimConfig;
use crate::engine::RiskRefusal;
use crate::wire::{
    Amend, Cancel, Command, Head, ItemResult, OrderEvent, Place, Query, Refusal, Reply, Sent,
    SimState, Stamp, Target, WireError,
};

/// The codec half of SimVenue. It writes each placement, batch of placements, amend, cancel,
/// batch of cancels, instrument cancel-all and order query as a frame on the simulated stream,
/// stamped with its encode's time from [`EncodeCtx`] and charged one per item, and decodes the
/// engine's answers into outcomes (a batch's every item in the one call that decodes its
/// frame, record 0014), order updates, fills and query results through [`DecodeScope`] only,
/// so venue ids, fill ids and fees are built as a real codec builds them (0004), saying on its
/// events only what the stood-in venue echoes. An amend is answered as an outcome then the
/// amended order's event, whether the venue reports it with an event or only in its reply
/// ([`AmendAck`](fbc_core::AmendAck)), which a real codec turns into the same event.
///
/// It refuses what the stood-in venue's [`OrderCaps`] do not offer: a kind, time in force,
/// flag or reference, amends, batches (or one longer than their `max_items`; an empty one is
/// unencodable), an instrument cancel-all, queries; and never sends an account-wide cancel-all
/// (owner decision A). It refuses RPI orders, which the engine cannot fill yet (FBC-njk,
/// decision 0046), amends for a venue that gives the amended order a new venue id (FBC-kodq),
/// and placements and amends for a venue whose
/// events the engine cannot say yet: a venue with a speed bump (FBC-7y8), or one whose fills
/// replay on reconnect (FBC-3q6). Cancels and queries still go.
///
/// A venue that acknowledges in two phases (`AckModel::TwoPhase`) is placed through
/// (decision 0099): a placement's acceptance is decoded at the level the engine gives it,
/// `Provisional`, and the codec awaits its second phase, by request and item, until the
/// engine's final acceptance (`Accepted` at `Final` for that request and item), risk reject
/// (`ExecEvent::AsyncReject` of the placement, naming the order by our client id and its venue
/// id, before the order update that ends it rejected), or word that the placement was
/// withdrawn before its check, which reports nothing. Like Paradex's codec (0092), it awaits
/// nothing across a reconnect: each open forgets what it awaited, and a second phase it does
/// not await reports nothing, the order update of a risk reject aside. Its amends are sent too
/// (decision 0102): an accepted one is decoded `Provisional`, as Paradex's modify reply is,
/// and awaits nothing, since the amended order's event that follows settles it.
///
/// A venue that cancels on disconnect (FBC-fji) is placed through like any other: the engine
/// ends what the venue would when the simulated stream closes or a dead-man timer lapses. The
/// codec writes the arm, `ArmCancelOnDisconnect(true)`, for a venue whose `cancel_on_disconnect`
/// is `PerConnection` or `AccountWide`, and the disarm, `ArmCancelOnDisconnect(false)`, only
/// where that protection offers one (decision 0141), each a control frame naming no instrument;
/// for a `DeadMan` one it writes `RefreshDeadMan` instead, a control frame naming its timer (an
/// instrument, or the account where the venue's one timer covers it: decision 0196) and length, a
/// timer of the other scope refused `Unsupported`, and a length outside the venue's range, or
/// longer than the frame can state, `Unencodable` (decision 0182 items 1 and 2). Each is answered
/// as one outcome for the whole request; it refuses them (`Unsupported`), nothing written, for any
/// other.
///
/// Each event is ordered as the stood-in venue's [`OrderingKey`] says (decision 0050): by the
/// engine's sequence number, by the instant the venue acted as its timestamp or block time, or
/// by nothing. A fill carries the realized P&L and funding the engine reports only where the
/// venue's [`FillCaps`] say its fills do; a venue whose fills are derived from order status
/// gets none from the engine, only order updates carrying them.
///
/// Hosted by the runtime (decision 0104), it reports the `ready` frame its peer greets each
/// opened stream with as the stream authenticated, naming no venue order: the simulated venue
/// asks no login, and an order-entry session arms and resyncs only once its codec says so.
///
/// A resync (decision 0049) is one frame asking the engine for its resting orders and
/// positions, whose one-frame answer it decodes into the `Resync*` events. One asked while
/// another is unanswered replaces it (decision 0171 item 2): the answer to any resync below the
/// latest asked is dropped, reporting nothing, before or after the latest is answered. A close
/// loses a resync still in flight (0097), so each open forgets the one unanswered, and an
/// answer to one asked on an earlier connection, delivered on the next, is dropped: told apart
/// by the request number the answer echoes, never by the wall clock, which may repeat or step
/// back across a reconnect.
#[derive(Clone, Debug)]
pub struct SimCodec {
    /// Whether the engine can say what the stood-in venue's events say ([`modelled`]).
    modelled: bool,
    caps: OrderCaps,
    fills: FillCaps,
    ordering: OrderingKey,
    /// What the stood-in venue cancels on a disconnect: which protection commands it takes.
    cancel_on_disconnect: CancelOnDisconnect,
    stream: StreamId,
    rpc_timeout: Duration,
    /// The number and wall time of the resync asked for and not answered yet.
    resync_at: Option<(u64, WallNs)>,
    /// How many resyncs were asked: the next one's number.
    resyncs: u64,
    /// The number of the first resync asked on the current connection: an answer to one
    /// numbered below it was asked on an earlier connection.
    connection_first: u64,
    /// The placements, by request and item, accepted provisionally on this connection and
    /// awaiting their second phase.
    awaiting: BTreeSet<(u64, u16)>,
}

impl SimCodec {
    /// A codec for the venue `config` stands in for.
    pub fn new(config: &SimConfig) -> SimCodec {
        SimCodec {
            modelled: modelled(&config.exec, &config.matching),
            caps: config.exec.order.clone(),
            fills: config.exec.fills,
            ordering: config.exec.order.ordering_key,
            cancel_on_disconnect: config.exec.order.cancel_on_disconnect,
            stream: config.stream,
            rpc_timeout: config.rpc_timeout,
            resync_at: None,
            resyncs: 0,
            connection_first: 0,
            awaiting: BTreeSet::new(),
        }
    }

    /// Whether the stood-in venue takes an order of this kind, time in force, channel and
    /// flags, which the engine can answer as it would.
    fn offered(
        &self,
        kind: OrderKindTag,
        tif: TifTag,
        channel: Channel,
        post_only: bool,
        reduce_only: bool,
    ) -> Result<(), NotSentReason> {
        let offered = self.caps.kinds.contains(kind)
            && self.caps.tifs.contains(tif)
            && self.caps.channels.contains(channel)
            && channel == Channel::Public
            && (self.caps.post_only || !post_only)
            && (self.caps.reduce_only || !reduce_only);
        if !offered || !self.modelled {
            return Err(NotSentReason::Unsupported);
        }
        // Codex r4182154713: a pair the stood-in venue refuses together is refused here too.
        let has = |feature| match feature {
            Feature::PostOnly => post_only,
            Feature::ReduceOnly => reduce_only,
            Feature::Ioc => tif == TifTag::Ioc,
            Feature::Fok => tif == TifTag::Fok,
            Feature::Rpi => channel == Channel::Rpi,
        };
        if self
            .caps
            .flag_conflicts
            .iter()
            .any(|&(a, b)| has(a) && has(b))
        {
            return Err(NotSentReason::FlagConflict);
        }
        Ok(())
    }

    /// A placement, refused as unencodable for an instrument the spec table does not list.
    fn place(
        &self,
        o: &fbc_core::NewOrder,
        head: Head,
        specs: &SpecTable,
    ) -> Result<Place, NotSentReason> {
        if specs.get(o.inst).is_none() {
            return Err(NotSentReason::Unencodable);
        }
        self.offered(o.kind.tag(), o.tif, o.channel, o.post_only, o.reduce_only)?;
        Ok(Place {
            rpc: head.rpc,
            sent: head.sent,
            cid: self.wire_cid(o.cid)?,
            inst: o.inst,
            side: o.side,
            px: o.kind.limit_px(),
            qty: o.qty,
            tif: o.tif,
            post_only: o.post_only,
            reduce_only: o.reduce_only,
        })
    }

    /// Our client id in the stood-in venue's wire format.
    fn wire_cid(&self, cid: fbc_core::ClientOrderId) -> Result<String, NotSentReason> {
        let wire = encode_cid(&self.caps.client_id, cid);
        Ok(wire.map_err(|_| NotSentReason::Unencodable)?.to_string())
    }

    /// The order a request names, by the reference chosen for it; the simulated venue tracks
    /// no placement nonces.
    fn target(&self, chosen: Option<ChosenRef<'_>>) -> Result<Target, NotSentReason> {
        match chosen {
            Some(ChosenRef::Venue(vid)) => Ok(Target::Venue(vid.as_str().to_owned())),
            Some(ChosenRef::Client(cid)) => Ok(Target::Client(self.wire_cid(cid)?)),
            Some(ChosenRef::PlacementNonce(_)) | None => Err(NotSentReason::Unsupported),
        }
    }

    /// An amend, for a venue whose amends the engine answers as it would: one that keeps the
    /// order's venue id (FBC-kodq), with the order's full values after it and the quantity the
    /// venue's wire carries.
    fn amend(&self, a: &AmendOrder, head: Head, specs: &SpecTable) -> Result<Amend, NotSentReason> {
        let caps = self.caps.amend.filter(|caps| caps.keeps_venue_id);
        let caps = caps.ok_or(NotSentReason::Unsupported)?;
        let kind = OrderKindTag::Limit;
        self.offered(kind, a.tif, a.channel, a.post_only, a.reduce_only)?;
        let target = self.target(a.reference(&caps))?;
        // A total at or below the filled quantity leaves nothing to rest: a cancel, not an
        // amend (`AmendOrder::wire_qty`).
        let qty = a.wire_qty(caps.qty_semantics);
        let qty = qty.ok_or(NotSentReason::Unencodable)?;
        specs.get(a.inst).ok_or(NotSentReason::Unencodable)?;
        Ok(Amend {
            head,
            target,
            inst: a.inst,
            side: a.side,
            px: a.px,
            qty,
            tif: a.tif,
            post_only: a.post_only,
            reduce_only: a.reduce_only,
        })
    }

    /// The frame `cmd` is written as, with its operation, the instrument its charge names and
    /// its weight: one per item of a batch.
    fn command(
        &self,
        cmd: &VenueCommand,
        head: Head,
        specs: &SpecTable,
    ) -> Result<(Command, OpKind, Option<InstrumentId>, usize), NotSentReason> {
        use NotSentReason::Unsupported;
        Ok(match cmd {
            VenueCommand::Place(o) => {
                let place = self.place(o, head, specs)?;
                (Command::Place(place), OpKind::Place, Some(o.inst), 1)
            }
            VenueCommand::PlaceBatch(orders) => {
                let max = self.caps.batch_place.map(|batch| batch.max_items);
                batch_len(orders.len(), max)?;
                let place = |o| self.place(o, head, specs);
                let places = orders.iter().map(place).collect::<Result<_, _>>()?;
                let inst = shared(orders.iter().map(|o| o.inst));
                (
                    Command::Batch(head, places),
                    OpKind::Place,
                    inst,
                    orders.len(),
                )
            }
            VenueCommand::Amend(a) => {
                let amend = self.amend(a, head, specs)?;
                (Command::Amend(amend), OpKind::Amend, Some(a.inst), 1)
            }
            // A cancel names only the order, so an instrument the table no longer lists does
            // not stop it (Codex r4182991965).
            VenueCommand::Cancel(c) => {
                let target = self.target(c.reference(self.caps.cancel_refs))?;
                let cancel = Cancel {
                    rpc: head.rpc,
                    sent: head.sent,
                    target,
                };
                (Command::Cancel(cancel), OpKind::Cancel, Some(c.inst), 1)
            }
            VenueCommand::CancelMany(cancels) => {
                let batch = self.caps.batch_cancel.ok_or(Unsupported)?;
                batch_len(cancels.len(), Some(batch.max_items))?;
                let target = |c: &CancelOrder| self.target(c.reference(batch.refs));
                let targets = cancels.iter().map(target).collect::<Result<_, _>>()?;
                let inst = shared(cancels.iter().map(|c| c.inst));
                let command = Command::Cancels(head, targets);
                (command, OpKind::Cancel, inst, cancels.len())
            }
            // Never widened to the account, and never account-wide (owner decision A).
            VenueCommand::CancelAll(CancelScope::Instrument(inst))
                if self.caps.cancel_all_instrument == Support::Native =>
            {
                (
                    Command::CancelAll(head, *inst),
                    OpKind::CancelAll,
                    Some(*inst),
                    1,
                )
            }
            VenueCommand::Query(q) => {
                let target = self.target(q.reference(self.caps.query_refs))?;
                let vid = q.target.venue().map(|vid| vid.as_str().to_owned());
                let cid = q
                    .target
                    .client()
                    .map(|cid| self.wire_cid(cid))
                    .transpose()?;
                let query = Query {
                    head,
                    target,
                    vid,
                    cid,
                };
                (Command::Query(query), OpKind::Query, Some(q.inst), 1)
            }
            // A control frame of the venue's session, naming no instrument.
            // The arm where the venue takes one, the disarm only where it offers one (0141).
            // A dead-man timer takes no arm and offers no disarm (decision 0182 item 2).
            VenueCommand::ArmCancelOnDisconnect(on)
                if !matches!(
                    self.cancel_on_disconnect,
                    CancelOnDisconnect::None | CancelOnDisconnect::DeadMan { .. }
                ) && (*on || self.cancel_on_disconnect.offers_disarm()) =>
            {
                (Command::Protect(head, *on), OpKind::Control, None, 1)
            }
            // A timer of the venue's scope, for a length within its range (decisions 0182 item 1
            // and 0196 item 2) that the frame can state, a `u64` of nanoseconds: never a shorter
            // one.
            VenueCommand::RefreshDeadMan { timer, ttl } => {
                let CancelOnDisconnect::DeadMan {
                    scope,
                    min_ttl,
                    max_ttl,
                } = self.cancel_on_disconnect
                else {
                    return Err(Unsupported);
                };
                if timer.scope() != scope {
                    return Err(Unsupported);
                }
                let stated = u64::try_from(ttl.as_nanos()).is_ok();
                if !stated || !(min_ttl..=max_ttl).contains(ttl) {
                    return Err(NotSentReason::Unencodable);
                }
                let inst = match timer {
                    DeadManTimer::Instrument(inst) => Some(*inst),
                    DeadManTimer::Account => None,
                };
                let refresh = Command::Refresh(head, *timer, *ttl);
                (refresh, OpKind::Control, inst, 1)
            }
            _ => return Err(Unsupported),
        })
    }

    /// An event's client id, read only where the stood-in venue echoes it on events.
    fn echoed_cid(&self, scope: &DecodeScope<'_>, wire: &str) -> Option<CidMatch> {
        let echoed = self.caps.cid_echoed_on_events;
        echoed.then(|| scope.client_order_id(wire))
    }

    /// The outcome of item `idx` of request `rpc`.
    fn outcome(
        rpc: u64,
        idx: u16,
        result: ItemResult,
        scope: &DecodeScope<'_>,
    ) -> Result<ExecEvent, DecodeError> {
        let (item, outcome) = match result {
            ItemResult::Accepted {
                cid,
                vid,
                provisional,
            } => {
                let item = ItemRef {
                    idx,
                    cid: ours(scope, &cid),
                    vid: Some(scope.venue_order_id(&vid)?),
                };
                let ack = if provisional {
                    AckLevel::Provisional
                } else {
                    AckLevel::Final
                };
                (item, SubmitOutcome::Accepted { ack })
            }
            ItemResult::Rejected(refusal) => {
                let (cid, vid) = (None, None);
                (
                    ItemRef { idx, cid, vid },
                    SubmitOutcome::Rejected(reject(refusal)),
                )
            }
        };
        Ok(ExecEvent::Outcome {
            rpc: RpcId(rpc),
            item: Some(item),
            outcome,
        })
    }

    /// An order as the venue reports it, saying only what the stood-in venue echoes (Codex
    /// r4182678498, r4182678504): its client ids and the order's flags.
    fn snapshot(
        &self,
        o: OrderEvent,
        scope: &DecodeScope<'_>,
    ) -> Result<VenueOrderSnapshot, DecodeError> {
        let flags = self.caps.events_echo_flags;
        Ok(VenueOrderSnapshot {
            cid: self.echoed_cid(scope, &o.cid),
            vid: scope.venue_order_id(&o.vid)?,
            inst: o.inst,
            side: o.side,
            state: match o.state {
                SimState::Open => VenueOrderState::Open,
                SimState::Amended => VenueOrderState::Amended { new_vid: None },
                SimState::Filled => VenueOrderState::Filled,
                SimState::Canceled(reason) => VenueOrderState::Canceled(reason),
                SimState::Rejected(refusal) => VenueOrderState::Rejected(terminal(refusal)?),
            },
            px: o.px,
            qty: o.qty,
            cum_filled: o.cum,
            post_only: flags.then_some(o.post_only),
            reduce_only: flags.then_some(o.reduce_only),
        })
    }

    /// An order event as the order update it reports.
    fn update(&self, o: OrderEvent, scope: &DecodeScope<'_>) -> Result<ExecEvent, DecodeError> {
        let o = self.snapshot(o, scope)?;
        Ok(ExecEvent::Order(OrderUpdate {
            cid: o.cid,
            vid: Some(o.vid),
            inst: o.inst,
            side: o.side,
            state: o.state,
            cum_filled: o.cum_filled,
            px: o.px,
            qty: Some(o.qty),
            post_only: o.post_only,
            reduce_only: o.reduce_only,
        }))
    }

    /// Item `idx` of request `rpc`'s final acceptance, naming the order it placed, where the
    /// codec awaits it (decision 0099).
    fn final_ack(
        &mut self,
        (rpc, idx): (u64, u16),
        cid: &str,
        vid: &str,
        scope: &DecodeScope<'_>,
    ) -> Result<Vec<ExecEvent>, DecodeError> {
        let vid = scope.venue_order_id(vid)?;
        if !self.awaiting.remove(&(rpc, idx)) {
            return Ok(Vec::new());
        }
        let item = ItemRef {
            idx,
            cid: ours(scope, cid),
            vid: Some(vid),
        };
        let ack = AckLevel::Final;
        Ok(vec![ExecEvent::Outcome {
            rpc: RpcId(rpc),
            item: Some(item),
            outcome: SubmitOutcome::Accepted { ack },
        }])
    }

    /// Item `idx` of request `rpc` refused by the venue's risk check (decision 0099): its
    /// asynchronous reject, where the codec awaits it, then the order update that ends the
    /// order rejected.
    fn risk_reject(
        &mut self,
        (rpc, idx): (u64, u16),
        refusal: RiskRefusal,
        order: OrderEvent,
        scope: &DecodeScope<'_>,
    ) -> Result<Vec<ExecEvent>, DecodeError> {
        let vid = scope.venue_order_id(&order.vid)?;
        let target = match ours(scope, &order.cid) {
            Some(cid) => OrderRef::Both(cid, vid),
            None => OrderRef::Venue(vid),
        };
        let update = self.update(order, scope)?;
        let mut events = Vec::new();
        if self.awaiting.remove(&(rpc, idx)) {
            let code = refusal.code();
            let reject = Reject {
                kind: refusal.kind(),
                venue_code: Some(code.into()),
                raw: Arc::from(code),
            };
            let op = OpKind::Place;
            events.push(ExecEvent::AsyncReject { target, op, reject });
        }
        events.push(update);
        Ok(events)
    }

    /// What an answer says of its order, as the stood-in venue orders its events (decision
    /// 0050): the engine's sequence number for a sequenced venue; the instant the venue acted,
    /// as the matching engine's timestamp, for one ordered by a venue timestamp or a block time,
    /// which a frame must then carry; nothing for one ordered by nothing.
    fn meta(&self, stamp: Stamp) -> Result<VenueMeta, DecodeError> {
        Ok(match self.ordering {
            OrderingKey::VenueSeq => VenueMeta {
                exch_ts: None,
                exch_ts_kind: ExchTsKind::Unknown,
                venue_seq: Some(stamp.seq),
            },
            OrderingKey::VenueTs | OrderingKey::BlockTime => {
                let ts = stamp.ts.ok_or(DecodeError::Malformed("ts"))?;
                VenueMeta {
                    exch_ts: Some(ExchNs(ts.0)),
                    exch_ts_kind: ExchTsKind::MatchingEngine,
                    venue_seq: None,
                }
            }
            OrderingKey::None => VenueMeta::NONE,
        })
    }

    /// A resync's answer, decoded whole: only the one asked for, named by its number and its
    /// watermark, the request's wall time; a position past an `i64` of lots is refused, never
    /// wrapped. One asked on an earlier connection is dropped, reporting nothing: its snapshot
    /// predates the close, and a real stream would have lost it (Codex r4308961548 on PR #162).
    /// One a later call replaced is dropped too, before or after the later one is answered
    /// (decision 0171 item 2).
    fn resync_answer(
        &mut self,
        wm: WallNs,
        req: u64,
        orders: Vec<OrderEvent>,
        positions: Vec<(InstrumentId, i128)>,
        scope: &DecodeScope<'_>,
    ) -> Result<Vec<ExecEvent>, DecodeError> {
        match self.resync_at {
            Some(asked) if asked == (req, wm) => {}
            _ if req < self.connection_first || req.saturating_add(1) < self.resyncs => {
                return Ok(Vec::new());
            }
            None => return Err(DecodeError::Malformed("no resync asked for")),
            Some(_) => return Err(DecodeError::Malformed("resync for another request")),
        }
        let mut events = vec![ExecEvent::ResyncBegin { watermark: wm }];
        for o in orders {
            events.push(ExecEvent::ResyncOrder(self.snapshot(o, scope)?));
        }
        for (inst, qty) in positions {
            let qty = i64::try_from(qty).map_err(|_| DecodeError::Malformed("qty"))?;
            events.push(ExecEvent::ResyncPosition {
                inst,
                qty: SignedLots(qty),
                // The engine reports no entry price.
                avg_entry: None,
            });
        }
        events.push(ExecEvent::ResyncEnd);
        self.resync_at = None;
        Ok(events)
    }

    /// A query's answer: the order it asked about, named by the identifiers it echoes, and
    /// the order the venue reports, which must be that order ([`QueryAnswer::new`]).
    fn query_answer(
        &self,
        rpc: u64,
        ids: (Option<String>, Option<String>),
        found: Option<OrderEvent>,
        scope: &DecodeScope<'_>,
    ) -> Result<ExecEvent, DecodeError> {
        let vid = ids.0.map(|vid| scope.venue_order_id(&vid)).transpose()?;
        let cid = match ids.1 {
            Some(cid) => Some(ours(scope, &cid).ok_or(DecodeError::Malformed("query cid"))?),
            None => None,
        };
        let target = match (cid, vid) {
            (Some(cid), Some(vid)) => OrderRef::Both(cid, vid),
            (Some(cid), None) => OrderRef::Client(cid),
            (None, Some(vid)) => OrderRef::Venue(vid),
            (None, None) => return Err(DecodeError::Malformed("query target")),
        };
        let found = found.map(|o| self.snapshot(o, scope)).transpose()?;
        let answer = QueryAnswer::new(RpcId(rpc), target, found);
        let answer = answer.ok_or(DecodeError::Malformed("query answer names another order"))?;
        Ok(ExecEvent::QueryResult(answer))
    }
}

/// A batch's length checked against the venue's: refused when it takes no batch or the batch
/// is longer than it takes, and unencodable when empty.
fn batch_len(len: usize, max_items: Option<u16>) -> Result<(), NotSentReason> {
    let max = max_items.ok_or(NotSentReason::Unsupported)?;
    if len > usize::from(max) {
        return Err(NotSentReason::Unsupported);
    }
    if len == 0 {
        return Err(NotSentReason::Unencodable);
    }
    Ok(())
}

/// The instrument every item names, or `None` for a batch that spans several.
fn shared(mut insts: impl Iterator<Item = InstrumentId>) -> Option<InstrumentId> {
    let first = insts.next()?;
    insts.all(|inst| inst == first).then_some(first)
}

/// Whether the engine answers as the venue `exec` and `matching` describe: it delays no
/// command past its latency (Codex r4184245574; FBC-7y8) and never replays a fill on
/// reconnect (Codex r4184546713; FBC-3q6). Every ordering key, realized values on fills and
/// fills derived from order status (FBC-938, decision 0050), every cancel-on-disconnect (Codex
/// r4184778435; FBC-fji, decision 0097) and both acknowledgement models (Codex r4182678509;
/// FBC-zr1, decision 0099) it answers as the venue would. Placements for any other venue are
/// refused rather than answered with events unlike its own.
fn modelled(exec: &ExecCaps, matching: &MatchingCaps) -> bool {
    matching.speed_bump.is_none() && !exec.fills.replays_fills_on_reconnect
}

/// A risk refusal as the order-ending refusal an order update carries; every one ends its
/// order.
fn terminal(refusal: RiskRefusal) -> Result<TerminalReject, DecodeError> {
    TerminalReject::new(refusal.kind()).ok_or(DecodeError::Malformed("rejected"))
}

/// An amount of `asset` a fill carries, where the stood-in venue's fills `report` it.
fn money(report: bool, nanos: Option<i128>, asset: AssetSym) -> Option<Money> {
    let nanos = nanos.filter(|_| report)?;
    Some(Money::new(nanos, asset))
}

fn malformed(err: WireError) -> DecodeError {
    DecodeError::Malformed(err.0)
}

/// Our client id in an item reference: only one the scope reads as ours.
fn ours(scope: &DecodeScope<'_>, wire: &str) -> Option<fbc_core::ClientOrderId> {
    match scope.client_order_id(wire) {
        CidMatch::Ours(cid) => Some(cid),
        CidMatch::Foreign(_) | CidMatch::Unparseable => None,
    }
}

impl ExecCodec for SimCodec {
    /// The simulated venue takes no nonces.
    fn nonces_for(&self, _call: CtxCall) -> u16 {
        0
    }

    /// The simulated stream needs no authentication. A resync unanswered when the last
    /// connection closed was lost with it, or its answer is from that connection: forgotten,
    /// so the new epoch's resync asks again (PR #162 Reviewer A, B1).
    /// The placements awaiting their second phase are forgotten too, as Paradex's codec drops
    /// every placement it holds on a new connection (decision 0092): the resync reads what
    /// rests then.
    fn on_open(&mut self, _stream: StreamId, _ctx: &EncodeCtx, _fx: &mut Effects) {
        self.resync_at = None;
        self.connection_first = self.resyncs;
        self.awaiting.clear();
    }

    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        _t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        let head = Head {
            rpc: rpc.0,
            sent: Sent {
                mono: ctx.mono,
                wall: ctx.wall,
            },
        };
        let (command, op, inst, items) = self.command(cmd, head, specs)?;
        // At most a batch's `max_items`, a u16, so never zero and always a u32.
        let weight = u32::try_from(items).ok().and_then(NonZeroU32::new);
        let weight = weight.unwrap_or(NonZeroU32::MIN);
        fx.push(Effect::Send {
            stream: self.stream,
            frame: WireSlice::plain(command.encode()),
            rpc: Some(RpcCall {
                id: rpc,
                timeout: self.rpc_timeout,
            }),
            class: cmd.traffic_class(),
            charge: RateCharge { op, inst, weight },
        });
        Ok(EncodeReceipt::new())
    }

    /// One answer per frame, decoded whole before it is pushed.
    fn on_frame(
        &mut self,
        _stream: StreamId,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        sink: &mut dyn ExecSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let (stamp, reply) = Reply::decode(f.bytes()).map_err(malformed)?;
        // A connection state, which no venue orders: its stamp is not read.
        let meta = match reply {
            Reply::Ready => VenueMeta::NONE,
            _ => self.meta(stamp)?,
        };
        let mut settled_by_event = false;
        let events = match reply {
            Reply::Accepted {
                rpc,
                cid,
                vid,
                provisional,
            } => {
                let result = ItemResult::Accepted {
                    cid,
                    vid,
                    provisional,
                };
                vec![SimCodec::outcome(rpc, 0, result, scope)?]
            }
            Reply::Rejected { rpc, refusal } => {
                let result = ItemResult::Rejected(refusal);
                vec![SimCodec::outcome(rpc, 0, result, scope)?]
            }
            // Every item's outcome is pushed in this one call (the one-call contract, 0014).
            Reply::Items { rpc, items } => {
                let outcome = |(idx, result): (usize, ItemResult)| {
                    let idx = u16::try_from(idx).map_err(|_| DecodeError::Malformed("items"))?;
                    SimCodec::outcome(rpc, idx, result, scope)
                };
                let items = items.into_iter().enumerate().map(outcome);
                items.collect::<Result<_, _>>()?
            }
            // Provisional, settled by the amended order's event: awaited by nothing (0102).
            Reply::Amended { rpc, cid, vid } => {
                let provisional = true;
                let result = ItemResult::Accepted {
                    cid,
                    vid,
                    provisional,
                };
                settled_by_event = true;
                vec![SimCodec::outcome(rpc, 0, result, scope)?]
            }
            Reply::Final { rpc, idx, cid, vid } => self.final_ack((rpc, idx), &cid, &vid, scope)?,
            // Withdrawn before its risk check: settled, reporting nothing more, as Paradex's
            // withdrawn placement (0093); its order update already said it ended.
            Reply::Withdrawn { rpc, idx } => {
                self.awaiting.remove(&(rpc, idx));
                Vec::new()
            }
            Reply::RiskReject {
                rpc,
                idx,
                refusal,
                order,
            } => self.risk_reject((rpc, idx), refusal, order, scope)?,
            Reply::Done { rpc } => vec![ExecEvent::Outcome {
                rpc: RpcId(rpc),
                item: None,
                outcome: SubmitOutcome::Accepted {
                    ack: AckLevel::Final,
                },
            }],
            Reply::Query {
                rpc,
                vid,
                cid,
                found,
            } => vec![self.query_answer(rpc, (vid, cid), found, scope)?],
            Reply::Order(o) => vec![self.update(o, scope)?],
            // The hosted stream is open and takes commands (decision 0104).
            Reply::Ready => vec![ExecEvent::Conn {
                stream: self.stream,
                state: ConnState::Authenticated,
            }],
            Reply::Fill(fill) => vec![ExecEvent::Fill(FillEvent {
                // Only what the stood-in venue reports (Codex r4182448147): without fill ids
                // a fill is keyed by its order and cumulative quantity. With them it names both,
                // which `FillCaps` cannot yet say a venue's fills omit (FBC-2g7).
                ident: if self.fills.fill_id {
                    FillIdent::Venue {
                        fill: scope.fill_id(&fill.fid)?,
                        vid: Some(scope.venue_order_id(&fill.vid)?),
                        cum_after: Some(fill.cum),
                    }
                } else {
                    FillIdent::Derived {
                        vid: scope.venue_order_id(&fill.vid)?,
                        cum_after: fill.cum,
                    }
                },
                origin: FillOrigin::Order {
                    cid: self.echoed_cid(scope, &fill.cid),
                    px: fill.px,
                },
                inst: fill.inst,
                side: fill.side,
                qty: fill.qty,
                // Codex r4182448157: a venue without the flag does not say.
                liquidity: match (self.fills.liquidity_flag, fill.liquidity) {
                    (false, _) => Liquidity3::Unknown,
                    (true, Liquidity::Maker) => Liquidity3::Maker,
                    (true, Liquidity::Taker) => Liquidity3::Taker,
                },
                fee: scope.fee(fill.fee, fill.asset)?,
                // Only where the stood-in venue's fills carry them (decision 0050).
                realized_pnl: money(self.fills.realized_pnl, fill.pnl, fill.asset),
                realized_funding: money(self.fills.realized_funding, fill.funding, fill.asset),
                replay: false,
            })],
            Reply::Resync {
                wm,
                req,
                orders,
                positions,
            } => self.resync_answer(wm, req, orders, positions, scope)?,
        };
        // Decoded whole: only now does a provisional acceptance of a placement await its second
        // phase.
        for event in events.iter().filter(|_| !settled_by_event) {
            if let ExecEvent::Outcome {
                rpc,
                item: Some(item),
                outcome:
                    SubmitOutcome::Accepted {
                        ack: AckLevel::Provisional,
                    },
            } = event
            {
                self.awaiting.insert((rpc.0, item.idx));
            }
        }
        for event in events {
            sink.push(meta, event);
        }
        Ok(())
    }

    /// The simulated venue answers over its stream only.
    fn on_http(
        &mut self,
        _tag: HttpTag,
        _resp: Result<HttpResponse<'_>, HttpFailure>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        _sink: &mut dyn ExecSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        Err(DecodeError::Malformed(
            "the simulated venue asks for no HTTP",
        ))
    }

    /// The codec sets no timer.
    fn on_timer(&mut self, _tag: TimerTag, _ctx: &EncodeCtx, _fx: &mut Effects) {}

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        let (item, outcome) = (None, SubmitOutcome::Unknown);
        sink.push(VenueMeta::NONE, ExecEvent::Outcome { rpc, item, outcome });
    }

    /// Asks the engine for its resting orders and positions (decision 0049): one frame,
    /// stamped with the call's time, whose wall time is the answer's watermark, and numbered,
    /// the answer echoing the number. A read, so it awaits no RPC deadline; a call while one is
    /// unanswered replaces it, the earlier one's answer dropped (decision 0171 item 2). The
    /// stream loses it, or its answer reaches the next connection, only across a close (0097),
    /// and the next open forgets it.
    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        let req = self.resyncs;
        self.resyncs += 1;
        self.resync_at = Some((req, ctx.wall));
        let sent = Sent {
            mono: ctx.mono,
            wall: ctx.wall,
        };
        fx.push(Effect::Send {
            stream: self.stream,
            frame: WireSlice::plain(Command::Resync { sent, req }.encode()),
            rpc: None,
            class: TrafficClass::Safety,
            charge: RateCharge::one(OpKind::Query, None),
        });
    }

    /// The simulated stream carries no credential.
    fn redact_inbound(&self, _input: Inbound<'_>) -> InboundSpans {
        InboundSpans::NONE
    }
}

/// The reject a refusal is, its code the venue code and its text.
fn reject(refusal: Refusal) -> Reject {
    let code = refusal.code();
    Reject {
        kind: refusal.kind(),
        venue_code: Some(code.into()),
        raw: Arc::from(code),
    }
}
