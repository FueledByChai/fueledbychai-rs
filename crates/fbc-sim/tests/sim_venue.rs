//! FBC-uoo's done line: SimVenue driven through its codec and engine only, with no runtime and
//! no socket (decision 0046). A placed order is answered Accepted after the configured latency
//! and filled through the queue model by later trades; a post-only order that would cross is
//! rejected; a cancel ends the order; every fill carries a fee from the fee book, read back
//! through the decode scope; and two runs over the same envelopes and frames give identical
//! answers. Error paths are here too. The venue, its symbols and its rates are synthetic.
//!
//! FBC-nv2's done line follows them: an amend resets the order's queue position unless its caps
//! declare `keeps_priority: Some(true)`; a batch is answered with one outcome per item; a
//! cancel-many and an instrument cancel-all end exactly the orders they name or cover; a query
//! is answered with its rpc; and an injected order is excluded from a later order's queue ahead
//! and never reported as the consumer's own order.
//!
//! FBC-bq3's done line: a resync after two placements and partial fills is answered after the
//! configured latency with its begin carrying the request's wall time, one order per resting
//! order with its cumulative fill, one position per instrument equal to the signed sum of its
//! fills, and its end (decision 0049).
//!
//! FBC-938's done line: answers carry a venue timestamp, a block time or no ordering key as
//! the stood-in venue declares; fills carry realized P&L and realized funding where it declares
//! them and `None` where not; a derived-fills venue's fills arrive only as order updates; and
//! each of those venues is placed through the codec rather than refused (decision 0050).
//!
//! FBC-4qr's done line: a crossing order is prevented from trading with our own resting order
//! as the stood-in venue's STP scope says, and a second crossing order before the next book
//! update (or a later item of one batch) finds only what the first left at each displayed
//! level (decision 0051).
//!
//! FBC-fji's done line: a venue that cancels on disconnect is placed through the codec, not
//! refused. Per connection, the stream's close cancels (CancelReason::Venue) the orders placed
//! on it behind its protection, which no later trade then fills; where the protection lapses
//! with the connection, nothing placed on the next one is protected until it is asked for
//! again. A dead-man venue keeps a timer for each instrument: one that lapses unrefreshed
//! cancels every order on its instrument and none on another, and none is cancelled while it is
//! refreshed in time (decision 0182).
//!
//! FBC-zr1's done line: a placement for a venue that acknowledges in two phases is answered
//! Accepted Provisional after the latency, then Accepted Final once its `risk_reject_window`
//! has passed; a risk reject the consumer configures inside the window ends the order
//! Rejected, with an asynchronous reject of the placement and no final acceptance; and a
//! single-phase venue's placement is answered Final as before, with nothing after it.
//!
//! FBC-2zxk adds a two-phase venue's amend, sent and answered provisionally, then settled by
//! the amended order's event (decision 0102); its done line is fbc-venue-paradex's
//! tests/sim_stand_in.rs.
//!
//! FBC-n35m's SimVenue half (decision 0124): a level a prune or a clear of one side removes
//! moves no simulated order in its queue under any bracket, shown again it credits no cancel,
//! an order cannot rest on a side the book shows no level of, a prune inside a snapshot leaves
//! the snapshot's shrink credited, either event feeds its book for its epoch's end, and a zero
//! the venue states credits a cancel where the record's emission order sends it: an emptied
//! level's before its side's prune, a scrolled-out one's after it, where it credits none.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use fbc_core::{
    AccountKey, AckLevel, AckModel, Aggressor, AmendAck, AmendCaps, AmendOrder, AmendQty, AssetSym,
    Batch, BookId, BookSide, Bps, CancelBatch, CancelOnDisconnect, CancelOrder, CancelReason,
    CancelScope, Channel, CidMatch, CidMint, ClientIdFormat, ClientOrderId, ConnKey, ConnTopology,
    CtxCall, DeadManScope, DeadManTimer, DecodeError, Effect, Effects, EncodeCtx, Encoding,
    Envelope, ExchNs, ExchTsKind, ExecCaps, ExecCodec, ExecEvent, ExecSink, Feature, FeeBook,
    FeeEntry, FeeKey, FeeRate, FeeSource, Feed, FeedHealth, FeedSource, FillCaps, FillIdent,
    FillSource, FundingCaps, FundingSpec, HttpFailure, HttpTag, Inbound, InboundSpans,
    InstrumentId, InstrumentKind, InstrumentSpec, ItemRef, Liquidity, Liquidity3, Lots,
    MatchingCaps, MdCaps, MdEvent, MonoNs, Namespace, NamespaceLease, NewOrder, NonceBlock,
    NonceScope, NotAmendable, NotSentReason, OpKind, OrderCaps, OrderKind, OrderKindTag, OrderRef,
    OrderUpdate, OrderingKey, PathStamps, PriceGrid, QueryOrder, RateCharge, RawFrame, Readiness,
    RefKind, RejectKind, RpcCall, RpcId, Side, SignedLots, SizeStep, SnapshotReads, SnapshotSource,
    SpecTable, SpeedBump, SpeedBumpScope, Stamp, StpScope, StreamId, SubmitOutcome, Support,
    TagSet, TerminalHint, Ticks, Tif, TifTag, TimerTag, TradeCaps, TradingStatus, TrafficClass,
    UnderlyingId, VenueCaps, VenueCommand, VenueFeeSign, VenueId, VenueMeta, VenueOrderId,
    VenueOrderState, WallNs, dispatch,
};
use fbc_sim::{
    Answer, Bracket, InjectedOrder, OrderKey, QueueConfig, QueueError, RiskRefusal, SimCodec,
    SimConfig, SimEngine, SimError, SimFill, SimLatency,
};
use rust_decimal::Decimal;

const NS: Namespace = Namespace::new(9);
const INST: InstrumentId = InstrumentId::new(1);
/// An instrument the venue lists with no trading book configured.
const BOOKLESS: InstrumentId = InstrumentId::new(2);
const BOOK: BookId = BookId(0);
const STREAM: StreamId = StreamId(4);
const ACCOUNT: AccountKey = AccountKey::new(3);
const MS: u64 = 1_000_000;
/// The monotonic instant every script starts at, and the wall clock's offset from it.
const T0: u64 = 1_000 * MS;
const WALL0: i64 = 1_759_363_200_000_000_000;
const TO_VENUE: Duration = Duration::from_millis(5);
const TO_CLIENT: Duration = Duration::from_millis(3);
const TIMEOUT: Duration = Duration::from_secs(2);
/// Basis points: a maker rebate and a taker fee, as the synthetic account's rates.
const MAKER_BPS: f64 = -0.5;
const TAKER_BPS: f64 = 2.0;

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

fn usdc() -> AssetSym {
    AssetSym::new("USDC").unwrap()
}

/// A fresh client id, minted under a namespace lease held for the whole test binary.
fn cid() -> ClientOrderId {
    static MINT: OnceLock<Mutex<CidMint>> = OnceLock::new();
    let mint = MINT.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("fbc-sim-tests-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(1), NS).unwrap();
        Mutex::new(CidMint::new(
            lease,
            caps(VenueFeeSign::PositiveIsCost)
                .exec
                .unwrap()
                .order
                .client_id,
            0,
            0,
            WallNs(0),
        ))
    });
    mint.lock().unwrap().mint().unwrap()
}

/// The stood-in venue's capabilities, synthetic: limit and market orders, every time in
/// force, both channels, cancels by venue or client id, UUID client ids, fees in `fee_sign`.
fn caps(fee_sign: VenueFeeSign) -> VenueCaps {
    VenueCaps {
        exec: Some(ExecCaps {
            order: OrderCaps {
                kinds: TagSet::of(&[OrderKindTag::Limit, OrderKindTag::Market]),
                tifs: TagSet::of(&[TifTag::Gtc, TifTag::Ioc, TifTag::Fok]),
                channels: TagSet::of(&[Channel::Public, Channel::Rpi]),
                post_only: true,
                reduce_only: true,
                flag_conflicts: vec![],
                amend: None,
                cancel_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
                query_refs: TagSet::none(),
                cancel_before_ack: true,
                cancel_is_signed: false,
                batch_place: None,
                batch_cancel: None,
                cancel_all_account: Support::Unsupported,
                cancel_all_instrument: Support::Unsupported,
                cancel_on_disconnect: CancelOnDisconnect::None,
                ack: AckModel::SinglePhase,
                client_id: ClientIdFormat::Uuid,
                cid_echoed_on_events: true,
                nonce_scope: NonceScope::None,
                ordering_key: OrderingKey::VenueSeq,
                snapshot_source: SnapshotSource::None,
                // A resync is answered in one frame (decision 0049).
                snapshot_reads: SnapshotReads::OneInstant,
                // A synthetic snapshot, answered from the stub's own state: it never lags.
                snapshot_lag_bound: Duration::ZERO,
                resync_on_demand: Support::Unsupported,
                events_echo_flags: true,
                sign_cost_hint_us: 0,
            },
            fills: FillCaps {
                source: FillSource::Native,
                liquidity_flag: true,
                realized_pnl: false,
                realized_funding: false,
                fee_sign,
                fee_asset_reported: true,
                fill_id: true,
                replays_fills_on_reconnect: false,
            },
            max_conn_lifetime: None,
        }),
        matching: MatchingCaps {
            speed_bump: None,
            stp_scope: StpScope::None,
        },
        md: MdCaps {
            encoding: Encoding::Text,
            touch_sources: vec![],
            books: vec![],
            trades: TradeCaps {
                source: FeedSource::None,
                aggressor: true,
                trade_id: false,
            },
            funding: FundingCaps {
                source: FeedSource::None,
                interval_reported: false,
                next_time_reported: false,
            },
            stats: FeedSource::None,
            mark: FeedSource::None,
            index: FeedSource::None,
            // The stood-in venue reports no trading status (decision 0130).
            status: FeedSource::None,
            ts_precision: Duration::from_nanos(1),
            topology: ConnTopology::PerInstrument,
            max_conn_lifetime: None,
        },
        limits: vec![],
        exec_limits: None,
        readiness_ceiling: Readiness::Paper,
    }
}

/// A linear perpetual on a 0.5 tick and a 0.5 size step, quoted in USDC.
fn spec(id: InstrumentId, symbol: &str) -> InstrumentSpec {
    let venue_symbol = dispatch(&caps(VenueFeeSign::PositiveIsCost), NS, |scope| {
        scope.venue_symbol(symbol)
    })
    .unwrap();
    let half = Decimal::new(5, 1);
    InstrumentSpec {
        id,
        venue: VenueId::new(1),
        venue_symbol,
        native_id: None,
        underlying: UnderlyingId::new(1),
        kind: InstrumentKind::Perpetual,
        price_grid: PriceGrid::fixed(half).unwrap(),
        quote_grid: None,
        size_step: SizeStep::new(half).unwrap(),
        min_size: lots(1),
        min_notional: None,
        max_order_size: None,
        position_limit: None,
        price_band: None,
        max_open_orders: None,
        multiplier: Decimal::ONE,
        quote_ccy: usdc(),
        settle_ccy: usdc(),
        funding: FundingSpec::Unknown,
        public_fees: None,
        status: TradingStatus::Trading,
        sessions: None,
        signing: None,
        order_shapes: None,
        version: 1,
        fetched_at: WallNs(0),
    }
}

fn specs() -> SpecTable {
    let mut table = SpecTable::new();
    table.insert(spec(INST, "SIM-PERP"));
    table.insert(spec(BOOKLESS, "LONE-PERP"));
    table
}

fn rate(
    inst: InstrumentId,
    liquidity: Liquidity,
    bps: f64,
    source: FeeSource,
) -> (FeeKey, FeeEntry) {
    let key = FeeKey {
        account: ACCOUNT,
        instrument: inst,
        channel: Channel::Public,
        liquidity,
    };
    let entry = FeeEntry {
        rate: FeeRate(Bps(bps)),
        source,
        as_of: WallNs(0),
    };
    (key, entry)
}

/// The account's maker and taker rates on the trading instrument.
fn fees() -> FeeBook {
    let mut book = FeeBook::new();
    for liquidity in [Liquidity::Maker, Liquidity::Taker] {
        let bps = if liquidity == Liquidity::Maker {
            MAKER_BPS
        } else {
            TAKER_BPS
        };
        let (key, entry) = rate(INST, liquidity, bps, FeeSource::ConfigOverride);
        book.insert(key, entry);
    }
    book
}

fn config(bracket: Bracket, fee_sign: VenueFeeSign, fees: FeeBook) -> SimConfig {
    SimConfig {
        exec: caps(fee_sign).exec.unwrap(),
        matching: caps(fee_sign).matching,
        latency: SimLatency {
            to_venue: TO_VENUE,
            to_client: TO_CLIENT,
        },
        rpc_timeout: TIMEOUT,
        stream: STREAM,
        queue: QueueConfig { bracket },
        account: ACCOUNT,
        fees,
        specs: specs(),
        books: BTreeMap::from([(INST, BOOK)]),
    }
}

/// A sink that keeps what the codec reports, as the runtime's would before stamping it.
#[derive(Default)]
struct Sink(Vec<(VenueMeta, ExecEvent)>);

impl ExecSink for Sink {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        self.0.push((meta, ev));
    }
}

/// SimVenue's two halves and the runtime's part, done by hand: encode a command, hand its
/// frame to the engine, feed envelopes, and decode the engine's answers through the core's
/// dispatch.
struct Venue {
    codec: SimCodec,
    engine: SimEngine,
    caps: VenueCaps,
    specs: SpecTable,
    ingest: u64,
    /// Every answer frame, as the engine gave it.
    frames: Vec<Answer>,
}

impl Venue {
    fn new(bracket: Bracket) -> Venue {
        Venue::with(config(bracket, VenueFeeSign::PositiveIsRebate, fees()))
    }

    fn with(config: SimConfig) -> Venue {
        let fee_sign = config.exec.fills.fee_sign;
        Venue {
            codec: SimCodec::new(&config),
            engine: SimEngine::new(&config),
            caps: caps(fee_sign),
            specs: config.specs.clone(),
            ingest: 0,
            frames: Vec::new(),
        }
        .opened()
    }

    /// The venue with its simulated stream open, as the host opens it before writing a frame.
    fn opened(mut self) -> Venue {
        self.engine.open(MonoNs(0)).unwrap();
        self.codec_opened(0);
        self
    }

    /// The codec told its stream opened at `mono`, as the runtime tells it on every epoch: the
    /// simulated stream asks no authentication, so it writes nothing.
    fn codec_opened(&mut self, mono: u64) {
        let mut fx = Effects::new();
        self.codec.on_open(STREAM, &Venue::ctx(mono), &mut fx);
        assert!(fx.is_empty(), "{fx:?}");
    }

    fn ctx(mono: u64) -> EncodeCtx {
        EncodeCtx {
            wall: WallNs(WALL0 + mono as i64),
            mono: MonoNs(mono),
            nonces: NonceBlock::EMPTY,
        }
    }

    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: u64,
        mono: u64,
    ) -> Result<Effects, NotSentReason> {
        let mut fx = Effects::new();
        let t = &mut PathStamps::off();
        let ctx = Venue::ctx(mono);
        let receipt = self
            .codec
            .encode(cmd, RpcId(rpc), &self.specs, &ctx, t, &mut fx)?;
        assert!(receipt.nonces().is_empty());
        Ok(fx)
    }

    /// Encodes `cmd` at `mono` and hands its frame to the engine.
    fn send(&mut self, cmd: VenueCommand, rpc: u64, mono: u64) {
        let fx = self.encode(&cmd, rpc, mono).unwrap();
        assert!(fx.carry_request(RpcId(rpc), cmd.traffic_class()));
        for effect in fx.as_slice() {
            let Effect::Send { stream, frame, .. } = effect else {
                panic!("the codec only writes frames: {effect:?}");
            };
            assert_eq!(*stream, STREAM);
            self.engine.on_order_frame(frame.bytes()).unwrap();
        }
    }

    /// Encodes a placement from a second connection of the same account (0121).
    fn send_other(&mut self, cmd: VenueCommand, rpc: u64, mono: u64) {
        let fx = self.encode(&cmd, rpc, mono).unwrap();
        for effect in fx.as_slice() {
            let Effect::Send { frame, .. } = effect else {
                panic!("the codec only writes frames: {effect:?}");
            };
            self.engine.on_other_order_frame(frame.bytes()).unwrap();
        }
    }

    fn md(&mut self, mono: u64, body: MdEvent) -> Result<(), SimError> {
        self.md_from(0, mono, body)
    }

    /// `body` at `mono`, from market-data connection `conn`'s epoch 1.
    fn md_from(&mut self, conn: u16, mono: u64, body: MdEvent) -> Result<(), SimError> {
        let stamp = Stamp {
            ingest_seq: self.ingest,
            kernel_rx: None,
            recv_mono: MonoNs(mono),
            recv_wall: WallNs(WALL0 + mono as i64),
            conn: ConnKey { conn, epoch: 1 },
        };
        self.ingest += 1;
        self.engine
            .on_market(&Envelope::new(stamp, VenueMeta::NONE, body))
    }

    fn snapshot(&mut self, mono: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) {
        self.md(
            mono,
            MdEvent::BookSnapshotBegin {
                inst: INST,
                book: BOOK,
                epoch: 1,
            },
        )
        .unwrap();
        for (side, levels) in [(BookSide::Bid, bids), (BookSide::Ask, asks)] {
            for &(px, qty) in levels {
                self.level(mono, side, px, qty);
            }
        }
        self.md(
            mono,
            MdEvent::BookSnapshotEnd {
                inst: INST,
                book: BOOK,
            },
        )
        .unwrap();
    }

    fn level(&mut self, mono: u64, side: BookSide, px: i64, qty: i64) {
        let ev = MdEvent::Level {
            inst: INST,
            book: BOOK,
            side,
            px: Ticks(px),
            qty: lots(qty),
        };
        self.md(mono, ev).unwrap();
    }

    fn trade(&mut self, mono: u64, aggressor: Aggressor, px: i64, qty: i64) {
        let ev = MdEvent::Trade {
            inst: INST,
            id: None,
            aggressor,
            px: Ticks(px),
            qty: lots(qty),
        };
        self.md(mono, ev).unwrap();
    }

    /// Anything that is no book event and no trade: it only moves the engine's time.
    fn tick(&mut self, mono: u64) {
        let ev = MdEvent::Health {
            inst: INST,
            feed: Feed::Trades,
            h: FeedHealth::Live,
        };
        self.md(mono, ev).unwrap();
    }

    /// Decodes one frame through the codec, as the runtime would at its due time.
    fn decode(&mut self, frame: &[u8]) -> Result<Vec<(VenueMeta, ExecEvent)>, DecodeError> {
        let mut sink = Sink::default();
        let mut fx = Effects::new();
        let (codec, specs) = (&mut self.codec, &self.specs);
        dispatch(&self.caps, NS, |scope| {
            codec.on_frame(
                STREAM,
                RawFrame::Text(std::str::from_utf8(frame).unwrap()),
                scope,
                specs,
                &mut sink,
                &mut fx,
            )
        })?;
        assert!(fx.is_empty());
        Ok(sink.0)
    }

    /// Asks the codec for a resync at `mono` and hands what it writes to the engine.
    fn resync(&mut self, mono: u64) -> Effects {
        let mut fx = Effects::new();
        assert_eq!(self.codec.nonces_for(CtxCall::Resync), 0);
        self.codec.resync(&Venue::ctx(mono), &mut fx);
        for effect in fx.as_slice() {
            let Effect::Send { stream, frame, .. } = effect else {
                panic!("the codec only writes frames: {effect:?}");
            };
            assert_eq!(*stream, STREAM);
            self.engine.on_order_frame(frame.bytes()).unwrap();
        }
        fx
    }

    /// Asks the codec for a resync at `mono` with the host's wall clock reading `wall`, and
    /// hands what it writes to the engine.
    fn resync_with(&mut self, mono: u64, wall: WallNs) -> Effects {
        let mut fx = Effects::new();
        let ctx = EncodeCtx {
            wall,
            mono: MonoNs(mono),
            nonces: NonceBlock::EMPTY,
        };
        self.codec.resync(&ctx, &mut fx);
        for effect in fx.as_slice() {
            let Effect::Send { frame, .. } = effect else {
                panic!("the codec only writes frames: {effect:?}");
            };
            self.engine.on_order_frame(frame.bytes()).unwrap();
        }
        fx
    }

    /// The engine's answer frames since the last call, each decoded whole, with its due time.
    fn frames(&mut self) -> Vec<(MonoNs, Vec<ExecEvent>)> {
        let mut out = Vec::new();
        for answer in self.engine.take_answers() {
            let events = self.decode(&answer.frame).unwrap();
            assert!(events.iter().all(|(meta, _)| meta.venue_seq.is_some()));
            out.push((answer.at, events.into_iter().map(|(_, ev)| ev).collect()));
            self.frames.push(answer);
        }
        out
    }

    /// The engine's answers since the last call, each decoded, with its due time.
    fn answers(&mut self) -> Vec<(MonoNs, ExecEvent)> {
        let mut out = Vec::new();
        for answer in self.engine.take_answers() {
            let events = self.decode(&answer.frame).unwrap();
            assert_eq!(events.len(), 1, "one answer per frame");
            for (meta, ev) in events {
                assert!(meta.venue_seq.is_some());
                out.push((answer.at, ev));
            }
            self.frames.push(answer);
        }
        out
    }
}

fn place(
    cid: ClientOrderId,
    side: Side,
    kind: OrderKind,
    qty: i64,
    tif: Tif,
    post_only: bool,
) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid,
        inst: INST,
        side,
        qty: lots(qty),
        kind,
        tif,
        channel: Channel::Public,
        post_only,
        reduce_only: false,
        reducing: false,
    })
}

fn limit(cid: ClientOrderId, side: Side, px: i64, qty: i64) -> VenueCommand {
    place(
        cid,
        side,
        OrderKind::Limit { px: Ticks(px) },
        qty,
        TifTag::Gtc,
        true,
    )
}

fn cancel(target: OrderRef) -> VenueCommand {
    VenueCommand::Cancel(CancelOrder {
        target,
        inst: INST,
        side: Side::Buy,
        placement_nonce: None,
    })
}

/// The fill's quantity, liquidity and fee cost in nanos, from a decoded event.
fn fill_of(ev: &ExecEvent) -> Option<(i64, i64, Liquidity3, i128)> {
    match ev {
        ExecEvent::Fill(f) => Some((
            f.order_px().unwrap().0,
            f.qty.get(),
            f.liquidity,
            f.fee.cost().nanos,
        )),
        _ => None,
    }
}

fn state_of(ev: &ExecEvent) -> Option<(VenueOrderState, i64)> {
    match ev {
        ExecEvent::Order(o) => Some((o.state.clone(), o.cum_filled.get())),
        _ => None,
    }
}

fn outcome_of(ev: &ExecEvent) -> Option<(u64, SubmitOutcome)> {
    match ev {
        ExecEvent::Outcome { rpc, outcome, .. } => Some((rpc.0, outcome.clone())),
        _ => None,
    }
}

fn rejected(ev: &ExecEvent) -> Option<RejectKind> {
    match outcome_of(ev)?.1 {
        SubmitOutcome::Rejected(r) => Some(r.kind),
        _ => None,
    }
}

/// The fee a fill of `qty` lots at `px` costs at `bps`, from the spec's own notional.
fn expected_fee(px: i64, qty: i64, bps: f64) -> i128 {
    let notional = spec(INST, "SIM-PERP")
        .notional(Ticks(px), lots(qty))
        .unwrap();
    (notional.nanos as f64 * bps / 10_000.0).round() as i128
}

const ACCEPTED: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Final,
};

#[test]
fn a_placed_order_is_accepted_after_the_latency_and_filled_through_the_queue_by_later_trades() {
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 5), (198, 10)], &[(201, 5), (202, 5)]);
    let order = cid();
    let sent = T0 + MS;
    v.send(limit(order, Side::Buy, 199, 2), 1, sent);

    // The command acts at its encode time plus the latency to the venue, and not before.
    v.tick(sent + 4 * MS);
    assert!(v.answers().is_empty());
    v.tick(sent + 5 * MS);
    let acted = sent + 5 * MS;
    let answered = MonoNs(acted) + TO_CLIENT;
    let got = v.answers();
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|(at, _)| *at == answered));
    let ExecEvent::Outcome {
        rpc,
        item: Some(item),
        outcome,
    } = &got[0].1
    else {
        panic!("{:?}", got[0]);
    };
    assert_eq!((*rpc, outcome), (RpcId(1), &ACCEPTED));
    assert_eq!(item.cid, Some(order));
    let vid = item.vid.clone().unwrap();
    let ExecEvent::Order(open) = &got[1].1 else {
        panic!()
    };
    assert_eq!(open.cid, Some(CidMatch::Ours(order)));
    assert_eq!(open.vid.as_ref(), Some(&vid));
    assert_eq!(
        (open.state.clone(), open.cum_filled, open.px),
        (VenueOrderState::Open, lots(0), Some(Ticks(199)))
    );
    assert_eq!(
        (open.qty, open.post_only, open.reduce_only),
        (Some(lots(2)), Some(true), Some(false))
    );

    // Five lots were queued ahead of it: a trade of five consumes them, and the level's shrink
    // that follows is the trade, not a cancel.
    v.trade(T0 + 20 * MS, Aggressor::Seller, 199, 5);
    v.level(T0 + 21 * MS, BookSide::Bid, 199, 0);
    // Public size that joins the level queues behind it.
    v.level(T0 + 21 * MS, BookSide::Bid, 199, 3);
    assert!(v.answers().is_empty());

    // The next trade at its price fills it, as the maker.
    let filled_at = T0 + 22 * MS;
    v.trade(filled_at, Aggressor::Seller, 199, 1);
    let got = v.answers();
    assert_eq!(
        got.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [MonoNs(filled_at) + TO_CLIENT; 2]
    );
    let maker = expected_fee(199, 1, MAKER_BPS);
    assert!(maker < 0, "a maker rebate is a negative cost");
    assert_eq!(fill_of(&got[0].1), Some((199, 1, Liquidity3::Maker, maker)));
    let ExecEvent::Fill(fill) = &got[0].1 else {
        panic!()
    };
    assert_eq!(
        (fill.vid(), fill.cum_after(), fill.cid()),
        (Some(&vid), Some(lots(1)), Some(CidMatch::Ours(order)))
    );
    assert_eq!(fill.fee.cost().asset, usdc());
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Open, 1)));

    // A trade through its price fills the rest.
    v.trade(T0 + 23 * MS, Aggressor::Seller, 198, 4);
    let got = v.answers();
    assert_eq!(fill_of(&got[0].1), Some((199, 1, Liquidity3::Maker, maker)));
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Filled, 2)));
    // A later trade finds nothing to fill.
    v.trade(T0 + 24 * MS, Aggressor::Seller, 198, 4);
    assert!(v.answers().is_empty());
}

#[test]
fn level_cancels_advance_the_order_by_its_bracket() {
    // Six lots ahead, then the level shrinks by three with no trade: none, floor(3 × 6 / 8),
    // or all three of them were ahead of the order.
    let mut filled = Vec::new();
    for bracket in [Bracket::Pessimistic, Bracket::Middle, Bracket::Optimistic] {
        let mut v = Venue::new(bracket);
        v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
        v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
        v.tick(T0 + 5 * MS);
        assert_eq!(v.answers().len(), 2);
        v.level(T0 + 10 * MS, BookSide::Bid, 199, 3);
        let mut after = Vec::new();
        for (n, qty) in [4, 2].into_iter().enumerate() {
            v.trade(T0 + (20 + n as u64) * MS, Aggressor::Seller, 199, qty);
            let got = v.answers();
            after.push(
                got.iter()
                    .filter_map(|(_, ev)| fill_of(ev))
                    .map(|f| f.1)
                    .sum::<i64>(),
            );
        }
        filled.push(after);
    }
    assert_eq!(filled, [vec![0, 0], vec![0, 2], vec![1, 1]]);
}

#[test]
fn a_post_only_order_that_would_cross_is_rejected_and_nothing_rests() {
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    v.send(limit(order, Side::Buy, 201, 1), 7, T0);
    v.send(limit(cid(), Side::Sell, 199, 1), 8, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(
        got.iter().map(|(_, ev)| rejected(ev)).collect::<Vec<_>>(),
        [Some(RejectKind::PostOnlyWouldCross); 2]
    );
    let ExecEvent::Outcome {
        rpc,
        outcome: SubmitOutcome::Rejected(r),
        ..
    } = &got[0].1
    else {
        panic!()
    };
    assert_eq!(
        (rpc.0, r.venue_code.as_deref(), &*r.raw),
        (7, Some("post_only"), "post_only")
    );
    // It never rested: nothing fills it, and the venue does not know it.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 50);
    assert!(v.answers().is_empty());
    v.send(cancel(OrderRef::Client(order)), 9, T0 + 7 * MS);
    v.tick(T0 + 12 * MS);
    assert_eq!(rejected(&v.answers()[0].1), Some(RejectKind::NotFound));
}

#[test]
fn a_crossing_order_fills_against_the_displayed_levels_as_the_taker() {
    let asks = [(201, 3), (202, 2), (203, 5)];
    let taker = |px, qty| expected_fee(px, qty, TAKER_BPS);
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, 5), (198, 5)], &asks);
    // Good till cancelled: takes 201 and 202, rests the rest at 202.
    let buy = |tif| {
        place(
            cid(),
            Side::Buy,
            OrderKind::Limit { px: Ticks(202) },
            7,
            tif,
            false,
        )
    };
    v.send(buy(TifTag::Gtc), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)));
    let fills: Vec<_> = got.iter().filter_map(|(_, ev)| fill_of(ev)).collect();
    assert_eq!(
        fills,
        [
            (201, 3, Liquidity3::Taker, taker(201, 3)),
            (202, 2, Liquidity3::Taker, taker(202, 2))
        ]
    );
    assert!(
        fills.iter().all(|f| f.3 > 0),
        "a taker fee is a positive cost"
    );
    let cums: Vec<_> = got
        .iter()
        .filter_map(|(_, ev)| match ev {
            ExecEvent::Fill(f) => f.cum_after().map(Lots::get),
            _ => None,
        })
        .collect();
    assert_eq!(cums, [3, 5]);
    assert_eq!(state_of(&got[3].1), Some((VenueOrderState::Open, 5)));
    // Its rest queues at 202, behind nothing on the bid side: the next sell there fills it.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 202, 1);
    let got = v.answers();
    assert_eq!(
        fill_of(&got[0].1),
        Some((202, 1, Liquidity3::Maker, expected_fee(202, 1, MAKER_BPS)))
    );
    // Its last lot is cancelled, so no later sell meets it (decision 0051), and the book
    // restates the levels it took, which it had taken until then.
    v.send(
        cancel(OrderRef::Venue(order_of(&got[1].1).vid.clone().unwrap())),
        9,
        T0 + 7 * MS,
    );
    v.snapshot(T0 + 8 * MS, &[(199, 5), (198, 5)], &asks);
    v.tick(T0 + 12 * MS);
    assert_eq!(v.answers().len(), 2);

    // Immediate or cancel: the rest is cancelled unfilled.
    v.send(buy(TifTag::Ioc), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.answers();
    assert_eq!(got.iter().filter_map(|(_, ev)| fill_of(ev)).count(), 2);
    assert_eq!(
        state_of(&got[3].1),
        Some((VenueOrderState::Canceled(CancelReason::Unfilled), 5))
    );
    // Fill or kill, more than the levels show: nothing fills.
    v.send(buy(TifTag::Fok), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    let got = v.answers();
    assert_eq!(got.len(), 2);
    assert_eq!(
        state_of(&got[1].1),
        Some((VenueOrderState::Canceled(CancelReason::Unfilled), 0))
    );
    // A market order sweeps every displayed level, restated, and fills whole.
    v.snapshot(T0 + 26 * MS, &[(199, 5), (198, 5)], &asks);
    let market = place(cid(), Side::Buy, OrderKind::Market, 10, TifTag::Ioc, false);
    v.send(market, 4, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    let got = v.answers();
    let fills: Vec<_> = got
        .iter()
        .filter_map(|(_, ev)| fill_of(ev))
        .map(|f| (f.0, f.1))
        .collect();
    assert_eq!(fills, asks);
    let ExecEvent::Order(done) = &got[4].1 else {
        panic!()
    };
    assert_eq!(
        (done.state.clone(), done.cum_filled, done.px),
        (VenueOrderState::Filled, lots(10), None)
    );
    // A sell that crosses the bids takes them, the best first, and only what it needs.
    let sell = place(
        cid(),
        Side::Sell,
        OrderKind::Limit { px: Ticks(198) },
        2,
        TifTag::Ioc,
        false,
    );
    v.send(sell, 5, T0 + 40 * MS);
    v.tick(T0 + 45 * MS);
    let got = v.answers();
    assert_eq!(
        fill_of(&got[1].1),
        Some((199, 2, Liquidity3::Taker, taker(199, 2)))
    );
    assert_eq!(state_of(&got[2].1), Some((VenueOrderState::Filled, 2)));
}

#[test]
fn a_cancel_ends_the_order_and_a_second_is_refused() {
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 1), (198, 1)], &[(201, 5)]);
    let (by_cid, by_vid) = (cid(), cid());
    v.send(limit(by_cid, Side::Buy, 199, 1), 1, T0);
    v.send(limit(by_vid, Side::Buy, 198, 1), 2, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Outcome {
        item: Some(ItemRef { vid: Some(vid), .. }),
        ..
    } = &got[2].1
    else {
        panic!("{got:?}");
    };
    let vid = vid.clone();

    v.send(cancel(OrderRef::Client(by_cid)), 3, T0 + 10 * MS);
    v.send(cancel(OrderRef::Venue(vid.clone())), 4, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((3, ACCEPTED)));
    let canceled = Some((VenueOrderState::Canceled(CancelReason::Requested), 0));
    assert_eq!(state_of(&got[1].1), canceled);
    assert_eq!(outcome_of(&got[2].1), Some((4, ACCEPTED)));
    assert_eq!(state_of(&got[3].1), canceled);
    let ExecEvent::Order(o) = &got[3].1 else {
        panic!()
    };
    assert_eq!(
        (o.cid, o.vid.as_ref(), o.px),
        (Some(CidMatch::Ours(by_vid)), Some(&vid), Some(Ticks(198)))
    );
    // Nothing fills a cancelled order.
    v.trade(T0 + 20 * MS, Aggressor::Seller, 197, 10);
    assert!(v.answers().is_empty());
    // A second cancel finds the order ended; one for an order the venue never had is not found.
    v.send(cancel(OrderRef::Both(by_cid, vid)), 5, T0 + 30 * MS);
    v.send(cancel(OrderRef::Client(cid())), 6, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    let got = v.answers();
    assert_eq!(
        rejected(&got[0].1),
        Some(RejectKind::AlreadyTerminal(TerminalHint::Canceled))
    );
    assert_eq!(rejected(&got[1].1), Some(RejectKind::NotFound));

    // A filled order's cancel says it filled.
    let filled = cid();
    v.send(
        place(filled, Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        7,
        T0 + 40 * MS,
    );
    v.send(cancel(OrderRef::Client(filled)), 8, T0 + 41 * MS);
    v.tick(T0 + 50 * MS);
    let got = v.answers();
    assert_eq!(
        rejected(got.last().map(|(_, ev)| ev).unwrap()),
        Some(RejectKind::AlreadyTerminal(TerminalHint::Filled))
    );
}

#[test]
fn every_fill_carries_the_fee_books_fee_in_either_venue_sign() {
    // The engine writes each fee in the stood-in venue's sign and the decode scope reads it
    // back as a cost, so both venues report the same costs.
    for sign in [VenueFeeSign::PositiveIsCost, VenueFeeSign::PositiveIsRebate] {
        let mut v = Venue::with(config(Bracket::Optimistic, sign, fees()));
        v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
        v.send(limit(cid(), Side::Buy, 199, 4), 1, T0);
        v.send(
            place(cid(), Side::Buy, OrderKind::Market, 2, TifTag::Ioc, false),
            2,
            T0,
        );
        v.tick(T0 + 5 * MS);
        v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 4);
        let fees: Vec<_> = v
            .answers()
            .iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| (f.2, f.3))
            .collect();
        assert_eq!(
            fees,
            [
                (Liquidity3::Taker, expected_fee(201, 2, TAKER_BPS)),
                (Liquidity3::Maker, expected_fee(199, 4, MAKER_BPS))
            ],
            "{sign:?}"
        );
    }
}

#[test]
fn an_order_the_fee_book_cannot_charge_is_refused_or_cancelled_by_the_venue() {
    // No taker rate: a crossing order is refused before anything fills.
    let mut makers_only = FeeBook::new();
    let tier_end = WallNs(WALL0 + (T0 + 10 * MS) as i64);
    let (key, entry) = rate(
        INST,
        Liquidity::Maker,
        MAKER_BPS,
        FeeSource::ConfiguredTier {
            epoch_end: Some(tier_end),
        },
    );
    makers_only.insert(key, entry);
    let mut v = Venue::with(config(
        Bracket::Optimistic,
        VenueFeeSign::PositiveIsCost,
        makers_only,
    ));
    v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
    v.send(
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.send(limit(cid(), Side::Buy, 199, 2), 2, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Outcome {
        outcome: SubmitOutcome::Rejected(r),
        ..
    } = &got[0].1
    else {
        panic!("{got:?}")
    };
    assert_eq!(
        (r.kind, r.venue_code.as_deref()),
        (RejectKind::Other, Some("no_fee"))
    );
    // While the maker tier runs, a trade fills the resting order; once it ended, the venue
    // cancels the order rather than fill it with no fee.
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 1);
    assert_eq!(
        v.answers().iter().filter_map(|(_, ev)| fill_of(ev)).count(),
        1
    );
    v.trade(T0 + 10 * MS, Aggressor::Seller, 199, 1);
    let got = v.answers();
    assert_eq!(got.len(), 1);
    assert_eq!(
        state_of(&got[0].1),
        Some((VenueOrderState::Canceled(CancelReason::Venue), 1))
    );
    v.trade(T0 + 11 * MS, Aggressor::Seller, 199, 1);
    assert!(v.answers().is_empty());
}

/// One script of envelopes and commands, returning every answer frame the engine gave.
fn script(bracket: Bracket) -> (Vec<Answer>, Vec<(MonoNs, ExecEvent)>) {
    let mut v = Venue::new(bracket);
    let mut events = Vec::new();
    v.snapshot(T0, &[(199, 6), (198, 4)], &[(201, 3), (202, 6)]);
    let ids = [cid(), cid(), cid()];
    v.send(limit(ids[0], Side::Buy, 199, 2), 1, T0);
    v.send(limit(ids[1], Side::Buy, 199, 3), 2, T0 + MS);
    v.send(
        place(
            ids[2],
            Side::Buy,
            OrderKind::Limit { px: Ticks(201) },
            4,
            TifTag::Gtc,
            false,
        ),
        3,
        T0 + 2 * MS,
    );
    for (n, step) in (0..12).enumerate() {
        let at = T0 + (4 + n as u64) * MS;
        match step % 4 {
            0 => v.level(at, BookSide::Bid, 199, 6 - (step / 4) as i64),
            1 => v.trade(at, Aggressor::Seller, 199, 2),
            2 => v.trade(at, Aggressor::Unknown, 198, 1),
            _ => v.tick(at),
        }
        events.extend(v.answers());
    }
    v.send(cancel(OrderRef::Client(ids[1])), 4, T0 + 20 * MS);
    v.tick(T0 + 30 * MS);
    events.extend(v.answers());
    (v.frames, events)
}

#[test]
fn two_runs_over_the_same_envelopes_and_frames_give_identical_answers() {
    for bracket in [Bracket::Pessimistic, Bracket::Middle, Bracket::Optimistic] {
        let (frames, events) = script(bracket);
        assert!(
            frames.len() > 10,
            "{bracket:?}: the script exercises the venue"
        );
        // Client ids differ between runs (each is minted afresh), so compare what the venue
        // decided: every answer's due time, kind and numbers.
        let (again, again_events) = script(bracket);
        let shape = |events: &[(MonoNs, ExecEvent)]| -> Vec<String> {
            events
                .iter()
                .map(|(at, ev)| {
                    format!(
                        "{} {:?} {:?} {:?} {:?}",
                        at.0,
                        fill_of(ev),
                        state_of(ev),
                        outcome_of(ev).map(|o| o.0),
                        rejected(ev)
                    )
                })
                .collect()
        };
        assert_eq!(shape(&events), shape(&again_events), "{bracket:?}");
        let at = |frames: &[Answer]| frames.iter().map(|a| a.at).collect::<Vec<_>>();
        assert_eq!(at(&frames), at(&again), "{bracket:?}");
    }
}

#[test]
fn the_same_frames_and_envelopes_give_the_same_answer_bytes() {
    // Byte for byte: one set of frames, handed to two fresh engines with the same envelopes.
    let config = config(Bracket::Middle, VenueFeeSign::PositiveIsRebate, fees());
    let mut codec = SimCodec::new(&config);
    let specs = specs();
    let mut frames = Vec::new();
    for (rpc, cmd) in [
        limit(cid(), Side::Buy, 199, 2),
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
    ]
    .into_iter()
    .enumerate()
    {
        let mut fx = Effects::new();
        codec
            .encode(
                &cmd,
                RpcId(rpc as u64),
                &specs,
                &Venue::ctx(T0),
                &mut PathStamps::off(),
                &mut fx,
            )
            .unwrap();
        let Some(Effect::Send { frame, .. }) = fx.take().pop() else {
            panic!()
        };
        frames.push(frame);
    }
    let run = || {
        let mut v = Venue::with(config.clone());
        v.snapshot(T0, &[(199, 6)], &[(201, 3)]);
        for frame in &frames {
            v.engine.on_order_frame(frame.bytes()).unwrap();
        }
        v.tick(T0 + 5 * MS);
        v.level(T0 + 6 * MS, BookSide::Bid, 199, 2);
        v.trade(T0 + 7 * MS, Aggressor::Seller, 199, 4);
        v.engine.take_answers()
    };
    let first = run();
    assert_eq!(first.len(), 7);
    assert_eq!(first, run());
}

#[test]
fn the_engine_refuses_what_its_book_cannot_place() {
    let mut v = Venue::new(Bracket::Pessimistic);
    // No book yet, and an instrument with no trading book: refused.
    v.send(limit(cid(), Side::Buy, 199, 1), 1, T0);
    let mut bookless = limit(cid(), Side::Buy, 199, 1);
    if let VenueCommand::Place(o) = &mut bookless {
        o.inst = BOOKLESS;
    }
    v.send(bookless, 2, T0);
    v.tick(T0 + 5 * MS);
    let refused: Vec<_> = v
        .answers()
        .iter()
        .map(|(_, ev)| outcome_of(ev).map(|(_, o)| o))
        .collect();
    for outcome in &refused {
        let Some(SubmitOutcome::Rejected(r)) = outcome else {
            panic!("{refused:?}")
        };
        assert_eq!(
            (r.kind, r.venue_code.as_deref()),
            (RejectKind::Other, Some("no_book"))
        );
    }
    // A price past the deepest level a capped book shows: its size is not known.
    v.snapshot(T0 + 10 * MS, &[(199, 5)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 150, 1), 3, T0 + 10 * MS);
    // A client id the venue already knows.
    let twice = cid();
    v.send(limit(twice, Side::Buy, 199, 1), 4, T0 + 10 * MS);
    v.send(limit(twice, Side::Buy, 199, 1), 5, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let codes: Vec<_> = v
        .answers()
        .iter()
        .filter_map(|(_, ev)| match ev {
            ExecEvent::Outcome {
                outcome: SubmitOutcome::Rejected(r),
                ..
            } => r.venue_code.as_deref().map(str::to_owned),
            _ => None,
        })
        .collect();
    assert_eq!(codes, ["no_book", "duplicate"]);
    // A trade on the instrument with no trading book, or with no order queued, fills nothing.
    v.md(
        T0 + 20 * MS,
        MdEvent::Trade {
            inst: BOOKLESS,
            id: None,
            aggressor: Aggressor::Buyer,
            px: Ticks(1),
            qty: lots(1),
        },
    )
    .unwrap();
    assert!(v.answers().is_empty());
}

#[test]
fn a_trade_without_an_aggressor_is_classified_against_the_touch() {
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 1)], &[(201, 1)]);
    v.send(limit(cid(), Side::Buy, 199, 1), 1, T0);
    v.send(limit(cid(), Side::Sell, 201, 2), 2, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 4);
    // Inside the spread: not classified, nothing fills.
    v.trade(T0 + 6 * MS, Aggressor::Unknown, 200, 5);
    assert!(v.answers().is_empty());
    // At the offer a buy, at the bid a sell.
    v.trade(T0 + 7 * MS, Aggressor::Unknown, 201, 2);
    let got = v.answers();
    let ExecEvent::Fill(f) = &got[0].1 else {
        panic!()
    };
    assert_eq!((f.side, f.order_px()), (Side::Sell, Some(Ticks(201))));
    v.trade(T0 + 8 * MS, Aggressor::Unknown, 199, 2);
    let got = v.answers();
    let ExecEvent::Fill(f) = &got[0].1 else {
        panic!()
    };
    assert_eq!((f.side, f.order_px()), (Side::Buy, Some(Ticks(199))));
    // A trade the venue names a buyer for fills the offer's rest.
    v.trade(T0 + 8 * MS, Aggressor::Buyer, 201, 1);
    let got = v.answers();
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Filled, 2)));
    // With the book gapped there is no touch to classify against.
    v.md(
        T0 + 9 * MS,
        MdEvent::Health {
            inst: INST,
            feed: Feed::Book(BOOK),
            h: FeedHealth::Gap,
        },
    )
    .unwrap();
    v.trade(T0 + 10 * MS, Aggressor::Unknown, 199, 1);
    assert!(v.answers().is_empty());
}

#[test]
fn commands_wait_for_time_to_pass_their_arrival_and_act_in_order() {
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 1)], &[(201, 1)]);
    let order = cid();
    // A cancel sent after the place acts after it, though both wait for the same envelope.
    v.send(limit(order, Side::Buy, 199, 1), 1, T0);
    v.send(cancel(OrderRef::Client(order)), 2, T0 + MS);
    v.engine.advance(MonoNs(T0 + 4 * MS));
    assert!(v.answers().is_empty());
    v.engine.advance(MonoNs(T0 + 5 * MS));
    assert_eq!(v.answers().len(), 2);
    v.engine.advance(MonoNs(T0 + 6 * MS));
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)));
    assert_eq!(got[0].0, MonoNs(T0 + 6 * MS) + TO_CLIENT);
}

#[test]
fn the_engine_refuses_frames_and_events_it_cannot_read() {
    let mut v = Venue::new(Bracket::Middle);
    let refused = |frame: &str| {
        SimEngine::new(&config(
            Bracket::Middle,
            VenueFeeSign::PositiveIsCost,
            fees(),
        ))
        .on_order_frame(frame.as_bytes())
    };
    assert_eq!(
        v.engine.on_order_frame(&[0xff, 0xfe]),
        Err(SimError::Malformed("utf-8"))
    );
    for (frame, what) in [
        ("place|rpc", "field"),
        ("place|mono=1|wall=1", "rpc"),
        ("place|rpc=1|mono=x|wall=1", "mono"),
        ("hello|rpc=1|mono=1|wall=1", "kind"),
        ("cancel|rpc=1|mono=1|wall=1", "target"),
        ("place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=X", "side"),
        (
            "place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=B|qty=-1",
            "qty",
        ),
        (
            "place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=B|px=z|qty=1",
            "px",
        ),
        (
            "place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=B|qty=1|tif=day",
            "tif",
        ),
        (
            "place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=B|qty=1|tif=gtc|po=2",
            "po",
        ),
    ] {
        assert_eq!(refused(frame), Err(SimError::Malformed(what)), "{frame}");
    }
    // A book event the book refuses.
    let end = MdEvent::BookSnapshotEnd {
        inst: INST,
        book: BOOK,
    };
    let err = v.md(T0, end).unwrap_err();
    assert!(matches!(err, SimError::Book(_)));
    let level = MdEvent::Level {
        inst: INST,
        book: BOOK,
        side: BookSide::Bid,
        px: Ticks(1),
        qty: lots(1),
    };
    assert_eq!(v.md(T0, level), Ok(()));
    let window = MdEvent::Window {
        inst: INST,
        book: BOOK,
        lo: Ticks(2),
        hi: Ticks(1),
    };
    assert!(matches!(v.md(T0, window), Err(SimError::Book(_))));
    // Errors name what was wrong.
    assert_eq!(
        SimError::Malformed("rpc").to_string(),
        "simulated order-entry frame: bad rpc"
    );
    assert!(err.to_string().starts_with("simulated venue's book: "));
    let _: &dyn std::error::Error = &err;
}

#[test]
fn the_codec_sends_only_what_the_stood_in_venue_offers() {
    let mut v = Venue::new(Bracket::Middle);
    let order = |f: &dyn Fn(&mut NewOrder)| {
        let VenueCommand::Place(mut o) = limit(cid(), Side::Buy, 199, 1) else {
            unreachable!()
        };
        f(&mut o);
        VenueCommand::Place(o)
    };
    let unsupported = [
        order(&|o| o.channel = Channel::Rpi),
        VenueCommand::FeeQuery,
        VenueCommand::Amend(AmendOrder {
            target: OrderRef::Client(cid()),
            inst: INST,
            side: Side::Buy,
            tif: TifTag::Gtc,
            channel: Channel::Public,
            post_only: true,
            reduce_only: false,
            reducing: false,
            px: Ticks(1),
            qty: lots(1),
            cum_filled: lots(0),
        }),
    ];
    for cmd in &unsupported {
        assert_eq!(
            v.encode(cmd, 1, T0).unwrap_err(),
            NotSentReason::Unsupported,
            "{cmd:?}"
        );
    }
    let mut missing = order(&|_| {});
    if let VenueCommand::Place(o) = &mut missing {
        o.inst = InstrumentId::new(99);
    }
    assert_eq!(
        v.encode(&missing, 1, T0).unwrap_err(),
        NotSentReason::Unencodable
    );

    // A venue that offers less: no market orders, no post-only or reduce-only, GTC only,
    // cancels by client id or placement nonce only, and client ids too short for ours.
    let mut narrow = config(Bracket::Middle, VenueFeeSign::PositiveIsCost, fees());
    let caps = &mut narrow.exec.order;
    caps.kinds = TagSet::of(&[OrderKindTag::Limit]);
    caps.tifs = TagSet::of(&[TifTag::Gtc]);
    caps.post_only = false;
    caps.reduce_only = false;
    caps.client_id = ClientIdFormat::Numeric { max_digits: 4 };
    caps.cancel_refs = TagSet::of(&[RefKind::Client, RefKind::PlacementNonce]);
    let mut v = Venue::with(narrow);
    for cmd in [
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Gtc, false),
        place(
            cid(),
            Side::Buy,
            OrderKind::Limit { px: Ticks(1) },
            1,
            TifTag::Ioc,
            false,
        ),
        limit(cid(), Side::Buy, 1, 1),
        order(&|o| {
            o.post_only = false;
            o.reduce_only = true;
        }),
    ] {
        assert_eq!(
            v.encode(&cmd, 1, T0).unwrap_err(),
            NotSentReason::Unsupported,
            "{cmd:?}"
        );
    }
    // A cancel by venue id it cannot name, by placement nonce or not at all: the simulated
    // venue tracks no nonces.
    let vid = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S1")).unwrap();
    let by_venue = |placement_nonce| {
        let vid = vid.clone();
        VenueCommand::Cancel(CancelOrder {
            target: OrderRef::Venue(vid),
            inst: INST,
            side: Side::Buy,
            placement_nonce,
        })
    };
    for nonce in [Some(1), None] {
        let cmd = by_venue(nonce);
        assert_eq!(
            v.encode(&cmd, 1, T0).unwrap_err(),
            NotSentReason::Unsupported
        );
    }
    let plain = order(&|o| o.post_only = false);
    assert_eq!(
        v.encode(&plain, 1, T0).unwrap_err(),
        NotSentReason::Unencodable
    );
    assert_eq!(
        v.encode(&cancel(OrderRef::Client(cid())), 1, T0)
            .unwrap_err(),
        NotSentReason::Unencodable
    );

    // What it sends is a request the runtime can time out, charged as the command it is.
    let mut v = Venue::new(Bracket::Middle);
    let fx = v.encode(&cancel(OrderRef::Client(cid())), 9, T0).unwrap();
    let [
        Effect::Send {
            rpc, class, charge, ..
        },
    ] = fx.as_slice()
    else {
        panic!("{fx:?}")
    };
    assert_eq!(
        *rpc,
        Some(RpcCall {
            id: RpcId(9),
            timeout: TIMEOUT
        })
    );
    assert_eq!(
        (*class, *charge),
        (
            TrafficClass::Safety,
            RateCharge::one(OpKind::Cancel, Some(INST))
        )
    );
}

#[test]
fn the_codec_refuses_answers_it_cannot_read_and_does_nothing_else() {
    let mut v = Venue::new(Bracket::Middle);
    for (frame, what) in [
        ("ack|rpc=1", "seq"),
        ("hello|seq=1", "kind"),
        ("reject|seq=1|rpc=1|code=nope", "code"),
        (
            "order|seq=1|cid=c|vid=S1|inst=1|side=B|state=gone|cum=0|qty=1|po=0|ro=0",
            "state",
        ),
        (
            "fill|seq=1|fid=F1|cid=c|vid=S1|inst=1|side=S|px=1|qty=1|cum=1|liq=X|fee=0|asset=USDC",
            "liq",
        ),
        (
            "fill|seq=1|fid=F1|cid=c|vid=S1|inst=1|side=S|px=1|qty=1|cum=1|liq=M|fee=0|asset=",
            "asset",
        ),
    ] {
        assert_eq!(
            v.decode(frame.as_bytes()),
            Err(DecodeError::Malformed(what)),
            "{frame}"
        );
    }
    let empty_vid = "ack|seq=1|rpc=1|cid=c|vid=";
    assert!(matches!(
        v.decode(empty_vid.as_bytes()),
        Err(DecodeError::IdRefused(_))
    ));
    let no_fee = format!(
        "fill|seq=1|fid=F1|cid=c|vid=S1|inst=1|side=S|px=1|qty=1|cum=1|liq=T|fee={}|asset=USDC",
        i128::MIN
    );
    assert!(matches!(
        v.decode(no_fee.as_bytes()),
        Err(DecodeError::FeeRefused(_))
    ));
    // A client id not ours is not named on the item, and an order event says it is not ours.
    let got = v.decode(b"ack|seq=1|rpc=1|cid=c|vid=S1").unwrap();
    let ExecEvent::Outcome {
        item: Some(item), ..
    } = &got[0].1
    else {
        panic!()
    };
    assert_eq!(item.cid, None);
    let got = v
        .decode(b"order|seq=2|cid=c|vid=S1|inst=1|side=S|state=venue|cum=0|qty=1|po=0|ro=1")
        .unwrap();
    assert_eq!(
        state_of(&got[0].1),
        Some((VenueOrderState::Canceled(CancelReason::Venue), 0))
    );
    let ExecEvent::Order(o) = &got[0].1 else {
        panic!()
    };
    assert_eq!(
        (o.cid, o.px, o.reduce_only, got[0].0.venue_seq),
        (Some(CidMatch::Unparseable), None, Some(true), Some(2))
    );

    // No HTTP, no nonces, no timers, no credentials; an unanswered request is Unknown.
    let (mut sink, mut fx) = (Sink::default(), Effects::new());
    let (codec, specs) = (&mut v.codec, &v.specs);
    let http = dispatch(&v.caps, NS, |scope| {
        codec.on_http(
            HttpTag(1),
            Err(HttpFailure::TimedOut),
            scope,
            specs,
            &mut sink,
            &mut fx,
        )
    });
    assert!(matches!(http, Err(DecodeError::Malformed(_))));
    let ctx = Venue::ctx(T0);
    assert_eq!(v.codec.nonces_for(CtxCall::Open(STREAM)), 0);
    v.codec.on_open(STREAM, &ctx, &mut fx);
    v.codec.on_timer(TimerTag(1), &ctx, &mut fx);
    assert!(fx.is_empty() && sink.0.is_empty());
    assert_eq!(
        v.codec
            .redact_inbound(Inbound::Frame(RawFrame::Text("ack"))),
        InboundSpans::NONE
    );
    v.codec.on_rpc_timeout(RpcId(5), &mut sink);
    let unknown = ExecEvent::Outcome {
        rpc: RpcId(5),
        item: None,
        outcome: SubmitOutcome::Unknown,
    };
    assert_eq!(sink.0, [(VenueMeta::NONE, unknown)]);
}

#[test]
fn the_codec_refuses_an_order_combining_features_the_venue_refuses_together() {
    // Codex r4182154713: a declared flag conflict is refused before anything is sent.
    let mut conflicted = config(Bracket::Middle, VenueFeeSign::PositiveIsCost, fees());
    conflicted.exec.order.flag_conflicts = vec![
        (Feature::PostOnly, Feature::ReduceOnly),
        (Feature::Ioc, Feature::ReduceOnly),
        (Feature::Fok, Feature::PostOnly),
        (Feature::Rpi, Feature::PostOnly),
    ];
    let mut v = Venue::with(conflicted);
    let with = |tif, post_only, reduce_only| {
        let mut cmd = place(
            cid(),
            Side::Buy,
            OrderKind::Limit { px: Ticks(1) },
            1,
            tif,
            post_only,
        );
        if let VenueCommand::Place(o) = &mut cmd {
            o.reduce_only = reduce_only;
        }
        cmd
    };
    for cmd in [
        with(TifTag::Gtc, true, true),
        with(TifTag::Ioc, false, true),
        with(TifTag::Fok, true, false),
    ] {
        assert_eq!(
            v.encode(&cmd, 1, T0).unwrap_err(),
            NotSentReason::FlagConflict,
            "{cmd:?}"
        );
    }
    // Each feature alone, or a pair the venue does not refuse, is sent.
    for cmd in [
        with(TifTag::Gtc, true, false),
        with(TifTag::Gtc, false, true),
        with(TifTag::Fok, false, true),
    ] {
        assert!(v.encode(&cmd, 1, T0).is_ok(), "{cmd:?}");
    }
}

#[test]
fn a_snapshot_that_replaces_the_book_advances_queues_by_its_shrinks() {
    // Codex r4182154723: a level that a replacement snapshot shows smaller, with no trade at
    // it, is a level cancel, as a delta's shrink is.
    let mut filled = Vec::new();
    for bracket in [Bracket::Pessimistic, Bracket::Optimistic] {
        let mut v = Venue::new(bracket);
        v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
        v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
        // An offer whose level the snapshot leaves as it was.
        v.send(limit(cid(), Side::Sell, 201, 1), 2, T0);
        v.tick(T0 + 5 * MS);
        assert_eq!(v.answers().len(), 4);
        // A print inside the spread, which no resting order meets; the snapshot ends what it
        // explains.
        v.trade(T0 + 5 * MS, Aggressor::Buyer, 200, 1);
        v.md(
            T0 + 6 * MS,
            MdEvent::BookSnapshotBegin {
                inst: INST,
                book: BOOK,
                epoch: 2,
            },
        )
        .unwrap();
        v.level(T0 + 6 * MS, BookSide::Bid, 199, 3);
        v.level(T0 + 6 * MS, BookSide::Ask, 201, 5);
        v.md(
            T0 + 6 * MS,
            MdEvent::BookSnapshotEnd {
                inst: INST,
                book: BOOK,
            },
        )
        .unwrap();
        v.trade(T0 + 7 * MS, Aggressor::Seller, 199, 4);
        filled.push(
            v.answers()
                .iter()
                .filter_map(|(_, ev)| fill_of(ev))
                .map(|f| f.1)
                .sum::<i64>(),
        );
    }
    assert_eq!(filled, [0, 1]);
}

#[test]
fn trades_explain_only_the_next_change_of_their_level() {
    // Codex r4182154731: a trade larger than the shrink that follows it explains that shrink
    // only; a later shrink is a cancel.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    // Five traded, consuming five of the six ahead; the level's next change shows two of them
    // gone, and the other three traded lots explain nothing after it.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 5);
    v.level(T0 + 7 * MS, BookSide::Bid, 199, 4);
    // Then the last lot ahead is cancelled: the order is at the front.
    v.level(T0 + 8 * MS, BookSide::Bid, 199, 1);
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 1);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        1
    );
}

#[test]
fn a_fill_or_kill_that_cannot_fill_needs_no_fee() {
    // Codex r4182154743: an underfilled fill-or-kill order takes nothing, so a missing taker
    // rate does not refuse it.
    let mut makers_only = FeeBook::new();
    let (key, entry) = rate(INST, Liquidity::Maker, MAKER_BPS, FeeSource::ConfigOverride);
    makers_only.insert(key, entry);
    let mut v = Venue::with(config(
        Bracket::Optimistic,
        VenueFeeSign::PositiveIsCost,
        makers_only,
    ));
    v.snapshot(T0, &[(199, 1)], &[(201, 2)]);
    v.send(
        place(
            cid(),
            Side::Buy,
            OrderKind::Limit { px: Ticks(201) },
            5,
            TifTag::Fok,
            false,
        ),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)));
    assert_eq!(
        state_of(&got[1].1),
        Some((VenueOrderState::Canceled(CancelReason::Unfilled), 0))
    );
}

#[test]
fn a_fee_that_is_not_a_finite_number_of_nanos_is_never_invented() {
    // Codex r4182154747: a rate whose fee is not finite, or does not fit an i128, refuses the
    // fill rather than saturate or read NaN as zero.
    for bps in [f64::NAN, f64::INFINITY, 1e40] {
        let mut book = FeeBook::new();
        for liquidity in [Liquidity::Maker, Liquidity::Taker] {
            let (key, entry) = rate(INST, liquidity, bps, FeeSource::ConfigOverride);
            book.insert(key, entry);
        }
        let mut v = Venue::with(config(
            Bracket::Optimistic,
            VenueFeeSign::PositiveIsCost,
            book,
        ));
        v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
        v.send(
            place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
            1,
            T0,
        );
        v.send(limit(cid(), Side::Buy, 199, 1), 2, T0);
        v.tick(T0 + 5 * MS);
        let got = v.answers();
        assert_eq!(rejected(&got[0].1), Some(RejectKind::Other), "{bps}");
        v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 1);
        let got = v.answers();
        assert_eq!(
            state_of(&got[0].1),
            Some((VenueOrderState::Canceled(CancelReason::Venue), 0)),
            "{bps}"
        );
    }
}

#[test]
fn an_asset_symbol_with_the_frames_delimiters_survives_the_wire() {
    // Codex r4182154750: field values are escaped, so a symbol holding `|`, `=` or `%` reads
    // back whole.
    let odd = AssetSym::new("U|S=D%").unwrap();
    let mut cfg = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    let mut table = SpecTable::new();
    table.insert(InstrumentSpec {
        quote_ccy: odd,
        settle_ccy: odd,
        ..spec(INST, "SIM-PERP")
    });
    cfg.specs = table;
    let mut v = Venue::with(cfg);
    v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
    v.send(
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Fill(f) = &got[1].1 else {
        panic!("{got:?}")
    };
    assert_eq!(f.fee.cost().asset, odd);
    // A broken escape is malformed.
    let bad = "fill|seq=1|fid=F1|cid=c|vid=S1|inst=1|side=S|px=1|qty=1|cum=1|liq=M|fee=0|asset=U%7";
    assert_eq!(
        v.decode(bad.as_bytes()),
        Err(DecodeError::Malformed("escape"))
    );
}

#[test]
fn a_fee_of_exactly_i128_min_nanos_is_no_fee() {
    // Codex r4182342652: the decode scope refuses i128::MIN nanos, so the engine must not
    // write it. A fill of one lot at 4 ticks is 1 USDC (1e9 nanos) on this spec; this rate
    // rounds its fee to exactly -2^127 nanos.
    let rate_bps = -(2f64.powi(127)) / 1e5;
    assert_eq!((1e9 * rate_bps / 10_000.0).round(), i128::MIN as f64);
    let mut book = FeeBook::new();
    let (key, entry) = rate(INST, Liquidity::Taker, rate_bps, FeeSource::ConfigOverride);
    book.insert(key, entry);
    let mut v = Venue::with(config(
        Bracket::Optimistic,
        VenueFeeSign::PositiveIsCost,
        book,
    ));
    v.snapshot(T0, &[(3, 1)], &[(4, 1)]);
    v.send(
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(rejected(&got[0].1), Some(RejectKind::Other));
}

#[test]
fn fills_say_only_what_the_stood_in_venue_reports() {
    // Codex r4182448147, r4182448157: a venue without fill ids keys its fills by order and
    // cumulative quantity, and one without a liquidity flag does not say maker or taker.
    let mut bare = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    bare.exec.fills.fill_id = false;
    bare.exec.fills.liquidity_flag = false;
    let mut v = Venue::with(bare);
    v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
    v.send(
        place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Outcome {
        item: Some(ItemRef { vid: Some(vid), .. }),
        ..
    } = &got[0].1
    else {
        panic!("{got:?}")
    };
    let ExecEvent::Fill(f) = &got[1].1 else {
        panic!("{got:?}")
    };
    let derived = FillIdent::Derived {
        vid: vid.clone(),
        cum_after: lots(1),
    };
    assert_eq!((&f.ident, f.liquidity), (&derived, Liquidity3::Unknown));
}

#[test]
fn a_repeated_level_keeps_what_the_trades_explain() {
    // Codex r4182448165: a level update that repeats the level's size changes nothing, so the
    // trades printed at it still explain its next shrink.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 3);
    v.level(T0 + 7 * MS, BookSide::Bid, 199, 6);
    v.level(T0 + 8 * MS, BookSide::Bid, 199, 3);
    // Three traded of the six ahead: three remain, so a trade of three fills nothing.
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 3);
    let got = v.answers();
    assert_eq!(
        got.iter().filter_map(|(_, ev)| fill_of(ev)).count(),
        0,
        "{got:?}"
    );
}

#[test]
fn trades_past_an_i64_of_lots_still_explain_a_shrink() {
    // Codex r4182448176: the trades at a level saturate rather than drop a print. Printed
    // before the order arrived and not yet shown by the level, they took everything ahead of it
    // (Codex r4184245578), so a trade of two fills it; a dropped print would leave nine ahead.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 10)], &[(201, 5)]);
    v.trade(T0 + MS, Aggressor::Seller, 199, 1);
    v.trade(T0 + MS, Aggressor::Seller, 199, i64::MAX);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0 + 2 * MS);
    v.tick(T0 + 7 * MS);
    assert_eq!(v.answers().len(), 2);
    // The level's shrink the trades explain moves nothing.
    v.level(T0 + 8 * MS, BookSide::Bid, 199, 5);
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 2);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn a_snapshot_that_hides_a_level_ends_what_its_trades_explain() {
    // Codex r4182678488: a replacement snapshot whose depth no longer reaches a level cannot
    // compare its sizes, but it still ends what the trades printed there explain, so a later
    // shrink of that level is a cancel.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6), (198, 4)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 198, 2), 1, T0);
    // Three printed at 198 before the order arrives: no queue meets them.
    v.trade(T0 + MS, Aggressor::Seller, 198, 3);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    // A snapshot down to 199 only: 198 is past its depth.
    v.snapshot(T0 + 6 * MS, &[(199, 6)], &[(201, 5)]);
    // 198 shown again at four, then three of them cancelled: one left ahead.
    v.level(T0 + 7 * MS, BookSide::Bid, 198, 4);
    v.level(T0 + 8 * MS, BookSide::Bid, 198, 1);
    v.trade(T0 + 9 * MS, Aggressor::Seller, 198, 3);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn a_zero_size_placement_is_refused_and_nothing_is_placed() {
    // Codex r4182678519: zero lots is never an order (InstrumentSpec::floor_qty), so the venue
    // refuses it as an invalid quantity rather than report it Filled.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    let zero = |cid| {
        VenueCommand::Place(NewOrder {
            cid,
            inst: INST,
            side: Side::Buy,
            qty: Lots::ZERO,
            kind: OrderKind::Limit { px: Ticks(199) },
            tif: TifTag::Gtc,
            channel: Channel::Public,
            post_only: false,
            reduce_only: false,
            reducing: false,
        })
    };
    let order = cid();
    v.send(zero(order), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(rejected(&got[0].1), Some(RejectKind::InvalidQty));
    // Nothing was placed: a cancel of it is not found.
    v.send(cancel(OrderRef::Client(order)), 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(rejected(&got[0].1), Some(RejectKind::NotFound));
}

#[test]
fn order_events_say_only_what_the_stood_in_venue_echoes() {
    // Codex r4182678498, r4182678504: a venue that does not echo client ids on its events, or
    // the order's flags, says neither; the outcome of our own command still names its order.
    let mut bare = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    bare.exec.order.cid_echoed_on_events = false;
    bare.exec.order.events_echo_flags = false;
    let mut v = Venue::with(bare);
    v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
    let order = cid();
    v.send(
        place(order, Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(got.len(), 3, "{got:?}");
    let ExecEvent::Outcome {
        item: Some(ItemRef {
            cid: Some(echo), ..
        }),
        ..
    } = &got[0].1
    else {
        panic!("{got:?}")
    };
    assert_eq!(*echo, order);
    let ExecEvent::Fill(f) = &got[1].1 else {
        panic!("{got:?}")
    };
    // An execution of the order that echoes no client id, never a change the venue made
    // itself, which fbc-oms would count on the inventory unflagged (decision 0120).
    assert!(
        matches!(f.origin, fbc_core::FillOrigin::Order { cid: None, .. }),
        "{f:?}"
    );
    let ExecEvent::Order(o) = &got[2].1 else {
        panic!("{got:?}")
    };
    assert_eq!((&o.cid, o.post_only, o.reduce_only), (&None, None, None));

    // And a venue that echoes them says them.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(198, 1)], &[(201, 2)]);
    v.send(
        place(order, Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false),
        1,
        T0,
    );
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Fill(f) = &got[1].1 else {
        panic!("{got:?}")
    };
    assert_eq!(f.cid(), Some(CidMatch::Ours(order)));
    let ExecEvent::Order(o) = &got[2].1 else {
        panic!("{got:?}")
    };
    assert_eq!(
        (&o.cid, o.post_only, o.reduce_only),
        (&Some(CidMatch::Ours(order)), Some(false), Some(false))
    );
}

#[test]
fn a_venue_ordered_otherwise_with_realized_values_or_derived_fills_is_stood_in_for() {
    // FBC-938 (Codex r4182991971, r4182991978): the engine orders its answers by the key the
    // stood-in venue declares, reports the realized values its fills carry, and sends a
    // derived-fills venue's fills as order updates, so the codec places for each of them.
    let changes: [&dyn Fn(&mut SimConfig); 6] = [
        &|c| c.exec.order.ordering_key = OrderingKey::VenueTs,
        &|c| c.exec.order.ordering_key = OrderingKey::BlockTime,
        &|c| c.exec.order.ordering_key = OrderingKey::None,
        &|c| c.exec.fills.realized_pnl = true,
        &|c| c.exec.fills.realized_funding = true,
        &|c| c.exec.fills.source = FillSource::DerivedFromOrderStatus,
    ];
    for change in changes {
        let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
        change(&mut config);
        let mut v = Venue::with(config);
        assert!(v.encode(&limit(cid(), Side::Buy, 199, 1), 1, T0).is_ok());
    }
}

#[test]
fn a_cancel_needs_no_spec_for_its_instrument() {
    // Codex r4182991965: a cancel names only the order, so an instrument the spec table no
    // longer lists does not stop it; a placement still needs the spec.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    let order = cid();
    v.send(limit(order, Side::Buy, 199, 1), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.specs = SpecTable::new();
    assert_eq!(
        v.encode(&limit(cid(), Side::Buy, 199, 1), 2, T0 + 6 * MS)
            .err(),
        Some(NotSentReason::Unencodable)
    );
    v.send(cancel(OrderRef::Client(order)), 3, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((3, ACCEPTED)), "{got:?}");
}

#[test]
fn a_cancel_names_a_venue_id_by_its_exact_spelling() {
    // Codex r4182991987: "S00" and "S+0" are not "S0"; a cancel naming them finds nothing and
    // the order rests on.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 1), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    for (rpc, spelling) in [(2, "S00"), (3, "S+0")] {
        let vid = dispatch(&v.caps, NS, |scope| scope.venue_order_id(spelling)).unwrap();
        v.send(cancel(OrderRef::Venue(vid)), rpc, T0 + 6 * MS);
    }
    let real = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S0")).unwrap();
    v.send(cancel(OrderRef::Venue(real)), 4, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(rejected(&got[0].1), Some(RejectKind::NotFound), "{got:?}");
    assert_eq!(rejected(&got[1].1), Some(RejectKind::NotFound), "{got:?}");
    assert_eq!(outcome_of(&got[2].1), Some((4, ACCEPTED)), "{got:?}");
}

#[test]
fn a_placement_whose_level_would_overflow_its_lots_is_refused() {
    // Codex r4183438501: the size at a price, the public size, every simulated order resting
    // there and the new order together, must fit in an i64 of lots; an order that would push
    // it past is refused rather than leave the venue's own size truncated.
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, i64::MAX - 10), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)), "{got:?}");
    v.send(limit(cid(), Side::Buy, 199, 5), 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(rejected(&got[0].1), Some(RejectKind::InvalidQty), "{got:?}");
    // Four more fit exactly.
    v.send(limit(cid(), Side::Buy, 199, 4), 3, T0 + 12 * MS);
    v.tick(T0 + 17 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((3, ACCEPTED)), "{got:?}");
}

#[test]
fn a_placement_outside_the_specs_size_limits_is_refused() {
    // Codex r4183669448: the venue refuses an order below the spec's minimum size or above its
    // largest order, as InvalidQty; the sizes at the limits are orders.
    let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsRebate, fees());
    let mut limited = spec(INST, "SIM-PERP");
    limited.min_size = lots(2);
    limited.max_order_size = Some(lots(4));
    config.specs.insert(limited);
    let mut v = Venue::with(config);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    for (rpc, qty) in [(1, 1), (2, 5), (3, 2), (4, 4)] {
        v.send(limit(cid(), Side::Buy, 199, qty), rpc, T0);
    }
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let outcomes: Vec<_> = got.iter().filter_map(|(_, ev)| outcome_of(ev)).collect();
    assert_eq!(outcomes.len(), 4, "{got:?}");
    assert_eq!(rejected(&got[0].1), Some(RejectKind::InvalidQty), "{got:?}");
    assert_eq!(rejected(&got[1].1), Some(RejectKind::InvalidQty), "{got:?}");
    assert_eq!(outcomes[2], (3, ACCEPTED));
    assert_eq!(outcomes[3], (4, ACCEPTED));
    // A trade of everything ahead and more fills only the two orders that rested.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 20);
    let got = v.answers();
    let filled: Vec<_> = got
        .iter()
        .filter_map(|(_, ev)| fill_of(ev))
        .map(|f| f.1)
        .collect();
    assert_eq!(filled, [2, 4], "{got:?}");
}

#[test]
fn an_engine_without_the_instruments_spec_places_nothing() {
    // Codex r4183669448: with no spec the venue cannot check an order's size, so it refuses
    // the placement (`no_book`) rather than accept a size it cannot judge.
    let mut v = Venue::new(Bracket::Optimistic);
    let mut bare = config(Bracket::Optimistic, VenueFeeSign::PositiveIsRebate, fees());
    bare.specs = SpecTable::new();
    v.engine = SimEngine::new(&bare);
    v.engine.open(MonoNs(0)).unwrap();
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(got.len(), 1, "{got:?}");
    let ExecEvent::Outcome {
        outcome: SubmitOutcome::Rejected(r),
        ..
    } = &got[0].1
    else {
        panic!("{got:?}")
    };
    assert_eq!(
        (r.kind, r.venue_code.as_deref()),
        (RejectKind::Other, Some("no_book"))
    );
}

#[test]
fn a_level_a_delta_first_shows_ends_what_earlier_trades_explain() {
    // Codex r4183669454: trades printed at a price the capped book did not reach explain
    // nothing once a delta first shows that level, since its size already reflects them; a
    // later shrink with no trade is a level cancel.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    // 198 is past the book's depth: the print there meets no known level.
    v.trade(T0 + MS, Aggressor::Seller, 198, 3);
    v.level(T0 + 2 * MS, BookSide::Bid, 198, 4);
    v.send(limit(cid(), Side::Buy, 198, 2), 1, T0 + 2 * MS);
    v.tick(T0 + 7 * MS);
    assert_eq!(v.answers().len(), 2);
    // Three of the four ahead cancelled: one left ahead, so a trade of three fills both lots.
    v.level(T0 + 8 * MS, BookSide::Bid, 198, 1);
    v.trade(T0 + 9 * MS, Aggressor::Seller, 198, 3);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn a_trade_the_venue_cannot_charge_spends_nothing_on_the_order_it_cancels() {
    // Codex r4183669469: an order a trade would fill with no maker rate is cancelled, and the
    // print's size it would have taken reaches the next order at the level instead.
    let mut v = Venue::with(config(
        Bracket::Optimistic,
        VenueFeeSign::PositiveIsRebate,
        FeeBook::new(),
    ));
    v.snapshot(T0, &[(199, 1)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 1), 1, T0);
    v.send(limit(cid(), Side::Buy, 199, 1), 2, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 4);
    // One lot ahead of both and one more: the first order cannot be charged, so the venue
    // cancels it and the lot reaches the second, which it cancels too, filling neither.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 2);
    let got = v.answers();
    let states: Vec<_> = got.iter().filter_map(|(_, ev)| state_of(ev)).collect();
    assert_eq!(
        states,
        vec![(VenueOrderState::Canceled(CancelReason::Venue), 0); 2],
        "{got:?}"
    );
    assert_eq!(got.len(), 2, "{got:?}");
}

#[test]
fn a_snapshot_repeating_a_levels_size_ends_what_earlier_trades_explain() {
    // Codex r4184026666: a replacement snapshot restates the level, so its size already
    // reflects the trades printed before it even when it equals the size it replaced (public
    // size joined as much as traded); a later shrink with no trade is a level cancel.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    // Three of the six ahead trade; the snapshot shows the level at six again.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 199, 3);
    v.snapshot(T0 + 7 * MS, &[(199, 6)], &[(201, 5)]);
    // Three cancelled: the three left ahead go, so a trade of two fills both lots.
    v.level(T0 + 8 * MS, BookSide::Bid, 199, 3);
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 2);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn a_limit_price_off_the_specs_grid_is_refused() {
    // Codex r4184245564: a limit price the instrument's grid does not accept (two significant
    // figures here: 19.9 is not one, 19 is) is refused as an invalid price, and nothing rests.
    let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsRebate, fees());
    let mut sig = spec(INST, "SIM-PERP");
    sig.price_grid = PriceGrid::sig_figs(2, 1, false).unwrap();
    config.specs.insert(sig);
    let mut v = Venue::with(config);
    v.snapshot(T0, &[(190, 6), (199, 1)], &[(201, 5)]);
    let off = cid();
    v.send(limit(off, Side::Buy, 199, 1), 1, T0);
    v.send(limit(cid(), Side::Buy, 190, 1), 2, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let ExecEvent::Outcome {
        outcome: SubmitOutcome::Rejected(r),
        ..
    } = &got[0].1
    else {
        panic!("{got:?}")
    };
    assert_eq!(
        (r.kind, r.venue_code.as_deref()),
        (RejectKind::InvalidPrice, Some("invalid_px"))
    );
    assert_eq!(outcome_of(&got[1].1), Some((2, ACCEPTED)), "{got:?}");
    v.send(cancel(OrderRef::Client(off)), 3, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(rejected(&got[0].1), Some(RejectKind::NotFound), "{got:?}");
}

#[test]
fn a_venue_with_a_speed_bump_is_not_stood_in_for_yet() {
    // Codex r4184245574: the engine acts on a command `to_venue` after it was sent, with no
    // speed bump; a venue that delays orders gets no placement rather than fills it would not
    // give (FBC-7y8). Cancels still go.
    for applies_to in [
        SpeedBumpScope::TakersOnly,
        SpeedBumpScope::AllButCancels,
        SpeedBumpScope::Everything,
    ] {
        let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
        config.matching.speed_bump = Some(SpeedBump {
            delay: Duration::from_millis(25),
            applies_to,
        });
        let mut v = Venue::with(config);
        let refused = v.encode(&limit(cid(), Side::Buy, 199, 1), 1, T0);
        assert_eq!(refused.err(), Some(NotSentReason::Unsupported));
        assert!(v.encode(&cancel(OrderRef::Client(cid())), 2, T0).is_ok());
    }
}

#[test]
fn an_order_arriving_after_a_trade_its_level_has_not_shown_is_not_behind_that_trade() {
    // Codex r4184245578: a trade printed before the order arrived, whose shrink the level
    // shows only after, had already taken its size: the order queues behind what is left, and
    // the shrink, which that trade explains, moves nothing.
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.trade(T0 + 4 * MS, Aggressor::Seller, 199, 4);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.level(T0 + 6 * MS, BookSide::Bid, 199, 2);
    // Two left ahead: a trade of four fills both lots.
    v.trade(T0 + 7 * MS, Aggressor::Seller, 199, 4);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn an_order_arriving_after_a_trade_through_its_level_is_not_behind_that_level() {
    // Codex r4184546701: a buy printed at 201 emptied the offer at 200 before it, though the
    // level shows that only later; an order arriving at 200 in between queues behind none of
    // it, and the level's removal moves nothing.
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(198, 5)], &[(200, 3), (201, 4)]);
    v.send(limit(cid(), Side::Sell, 200, 2), 1, T0);
    v.trade(T0 + 4 * MS, Aggressor::Buyer, 201, 5);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.level(T0 + 6 * MS, BookSide::Ask, 200, 0);
    v.trade(T0 + 7 * MS, Aggressor::Buyer, 200, 2);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

#[test]
fn a_venue_that_replays_fills_on_reconnect_is_not_stood_in_for_yet() {
    // Codex r4184546713: the engine never replays a fill, so a venue whose fills replay on
    // reconnect gets no placement rather than a session that never shows a replay (FBC-3q6).
    // Cancels still go.
    let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    config.exec.fills.replays_fills_on_reconnect = true;
    let mut v = Venue::with(config);
    let refused = v.encode(&limit(cid(), Side::Buy, 199, 1), 1, T0);
    assert_eq!(refused.err(), Some(NotSentReason::Unsupported));
    assert!(v.encode(&cancel(OrderRef::Client(cid())), 2, T0).is_ok());
}

#[test]
fn a_zero_size_trade_through_a_level_explains_nothing_there() {
    // Codex r4184778419: a trade of no size says nothing of the levels it printed through, so
    // the offer at 200 keeps all three lots: an order arriving there queues behind them, and a
    // trade of two at 200 fills none of it.
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(198, 5)], &[(200, 3), (201, 4)]);
    v.trade(T0 + MS, Aggressor::Buyer, 201, 0);
    v.send(limit(cid(), Side::Sell, 200, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.trade(T0 + 7 * MS, Aggressor::Buyer, 200, 2);
    let got = v.answers();
    assert!(got.iter().all(|(_, ev)| fill_of(ev).is_none()), "{got:?}");
    // One lot still ahead: a trade of three fills both of the order's.
    v.trade(T0 + 8 * MS, Aggressor::Buyer, 200, 3);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        2,
        "{got:?}"
    );
}

/// A venue standing in for one that cancels on disconnect as `on_disconnect` says.
fn protected(on_disconnect: CancelOnDisconnect) -> Venue {
    let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    config.exec.order.cancel_on_disconnect = on_disconnect;
    Venue::with(config)
}

fn per_connection(rearm_on_reconnect: bool, covers_open_orders: bool) -> Venue {
    protected(CancelOnDisconnect::PerConnection {
        rearm_on_reconnect,
        covers_open_orders,
        offers_disarm: true,
    })
}

fn account_wide() -> Venue {
    protected(CancelOnDisconnect::AccountWide {
        offers_disarm: true,
    })
}

/// The dead-man venue's longest timer, the length the tests' refreshes name.
const TTL: u64 = 100 * MS;
/// The dead-man venue's shortest timer.
const MIN_TTL: u64 = 10 * MS;

fn dead_man() -> Venue {
    protected(dead_man_cod())
}

/// A refresh of `inst`'s dead-man timer for `ttl` nanoseconds (decision 0182 item 1).
fn refresh_for(inst: InstrumentId, ttl: u64) -> VenueCommand {
    VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Instrument(inst),
        ttl: Duration::from_nanos(ttl),
    }
}

/// A refresh of the trading instrument's timer for [`TTL`].
fn refresh() -> VenueCommand {
    refresh_for(INST, TTL)
}

const ARM: VenueCommand = VenueCommand::ArmCancelOnDisconnect(true);
const DISARM: VenueCommand = VenueCommand::ArmCancelOnDisconnect(false);

/// Per-connection protection requested again on each connection, offering no disarm.
fn per_connection_cod() -> CancelOnDisconnect {
    CancelOnDisconnect::PerConnection {
        rearm_on_reconnect: true,
        covers_open_orders: false,
        offers_disarm: false,
    }
}

/// Account-wide protection offering no disarm, as the QFEX probe declares (decision 0132).
fn account_wide_cod() -> CancelOnDisconnect {
    CancelOnDisconnect::AccountWide {
        offers_disarm: false,
    }
}

/// A dead-man timer for each instrument, of [`MIN_TTL`] to [`TTL`], which offers no disarm and
/// takes no arm (decision 0182 items 1 and 2).
fn dead_man_cod() -> CancelOnDisconnect {
    CancelOnDisconnect::DeadMan {
        scope: DeadManScope::Instrument,
        min_ttl: Duration::from_nanos(MIN_TTL),
        max_ttl: Duration::from_nanos(TTL),
    }
}

/// A venue standing in for one with protection `cod`, which offers no disarm (decision 0141).
fn without_disarm(cod: CancelOnDisconnect) -> Venue {
    assert!(!cod.offers_disarm(), "{cod:?}");
    protected(cod)
}

impl Venue {
    /// The simulated stream closes at `mono`.
    fn close(&mut self, mono: u64) {
        let wall = WallNs(WALL0 + mono as i64);
        self.engine.close(MonoNs(mono), wall).unwrap();
    }

    /// The simulated stream opens again at `mono`, and the codec is told so on the new epoch.
    fn open(&mut self, mono: u64) {
        self.engine.open(MonoNs(mono)).unwrap();
        self.codec_opened(mono);
    }

    /// Sends a protection command `cmd` as `rpc` at `at`, lets it act, and checks the venue
    /// accepted it as a whole request: one outcome, naming no item.
    fn protect(&mut self, cmd: VenueCommand, rpc: u64, at: u64) {
        self.send(cmd, rpc, at);
        self.tick(at + 5 * MS);
        let got = self.events();
        let [
            (
                _,
                ExecEvent::Outcome {
                    rpc: got_rpc,
                    item: None,
                    outcome,
                },
            ),
        ] = got.as_slice()
        else {
            panic!("{got:?}")
        };
        assert_eq!((got_rpc.0, outcome), (rpc, &ACCEPTED));
    }
}

/// The venue ids and client ids of the orders the events show ended by the venue.
fn venue_canceled(got: &[(MonoNs, ExecEvent)]) -> Vec<(VenueOrderId, Option<CidMatch>)> {
    let ended = got.iter().filter_map(|(_, ev)| match ev {
        ExecEvent::Order(o) if o.state == VenueOrderState::Canceled(CancelReason::Venue) => {
            Some((o.vid.clone().unwrap(), o.cid))
        }
        _ => None,
    });
    ended.collect()
}

#[test]
fn a_per_connection_venue_cancels_what_was_placed_on_its_connection_when_the_stream_closes() {
    // FBC-fji's done line: the order is placed through the codec, not refused, behind the
    // protection the connection asked for; the stream's close ends it (Canceled by the venue),
    // answered after the latency to the client, and a later trade through its price fills
    // nothing.
    let mut v = per_connection(true, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    let order = cid();
    let vid = v.rest(limit(order, Side::Buy, 199, 2), 2, T0 + 10 * MS);
    let closed = T0 + 20 * MS;
    v.close(closed);
    let got = v.events();
    assert_eq!(
        venue_canceled(&got),
        [(vid.clone(), Some(CidMatch::Ours(order)))],
        "{got:?}"
    );
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, MonoNs(closed) + TO_CLIENT);
    assert_eq!(v.engine.queue_position(&vid), None);
    // A sell of ten through 199 would have filled it behind the five ahead.
    v.trade(closed + MS, Aggressor::Seller, 199, 10);
    v.trade(closed + 2 * MS, Aggressor::Seller, 198, 10);
    let got = v.events();
    assert!(got.is_empty(), "{got:?}");
    // Asked about on the next connection, the venue has it as cancelled.
    v.open(closed + 10 * MS);
    v.send(cancel(OrderRef::Client(order)), 3, closed + 10 * MS);
    v.tick(closed + 15 * MS);
    let got = v.events();
    assert_eq!(
        rejected(&got[0].1),
        Some(RejectKind::AlreadyTerminal(TerminalHint::Canceled)),
        "{got:?}"
    );
}

#[test]
fn account_wide_arm_cancels_a_later_order_from_another_connection_and_rearms() {
    for account_wide_scope in [false, true] {
        let mut v = if account_wide_scope {
            account_wide()
        } else {
            per_connection(true, true)
        };
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        v.protect(ARM, 1, T0);
        let other = cid();
        v.send_other(limit(other, Side::Buy, 199, 1), 2, T0 + 10 * MS);
        v.tick(T0 + 15 * MS);
        let got = v.events();
        let [(_, ExecEvent::Order(open))] = got.as_slice() else {
            panic!("{got:?}")
        };
        let other_vid = open.vid.clone().unwrap();
        assert_eq!(open.state, VenueOrderState::Open);
        v.close(T0 + 20 * MS);
        let ended = venue_canceled(&v.events());
        assert_eq!(ended.len(), usize::from(account_wide_scope), "{ended:?}");
        assert_eq!(
            v.engine.queue_position(&other_vid).is_none(),
            account_wide_scope
        );

        // The arm lapsed. An order arriving over the other connection after reconnect
        // survives the primary connection's next close until a new arm is accepted.
        v.open(T0 + 30 * MS);
        let bare = cid();
        v.send_other(limit(bare, Side::Buy, 199, 1), 3, T0 + 31 * MS);
        v.tick(T0 + 36 * MS);
        v.events();
        v.close(T0 + 40 * MS);
        assert!(venue_canceled(&v.events()).is_empty());
        v.open(T0 + 50 * MS);
        v.protect(ARM, 4, T0 + 51 * MS);
        v.close(T0 + 60 * MS);
        let ended = venue_canceled(&v.events());
        assert_eq!(
            ended.len(),
            if account_wide_scope { 1 } else { 2 },
            "{ended:?}"
        );
    }
}

#[test]
fn a_secondary_connection_never_answers_the_primary_connection_rpc() {
    let mut v = account_wide();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let secondary = cid();
    let primary = cid();
    // The two connections can independently use the same RPC number.
    v.send_other(limit(secondary, Side::Buy, 199, 1), 7, T0);
    v.send(limit(primary, Side::Buy, 199, 1), 7, T0);
    v.tick(T0 + 5 * MS);
    let got = v.events();
    let outcomes: Vec<_> = got
        .iter()
        .filter_map(|(_, event)| match event {
            ExecEvent::Outcome { rpc, item, .. } => Some((rpc, item)),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes.len(), 1, "{got:?}");
    assert_eq!(*outcomes[0].0, RpcId(7));
    assert_eq!(
        outcomes[0].1.as_ref().and_then(|item| item.cid),
        Some(primary)
    );
    assert_eq!(
        got.iter()
            .filter(|(_, event)| matches!(event, ExecEvent::Order(_)))
            .count(),
        2
    );
}

#[test]
fn secondary_connection_two_phase_outcomes_stay_on_that_connection() {
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let accepted = cid();
    let rejected = cid();
    v.engine
        .risk_reject(rejected, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    v.send_other(limit(accepted, Side::Buy, 199, 1), 7, T0);
    v.send_other(limit(rejected, Side::Buy, 199, 1), 8, T0);
    v.tick(T0 + 5 * MS);
    let got = v.events();
    assert!(
        got.iter()
            .all(|(_, event)| !matches!(event, ExecEvent::Outcome { .. })),
        "{got:?}"
    );
    v.tick(T0 + 25 * MS);
    let got = v.events();
    assert!(
        matches!(got.as_slice(), [(_, ExecEvent::Order(_))]),
        "{got:?}"
    );
    v.tick(T0 + 5 * MS + WINDOW);
    assert!(
        v.events().is_empty(),
        "secondary final reply leaked to the primary stream"
    );
}

#[test]
fn a_rearm_on_reconnect_venue_protects_nothing_after_a_reconnect_until_it_is_asked_again() {
    // FBC-fji's done line: the arm lapses with its connection. An order placed on the next
    // connection before an arm outlives that connection's close, and still fills; once the
    // protection is asked for again, the order placed after it is cancelled at the close.
    let mut v = per_connection(true, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    v.close(T0 + 10 * MS);
    assert!(v.events().is_empty());
    v.open(T0 + 20 * MS);
    let bare = cid();
    let bare_vid = v.rest(limit(bare, Side::Buy, 199, 1), 2, T0 + 21 * MS);
    v.close(T0 + 30 * MS);
    let got = v.events();
    assert!(got.is_empty(), "{got:?}");
    assert!(v.engine.queue_position(&bare_vid).is_some());
    v.open(T0 + 40 * MS);
    v.protect(ARM, 3, T0 + 41 * MS);
    let armed = cid();
    let armed_vid = v.rest(limit(armed, Side::Buy, 199, 1), 4, T0 + 47 * MS);
    v.close(T0 + 60 * MS);
    let got = v.events();
    assert_eq!(
        venue_canceled(&got),
        [(armed_vid, Some(CidMatch::Ours(armed)))],
        "{got:?}"
    );
    // The order placed before this connection's arm still rests: five ahead, then it fills.
    v.trade(T0 + 61 * MS, Aggressor::Seller, 199, 6);
    let got = v.events();
    let fills: Vec<_> = got.iter().filter_map(|(_, ev)| fill_of(ev)).collect();
    assert_eq!(fills.len(), 1, "{got:?}");
    assert_eq!((fills[0].0, fills[0].1), (199, 1));
    assert_eq!(
        states(&got),
        [(VenueOrderState::Filled, 1)],
        "the order placed unprotected fills: {got:?}"
    );
}

#[test]
fn a_venue_whose_protection_outlives_its_connection_covers_later_connections_once_armed() {
    // `rearm_on_reconnect: false`: one accepted arm protects the orders placed on every later
    // connection, with no arm asked for there.
    let mut v = per_connection(false, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    v.close(T0 + 10 * MS);
    v.open(T0 + 20 * MS);
    let order = cid();
    let vid = v.rest(limit(order, Side::Buy, 199, 1), 2, T0 + 21 * MS);
    v.close(T0 + 30 * MS);
    let got = v.events();
    assert_eq!(
        venue_canceled(&got),
        [(vid, Some(CidMatch::Ours(order)))],
        "{got:?}"
    );
    // Turned off, it protects nothing more: an order placed then outlives the close.
    v.open(T0 + 40 * MS);
    v.protect(DISARM, 3, T0 + 41 * MS);
    let after = v.rest(limit(cid(), Side::Buy, 199, 1), 4, T0 + 47 * MS);
    v.close(T0 + 60 * MS);
    assert!(v.events().is_empty());
    assert!(v.engine.queue_position(&after).is_some());
}

#[test]
fn an_arm_covers_the_orders_already_open_only_where_the_venue_says_it_does() {
    // `covers_open_orders`: an order placed before the arm on the same connection is cancelled
    // at its close only where the venue declares that an arm covers the orders already open.
    for covers in [false, true] {
        let mut v = per_connection(true, covers);
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        let early = v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0);
        v.protect(ARM, 2, T0 + 10 * MS);
        let late = v.rest(limit(cid(), Side::Buy, 199, 1), 3, T0 + 20 * MS);
        v.close(T0 + 30 * MS);
        let got = v.events();
        let ended: Vec<_> = venue_canceled(&got)
            .into_iter()
            .map(|(vid, _)| vid)
            .collect();
        let expected = if covers {
            vec![early.clone(), late.clone()]
        } else {
            vec![late.clone()]
        };
        assert_eq!(ended, expected, "covers {covers}: {got:?}");
        assert_eq!(v.engine.queue_position(&early).is_some(), !covers);
    }
}

#[test]
fn a_per_connection_venue_with_its_protection_turned_off_cancels_nothing_at_the_close() {
    let mut v = per_connection(true, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
    v.protect(DISARM, 3, T0 + 20 * MS);
    v.close(T0 + 30 * MS);
    assert!(v.events().is_empty());
    assert!(v.engine.queue_position(&vid).is_some());
}

#[test]
fn a_dead_man_venue_cancels_every_order_on_an_instrument_once_its_timer_lapses_unrefreshed() {
    // FBC-fji's done line: refreshed in time, the timer cancels nothing, well past its first
    // deadline; once refreshes stop (here the stream closes, which by itself cancels nothing),
    // every order SimVenue holds on its instrument is cancelled by the venue at the instant the
    // timer lapses, and a later trade fills none of them.
    let mut v = dead_man();
    v.snapshot(T0, &[(199, 5), (198, 5)], &[(201, 5), (202, 5)]);
    // Placed before the first refresh: the timer covers every order on its instrument.
    let first = v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0);
    v.protect(refresh(), 2, T0 + 10 * MS);
    let second = v.rest(limit(cid(), Side::Sell, 202, 1), 3, T0 + 20 * MS);
    // Started on arrival at T0 + 15 ms: refreshes sent every 50 ms each arrive 5 ms later, so
    // the timer never runs 100 ms unrefreshed.
    let mut rpc = 10;
    let mut at = T0 + 60 * MS;
    while at <= T0 + 360 * MS {
        v.protect(refresh(), rpc, at);
        rpc += 1;
        at += 50 * MS;
    }
    let last = at - 50 * MS + 5 * MS;
    assert!(
        last > T0 + 15 * MS + 3 * TTL,
        "refreshed well past the first deadline"
    );
    v.close(last + MS);
    v.tick(last + TTL - MS);
    let got = v.events();
    assert!(got.is_empty(), "{got:?}");
    assert!(v.engine.queue_position(&first).is_some());
    assert!(v.engine.queue_position(&second).is_some());
    // Unrefreshed for the timer's length: both are cancelled at the lapse.
    v.tick(last + TTL + 10 * MS);
    let got = v.events();
    let ended: Vec<_> = venue_canceled(&got)
        .into_iter()
        .map(|(vid, _)| vid)
        .collect();
    assert_eq!(ended, [first.clone(), second.clone()], "{got:?}");
    assert!(
        got.iter()
            .all(|(due, _)| *due == MonoNs(last + TTL) + TO_CLIENT)
    );
    v.trade(last + TTL + 11 * MS, Aggressor::Seller, 198, 20);
    v.trade(last + TTL + 12 * MS, Aggressor::Buyer, 202, 20);
    let got = v.events();
    assert!(got.is_empty(), "{got:?}");
}

#[test]
fn a_dead_man_timer_lapses_before_a_trade_stamped_after_it() {
    // The lapse acts at its instant, before any envelope stamped after it: a trade after the
    // deadline finds the order gone.
    let mut v = dead_man();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(refresh(), 1, T0);
    let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
    let lapse = T0 + 5 * MS + TTL;
    v.trade(lapse + MS, Aggressor::Seller, 199, 10);
    let got = v.events();
    assert_eq!(
        venue_canceled(&got)
            .into_iter()
            .map(|(v, _)| v)
            .collect::<Vec<_>>(),
        [vid],
        "{got:?}"
    );
    assert!(got.iter().all(|(_, ev)| fill_of(ev).is_none()), "{got:?}");
}

#[test]
fn a_dead_man_venue_takes_no_arm_and_a_market_never_refreshed_cancels_nothing() {
    // Decision 0182 item 2: an arm or a disarm frame on a dead-man venue is refused, and starts
    // no timer; so is a refresh for a length outside the venue's range. Neither cancels anything.
    let mut v = dead_man();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0);
    let refused = [
        format!("protect|rpc=2|mono={}|wall=0|on=1", T0 + 10 * MS),
        format!("protect|rpc=3|mono={}|wall=0|on=0", T0 + 10 * MS),
        format!(
            "refresh|rpc=4|mono={}|wall=0|inst={}|ttl={}",
            T0 + 10 * MS,
            INST.get(),
            TTL + 1
        ),
        format!(
            "refresh|rpc=5|mono={}|wall=0|inst={}|ttl={}",
            T0 + 10 * MS,
            INST.get(),
            MIN_TTL - 1
        ),
    ];
    for frame in &refused {
        v.engine.on_order_frame(frame.as_bytes()).unwrap();
    }
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(got.len(), refused.len(), "{got:?}");
    for (_, ev) in &got {
        let Some((_, SubmitOutcome::Rejected(r))) = outcome_of(ev) else {
            panic!("{got:?}")
        };
        assert_eq!(
            (r.kind, r.venue_code.as_deref()),
            (RejectKind::Other, Some("no_protection"))
        );
    }
    v.tick(T0 + 15 * MS + 3 * TTL);
    assert!(v.events().is_empty());
    assert!(v.engine.queue_position(&vid).is_some());
}

/// A second instrument, with a book of its own, for a dead-man timer of each (decision 0182).
const OTHER: InstrumentId = InstrumentId::new(3);

/// A dead-man venue trading [`INST`] and [`OTHER`], each on a book of its own: [`INST`]'s 199 by
/// 201 and [`OTHER`]'s 99 by 101.
fn dead_man_on_two() -> Venue {
    on_two(dead_man_cod())
}

/// The account-wide timer a dead-man venue of [`dead_man_cod`]'s lengths keeps (decision 0196).
fn account_dead_man_cod() -> CancelOnDisconnect {
    CancelOnDisconnect::DeadMan {
        scope: DeadManScope::Account,
        min_ttl: Duration::from_nanos(MIN_TTL),
        max_ttl: Duration::from_nanos(TTL),
    }
}

/// A refresh of the account's timer for `ttl` nanoseconds.
fn refresh_account(ttl: u64) -> VenueCommand {
    VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Account,
        ttl: Duration::from_nanos(ttl),
    }
}

/// A venue protecting by `cod` that trades [`INST`] and [`OTHER`], as [`dead_man_on_two`] says.
fn on_two(cod: CancelOnDisconnect) -> Venue {
    let mut config = config(Bracket::Optimistic, VenueFeeSign::PositiveIsCost, fees());
    config.exec.order.cancel_on_disconnect = cod;
    config.specs.insert(spec(OTHER, "OTHER-PERP"));
    config.books.insert(OTHER, BOOK);
    let mut v = Venue::with(config);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let begin = MdEvent::BookSnapshotBegin {
        inst: OTHER,
        book: BOOK,
        epoch: 1,
    };
    v.md(T0, begin).unwrap();
    for (side, px) in [(BookSide::Bid, 99), (BookSide::Ask, 101)] {
        let level = MdEvent::Level {
            inst: OTHER,
            book: BOOK,
            side,
            px: Ticks(px),
            qty: lots(5),
        };
        v.md(T0, level).unwrap();
    }
    let end = MdEvent::BookSnapshotEnd {
        inst: OTHER,
        book: BOOK,
    };
    v.md(T0, end).unwrap();
    v
}

/// A post-only limit order like [`limit`]'s, on `inst`.
fn limit_on(inst: InstrumentId, side: Side, px: i64) -> VenueCommand {
    let mut cmd = limit(cid(), side, px, 1);
    if let VenueCommand::Place(order) = &mut cmd {
        order.inst = inst;
    }
    cmd
}

#[test]
fn a_dead_man_timer_lapsing_cancels_its_own_markets_orders_and_leaves_another_markets() {
    // Decision 0182 item 1: a timer for each instrument, of the length each refresh names, which
    // its first refresh starts. INST's timer runs 20 ms, OTHER's the whole TTL: INST's lapse
    // cancels its orders alone, and OTHER's order rests until its own timer lapses.
    let mut v = dead_man_on_two();
    let mine = v.rest(limit_on(INST, Side::Buy, 199), 1, T0);
    let other = v.rest(limit_on(OTHER, Side::Sell, 101), 2, T0 + MS);
    // Both started on arrival at T0 + 15 ms.
    v.protect(refresh_for(INST, 2 * MIN_TTL), 3, T0 + 10 * MS);
    v.protect(refresh_for(OTHER, TTL), 4, T0 + 10 * MS);
    let lapse = T0 + 15 * MS + 2 * MIN_TTL;
    v.tick(lapse - MS);
    assert!(v.events().is_empty());
    v.tick(lapse + MS);
    let got = v.events();
    let ended: Vec<_> = venue_canceled(&got).into_iter().map(|(v, _)| v).collect();
    assert_eq!(ended, std::slice::from_ref(&mine), "{got:?}");
    assert!(v.engine.queue_position(&other).is_some());
    // OTHER's timer, untouched, lapses at its own end and cancels its order then.
    let other_lapse = T0 + 15 * MS + TTL;
    v.tick(other_lapse - MS);
    assert!(v.events().is_empty());
    v.tick(other_lapse + MS);
    let got = v.events();
    let ended: Vec<_> = venue_canceled(&got).into_iter().map(|(v, _)| v).collect();
    assert_eq!(ended, [other], "{got:?}");
    // Each timer lapsed once: nothing more is due.
    assert_eq!(v.engine.next_due(), None);
}

#[test]
fn an_account_wide_dead_man_timer_lapsing_cancels_every_order_of_the_account() {
    // FBC-a9ll's done line, decision 0196: one timer for the account, restarted whole by each
    // refresh, which cancels nothing while refreshed in time and, at its lapse, every order of
    // the account on every instrument, those placed after its last refresh included.
    let mut v = on_two(account_dead_man_cod());
    let mine = v.rest(limit_on(INST, Side::Buy, 199), 1, T0);
    let other = v.rest(limit_on(OTHER, Side::Sell, 101), 2, T0 + MS);
    // Started on arrival at T0 + 15 ms for the whole TTL, then restarted 50 ms later, shorter.
    v.protect(refresh_account(TTL), 3, T0 + 10 * MS);
    let short = 2 * MIN_TTL;
    v.protect(refresh_account(TTL), 4, T0 + 60 * MS);
    v.protect(refresh_account(short), 5, T0 + 80 * MS);
    let late = v.rest(limit_on(OTHER, Side::Buy, 99), 6, T0 + 86 * MS);
    let lapse = T0 + 85 * MS + short;
    assert_eq!(v.engine.next_due(), Some(MonoNs(lapse)));
    v.close(lapse - 2 * MS);
    v.tick(lapse - MS);
    assert!(v.events().is_empty());
    for vid in [&mine, &other, &late] {
        assert!(v.engine.queue_position(vid).is_some());
    }
    v.tick(lapse + MS);
    v.open(lapse + 2 * MS);
    v.tick(lapse + 10 * MS);
    let got = v.events();
    let ended: Vec<_> = venue_canceled(&got).into_iter().map(|(v, _)| v).collect();
    let all = [mine.clone(), other.clone(), late.clone()];
    assert_eq!(ended, all, "{got:?}");
    for vid in [&mine, &other, &late] {
        assert!(v.engine.queue_position(vid).is_none());
    }
    // It lapsed once, and a trade through every price fills none of them.
    assert_eq!(v.engine.next_due(), None);
    v.trade(lapse + 11 * MS, Aggressor::Seller, 190, 20);
    assert!(v.events().is_empty());
}

#[test]
fn a_dead_man_venue_takes_a_refresh_of_its_own_scope_alone() {
    // Decision 0196 item 2: the codec refuses the timer its venue lacks, `Unsupported` whatever
    // the length, nothing written; a frame naming it anyway is refused `no_protection` and starts
    // nothing. A refresh of the account's timer is charged on no instrument, and one for a length
    // outside the range is `Unencodable`.
    let account = |mono: u64| format!("refresh|rpc=9|mono={mono}|wall=0|account=1|ttl={TTL}");
    let market = |mono: u64| {
        let inst = INST.get();
        format!("refresh|rpc=9|mono={mono}|wall=0|inst={inst}|ttl={TTL}")
    };
    for (cod, own, other, frame) in [
        (
            dead_man_cod(),
            refresh(),
            refresh_account as fn(u64) -> VenueCommand,
            account(T0 + 10 * MS),
        ),
        (
            account_dead_man_cod(),
            refresh_account(TTL),
            (|ttl| refresh_for(INST, ttl)) as fn(u64) -> VenueCommand,
            market(T0 + 10 * MS),
        ),
    ] {
        let mut v = on_two(cod);
        let vid = v.rest(limit_on(INST, Side::Buy, 199), 1, T0);
        for ttl in [TTL, TTL + 1] {
            let sent = v.encode(&other(ttl), 2, T0);
            assert_eq!(sent.err(), Some(NotSentReason::Unsupported), "{cod:?}");
        }
        let fx = v.encode(&own, 3, T0).unwrap();
        let [Effect::Send { charge, .. }] = fx.as_slice() else {
            panic!("{fx:?}")
        };
        let inst = match own {
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(inst),
                ..
            } => Some(inst),
            _ => None,
        };
        assert_eq!(*charge, RateCharge::one(OpKind::Control, inst));
        // A frame saying the timer is not the account's names none, and is refused whole.
        let none = account(T0 + 10 * MS).replace("account=1", "account=0");
        let read = v.engine.on_order_frame(none.as_bytes());
        assert_eq!(read, Err(SimError::Malformed("account")));
        v.engine.on_order_frame(frame.as_bytes()).unwrap();
        v.tick(T0 + 15 * MS);
        let got = v.events();
        let [(_, ev)] = got.as_slice() else {
            panic!("{got:?}")
        };
        let Some((9, SubmitOutcome::Rejected(r))) = outcome_of(ev) else {
            panic!("{got:?}")
        };
        assert_eq!(r.venue_code.as_deref(), Some("no_protection"));
        assert_eq!(v.engine.next_due(), None);
        v.tick(T0 + 15 * MS + 2 * TTL);
        assert!(v.engine.queue_position(&vid).is_some());
    }
    let mut v = on_two(account_dead_man_cod());
    for ttl in [MIN_TTL - 1, TTL + 1] {
        let sent = v.encode(&refresh_account(ttl), 2, T0);
        assert_eq!(sent.err(), Some(NotSentReason::Unencodable), "{ttl}");
    }
}

#[test]
fn of_two_instruments_dead_man_timers_the_earlier_is_due_and_lapses_first_in_either_order() {
    // Decision 0182 item 1: whichever of the two instruments' timers runs out first, the lowest
    // instrument's or the other's, is the one the engine is next due at, and one advance past
    // both cancels its order first, each at its own timer's instant.
    for (early, late) in [(INST, OTHER), (OTHER, INST)] {
        let mut v = dead_man_on_two();
        let on = |inst| limit_on(inst, Side::Buy, if inst == INST { 199 } else { 99 });
        let late_order = v.rest(on(late), 1, T0);
        let early_order = v.rest(on(early), 2, T0 + MS);
        // Both started on arrival at T0 + 15 ms.
        v.protect(refresh_for(late, TTL), 3, T0 + 10 * MS);
        v.protect(refresh_for(early, 2 * MIN_TTL), 4, T0 + 10 * MS);
        let due = |ttl: u64| MonoNs(T0 + 15 * MS + ttl);
        assert_eq!(v.engine.next_due(), Some(due(2 * MIN_TTL)), "{early:?}");
        v.tick(due(TTL).0 + 10 * MS);
        let got = v.events();
        let ended: Vec<_> = venue_canceled(&got).into_iter().map(|(v, _)| v).collect();
        assert_eq!(ended, [early_order, late_order], "{got:?}");
        let at: Vec<MonoNs> = got.iter().map(|(at, _)| *at).collect();
        let heard = [due(2 * MIN_TTL) + TO_CLIENT, due(TTL) + TO_CLIENT];
        assert_eq!(at, heard, "{early:?}");
        assert_eq!(v.engine.next_due(), None);
    }
}

#[test]
fn a_frame_still_in_flight_when_its_stream_closes_never_reaches_the_venue() {
    // A command acts `to_venue` after it was written; one whose connection closes first is
    // lost with it, unanswered, so the runtime's deadline reports it Unknown.
    for venue in [
        Venue::new(Bracket::Middle),
        per_connection(true, false),
        dead_man(),
    ] {
        let mut v = venue;
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        v.send(limit(cid(), Side::Buy, 199, 1), 1, T0);
        v.close(T0 + 2 * MS);
        v.open(T0 + 3 * MS);
        v.tick(T0 + 10 * MS);
        let got = v.events();
        assert!(got.is_empty(), "{got:?}");
        // One that arrived before the close acted.
        v.send(limit(cid(), Side::Buy, 199, 1), 2, T0 + 20 * MS);
        v.close(T0 + 25 * MS);
        let got = v.events();
        assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)), "{got:?}");
    }
}

#[test]
fn the_codec_sends_protection_commands_only_to_a_venue_that_takes_them() {
    // Placements now go to every one of these venues (Codex r4184778435 on PR #58), and each
    // takes the protection commands its caps declare, as control frames naming no
    // instrument; the rest are refused, nothing written. A disarm goes only where the
    // protection offers one (decision 0141).
    let cases = [
        (Venue::new(Bracket::Middle), false, false, false),
        (per_connection(true, false), true, true, false),
        (per_connection(false, true), true, true, false),
        (account_wide(), true, true, false),
        // A dead-man timer takes no arm and offers no disarm (decision 0182 item 2).
        (dead_man(), false, false, true),
        (without_disarm(per_connection_cod()), true, false, false),
        (without_disarm(account_wide_cod()), true, false, false),
    ];
    for (mut v, protection, disarm, timer) in cases {
        assert!(v.encode(&limit(cid(), Side::Buy, 199, 1), 1, T0).is_ok());
        for (cmd, takes) in [(ARM, protection), (DISARM, disarm)]
            .into_iter()
            .chain([(refresh(), timer)])
        {
            let sent = v.encode(&cmd, 2, T0);
            if !takes {
                assert_eq!(sent.err(), Some(NotSentReason::Unsupported), "{cmd:?}");
                continue;
            }
            let fx = sent.unwrap();
            assert!(fx.carry_request(RpcId(2), cmd.traffic_class()));
            let [
                Effect::Send {
                    stream,
                    class,
                    charge,
                    ..
                },
            ] = fx.as_slice()
            else {
                panic!("{fx:?}")
            };
            assert_eq!(*stream, STREAM);
            assert_eq!(*class, cmd.traffic_class());
            // A refresh names its instrument; the arm and the disarm none.
            let inst = matches!(cmd, VenueCommand::RefreshDeadMan { .. }).then_some(INST);
            assert_eq!(*charge, RateCharge::one(OpKind::Control, inst));
        }
        // A refresh for a length outside a dead-man venue's range is not encoded.
        if timer {
            for ttl in [MIN_TTL - 1, TTL + 1] {
                let sent = v.encode(&refresh_for(INST, ttl), 3, T0);
                assert_eq!(sent.err(), Some(NotSentReason::Unencodable), "{ttl}");
            }
        }
    }
}

#[test]
fn a_refresh_for_a_length_its_frame_cannot_state_is_unencodable() {
    // A frame states a timer's length in whole nanoseconds, a `u64` of them. A venue that sets no
    // longest timer of its own takes the longest the frame states, and one nanosecond more is
    // refused, nothing written, rather than sent as a shorter one.
    let mut v = protected(CancelOnDisconnect::DeadMan {
        scope: DeadManScope::Instrument,
        min_ttl: Duration::from_nanos(MIN_TTL),
        max_ttl: Duration::MAX,
    });
    let longest = VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Instrument(INST),
        ttl: Duration::from_nanos(u64::MAX),
    };
    let fx = v.encode(&longest, 1, T0).unwrap();
    let [Effect::Send { frame, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    let sent = String::from_utf8(frame.bytes().to_vec()).unwrap();
    assert!(sent.ends_with(&format!("ttl={}", u64::MAX)), "{sent}");
    for over in [Duration::from_nanos(1), Duration::from_secs(1)] {
        let longer = VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST),
            ttl: Duration::from_nanos(u64::MAX) + over,
        };
        let sent = v.encode(&longer, 2, T0);
        assert_eq!(sent.err(), Some(NotSentReason::Unencodable), "{over:?}");
    }
}

#[test]
fn the_engine_refuses_a_disarm_the_stood_in_venue_does_not_offer_and_keeps_protecting() {
    // A disarm frame the codec never writes for these venues (decision 0141): the engine
    // answers it refused, `no_protection`, and the protection armed before it still cancels.
    for cod in [per_connection_cod(), account_wide_cod(), dead_man_cod()] {
        let mut v = without_disarm(cod);
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        // A dead-man timer is started by its instrument's first refresh, not an arm.
        let start = match cod {
            CancelOnDisconnect::DeadMan { .. } => refresh(),
            _ => ARM,
        };
        v.protect(start, 1, T0);
        let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
        let disarm = format!("protect|rpc=3|mono={}|wall=0|on=0", T0 + 20 * MS);
        v.engine.on_order_frame(disarm.as_bytes()).unwrap();
        v.tick(T0 + 25 * MS);
        let got = v.events();
        let [(_, refused)] = got.as_slice() else {
            panic!("{cod:?}: {got:?}")
        };
        let Some((_, SubmitOutcome::Rejected(r))) = outcome_of(refused) else {
            panic!("{cod:?}: {got:?}")
        };
        assert_eq!(
            (r.kind, r.venue_code.as_deref()),
            (RejectKind::Other, Some("no_protection")),
            "{cod:?}"
        );
        // Still protected: the close cancels the order where the protection is per connection
        // or account-wide, and the dead-man timer, still running, lapses.
        match cod {
            CancelOnDisconnect::DeadMan { .. } => v.tick(T0 + 30 * MS + TTL),
            _ => v.close(T0 + 30 * MS),
        }
        let ended = venue_canceled(&v.events());
        assert_eq!(
            ended.into_iter().map(|(v, _)| v).collect::<Vec<_>>(),
            [vid],
            "{cod:?}"
        );
    }
}

#[test]
fn the_engine_refuses_protection_the_stood_in_venue_does_not_take() {
    // A frame the codec never writes for these venues: the engine answers it refused, and
    // nothing is armed.
    for (mut v, frame) in [
        (
            Venue::new(Bracket::Middle),
            format!("protect|rpc=1|mono={T0}|wall=0|on=1"),
        ),
        (
            per_connection(true, false),
            format!("refresh|rpc=1|mono={T0}|wall=0|inst=1|ttl={TTL}"),
        ),
        // A dead-man venue takes no arm (decision 0182 item 2).
        (dead_man(), format!("protect|rpc=1|mono={T0}|wall=0|on=1")),
    ] {
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        v.engine.on_order_frame(frame.as_bytes()).unwrap();
        v.tick(T0 + 5 * MS);
        let got = v.events();
        assert_eq!(rejected(&got[0].1), Some(RejectKind::Other), "{got:?}");
        let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
        v.close(T0 + 20 * MS);
        assert!(v.events().is_empty());
        assert!(v.engine.queue_position(&vid).is_some());
    }
    let mut v = per_connection(true, false);
    for (frame, what) in [
        ("protect|rpc=1|mono=1|wall=1", "on"),
        ("protect|rpc=1|mono=1|wall=1|on=2", "on"),
        ("refresh|rpc=1|mono=1|wall=1|inst=1|ttl=1\nitem|x=1", "item"),
        ("refresh|rpc=1|mono=1|wall=1|ttl=1", "inst"),
        ("refresh|rpc=1|mono=1|wall=1|inst=1", "ttl"),
    ] {
        let refused = v.engine.on_order_frame(frame.as_bytes());
        assert_eq!(refused, Err(SimError::Malformed(what)), "{frame}");
    }
}

#[test]
fn the_engine_takes_frames_only_while_its_stream_is_open() {
    let mut v = per_connection(true, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    // Already open: a second open is refused.
    assert_eq!(v.engine.open(MonoNs(T0)), Err(SimError::StreamOpen));
    v.close(T0 + MS);
    let wall = WallNs(WALL0);
    assert_eq!(
        v.engine.close(MonoNs(T0 + 2 * MS), wall),
        Err(SimError::StreamClosed)
    );
    let frame = format!("protect|rpc=1|mono={T0}|wall=0|on=1");
    assert_eq!(
        v.engine.on_order_frame(frame.as_bytes()),
        Err(SimError::StreamClosed)
    );
    // An unreadable frame is still refused as one.
    assert_eq!(
        v.engine.on_order_frame(b"hello|rpc=1|mono=1|wall=1"),
        Err(SimError::Malformed("kind"))
    );
    v.tick(T0 + 10 * MS);
    assert!(v.events().is_empty());
    // A fresh engine's stream is closed until the host opens it.
    let fresh = config(Bracket::Middle, VenueFeeSign::PositiveIsCost, fees());
    let mut engine = SimEngine::new(&fresh);
    assert_eq!(
        engine.on_order_frame(frame.as_bytes()),
        Err(SimError::StreamClosed)
    );
    assert_eq!(
        SimError::StreamClosed.to_string(),
        "the simulated order-entry stream is closed"
    );
    assert_eq!(
        SimError::StreamOpen.to_string(),
        "the simulated order-entry stream is already open"
    );
}

#[test]
fn a_crossing_order_takes_nothing_an_earlier_trade_already_took() {
    // Codex r4185186386: a buy of five printed at 200 took the whole offer there before the
    // book shows it gone. A crossing buy arriving in between takes its four lots at 201, and
    // a post-only buy at 200 crosses nothing and rests.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(198, 5)], &[(200, 5), (201, 4)]);
    v.trade(T0 + MS, Aggressor::Buyer, 200, 5);
    let taker = place(
        cid(),
        Side::Buy,
        OrderKind::Limit { px: Ticks(201) },
        4,
        TifTag::Gtc,
        false,
    );
    v.send(taker, 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    let fills: Vec<_> = got.iter().filter_map(|(_, ev)| fill_of(ev)).collect();
    assert_eq!(
        fills.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
        [(201, 4)],
        "{got:?}"
    );
    v.send(limit(cid(), Side::Buy, 200, 1), 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)), "{got:?}");
}

#[test]
fn a_level_whose_public_size_and_own_orders_pass_an_i64_still_advances_by_its_share() {
    // Codex r4185186401: the order rests behind 2^61 public lots with 2^62 of its own. The
    // public size grows to 2^62 + 2^61, so the level holds 2^63 + 2^61 lots in all, then
    // shrinks back by 2^62 with no trade: the Middle bracket advances the order by
    // floor(2^62 × 2^61 / (2^63 + 2^61)) = floor(2^62 / 5), not by a share of a level
    // truncated to an i64, so a trade a little smaller than what is left ahead fills nothing.
    let p = 1_i64 << 61;
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, p)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 1 << 62), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.answers().len(), 2);
    v.level(T0 + 6 * MS, BookSide::Bid, 199, (1 << 62) + p);
    v.level(T0 + 7 * MS, BookSide::Bid, 199, p);
    let ahead = p - (1 << 62) / 5;
    v.trade(T0 + 8 * MS, Aggressor::Seller, 199, ahead);
    let got = v.answers();
    assert!(got.is_empty(), "{got:?}");
    v.trade(T0 + 9 * MS, Aggressor::Seller, 199, 1);
    let got = v.answers();
    assert_eq!(
        got.iter()
            .filter_map(|(_, ev)| fill_of(ev))
            .map(|f| f.1)
            .sum::<i64>(),
        1,
        "{got:?}"
    );
}

// FBC-nv2: amends, batches, cancel-many, cancel-all, queries and injected orders.

impl Venue {
    /// Every event the engine's answers since the last call decode to, a batch's item outcomes
    /// included, each with its frame's due time.
    fn events(&mut self) -> Vec<(MonoNs, ExecEvent)> {
        let mut out = Vec::new();
        for answer in self.engine.take_answers() {
            let events = self.decode(&answer.frame).unwrap();
            out.extend(events.into_iter().map(|(_, ev)| (answer.at, ev)));
        }
        out
    }

    /// Places `cmd` at `at` and lets it act: the venue id it was given.
    fn rest(&mut self, cmd: VenueCommand, rpc: u64, at: u64) -> VenueOrderId {
        self.send(cmd, rpc, at);
        self.tick(at + 5 * MS);
        let got = self.events();
        let ExecEvent::Outcome {
            item: Some(ItemRef { vid: Some(vid), .. }),
            outcome: SubmitOutcome::Accepted { .. },
            ..
        } = &got[0].1
        else {
            panic!("{got:?}")
        };
        vid.clone()
    }

    /// Where the resting order `vid` sits: the size ahead of it.
    fn ahead(&self, vid: &VenueOrderId) -> i64 {
        self.engine.queue_position(vid).unwrap().ahead.get()
    }
}

/// Amends by venue or client id that change price, size and flags, of partially filled orders
/// too, keeping the venue id and the original on a reject; `keeps_priority` as given.
fn amend_caps(keeps_priority: Option<bool>) -> AmendCaps {
    AmendCaps {
        refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
        price: true,
        qty: true,
        flags: true,
        when_partially_filled: true,
        reject_keeps_original: true,
        keeps_venue_id: true,
        ack: AmendAck::ReplacedEvent,
        qty_semantics: AmendQty::TotalIncludingFilled,
        keeps_priority,
    }
}

/// The configuration of a venue offering amends, batches of four, cancel-all by instrument and
/// queries by venue or client id.
fn rich_config(bracket: Bracket) -> SimConfig {
    let mut c = config(bracket, VenueFeeSign::PositiveIsRebate, fees());
    let o = &mut c.exec.order;
    o.amend = Some(amend_caps(None));
    o.batch_place = Some(Batch { max_items: 4 });
    o.batch_cancel = Some(CancelBatch {
        max_items: 4,
        refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
    });
    o.cancel_all_instrument = Support::Native;
    o.query_refs = TagSet::of(&[RefKind::Venue, RefKind::Client]);
    c
}

/// That venue, its order caps then changed by `f`.
fn rich(bracket: Bracket, f: impl FnOnce(&mut OrderCaps)) -> Venue {
    let mut c = rich_config(bracket);
    f(&mut c.exec.order);
    Venue::with(c)
}

/// A post-only good-till-cancelled amend of `target` to `qty` lots in total at `px`, the OMS
/// having seen `cum` filled.
fn amend(target: OrderRef, side: Side, px: i64, qty: i64, cum: i64) -> AmendOrder {
    AmendOrder {
        target,
        inst: INST,
        side,
        tif: TifTag::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
        px: Ticks(px),
        qty: lots(qty),
        cum_filled: lots(cum),
    }
}

fn order_of(ev: &ExecEvent) -> &OrderUpdate {
    let ExecEvent::Order(o) = ev else {
        panic!("{ev:?}")
    };
    o
}

/// The venue ids of the fills among `got`, in order.
fn filled(got: &[(MonoNs, ExecEvent)]) -> Vec<VenueOrderId> {
    let fills = got.iter().filter_map(|(_, ev)| match ev {
        ExecEvent::Fill(f) => f.vid().cloned(),
        _ => None,
    });
    fills.collect()
}

fn refusal(ev: &ExecEvent) -> (RejectKind, String) {
    let Some((_, SubmitOutcome::Rejected(r))) = outcome_of(ev) else {
        panic!("{ev:?}")
    };
    (r.kind, r.venue_code.as_deref().unwrap().to_owned())
}

#[test]
fn an_amend_resets_the_orders_queue_position_unless_its_caps_say_amends_keep_priority() {
    let mut aheads = Vec::new();
    for keeps in [None, Some(false), Some(true)] {
        let mut v = rich(Bracket::Pessimistic, |o| o.amend = Some(amend_caps(keeps)));
        v.snapshot(T0, &[(199, 10)], &[(201, 5)]);
        let first = cid();
        let a = v.rest(limit(first, Side::Buy, 199, 2), 1, T0);
        let b = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
        // Four lots trade at the price and the level shows it; three public lots join behind
        // both orders.
        v.trade(T0 + 20 * MS, Aggressor::Seller, 199, 4);
        v.level(T0 + 21 * MS, BookSide::Bid, 199, 6);
        v.level(T0 + 22 * MS, BookSide::Bid, 199, 9);
        assert_eq!((v.ahead(&a), v.ahead(&b)), (6, 6), "{keeps:?}");

        // The first grows from two lots to three at its price.
        let target = OrderRef::Both(first, a.clone());
        let cmd = VenueCommand::Amend(amend(target, Side::Buy, 199, 3, 0));
        v.send(cmd, 3, T0 + 30 * MS);
        v.tick(T0 + 35 * MS);
        let got = v.events();
        assert_eq!(got.len(), 2, "{got:?}");
        let ExecEvent::Outcome {
            rpc,
            item: Some(item),
            outcome,
        } = &got[0].1
        else {
            panic!("{got:?}")
        };
        assert_eq!((*rpc, outcome), (RpcId(3), &ACCEPTED));
        assert_eq!((item.cid, item.vid.as_ref()), (Some(first), Some(&a)));
        // Codex r4186905749: the amended order's event, under the same venue id.
        let o = order_of(&got[1].1);
        assert_eq!(
            (o.state.clone(), o.qty, o.px, o.vid.as_ref()),
            (
                VenueOrderState::Amended { new_vid: None },
                Some(lots(3)),
                Some(Ticks(199)),
                Some(&a)
            )
        );
        let pos = v.engine.queue_position(&a).unwrap();
        assert_eq!(pos.remaining, lots(3));
        aheads.push(pos.ahead.get());

        // Reset, it queues behind the other order and the nine lots now shown; kept, it is
        // still first, six lots from the front. Seven lots sold at the price fill whichever
        // order is first, by one lot.
        v.trade(T0 + 40 * MS, Aggressor::Seller, 199, 7);
        let first_filled = if keeps == Some(true) { &a } else { &b };
        assert_eq!(
            filled(&v.events()),
            std::slice::from_ref(first_filled),
            "{keeps:?}"
        );
    }
    assert_eq!(aheads, [9, 9, 6]);
}

#[test]
fn an_amend_to_another_price_is_a_new_order_there_and_crosses_as_one() {
    let mut v = rich(Bracket::Middle, |o| o.amend = Some(amend_caps(Some(true))));
    v.snapshot(T0, &[(199, 10), (198, 4)], &[(201, 5), (202, 5)]);
    let first = cid();
    let a = v.rest(limit(first, Side::Buy, 199, 2), 1, T0);
    // A new price is no place to keep: it queues behind the four lots at 198.
    let to = |px, qty, post_only| {
        let mut cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, px, qty, 0);
        cmd.post_only = post_only;
        VenueCommand::Amend(cmd)
    };
    v.send(to(198, 2, true), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)));
    let o = order_of(&got[1].1);
    let amended = VenueOrderState::Amended { new_vid: None };
    assert_eq!((o.state.clone(), o.px), (amended.clone(), Some(Ticks(198))));
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(v.ahead(&a), 4);

    // Post-only across the offer: refused, and the order keeps its place and price.
    v.send(to(201, 2, true), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    let refused = (RejectKind::PostOnlyWouldCross, "post_only".to_owned());
    assert_eq!(refusal(&got[0].1), refused);
    assert_eq!(v.ahead(&a), 4);

    // Without post-only (the caps amend flags), it takes as a placement would and fills.
    v.send(to(201, 2, false), 4, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    let got = v.events();
    assert_eq!(outcome_of(&got[0].1), Some((4, ACCEPTED)));
    // Amended first, then what it takes and the state it is left in.
    let o = order_of(&got[1].1);
    assert_eq!((o.state.clone(), o.cum_filled), (amended, lots(0)));
    let taker = expected_fee(201, 2, TAKER_BPS);
    assert_eq!(fill_of(&got[2].1), Some((201, 2, Liquidity3::Taker, taker)));
    let o = order_of(&got[3].1);
    assert_eq!(
        (o.state.clone(), o.cum_filled, o.post_only),
        (VenueOrderState::Filled, lots(2), Some(false))
    );
    assert_eq!(v.engine.queue_position(&a), None);
    // It is over: a further amend is refused as of an order already filled.
    v.send(to(198, 2, true), 5, T0 + 40 * MS);
    v.tick(T0 + 45 * MS);
    let refused = (
        RejectKind::AlreadyTerminal(TerminalHint::Filled),
        "filled".to_owned(),
    );
    assert_eq!(refusal(&v.events()[0].1), refused);
}

#[test]
fn an_amend_its_caps_do_not_allow_is_refused_and_the_order_stays() {
    let unsupported = (
        RejectKind::NotAmendable(NotAmendable::Unsupported),
        "not_amendable".to_owned(),
    );
    let partial = (
        RejectKind::NotAmendable(NotAmendable::PartiallyFilled),
        "partially_filled".to_owned(),
    );
    let invalid_qty = (RejectKind::InvalidQty, "invalid_qty".to_owned());
    let invalid_px = (RejectKind::InvalidPrice, "invalid_px".to_owned());
    // Each case: the caps, the amend of a two-lot buy at 190 of which one lot filled, and
    // the refusal. The grid takes two significant figures (19.0 and 18.0, not 19.1), and
    // orders of at most three lots.
    type Case = (
        fn(&mut AmendCaps),
        fn(&mut AmendOrder),
        (RejectKind, String),
    );
    let cases: Vec<Case> = vec![
        (
            |c| c.price = false,
            |a| a.px = Ticks(180),
            unsupported.clone(),
        ),
        (|c| c.qty = false, |a| a.qty = lots(3), unsupported.clone()),
        (
            |c| c.flags = false,
            |a| a.reduce_only = true,
            unsupported.clone(),
        ),
        (|_| {}, |a| a.side = Side::Sell, unsupported.clone()),
        (|_| {}, |a| a.tif = TifTag::Ioc, unsupported.clone()),
        (|_| {}, |a| a.inst = BOOKLESS, unsupported.clone()),
        (
            |c| c.when_partially_filled = false,
            |a| a.px = Ticks(180),
            partial,
        ),
        // The OMS has not seen the fill: a total of one lot is what the venue has filled.
        (
            |_| {},
            |a| (a.qty, a.cum_filled) = (lots(1), lots(0)),
            invalid_qty.clone(),
        ),
        (|_| {}, |a| a.qty = lots(4), invalid_qty),
        (|_| {}, |a| a.px = Ticks(191), invalid_px),
    ];
    for (caps, change, refused) in cases {
        let mut config = rich_config(Bracket::Middle);
        let mut c = amend_caps(None);
        caps(&mut c);
        config.exec.order.amend = Some(c);
        let mut sig = spec(INST, "SIM-PERP");
        sig.price_grid = PriceGrid::sig_figs(2, 1, false).unwrap();
        sig.max_order_size = Some(lots(3));
        config.specs.insert(sig);
        let mut v = Venue::with(config);
        v.snapshot(T0, &[(180, 4), (190, 4)], &[(200, 5)]);
        let a = v.rest(limit(cid(), Side::Buy, 190, 2), 1, T0);
        v.trade(T0 + 10 * MS, Aggressor::Seller, 190, 5);
        assert_eq!(filled(&v.events()), std::slice::from_ref(&a));
        let mut cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, 190, 2, 1);
        change(&mut cmd);
        v.send(VenueCommand::Amend(cmd), 2, T0 + 20 * MS);
        v.tick(T0 + 25 * MS);
        let got = v.events();
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(refusal(&got[0].1), refused);
        let pos = v.engine.queue_position(&a).unwrap();
        assert_eq!((pos.px, pos.remaining), (Ticks(190), lots(1)));
    }
}

#[test]
fn an_amend_reads_its_quantity_as_the_venue_does_and_a_refused_one_may_end_the_order() {
    // A venue whose amend quantity is what remains, and which drops the order whose amend it
    // refuses.
    let mut v = rich(Bracket::Middle, |o| {
        let mut c = amend_caps(None);
        c.qty_semantics = AmendQty::Remaining;
        c.reject_keeps_original = false;
        o.amend = Some(c);
    });
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let first = cid();
    let a = v.rest(limit(first, Side::Buy, 199, 3), 1, T0);
    v.trade(T0 + 10 * MS, Aggressor::Seller, 199, 5);
    assert_eq!(filled(&v.events()), std::slice::from_ref(&a));
    // A total of five with one filled rests four more: five in all, one filled.
    let cmd = amend(OrderRef::Client(first), Side::Buy, 199, 5, 1);
    v.send(VenueCommand::Amend(cmd), 2, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    let got = v.events();
    let o = order_of(&got[1].1);
    assert_eq!((o.qty, o.cum_filled), (Some(lots(5)), lots(1)));
    assert_eq!(v.engine.queue_position(&a).unwrap().remaining, lots(4));
    // Refused (it would cross post-only): the venue cancels the order with it.
    let cmd = amend(OrderRef::Client(first), Side::Buy, 201, 5, 1);
    v.send(VenueCommand::Amend(cmd), 3, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    let got = v.events();
    assert_eq!(refusal(&got[0].1).0, RejectKind::PostOnlyWouldCross);
    assert_eq!(
        state_of(&got[1].1),
        Some((VenueOrderState::Canceled(CancelReason::Venue), 1))
    );
    assert_eq!(v.engine.queue_position(&a), None);
    // A remaining quantity that would take the total past an i64 is no quantity; an order
    // never placed is not found. (Written as the codec would, which sends neither.)
    let frame = |rpc: u64, target: &str, qty: i64| {
        format!(
            "amend|rpc={rpc}|mono={}|wall=0|{target}|inst=1|side=B|px=199|qty={qty}|tif=gtc|po=1|ro=0",
            T0 + 40 * MS
        )
    };
    let b = v.rest(limit(cid(), Side::Buy, 199, 2), 4, T0 + 40 * MS);
    // Nothing is left ahead of it (the five lots traded took the four shown): one lot fills.
    v.trade(T0 + 50 * MS, Aggressor::Seller, 199, 1);
    assert_eq!(filled(&v.events()), std::slice::from_ref(&b));
    let b_target = format!("vid={}", b.as_str());
    for (rpc, target, qty) in [(5, b_target.as_str(), i64::MAX), (6, "vid=S99", 1)] {
        let mut sent = frame(rpc, target, qty);
        sent = sent.replace(
            &format!("mono={}", T0 + 40 * MS),
            &format!("mono={}", T0 + 60 * MS),
        );
        v.engine.on_order_frame(sent.as_bytes()).unwrap();
    }
    v.tick(T0 + 65 * MS);
    let got = v.events();
    assert_eq!(refusal(&got[0].1).0, RejectKind::InvalidQty);
    assert_eq!(
        state_of(&got[1].1).unwrap().0,
        VenueOrderState::Canceled(CancelReason::Venue)
    );
    assert_eq!(refusal(&got[2].1).0, RejectKind::NotFound);
}

#[test]
fn an_amend_keeping_priority_still_fits_its_level_and_an_engine_without_amends_refuses_one() {
    let mut v = rich(Bracket::Middle, |o| o.amend = Some(amend_caps(Some(true))));
    v.snapshot(T0, &[(199, i64::MAX - 2)], &[(201, 5)]);
    let first = cid();
    let a = v.rest(limit(first, Side::Buy, 199, 2), 1, T0);
    // Three lots would take the level past an i64: refused, and it keeps its two.
    let cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, 199, 3, 0);
    v.send(VenueCommand::Amend(cmd), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(refusal(&got[0].1).0, RejectKind::InvalidQty);
    assert_eq!(v.engine.queue_position(&a).unwrap().remaining, lots(2));
    // One lot fits, and keeps its place.
    let ahead = v.ahead(&a);
    let cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, 199, 1, 0);
    v.send(VenueCommand::Amend(cmd), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    assert_eq!(outcome_of(&v.events()[0].1), Some((3, ACCEPTED)));
    assert_eq!(v.ahead(&a), ahead);

    // An engine standing in for a venue with no amends refuses one written to it.
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let a = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0);
    let frame = format!(
        "amend|rpc=2|mono={}|wall=0|vid={}|inst=1|side=B|px=199|qty=3|tif=gtc|po=1|ro=0",
        T0 + 10 * MS,
        a.as_str()
    );
    v.engine.on_order_frame(frame.as_bytes()).unwrap();
    v.tick(T0 + 15 * MS);
    let refused = (
        RejectKind::NotAmendable(NotAmendable::Unsupported),
        "not_amendable".to_owned(),
    );
    assert_eq!(refusal(&v.events()[0].1), refused);
}

#[test]
fn the_codec_sends_an_amend_only_as_the_stood_in_venue_takes_it() {
    let mut v = rich(Bracket::Middle, |_| {});
    let vid = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S1")).unwrap();
    let by_venue = || amend(OrderRef::Venue(vid.clone()), Side::Buy, 199, 2, 0);
    let refused = |v: &mut Venue, a: AmendOrder| v.encode(&VenueCommand::Amend(a), 1, T0).err();
    // Sent: charged as an amend, of the instrument, normal traffic unless it reduces.
    let fx = v.encode(&VenueCommand::Amend(by_venue()), 1, T0).unwrap();
    let [Effect::Send { class, charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    assert_eq!(
        (*class, *charge),
        (
            TrafficClass::Normal,
            RateCharge::one(OpKind::Amend, Some(INST))
        )
    );
    // What the venue's order caps do not offer, or the engine does not model.
    let cases: [fn(&mut AmendOrder); 3] = [
        |a| a.channel = Channel::Rpi,
        |a| a.tif = TifTag::Ioc,
        |a| a.target = OrderRef::Client(cid()),
    ];
    let mut narrow = rich(Bracket::Middle, |o| {
        o.tifs = TagSet::of(&[TifTag::Gtc]);
        o.amend = Some(AmendCaps {
            refs: TagSet::of(&[RefKind::Venue]),
            ..amend_caps(None)
        });
    });
    for change in cases {
        let mut a = by_venue();
        change(&mut a);
        assert_eq!(refused(&mut narrow, a), Some(NotSentReason::Unsupported));
    }
    // A venue that gives an amended order a new venue id.
    let mut new_id = rich(Bracket::Middle, |o| {
        o.amend = Some(AmendCaps {
            keeps_venue_id: false,
            ..amend_caps(None)
        });
    });
    assert_eq!(
        refused(&mut new_id, by_venue()),
        Some(NotSentReason::Unsupported)
    );
    // A two-phase venue's amend is sent (decision 0102).
    let mut two_phase = rich(Bracket::Middle, |o| {
        o.ack = AckModel::TwoPhase {
            risk_reject_window: Duration::from_millis(1),
        };
    });
    assert_eq!(refused(&mut two_phase, by_venue()), None);
    // Features the venue refuses together.
    let mut conflicted = rich(Bracket::Middle, |o| {
        o.flag_conflicts = vec![(Feature::PostOnly, Feature::ReduceOnly)];
    });
    let mut both = by_venue();
    both.reduce_only = true;
    assert_eq!(
        refused(&mut conflicted, both),
        Some(NotSentReason::FlagConflict)
    );
    // Nothing to rest, an instrument the table does not list, or a client id the venue's
    // format cannot hold.
    let mut nothing = by_venue();
    nothing.cum_filled = lots(2);
    assert_eq!(refused(&mut v, nothing), Some(NotSentReason::Unencodable));
    let mut unlisted = by_venue();
    unlisted.inst = InstrumentId::new(99);
    assert_eq!(refused(&mut v, unlisted), Some(NotSentReason::Unencodable));
    let mut short = rich(Bracket::Middle, |o| {
        o.client_id = ClientIdFormat::Numeric { max_digits: 4 };
    });
    let mut by_client = by_venue();
    by_client.target = OrderRef::Client(cid());
    assert_eq!(
        refused(&mut short, by_client),
        Some(NotSentReason::Unencodable)
    );
}

fn new_order(cmd: VenueCommand) -> NewOrder {
    let VenueCommand::Place(o) = cmd else {
        panic!("{cmd:?}")
    };
    o
}

fn cancel_of(target: OrderRef) -> CancelOrder {
    let VenueCommand::Cancel(c) = cancel(target) else {
        unreachable!()
    };
    c
}

/// The outcome of item `idx`: its client and venue ids and what became of it.
fn item_of(
    ev: &ExecEvent,
) -> (
    u16,
    Option<ClientOrderId>,
    Option<VenueOrderId>,
    SubmitOutcome,
) {
    let ExecEvent::Outcome {
        item: Some(item),
        outcome,
        ..
    } = ev
    else {
        panic!("{ev:?}")
    };
    (item.idx, item.cid, item.vid.clone(), outcome.clone())
}

#[test]
fn a_batch_is_answered_with_one_outcome_per_item_in_one_frame() {
    let mut v = rich(Bracket::Middle, |_| {});
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let (rests, crosses, takes) = (cid(), cid(), cid());
    let ioc = place(
        takes,
        Side::Buy,
        OrderKind::Limit { px: Ticks(201) },
        2,
        TifTag::Ioc,
        false,
    );
    let orders = vec![
        new_order(limit(rests, Side::Buy, 199, 1)),
        new_order(limit(crosses, Side::Buy, 201, 1)),
        new_order(ioc),
    ];
    let batch = VenueCommand::PlaceBatch(orders);
    let fx = v.encode(&batch, 1, T0).unwrap();
    let [Effect::Send { class, charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    let weight = core::num::NonZeroU32::new(3).unwrap();
    let three = RateCharge {
        op: OpKind::Place,
        inst: Some(INST),
        weight,
    };
    assert_eq!((*class, *charge), (TrafficClass::Normal, three));
    v.send(batch, 1, T0);
    v.tick(T0 + 5 * MS);
    let frames = v.engine.take_answers();
    // The first frame answers every item, pushed in one call (the one-call contract, 0014).
    let outcomes = v.decode(&frames[0].frame).unwrap();
    assert_eq!(outcomes.len(), 3, "{outcomes:?}");
    assert!(outcomes.iter().all(|(meta, _)| meta.venue_seq == Some(0)));
    let items: Vec<_> = outcomes.iter().map(|(_, ev)| item_of(ev)).collect();
    assert_eq!(
        (items[0].0, items[0].1, &items[0].3),
        (0, Some(rests), &ACCEPTED)
    );
    assert!(items[0].2.is_some());
    assert_eq!((items[1].0, items[1].1, &items[1].2), (1, None, &None));
    assert_eq!(refusal(&outcomes[1].1).0, RejectKind::PostOnlyWouldCross);
    assert_eq!(
        (items[2].0, items[2].1, &items[2].3),
        (2, Some(takes), &ACCEPTED)
    );
    // Then each accepted item's events, in the batch's order.
    let rest: Vec<_> = frames[1..]
        .iter()
        .flat_map(|a| v.decode(&a.frame).unwrap())
        .map(|(_, ev)| ev)
        .collect();
    assert_eq!(state_of(&rest[0]), Some((VenueOrderState::Open, 0)));
    let taker = expected_fee(201, 2, TAKER_BPS);
    assert_eq!(fill_of(&rest[1]), Some((201, 2, Liquidity3::Taker, taker)));
    assert_eq!(state_of(&rest[2]), Some((VenueOrderState::Filled, 2)));
    assert_eq!(rest.len(), 3);

    // A batch spanning instruments names none in its charge.
    let mut lone = new_order(limit(cid(), Side::Buy, 199, 1));
    lone.inst = BOOKLESS;
    let mixed = VenueCommand::PlaceBatch(vec![new_order(limit(cid(), Side::Buy, 199, 1)), lone]);
    let fx = v.encode(&mixed, 2, T0).unwrap();
    let [Effect::Send { charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    assert_eq!(charge.inst, None);
}

#[test]
fn the_codec_sends_a_batch_only_as_the_stood_in_venue_takes_it() {
    let one = || new_order(limit(cid(), Side::Buy, 199, 1));
    let batch = |n: usize| VenueCommand::PlaceBatch((0..n).map(|_| one()).collect());
    // No batches, or longer than the venue takes: unsupported. Empty: nothing to write.
    let mut plain = Venue::new(Bracket::Middle);
    assert_eq!(
        plain.encode(&batch(1), 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    let mut v = rich(Bracket::Middle, |_| {});
    assert_eq!(
        v.encode(&batch(5), 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    assert_eq!(
        v.encode(&batch(0), 1, T0).err(),
        Some(NotSentReason::Unencodable)
    );
    // An item the venue does not take, or cannot be written, refuses the whole batch.
    let mut rpi = one();
    rpi.channel = Channel::Rpi;
    let cmd = VenueCommand::PlaceBatch(vec![one(), rpi]);
    assert_eq!(
        v.encode(&cmd, 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    let mut unlisted = one();
    unlisted.inst = InstrumentId::new(99);
    let cmd = VenueCommand::PlaceBatch(vec![one(), unlisted]);
    assert_eq!(
        v.encode(&cmd, 1, T0).err(),
        Some(NotSentReason::Unencodable)
    );
}

#[test]
fn a_cancel_many_ends_exactly_the_orders_it_names() {
    let mut v = rich(Bracket::Middle, |_| {});
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let (one, two, three) = (cid(), cid(), cid());
    let a = v.rest(limit(one, Side::Buy, 199, 1), 1, T0);
    let b = v.rest(limit(two, Side::Buy, 199, 1), 2, T0 + 10 * MS);
    let c = v.rest(limit(three, Side::Buy, 199, 1), 3, T0 + 20 * MS);
    let never = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S99")).unwrap();
    let cancels = VenueCommand::CancelMany(vec![
        cancel_of(OrderRef::Venue(a.clone())),
        cancel_of(OrderRef::Client(two)),
        cancel_of(OrderRef::Venue(never)),
    ]);
    let fx = v.encode(&cancels, 4, T0 + 30 * MS).unwrap();
    let [Effect::Send { class, charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    let weight = core::num::NonZeroU32::new(3).unwrap();
    let three_cancels = RateCharge {
        op: OpKind::Cancel,
        inst: Some(INST),
        weight,
    };
    assert_eq!((*class, *charge), (TrafficClass::Safety, three_cancels));
    v.send(cancels, 4, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    let got = v.events();
    let items: Vec<_> = got[..3].iter().map(|(_, ev)| item_of(ev)).collect();
    assert_eq!(
        items[..2],
        [
            (0, Some(one), Some(a.clone()), ACCEPTED),
            (1, Some(two), Some(b.clone()), ACCEPTED)
        ]
    );
    assert_eq!(refusal(&got[2].1).0, RejectKind::NotFound);
    let ended: Vec<_> = got[3..]
        .iter()
        .map(|(_, ev)| order_of(ev).vid.clone())
        .collect();
    assert_eq!(ended, [Some(a.clone()), Some(b.clone())]);
    assert!(got[3..].iter().all(
        |(_, ev)| state_of(ev).unwrap().0 == VenueOrderState::Canceled(CancelReason::Requested)
    ));
    // The order it did not name still rests; one it ended is refused as cancelled.
    assert!(v.engine.queue_position(&c).is_some());
    assert_eq!(v.engine.queue_position(&a), None);
    let again = VenueCommand::CancelMany(vec![cancel_of(OrderRef::Venue(a))]);
    v.send(again, 5, T0 + 40 * MS);
    v.tick(T0 + 45 * MS);
    let refused = (
        RejectKind::AlreadyTerminal(TerminalHint::Canceled),
        "canceled".to_owned(),
    );
    assert_eq!(refusal(&v.events()[0].1), refused);
}

#[test]
fn the_codec_sends_a_cancel_many_only_as_the_stood_in_venue_takes_it() {
    let by_client = || cancel_of(OrderRef::Client(cid()));
    let many = |n: usize| VenueCommand::CancelMany((0..n).map(|_| by_client()).collect());
    let mut plain = Venue::new(Bracket::Middle);
    assert_eq!(
        plain.encode(&many(1), 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    let mut v = rich(Bracket::Middle, |_| {});
    assert_eq!(
        v.encode(&many(5), 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    assert_eq!(
        v.encode(&many(0), 1, T0).err(),
        Some(NotSentReason::Unencodable)
    );
    // A batch cancel's items may name orders more narrowly than a single cancel.
    let mut narrow = rich(Bracket::Middle, |o| {
        o.batch_cancel = Some(CancelBatch {
            max_items: 4,
            refs: TagSet::of(&[RefKind::Venue]),
        });
    });
    assert_eq!(
        narrow.encode(&many(1), 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    let single = cancel(OrderRef::Client(cid()));
    assert!(narrow.encode(&single, 1, T0).is_ok());
}

#[test]
fn an_instrument_cancel_all_ends_exactly_the_orders_it_covers() {
    const OTHER: InstrumentId = InstrumentId::new(3);
    const OTHER_BOOK: BookId = BookId(1);
    let mut config = rich_config(Bracket::Middle);
    config.specs.insert(spec(OTHER, "TWO-PERP"));
    config.books.insert(OTHER, OTHER_BOOK);
    let mut v = Venue::with(config);
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let begin = MdEvent::BookSnapshotBegin {
        inst: OTHER,
        book: OTHER_BOOK,
        epoch: 1,
    };
    v.md(T0, begin).unwrap();
    let bid = MdEvent::Level {
        inst: OTHER,
        book: OTHER_BOOK,
        side: BookSide::Bid,
        px: Ticks(99),
        qty: lots(3),
    };
    v.md(T0, bid).unwrap();
    let end = MdEvent::BookSnapshotEnd {
        inst: OTHER,
        book: OTHER_BOOK,
    };
    v.md(T0, end).unwrap();
    let a = v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0);
    let b = v.rest(limit(cid(), Side::Sell, 201, 1), 2, T0 + 10 * MS);
    let mut elsewhere = new_order(limit(cid(), Side::Buy, 99, 1));
    elsewhere.inst = OTHER;
    let c = v.rest(VenueCommand::Place(elsewhere), 3, T0 + 20 * MS);
    let injected = InjectedOrder {
        inst: INST,
        side: Side::Buy,
        px: Ticks(199),
        qty: lots(2),
    };
    let key = v.engine.inject(MonoNs(T0 + 30 * MS), injected).unwrap();

    let all = VenueCommand::CancelAll(CancelScope::Instrument(INST));
    let fx = v.encode(&all, 4, T0 + 40 * MS).unwrap();
    let [Effect::Send { class, charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    let one = RateCharge::one(OpKind::CancelAll, Some(INST));
    assert_eq!((*class, *charge), (TrafficClass::Safety, one));
    v.send(all, 4, T0 + 40 * MS);
    v.tick(T0 + 45 * MS);
    let got = v.events();
    // Accepted as a whole, then each order it covers ends.
    let done = ExecEvent::Outcome {
        rpc: RpcId(4),
        item: None,
        outcome: ACCEPTED,
    };
    assert_eq!(got[0].1, done);
    let ended: Vec<_> = got[1..]
        .iter()
        .map(|(_, ev)| order_of(ev).vid.clone())
        .collect();
    assert_eq!(ended, [Some(a.clone()), Some(b.clone())]);
    for (_, ev) in &got[1..] {
        let canceled = VenueOrderState::Canceled(CancelReason::Requested);
        assert_eq!(state_of(ev).unwrap().0, canceled);
    }
    // The other instrument's order, and the injected one, another process's, still rest.
    assert!(v.engine.queue_position(&c).is_some());
    assert!(v.engine.injected(key).is_some());
    assert_eq!(v.engine.queue_position(&a), None);
}

#[test]
fn the_codec_never_widens_a_cancel_all_to_the_account() {
    let account = VenueCommand::CancelAll(CancelScope::Account);
    let instrument = VenueCommand::CancelAll(CancelScope::Instrument(INST));
    // Never account-wide, even for a venue that offers it.
    let mut v = rich(Bracket::Middle, |o| o.cancel_all_account = Support::Native);
    assert_eq!(
        v.encode(&account, 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
    assert!(v.encode(&instrument, 1, T0).is_ok());
    // And by instrument only where the venue offers it.
    let mut plain = Venue::new(Bracket::Middle);
    assert_eq!(
        plain.encode(&instrument, 1, T0).err(),
        Some(NotSentReason::Unsupported)
    );
}

#[test]
fn a_query_is_answered_with_its_rpc_and_the_order_as_the_venue_holds_it() {
    let mut v = rich(Bracket::Middle, |_| {});
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let first = cid();
    let a = v.rest(limit(first, Side::Buy, 199, 2), 1, T0);
    let query = |target: OrderRef| {
        VenueCommand::Query(QueryOrder {
            target,
            inst: INST,
            placement_nonce: None,
        })
    };
    let answer = |v: &mut Venue, cmd: VenueCommand, rpc: u64, at: u64| {
        v.send(cmd, rpc, at);
        v.tick(at + 5 * MS);
        let got = v.events();
        assert_eq!(got.len(), 1, "{got:?}");
        let ExecEvent::QueryResult(answer) = &got[0].1 else {
            panic!("{got:?}")
        };
        answer.clone()
    };
    let both = OrderRef::Both(first, a.clone());
    let fx = v.encode(&query(both.clone()), 7, T0).unwrap();
    let [Effect::Send { class, charge, .. }] = fx.as_slice() else {
        panic!("{fx:?}")
    };
    let one = RateCharge::one(OpKind::Query, Some(INST));
    assert_eq!((*class, *charge), (TrafficClass::Safety, one));
    // Resting: open, as placed, its query named as asked.
    let got = answer(&mut v, query(both.clone()), 7, T0 + 10 * MS);
    assert_eq!((got.rpc(), got.target()), (RpcId(7), &both));
    let found = got.found().unwrap();
    assert_eq!(
        (
            found.cid,
            &found.vid,
            found.state.clone(),
            found.px,
            found.qty,
            found.cum_filled
        ),
        (
            Some(CidMatch::Ours(first)),
            &a,
            VenueOrderState::Open,
            Some(Ticks(199)),
            lots(2),
            lots(0)
        )
    );
    assert_eq!(
        (found.post_only, found.reduce_only),
        (Some(true), Some(false))
    );
    // Ended: as it ended.
    v.send(cancel(OrderRef::Venue(a.clone())), 8, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    v.events();
    let got = answer(&mut v, query(OrderRef::Client(first)), 9, T0 + 30 * MS);
    let canceled = VenueOrderState::Canceled(CancelReason::Requested);
    assert_eq!(got.found().unwrap().state, canceled);
    // A market order that filled reports no price.
    let market = cid();
    let cmd = place(market, Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false);
    v.send(cmd, 10, T0 + 40 * MS);
    v.tick(T0 + 45 * MS);
    v.events();
    let got = answer(&mut v, query(OrderRef::Client(market)), 11, T0 + 50 * MS);
    let found = got.found().unwrap();
    assert_eq!(
        (found.state.clone(), found.px),
        (VenueOrderState::Filled, None)
    );
    // An order the venue never had: none.
    let never = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S99")).unwrap();
    let got = answer(
        &mut v,
        query(OrderRef::Venue(never.clone())),
        12,
        T0 + 60 * MS,
    );
    assert_eq!(
        (got.rpc(), got.target(), got.found()),
        (RpcId(12), &OrderRef::Venue(never), None)
    );

    // A venue that echoes neither client ids nor flags reports neither.
    let mut quiet = rich(Bracket::Middle, |o| {
        o.cid_echoed_on_events = false;
        o.events_echo_flags = false;
    });
    quiet.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let first = cid();
    quiet.rest(limit(first, Side::Buy, 199, 2), 1, T0);
    let got = answer(&mut quiet, query(OrderRef::Client(first)), 2, T0 + 10 * MS);
    let found = got.found().unwrap();
    assert_eq!(
        (found.cid, found.post_only, found.reduce_only),
        (None, None, None)
    );
    // A venue that takes no queries, or none by the reference the query has.
    let mut plain = Venue::new(Bracket::Middle);
    let refused = plain.encode(&query(OrderRef::Client(cid())), 1, T0);
    assert_eq!(refused.err(), Some(NotSentReason::Unsupported));
    let mut short = rich(Bracket::Middle, |o| {
        o.client_id = ClientIdFormat::Numeric { max_digits: 4 };
    });
    let vid = dispatch(&v.caps, NS, |scope| scope.venue_order_id("S1")).unwrap();
    let refused = short.encode(&query(OrderRef::Both(cid(), vid)), 1, T0);
    assert_eq!(refused.err(), Some(NotSentReason::Unencodable));
}

fn injected(px: i64, qty: i64) -> InjectedOrder {
    InjectedOrder {
        inst: INST,
        side: Side::Buy,
        px: Ticks(px),
        qty: lots(qty),
    }
}

#[test]
fn an_injected_order_is_excluded_from_a_later_orders_queue_ahead_and_never_reported_as_ours() {
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 10)], &[(201, 5)]);
    // Another process's order of four lots arrives behind the ten shown, and nothing is
    // answered for it.
    let key = v.engine.inject(MonoNs(T0 + MS), injected(199, 4)).unwrap();
    assert_eq!(v.engine.injected(key).unwrap().ahead, lots(10));
    assert!(v.engine.take_answers().is_empty());
    // The book shows it (fourteen lots), and an order of ours queues behind the ten public
    // lots only: the injected one is modelled, so it is not size ahead.
    v.level(T0 + 2 * MS, BookSide::Bid, 199, 14);
    let ours = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0 + 10 * MS);
    assert_eq!(v.ahead(&ours), 10);
    // Twelve lots sold at the price take the ten ahead, then two of the injected order, which
    // arrived first. Its fill is never answered on the order-entry stream.
    v.trade(T0 + 20 * MS, Aggressor::Seller, 199, 12);
    assert!(v.events().is_empty());
    let two = |remaining| SimFill {
        key,
        side: Side::Buy,
        px: Ticks(199),
        qty: lots(2),
        remaining: lots(remaining),
    };
    assert_eq!(v.engine.take_injected_fills(), [two(2)]);
    // Four more: the injected order's last two, then two of ours, the only fill answered.
    v.trade(T0 + 21 * MS, Aggressor::Seller, 199, 4);
    let got = v.events();
    assert_eq!(filled(&got), std::slice::from_ref(&ours));
    assert_eq!(fill_of(&got[0].1).unwrap().1, 2);
    assert_eq!(v.engine.take_injected_fills(), [two(0)]);
    assert_eq!(v.engine.injected(key), None);
    // No command of the codec's can name it: its venue number is no order of ours.
    let number = format!("S{}", key.0);
    let named = dispatch(&v.caps, NS, |scope| scope.venue_order_id(&number)).unwrap();
    assert_eq!(v.engine.queue_position(&named), None);
    v.send(cancel(OrderRef::Venue(named)), 2, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    assert_eq!(rejected(&v.events()[0].1), Some(RejectKind::NotFound));
}

#[test]
fn a_withdrawn_injected_order_leaves_its_queue_and_its_shrink_moves_no_other_order() {
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 10)], &[(201, 5)]);
    let key = v.engine.inject(MonoNs(T0 + MS), injected(199, 4)).unwrap();
    v.level(T0 + 2 * MS, BookSide::Bid, 199, 14);
    let ours = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0 + 10 * MS);
    v.engine.withdraw(MonoNs(T0 + 20 * MS), key).unwrap();
    assert_eq!(v.engine.injected(key), None);
    // The book shows it gone: it was never ahead of ours, so ours does not move, even under
    // the optimistic bracket.
    v.level(T0 + 21 * MS, BookSide::Bid, 199, 10);
    assert_eq!(v.ahead(&ours), 10);
    // A second withdrawal, or one of a key never injected, is refused.
    for k in [key, OrderKey(77)] {
        let refused = v.engine.withdraw(MonoNs(T0 + 22 * MS), k);
        assert_eq!(refused, Err(SimError::NotInjected(k)));
    }
    assert_eq!(
        SimError::NotInjected(OrderKey(77)).to_string(),
        "order 77 is not injected"
    );
}

#[test]
fn a_replacement_snapshot_advances_an_injected_order_alone_at_its_level() {
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 10), (198, 5)], &[(201, 5)]);
    let key = v.engine.inject(MonoNs(T0 + MS), injected(199, 1)).unwrap();
    v.snapshot(T0 + 2 * MS, &[(199, 7), (198, 5)], &[(201, 5)]);
    assert_eq!(v.engine.injected(key).unwrap().ahead, lots(7));
}

#[test]
fn the_engine_refuses_an_injected_order_it_cannot_model() {
    let mut v = Venue::new(Bracket::Middle);
    // No book yet, or an instrument with no trading book.
    let at = MonoNs(T0);
    assert_eq!(
        v.engine.inject(at, injected(199, 1)),
        Err(SimError::NoBook(INST))
    );
    let lone = InjectedOrder {
        inst: BOOKLESS,
        ..injected(199, 1)
    };
    assert_eq!(v.engine.inject(at, lone), Err(SimError::NoBook(BOOKLESS)));
    assert_eq!(
        SimError::NoBook(BOOKLESS).to_string(),
        "no simulated trading book for instrument 2"
    );
    // A book that cannot be read: a snapshot in progress.
    let begin = MdEvent::BookSnapshotBegin {
        inst: INST,
        book: BOOK,
        epoch: 1,
    };
    v.md(T0, begin).unwrap();
    let unread = v.engine.inject(at, injected(199, 1));
    assert!(
        matches!(unread, Err(SimError::Queue(QueueError::Book(_)))),
        "{unread:?}"
    );
    // A price past the deepest level shown, and no size.
    v.snapshot(T0, &[(199, i64::MAX - 1)], &[(201, 5)]);
    let past = v.engine.inject(at, injected(150, 1));
    let unknown = QueueError::UnknownLevel {
        side: BookSide::Bid,
        px: Ticks(150),
    };
    assert_eq!(past, Err(SimError::Queue(unknown)));
    let none = v.engine.inject(at, injected(199, 0));
    assert!(matches!(
        none,
        Err(SimError::Queue(QueueError::ZeroQuantity(_)))
    ));
    assert!(
        none.unwrap_err()
            .to_string()
            .starts_with("injected order: ")
    );
    // Lots past an i64 at the level: the size shown and our order there.
    v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0);
    v.level(T0 + 10 * MS, BookSide::Bid, 199, i64::MAX);
    let over = v.engine.inject(MonoNs(T0 + 10 * MS), injected(199, 1));
    let overflow = QueueError::Overflow {
        side: BookSide::Bid,
        px: Ticks(199),
    };
    assert_eq!(over, Err(SimError::Queue(overflow)));
}

#[test]
fn the_engine_refuses_request_frames_it_cannot_read() {
    let mut v = rich(Bracket::Middle, |_| {});
    for (frame, what) in [
        (
            "place|rpc=1|mono=1|wall=1|cid=c|inst=1|side=B|qty=1|tif=gtc|po=0|ro=0\nitem|x=1",
            "item",
        ),
        ("batch|rpc=1|mono=1|wall=1\nplace|cid=c", "item"),
        ("batch|rpc=1|mono=1|wall=1\nitem|cid=c", "inst"),
        ("cancels|rpc=1|mono=1|wall=1\nitem|x=1", "target"),
        ("cancelall|rpc=1|mono=1|wall=1", "inst"),
        ("query|rpc=1|mono=1|wall=1", "target"),
        ("amend|rpc=1|mono=1|wall=1|vid=S0|inst=1|side=B|qty=1", "px"),
        ("amend|rpc=1|mono=1|wall=1", "target"),
    ] {
        let refused = v.engine.on_order_frame(frame.as_bytes());
        assert_eq!(refused, Err(SimError::Malformed(what)), "{frame}");
    }
    // An escaped newline is a value's, not a line break: a cancel of "a\nb", which no order
    // has.
    let frame = format!("cancel|rpc=1|mono={T0}|wall=0|cid=a%0Ab");
    v.engine.on_order_frame(frame.as_bytes()).unwrap();
    v.tick(T0 + 5 * MS);
    assert_eq!(rejected(&v.events()[0].1), Some(RejectKind::NotFound));
}

#[test]
fn the_codec_refuses_request_answers_it_cannot_read() {
    let mut v = rich(Bracket::Middle, |_| {});
    let order = "order|cid=c|vid=S2|inst=1|side=B|state=open|cum=0|qty=1|po=0|ro=0";
    let other = format!("query|seq=1|rpc=1|qvid=S1\n{order}");
    let twice = format!("query|seq=1|rpc=1|qvid=S2\n{order}\n{order}");
    let many = format!(
        "items|seq=1|rpc=1{}",
        "\nack|cid=c|vid=S1".repeat(usize::from(u16::MAX) + 2)
    );
    for (frame, what) in [
        ("ack|seq=1|rpc=1|cid=c|vid=S1\norder|x=1", "item"),
        ("items|seq=1|rpc=1\nhello", "item"),
        ("items|seq=1|rpc=1\nreject|code=nope", "code"),
        ("items|seq=1|rpc=1\nack|cid=c", "vid"),
        ("items|seq=1\nack|cid=c|vid=S1", "rpc"),
        ("done|seq=1", "rpc"),
        ("query|seq=1|qvid=S1", "rpc"),
        ("query|seq=1|rpc=1|qvid=S1\nhello", "item"),
        ("query|seq=1|rpc=1|qvid=S1\norder|cid=c", "vid"),
        (twice.as_str(), "item"),
        ("query|seq=1|rpc=1", "query target"),
        ("query|seq=1|rpc=1|qcid=c", "query cid"),
        (other.as_str(), "query answer names another order"),
        (many.as_str(), "items"),
    ] {
        assert_eq!(
            v.decode(frame.as_bytes()),
            Err(DecodeError::Malformed(what)),
            "{}",
            &frame[..frame.len().min(80)]
        );
    }
    for frame in [
        "items|seq=1|rpc=1\nack|cid=c|vid=",
        "query|seq=1|rpc=1|qvid=",
        "query|seq=1|rpc=1|qvid=S2\norder|cid=c|vid=|inst=1|side=B|state=open|cum=0|qty=1|po=0|ro=0",
    ] {
        let refused = v.decode(frame.as_bytes());
        assert!(matches!(refused, Err(DecodeError::IdRefused(_))), "{frame}");
    }
    // A batch of no items answers nothing; a query answer naming the order queried is read.
    assert_eq!(v.decode(b"items|seq=1|rpc=1").unwrap(), []);
    let same = format!("query|seq=1|rpc=1|qvid=S2\n{order}");
    let got = v.decode(same.as_bytes()).unwrap();
    assert!(matches!(&got[0].1, ExecEvent::QueryResult(a) if a.found().is_some()));
}

#[test]
fn an_injected_order_the_book_does_not_show_yet_is_not_counted_in_its_level() {
    // Codex r4186502479: two orders injected before the book shows either: the second queues
    // behind the ten public lots, not behind ten less the first.
    let mut v = Venue::new(Bracket::Optimistic);
    v.snapshot(T0, &[(199, 10)], &[(201, 5)]);
    let first = v.engine.inject(MonoNs(T0 + MS), injected(199, 4)).unwrap();
    let second = v.engine.inject(MonoNs(T0 + MS), injected(199, 3)).unwrap();
    assert_eq!(v.engine.injected(second).unwrap().ahead, lots(10));
    // The book shows the first (ten to fourteen); an order of ours then queues behind the ten
    // public lots: the first is shown and modelled, the second modelled and not shown yet.
    v.level(T0 + 2 * MS, BookSide::Bid, 199, 14);
    let ours = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0 + 10 * MS);
    assert_eq!(v.ahead(&ours), 10);
    // The second is withdrawn before the book showed it: nothing of it will leave the book, so
    // a real shrink of two public lots that follows advances ours (optimistic: all of it).
    v.engine.withdraw(MonoNs(T0 + 20 * MS), second).unwrap();
    v.level(T0 + 21 * MS, BookSide::Bid, 199, 12);
    assert_eq!(v.ahead(&ours), 8);
    // The first, shown, withdrawn: the book's shrink of its four moves ours no further.
    v.engine.withdraw(MonoNs(T0 + 30 * MS), first).unwrap();
    v.level(T0 + 31 * MS, BookSide::Bid, 199, 8);
    assert_eq!(v.ahead(&ours), 8);
}

#[test]
fn an_injected_order_filled_before_the_book_shows_it_is_shown_net_of_its_fill() {
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 2), (198, 5)], &[(201, 5)]);
    let key = v.engine.inject(MonoNs(T0 + MS), injected(199, 4)).unwrap();
    // Three sold: the two public lots, then one of the injected order, not shown yet.
    v.trade(T0 + 2 * MS, Aggressor::Seller, 199, 3);
    assert_eq!(v.engine.take_injected_fills().len(), 1);
    // The book then shows the public lots gone and the injected order's three left; an order
    // of ours queues behind none of it: the three are modelled.
    v.level(T0 + 3 * MS, BookSide::Bid, 199, 0);
    v.level(T0 + 4 * MS, BookSide::Bid, 199, 3);
    let ours = v.rest(limit(cid(), Side::Buy, 199, 1), 1, T0 + 10 * MS);
    assert_eq!(v.ahead(&ours), 0);
    assert_eq!(v.engine.injected(key).unwrap().remaining, lots(3));
}

#[test]
fn an_injected_order_its_level_could_not_hold_is_refused() {
    // Codex r4186502501: the level's size, the simulated orders there and the injected order
    // must fit in lots together.
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, i64::MAX)], &[(201, 5)]);
    let over = v.engine.inject(MonoNs(T0), injected(199, 1));
    let overflow = QueueError::Overflow {
        side: BookSide::Bid,
        px: Ticks(199),
    };
    assert_eq!(over, Err(SimError::Queue(overflow)));
}

#[test]
fn a_priority_keeping_amend_that_grows_where_its_level_is_unknown_is_refused() {
    // Codex r4186502494: a book that shows no bid knows no bid level's size, so a larger
    // order cannot be shown to fit: refused, and the order keeps its size. A smaller one needs
    // no check.
    let mut v = rich(Bracket::Middle, |o| o.amend = Some(amend_caps(Some(true))));
    v.snapshot(T0, &[(199, 4)], &[(201, 5)]);
    let a = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.level(T0 + 10 * MS, BookSide::Bid, 199, 0);
    for (rpc, qty) in [(2, 3), (3, 1)] {
        let cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, 199, qty, 0);
        v.send(VenueCommand::Amend(cmd), rpc, T0 + 10 * MS);
    }
    v.engine.advance(MonoNs(T0 + 15 * MS));
    let got = v.events();
    let refused = (RejectKind::Other, "no_book".to_owned());
    assert_eq!(refusal(&got[0].1), refused);
    assert_eq!(outcome_of(&got[1].1), Some((3, ACCEPTED)));
    assert_eq!(v.engine.queue_position(&a).unwrap().remaining, lots(1));
}

#[test]
fn a_priority_keeping_amend_grows_into_what_trades_took_from_its_level() {
    // Codex r4186693205: the level's size less what trades took that the book has not shown
    // yet, as a placement judges it: one lot traded from a level of i64::MAX - 2 lots leaves
    // room for the two-lot order there to grow to three.
    let mut v = rich(Bracket::Middle, |o| o.amend = Some(amend_caps(Some(true))));
    v.snapshot(T0, &[(199, i64::MAX - 2)], &[(201, 5)]);
    let a = v.rest(limit(cid(), Side::Buy, 199, 2), 1, T0);
    v.trade(T0 + 10 * MS, Aggressor::Seller, 199, 1);
    let cmd = amend(OrderRef::Venue(a.clone()), Side::Buy, 199, 3, 0);
    v.send(VenueCommand::Amend(cmd), 2, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    assert_eq!(outcome_of(&v.events()[0].1), Some((2, ACCEPTED)));
    assert_eq!(v.engine.queue_position(&a).unwrap().remaining, lots(3));
}

/// A resting order as a resync reports it: `(vid, side, px, qty, cum)`.
fn resync_order_of(ev: &ExecEvent) -> Option<(VenueOrderId, Side, i64, i64, i64)> {
    match ev {
        ExecEvent::ResyncOrder(o) => Some((
            o.vid.clone(),
            o.side,
            o.px?.0,
            o.qty.get(),
            o.cum_filled.get(),
        )),
        _ => None,
    }
}

/// The venue id each placement's outcome names, in answer order.
fn placed_vids(got: &[(MonoNs, ExecEvent)]) -> Vec<VenueOrderId> {
    let vid = |(_, ev): &(MonoNs, ExecEvent)| match ev {
        ExecEvent::Outcome {
            item: Some(item), ..
        } => item.vid.clone(),
        _ => None,
    };
    got.iter().filter_map(vid).collect()
}

#[test]
fn a_resync_is_answered_after_the_latency_with_the_resting_orders_and_the_position_the_fills_imply()
{
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 5), (198, 10)], &[(201, 5), (202, 5)]);
    // Two placements that rest, each behind five lots.
    let (bid, offer) = (cid(), cid());
    v.send(limit(bid, Side::Buy, 199, 2), 1, T0 + MS);
    v.send(limit(offer, Side::Sell, 201, 3), 2, T0 + 2 * MS);
    // A third crosses as the taker, selling one lot at 199, and ends filled.
    let taker = place(
        cid(),
        Side::Sell,
        OrderKind::Limit { px: Ticks(199) },
        1,
        TifTag::Ioc,
        false,
    );
    v.send(taker, 3, T0 + 3 * MS);
    v.tick(T0 + 10 * MS);
    let vids = placed_vids(&v.answers());
    assert_eq!(vids.len(), 3);
    // Another process's order rests too; it is never reported as ours.
    let injected = InjectedOrder {
        inst: INST,
        side: Side::Buy,
        px: Ticks(198),
        qty: lots(3),
    };
    v.engine.inject(MonoNs(T0 + 11 * MS), injected).unwrap();
    // Four lots ahead of the bid, since the taker took the first of the five (decision
    // 0051), then one fills it in part (+1); seven lots bought at 201 consume the five ahead of
    // the offer and fill two of its three (-2).
    v.trade(T0 + 20 * MS, Aggressor::Seller, 199, 5);
    v.trade(T0 + 21 * MS, Aggressor::Buyer, 201, 7);
    let fills: Vec<_> = v.answers().iter().filter_map(|(_, e)| fill_of(e)).collect();
    assert_eq!(fills.len(), 2);

    // The resync is asked at `asked`: one frame on the simulated stream, a read that waits for
    // no RPC deadline.
    let asked = T0 + 30 * MS;
    let fx = v.resync(asked);
    let [
        Effect::Send {
            rpc: None,
            class: TrafficClass::Safety,
            charge,
            ..
        },
    ] = fx.as_slice()
    else {
        panic!("{fx:?}");
    };
    assert_eq!(*charge, RateCharge::one(OpKind::Query, None));
    // It acts at its encode time plus the latency to the venue, and not before.
    v.tick(asked + 4 * MS);
    assert!(v.frames().is_empty());
    v.tick(asked + 5 * MS);
    let got = v.frames();
    let [(at, events)] = got.as_slice() else {
        panic!("one frame: {got:?}");
    };
    assert_eq!(*at, MonoNs(asked) + TO_VENUE + TO_CLIENT);
    let [
        ExecEvent::ResyncBegin { watermark },
        ExecEvent::ResyncOrder(first),
        ExecEvent::ResyncOrder(second),
        ExecEvent::ResyncPosition {
            inst,
            qty,
            avg_entry: None,
        },
        ExecEvent::ResyncEnd,
    ] = events.as_slice()
    else {
        panic!("{events:?}");
    };
    // The watermark is the request's wall time.
    assert_eq!(*watermark, WallNs(WALL0 + asked as i64));
    // One per resting order, with its cumulative fill; the filled taker is not resting.
    assert_eq!(
        [&events[1], &events[2]].map(resync_order_of),
        [
            Some((vids[0].clone(), Side::Buy, 199, 2, 1)),
            Some((vids[1].clone(), Side::Sell, 201, 3, 2)),
        ]
    );
    assert_eq!(
        (first.cid, first.state.clone(), first.post_only),
        (Some(CidMatch::Ours(bid)), VenueOrderState::Open, Some(true))
    );
    assert_eq!(
        (second.cid, second.reduce_only),
        (Some(CidMatch::Ours(offer)), Some(false))
    );
    // One position for the instrument: the signed sum of its fills, +1 - 1 - 2.
    assert_eq!((*inst, *qty), (INST, SignedLots(-2)));
}

#[test]
fn a_resync_with_nothing_resting_or_filled_is_its_begin_and_end_and_a_second_replaces_the_first() {
    let mut v = Venue::new(Bracket::Middle);
    let asked = T0;
    assert_eq!(v.resync(asked).as_slice().len(), 1);
    // A second asked before the first is answered replaces it (decision 0171 item 2): it
    // writes the next request, the engine answers both, and only the second's answer is
    // pushed, the first's dropped with no error.
    let replacing = asked + MS;
    assert_eq!(v.resync(replacing).as_slice().len(), 1);
    v.tick(asked + 10 * MS);
    let begin = |at: u64| ExecEvent::ResyncBegin {
        watermark: WallNs(WALL0 + at as i64),
    };
    let got = v.frames();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got[0].1.is_empty(), "{got:?}");
    assert_eq!(got[1].1, [begin(replacing), ExecEvent::ResyncEnd]);
    // Once it is answered the next is asked, its watermark its own.
    let again = T0 + 20 * MS;
    assert_eq!(v.resync(again).as_slice().len(), 1);
    v.tick(again + 10 * MS);
    assert_eq!(v.frames()[0].1, [begin(again), ExecEvent::ResyncEnd]);
}

#[test]
fn a_resync_lost_at_a_close_is_asked_again_on_the_next_connection() {
    // Reviewer A and B1 on PR #162: a resync frame still in flight when its stream closes
    // never reaches the venue, so its answer never comes; the next connection's resync must
    // still be asked, or the session stays gated after that reconnect.
    for venue in [
        Venue::new(Bracket::Middle),
        per_connection(true, false),
        dead_man(),
    ] {
        let mut v = venue;
        assert_eq!(v.resync(T0).as_slice().len(), 1);
        v.close(T0 + MS);
        v.open(T0 + 2 * MS);
        v.tick(T0 + 10 * MS);
        assert!(v.frames().is_empty());
        let again = T0 + 20 * MS;
        assert_eq!(v.resync(again).as_slice().len(), 1);
        v.tick(again + 10 * MS);
        let got = v.frames();
        let begin = ExecEvent::ResyncBegin {
            watermark: WallNs(WALL0 + again as i64),
        };
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].1, [begin, ExecEvent::ResyncEnd]);
    }
}

#[test]
fn a_resync_answer_from_an_earlier_connection_is_dropped_and_the_next_one_still_reads() {
    // A resync that reached the venue before the close is answered after it, and the host
    // delivers that answer on the next connection (0097). Its snapshot predates the close, as
    // a real stream would have lost it: the codec drops it, reporting nothing and no error,
    // and the resync asked on the new connection is still the one it waits for.
    let mut v = per_connection(true, false);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
    let old = T0 + 20 * MS;
    assert_eq!(v.resync(old).as_slice().len(), 1);
    // The resync acts at old + 5 ms, its answer due at old + 8 ms; the close comes between.
    v.tick(old + 6 * MS);
    v.close(old + 7 * MS);
    v.open(old + 9 * MS);
    let stale = v.engine.take_answers();
    // The resync's answer, then the venue's cancel at the close.
    assert_eq!(stale.len(), 2, "{stale:?}");
    // Delivered before the new connection asks: dropped.
    assert_eq!(v.decode(&stale[0].frame), Ok(Vec::new()));
    let got = v.decode(&stale[1].frame).unwrap();
    assert!(
        matches!(
            &got[..],
            [(_, ExecEvent::Order(o))] if o.vid.as_ref() == Some(&vid)
                && o.state == VenueOrderState::Canceled(CancelReason::Venue)
        ),
        "{got:?}"
    );
    // Delivered after it asks: dropped too, and the new one still reads.
    let again = old + 10 * MS;
    assert_eq!(v.resync(again).as_slice().len(), 1);
    assert_eq!(v.decode(&stale[0].frame), Ok(Vec::new()));
    // While it is unanswered another call replaces it (decision 0171 item 2): it writes the
    // next request, the engine answers both, and only the second's answer is pushed.
    let replacing = again + MS;
    assert_eq!(v.resync(replacing).as_slice().len(), 1);
    v.tick(again + 10 * MS);
    let got = v.frames();
    let begin = ExecEvent::ResyncBegin {
        watermark: WallNs(WALL0 + replacing as i64),
    };
    // The replaced call's answer is dropped, reporting nothing and no error; the order the
    // venue cancelled is not resting.
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(got[0].1.is_empty(), "{got:?}");
    assert_eq!(got[1].1, [begin, ExecEvent::ResyncEnd]);
    let n = v.frames.len();
    let (replaced, answered) = (v.frames[n - 2].frame.clone(), v.frames[n - 1].frame.clone());
    // The replaced call's answer arriving after the replacement was answered is dropped too,
    // and the replacement's answered again is one nobody asked for.
    assert_eq!(v.decode(&replaced), Ok(Vec::new()));
    assert_eq!(
        v.decode(&answered),
        Err(DecodeError::Malformed("no resync asked for"))
    );
    // An answer naming a request after the open that nobody asked for is still refused.
    let unasked = format!("resync|seq=9|wm={}|req=9", WALL0 + (again + MS) as i64);
    assert_eq!(
        v.decode(unasked.as_bytes()),
        Err(DecodeError::Malformed("no resync asked for"))
    );
}

#[test]
fn a_resync_answer_from_an_earlier_connection_is_told_apart_by_connection_not_wall_clock() {
    // Codex r4308961548 on PR #162: the wall clock may repeat or step back across a
    // reconnect, so the old connection's answer is told apart by the connection its request
    // was asked on, never by comparing wall times. Each case: the wall time the new
    // connection opens at, and the new resync's, against the old resync's `old_wall`.
    let old_wall = WallNs(WALL0 + 1_000 * MS as i64);
    let cases = [
        // The clock repeats: the new resync names the same wall time as the old one.
        (old_wall, old_wall),
        // The clock steps back across the reconnect.
        (
            WallNs(old_wall.0 - 500 * MS as i64),
            WallNs(old_wall.0 - 400 * MS as i64),
        ),
    ];
    for (open_wall, new_wall) in cases {
        let mut v = per_connection(true, false);
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        v.protect(ARM, 1, T0);
        let vid = v.rest(limit(cid(), Side::Buy, 199, 1), 2, T0 + 10 * MS);
        let old = T0 + 20 * MS;
        assert_eq!(v.resync_with(old, old_wall).as_slice().len(), 1);
        v.tick(old + 6 * MS);
        v.close(old + 7 * MS);
        v.engine.open(MonoNs(old + 9 * MS)).unwrap();
        let mut fx = Effects::new();
        let ctx = EncodeCtx {
            wall: open_wall,
            mono: MonoNs(old + 9 * MS),
            nonces: NonceBlock::EMPTY,
        };
        v.codec.on_open(STREAM, &ctx, &mut fx);
        let stale = v.engine.take_answers();
        assert_eq!(stale.len(), 2, "{stale:?}");
        let again = old + 10 * MS;
        assert_eq!(v.resync_with(again, new_wall).as_slice().len(), 1);
        // The old answer, which still shows the order the close cancelled resting: dropped.
        assert_eq!(v.decode(&stale[0].frame), Ok(Vec::new()), "{new_wall:?}");
        let got = v.decode(&stale[1].frame).unwrap();
        assert!(
            matches!(&got[..], [(_, ExecEvent::Order(o))] if o.vid.as_ref() == Some(&vid)),
            "{got:?}"
        );
        // The new one is still awaited, and reads with nothing resting.
        v.tick(again + 10 * MS);
        let got = v.frames();
        let begin = ExecEvent::ResyncBegin {
            watermark: new_wall,
        };
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].1, [begin, ExecEvent::ResyncEnd], "{new_wall:?}");
    }
}

#[test]
fn a_resync_says_only_what_the_stood_in_venue_echoes() {
    let mut quiet = config(Bracket::Middle, VenueFeeSign::PositiveIsCost, fees());
    quiet.exec.order.cid_echoed_on_events = false;
    quiet.exec.order.events_echo_flags = false;
    let mut v = Venue::with(quiet);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.send(limit(cid(), Side::Buy, 199, 2), 1, T0 + MS);
    v.tick(T0 + 10 * MS);
    v.answers();
    v.resync(T0 + 20 * MS);
    v.tick(T0 + 30 * MS);
    let got = v.frames();
    let events = &got[0].1;
    let ExecEvent::ResyncOrder(o) = &events[1] else {
        panic!("{events:?}")
    };
    assert_eq!((o.cid, o.post_only, o.reduce_only), (None, None, None));
    // Nothing filled, so no position is reported.
    assert_eq!(events.len(), 3);
}

#[test]
fn the_codec_refuses_a_resync_answer_it_did_not_ask_for_or_cannot_read() {
    let mut v = Venue::new(Bracket::Middle);
    let wm = WALL0 + T0 as i64;
    let begin = format!("resync|seq=1|wm={wm}|req=0");
    assert_eq!(
        v.decode(begin.as_bytes()),
        Err(DecodeError::Malformed("no resync asked for"))
    );
    v.resync(T0);
    let other = format!("resync|seq=1|wm={}|req=0", wm + 1);
    let renumbered = format!("resync|seq=1|wm={wm}|req=1");
    let wide = format!("{begin}\npos|inst=1|qty={}", i128::from(i64::MAX) + 1);
    let order = "order|cid=c|vid=S1|inst=1|side=B|state=open|cum=0|px=1|qty=1|po=0|ro=0";
    let empty_vid = format!("{begin}\n{}", order.replace("vid=S1", "vid="));
    for (frame, what) in [
        (other.as_str(), "resync for another request"),
        (renumbered.as_str(), "resync for another request"),
        (&format!("resync|seq=1|wm={wm}"), "req"),
        (wide.as_str(), "qty"),
        ("resync|seq=1|req=0", "wm"),
        (&format!("{begin}\npos|inst=1|qty=x"), "qty"),
        (&format!("{begin}\nfill|inst=1"), "item"),
        (
            &format!("{begin}\n{}", order.replace("qty=1", "qty=-1")),
            "qty",
        ),
    ] {
        assert_eq!(
            v.decode(frame.as_bytes()),
            Err(DecodeError::Malformed(what)),
            "{frame}"
        );
    }
    assert!(matches!(
        v.decode(empty_vid.as_bytes()),
        Err(DecodeError::IdRefused(_))
    ));
    // Nothing refused ended the resync: the answer asked for still reads, a negative position
    // and a foreign client id as they are.
    let got = v
        .decode(
            format!(
                "{begin}\n{}\npos|inst=1|qty=-4",
                order.replace("side=B", "side=S")
            )
            .as_bytes(),
        )
        .unwrap();
    let events: Vec<_> = got.into_iter().map(|(_, ev)| ev).collect();
    let ExecEvent::ResyncOrder(o) = &events[1] else {
        panic!("{events:?}")
    };
    assert_eq!((o.cid, o.side), (Some(CidMatch::Unparseable), Side::Sell));
    assert_eq!(
        events[2],
        ExecEvent::ResyncPosition {
            inst: INST,
            qty: SignedLots(-4),
            avg_entry: None
        }
    );
    // It ended that resync: the same answer again is one nobody asked for.
    assert_eq!(
        v.decode(begin.as_bytes()),
        Err(DecodeError::Malformed("no resync asked for"))
    );
}

#[test]
fn the_engine_refuses_a_resync_frame_it_cannot_read() {
    let mut v = Venue::new(Bracket::Middle);
    for (frame, what) in [
        ("resync|mono=1", "wall"),
        ("resync|wall=1", "mono"),
        ("resync|mono=1|wall=1", "req"),
        ("resync|mono=1|wall=1|req=x", "req"),
        ("resync|mono=1|wall=1|req=0\nitem", "item"),
    ] {
        assert_eq!(
            v.engine.on_order_frame(frame.as_bytes()),
            Err(SimError::Malformed(what)),
            "{frame}"
        );
    }
    v.tick(T0);
    assert!(v.frames().is_empty());
}

impl Venue {
    /// The engine's answers since the last call, each decoded with the venue meta the codec
    /// gives it and its due time.
    fn metas(&mut self) -> Vec<(MonoNs, VenueMeta, ExecEvent)> {
        let mut out = Vec::new();
        for answer in self.engine.take_answers() {
            for (meta, ev) in self.decode(&answer.frame).unwrap() {
                out.push((answer.at, meta, ev));
            }
        }
        out
    }
}

/// A venue whose events are ordered by `key`.
fn keyed(key: OrderingKey) -> Venue {
    let mut keyed = config(Bracket::Pessimistic, VenueFeeSign::PositiveIsCost, fees());
    keyed.exec.order.ordering_key = key;
    Venue::with(keyed)
}

#[test]
fn answers_carry_the_ordering_key_the_stood_in_venue_declares() {
    let sent = T0 + MS;
    let acted = sent + 5 * MS;
    let traded = T0 + 20 * MS;
    let at = |mono: u64| VenueMeta {
        exch_ts: Some(ExchNs(WALL0 + mono as i64)),
        exch_ts_kind: ExchTsKind::MatchingEngine,
        venue_seq: None,
    };
    let seq = |n: u64| VenueMeta {
        exch_ts: None,
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: Some(n),
    };
    for key in [
        OrderingKey::VenueSeq,
        OrderingKey::VenueTs,
        OrderingKey::BlockTime,
        OrderingKey::None,
    ] {
        let mut v = keyed(key);
        v.snapshot(T0, &[(199, 1)], &[(201, 5)]);
        // Placed through the codec, never refused, and answered when the venue acts.
        v.send(limit(cid(), Side::Buy, 199, 2), 1, sent);
        v.tick(acted);
        // One lot ahead, then a trade of two fills one of ours as the maker.
        v.trade(traded, Aggressor::Seller, 199, 2);
        let got = v.metas();
        let kinds: Vec<_> = got
            .iter()
            .map(|(_, _, ev)| match ev {
                ExecEvent::Outcome { .. } => "outcome",
                ExecEvent::Order(_) => "order",
                ExecEvent::Fill(_) => "fill",
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["outcome", "order", "fill", "order"], "{key:?}");
        let metas: Vec<_> = got.iter().map(|(_, meta, _)| *meta).collect();
        // A venue sequence for a sequenced venue; the instant the venue acted, on the
        // command's answers and on the trade's, as its timestamp or its block time; and
        // nothing for a venue that orders its events by nothing.
        let expected = match key {
            OrderingKey::VenueSeq => [seq(0), seq(1), seq(2), seq(3)],
            OrderingKey::VenueTs | OrderingKey::BlockTime => {
                [at(acted), at(acted), at(traded), at(traded)]
            }
            OrderingKey::None => [VenueMeta::NONE; 4],
        };
        assert_eq!(metas, expected, "{key:?}");
    }
}

#[test]
fn the_codec_refuses_an_answer_without_the_time_its_venue_orders_by() {
    for key in [OrderingKey::VenueTs, OrderingKey::BlockTime] {
        let mut v = keyed(key);
        for frame in ["done|seq=1|rpc=1", "done|seq=1|ts=x|rpc=1"] {
            assert_eq!(
                v.decode(frame.as_bytes()),
                Err(DecodeError::Malformed("ts")),
                "{key:?} {frame}"
            );
        }
        let got = v.decode(b"done|seq=1|ts=7|rpc=1").unwrap();
        assert_eq!(got[0].0.exch_ts, Some(ExchNs(7)));
    }
    // A venue ordered by sequence, or by nothing, needs no time.
    for key in [OrderingKey::VenueSeq, OrderingKey::None] {
        assert!(keyed(key).decode(b"done|seq=1|rpc=1").is_ok());
    }
    // Realized values that cannot be read are refused, whatever the venue declares.
    let mut v = keyed(OrderingKey::VenueSeq);
    let fill = "fill|seq=1|fid=F1|cid=c|vid=S1|inst=1|side=S|px=1|qty=1|cum=1|liq=M|fee=0";
    for (extra, what) in [("pnl=x", "pnl"), ("fund=x", "fund")] {
        let frame = format!("{fill}|{extra}|asset=USDC");
        assert_eq!(
            v.decode(frame.as_bytes()),
            Err(DecodeError::Malformed(what)),
            "{frame}"
        );
    }
}

/// The notional of `qty` lots at `px` on the trading instrument, in nanos of USDC.
fn notional(px: i64, qty: i64) -> i128 {
    let spec = spec(INST, "SIM-PERP");
    spec.notional(Ticks(px), lots(qty)).unwrap().nanos
}

/// A venue whose fills carry realized P&L where `pnl` and realized funding where `funding`.
fn realizing(pnl: bool, funding: bool) -> Venue {
    let mut realizing = config(Bracket::Pessimistic, VenueFeeSign::PositiveIsCost, fees());
    realizing.exec.fills.realized_pnl = pnl;
    realizing.exec.fills.realized_funding = funding;
    Venue::with(realizing)
}

fn ioc(side: Side, px: i64, qty: i64) -> VenueCommand {
    let kind = OrderKind::Limit { px: Ticks(px) };
    place(cid(), side, kind, qty, TifTag::Ioc, false)
}

/// Each fill since the last call.
fn fills(v: &mut Venue) -> Vec<fbc_core::FillEvent> {
    let got = v.answers().into_iter().map(|(_, ev)| ev);
    let fill = |ev| match ev {
        ExecEvent::Fill(f) => Some(f),
        _ => None,
    };
    got.filter_map(fill).collect()
}

#[test]
fn fills_carry_realized_pnl_and_funding_where_the_stood_in_venue_declares_them() {
    let usd = |nanos| Some(fbc_core::Money::new(nanos, usdc()));
    for (pnl, funding) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut v = realizing(pnl, funding);
        v.snapshot(T0, &[(199, 5), (198, 5)], &[(201, 3), (202, 5)]);
        // Two lots bought at 201: an opening fill realizes nothing.
        v.send(ioc(Side::Buy, 201, 2), 1, T0);
        v.tick(T0 + 5 * MS);
        let opened = fills(&mut v);
        // Three sold at 199: two close the long at a loss of 2 ticks a lot, and one opens a
        // short, at 199.
        v.send(ioc(Side::Sell, 199, 3), 2, T0 + 10 * MS);
        v.tick(T0 + 15 * MS);
        let flipped = fills(&mut v);
        // A bid resting at 198 behind five lots, filled for one as the maker by a trade of
        // six, closes the short a tick lower: a gain.
        v.send(limit(cid(), Side::Buy, 198, 1), 3, T0 + 20 * MS);
        v.tick(T0 + 25 * MS);
        v.answers();
        v.trade(T0 + 30 * MS, Aggressor::Seller, 198, 6);
        let closed = fills(&mut v);
        let got: Vec<_> = [opened, flipped, closed]
            .concat()
            .into_iter()
            .map(|f| (f.liquidity, f.realized_pnl, f.realized_funding))
            .collect();
        let say = |gain: i128| pnl.then(|| usd(gain)).flatten();
        // The engine accrues no funding, so a fill realizes none: zero where declared.
        let paid = funding.then(|| usd(0)).flatten();
        assert_eq!(
            got,
            [
                (Liquidity3::Taker, say(0), paid),
                (
                    Liquidity3::Taker,
                    say(notional(199, 2) - notional(201, 2)),
                    paid
                ),
                (
                    Liquidity3::Maker,
                    say(notional(199, 1) - notional(198, 1)),
                    paid
                ),
            ],
            "pnl {pnl}, funding {funding}"
        );
        if pnl {
            assert_eq!(got[1].1, usd(-1_000_000_000), "a loss of 1 USDC");
            assert_eq!(got[2].1, usd(250_000_000), "a gain of 0.25 USDC");
        }
    }
}

#[test]
fn a_position_whose_cost_overflows_reports_no_realized_pnl_until_it_is_flat() {
    // A lot so large that two fills of two lots' notional pass an i128 of nanos together.
    let mut huge = config(Bracket::Pessimistic, VenueFeeSign::PositiveIsCost, fees());
    huge.exec.fills.realized_pnl = true;
    let mut table = SpecTable::new();
    let mut big = spec(INST, "SIM-PERP");
    big.multiplier = Decimal::from_i128_with_scale(10_i128.pow(27), 0);
    let size = |px| big.notional(Ticks(px), lots(2)).unwrap().nanos;
    let (bought, sold) = (size(201), size(199));
    assert!(bought.checked_add(bought).is_none());
    table.insert(big.clone());
    huge.specs = table;
    let mut v = Venue::with(huge);
    v.snapshot(T0, &[(199, 50)], &[(201, 50)]);
    let mut realized = Vec::new();
    for (n, (side, px)) in [
        (Side::Buy, 201),
        (Side::Buy, 201),
        (Side::Sell, 199),
        (Side::Sell, 199),
        (Side::Buy, 201),
        (Side::Sell, 199),
    ]
    .into_iter()
    .enumerate()
    {
        let at = T0 + 10 * MS * n as u64;
        v.send(ioc(side, px, 2), n as u64, at);
        v.tick(at + 5 * MS);
        let got = fills(&mut v);
        assert_eq!(got.len(), 1, "fill {n}");
        realized.push(got[0].realized_pnl.as_ref().map(|m| m.nanos));
    }
    // The first opens; the second opens too, but the position's cost no longer fits, so the
    // two closing fills cannot say what they realized. Flat again, the next round trip can.
    assert_eq!(
        realized,
        [Some(0), Some(0), None, None, Some(0), Some(sold - bought)]
    );
}

#[test]
fn a_derived_fills_venue_reports_its_fills_only_as_order_updates() {
    let mut derived = config(Bracket::Middle, VenueFeeSign::PositiveIsCost, fees());
    derived.exec.fills.source = FillSource::DerivedFromOrderStatus;
    let mut v = Venue::with(derived);
    v.snapshot(T0, &[(199, 5)], &[(201, 3), (202, 2), (203, 5)]);
    // Seven bought up to 202: three at 201 and two at 202 as the taker, two rest at 202.
    let buy = place(
        cid(),
        Side::Buy,
        OrderKind::Limit { px: Ticks(202) },
        7,
        TifTag::Gtc,
        false,
    );
    v.send(buy, 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.answers();
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)));
    let states: Vec<_> = got[1..].iter().map(|(_, ev)| state_of(ev)).collect();
    assert_eq!(
        states,
        [
            Some((VenueOrderState::Open, 3)),
            Some((VenueOrderState::Open, 5))
        ]
    );
    // A trade fills one of the resting two as the maker: its order update carries it.
    v.trade(T0 + 6 * MS, Aggressor::Seller, 202, 1);
    let got = v.answers();
    let states: Vec<_> = got.iter().map(|(_, ev)| state_of(ev)).collect();
    assert_eq!(states, [Some((VenueOrderState::Open, 6))]);
    // A market order filled whole at one level: one update, its last.
    let market = place(cid(), Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false);
    v.send(market, 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.answers();
    let states: Vec<_> = got[1..].iter().map(|(_, ev)| state_of(ev)).collect();
    assert_eq!(states, [Some((VenueOrderState::Filled, 1))]);
    // No fill event was ever sent, yet the fills still make the position.
    assert!(v.frames.iter().all(|a| !a.frame.starts_with(b"fill")));
    v.resync(T0 + 20 * MS);
    v.tick(T0 + 30 * MS);
    let got = v.frames();
    assert!(got[0].1.contains(&ExecEvent::ResyncPosition {
        inst: INST,
        qty: SignedLots(7),
        avg_entry: None,
    }));
}

/// A venue whose self-trade prevention covers `scope`, otherwise the default one.
fn stp(bracket: Bracket, scope: StpScope) -> Venue {
    let mut c = rich_config(bracket);
    c.matching.stp_scope = scope;
    Venue::with(c)
}

/// A crossing order of `qty` lots on `side` up to `px`, good till cancelled or as `tif` says.
fn crossing(side: Side, px: i64, qty: i64, tif: TifTag) -> VenueCommand {
    place(
        cid(),
        side,
        OrderKind::Limit { px: Ticks(px) },
        qty,
        tif,
        false,
    )
}

/// The (price, quantity, liquidity) of each fill among `got`, in order.
fn takes(got: &[(MonoNs, ExecEvent)]) -> Vec<(i64, i64, Liquidity3)> {
    let fills = got.iter().filter_map(|(_, ev)| fill_of(ev));
    fills.map(|(px, qty, liq, _)| (px, qty, liq)).collect()
}

/// The (state, cumulative fill) of each order event among `got`, in order.
fn states(got: &[(MonoNs, ExecEvent)]) -> Vec<(VenueOrderState, i64)> {
    got.iter().filter_map(|(_, ev)| state_of(ev)).collect()
}

const SELF_TRADE: VenueOrderState = VenueOrderState::Canceled(CancelReason::SelfTrade);

#[test]
fn a_crossing_order_is_prevented_from_trading_with_our_own_resting_order_as_the_stp_scope_says() {
    // FBC-4qr's done line, first half. One account's orders never meet under an `Account` or
    // `Owner` scope: the venue expires the taker where it would meet our own resting order
    // (Paradex's default, `EXPIRE_TAKER`), after the public size ahead of that order.
    for scope in [StpScope::Account, StpScope::Owner] {
        let mut v = stp(Bracket::Pessimistic, scope);
        v.snapshot(T0, &[(199, 5)], &[(202, 5), (203, 5)]);
        // Our own offer inside the spread, at 201, which the real book never shows.
        let ours = v.rest(limit(cid(), Side::Sell, 201, 2), 1, T0);
        // A buy up to 203 meets it before any public offer: it trades nothing and ends.
        v.send(crossing(Side::Buy, 203, 4, TifTag::Gtc), 2, T0 + 10 * MS);
        v.tick(T0 + 15 * MS);
        let got = v.events();
        assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)), "{got:?}");
        assert_eq!(takes(&got), [], "{scope:?}: {got:?}");
        assert_eq!(states(&got), [(SELF_TRADE, 0)], "{scope:?}");
        // Ours is untouched: still resting, first in its queue, and a trade fills it.
        assert_eq!(v.ahead(&ours), 0);
        v.trade(T0 + 20 * MS, Aggressor::Buyer, 201, 2);
        let got = v.events();
        assert_eq!(takes(&got), [(201, 2, Liquidity3::Maker)]);

        // Our offer behind five public lots at 202: a buy of seven takes those five first, as
        // the venue matches in time priority, then is expired where it would meet ours.
        let ours = v.rest(limit(cid(), Side::Sell, 202, 1), 3, T0 + 30 * MS);
        assert_eq!(v.ahead(&ours), 5);
        v.send(crossing(Side::Buy, 203, 7, TifTag::Gtc), 4, T0 + 40 * MS);
        v.tick(T0 + 45 * MS);
        let got = v.events();
        assert_eq!(takes(&got), [(202, 5, Liquidity3::Taker)], "{got:?}");
        assert_eq!(states(&got), [(SELF_TRADE, 5)]);
        // The five it took were ahead of ours, so ours is first now: a buy of one fills it.
        assert_eq!(v.ahead(&ours), 0);
        v.trade(T0 + 50 * MS, Aggressor::Buyer, 202, 1);
        assert_eq!(takes(&v.events()), [(202, 1, Liquidity3::Maker)]);

        // A post-only bid at our own offer's price would cross it: refused, as the venue does.
        let ours = v.rest(limit(cid(), Side::Sell, 201, 1), 5, T0 + 60 * MS);
        v.send(limit(cid(), Side::Buy, 201, 1), 6, T0 + 70 * MS);
        v.tick(T0 + 75 * MS);
        assert_eq!(
            rejected(&v.events()[0].1),
            Some(RejectKind::PostOnlyWouldCross)
        );
        assert_eq!(v.ahead(&ours), 0);
    }
}

#[test]
fn a_venue_that_prevents_no_self_trade_fills_both_of_our_orders() {
    // With no scope, the crossing order trades with ours: a taker fill for it and a maker fill
    // for ours at our price, each charged, then the public size behind and beyond.
    let mut v = stp(Bracket::Pessimistic, StpScope::None);
    v.snapshot(T0, &[(199, 5)], &[(202, 5), (203, 5)]);
    let ours = v.rest(limit(cid(), Side::Sell, 201, 2), 1, T0);
    v.send(crossing(Side::Buy, 202, 4, TifTag::Ioc), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(
        takes(&got),
        [
            (201, 2, Liquidity3::Taker),
            (202, 2, Liquidity3::Taker),
            (201, 2, Liquidity3::Maker)
        ],
        "{got:?}"
    );
    let maker = got.iter().filter_map(|(_, ev)| match ev {
        ExecEvent::Fill(f) if f.liquidity == Liquidity3::Maker => Some(f.vid().cloned()),
        _ => None,
    });
    assert_eq!(maker.collect::<Vec<_>>(), [Some(ours.clone())]);
    assert_eq!(
        states(&got),
        [(VenueOrderState::Filled, 4), (VenueOrderState::Filled, 2)]
    );
    assert_eq!(v.engine.queue_position(&ours), None);
    // The two fills of ours net out in the position a resync reports.
    v.resync(T0 + 20 * MS);
    v.tick(T0 + 30 * MS);
    let got = v.frames();
    assert!(got[0].1.contains(&ExecEvent::ResyncPosition {
        inst: INST,
        qty: SignedLots(2),
        avg_entry: None,
    }));
}

#[test]
fn a_self_trade_the_fee_book_cannot_charge_is_refused() {
    // The maker side of a self-trade needs a maker rate like any fill: without one the
    // placement is refused and nothing changes.
    let mut book = FeeBook::new();
    let (key, entry) = rate(INST, Liquidity::Taker, TAKER_BPS, FeeSource::ConfigOverride);
    book.insert(key, entry);
    let mut c = config(Bracket::Pessimistic, VenueFeeSign::PositiveIsRebate, book);
    c.matching.stp_scope = StpScope::None;
    let mut v = Venue::with(c);
    v.snapshot(T0, &[(199, 5)], &[(202, 5)]);
    let ours = v.rest(limit(cid(), Side::Sell, 201, 2), 1, T0);
    v.send(crossing(Side::Buy, 202, 1, TifTag::Ioc), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(refusal(&got[0].1), (RejectKind::Other, "no_fee".to_owned()));
    assert_eq!(got.len(), 1);
    assert_eq!(v.ahead(&ours), 0);
    assert_eq!(v.engine.queue_position(&ours).unwrap().remaining, lots(2));
}

#[test]
fn a_fill_or_kill_order_our_own_order_stops_takes_nothing() {
    // Expired at our own order before it could fill whole, it fills nothing.
    let mut v = stp(Bracket::Pessimistic, StpScope::Account);
    v.snapshot(T0, &[(199, 5)], &[(201, 5), (203, 5)]);
    let ours = v.rest(limit(cid(), Side::Sell, 202, 2), 1, T0);
    v.send(crossing(Side::Buy, 203, 8, TifTag::Fok), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(takes(&got), []);
    assert_eq!(states(&got), [(SELF_TRADE, 0)]);
    // Nothing was taken: the next buy still finds all five at 201.
    v.send(crossing(Side::Buy, 201, 5, TifTag::Ioc), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    assert_eq!(takes(&v.events()), [(201, 5, Liquidity3::Taker)]);
    assert_eq!(v.ahead(&ours), 0);
}

#[test]
fn a_second_crossing_order_before_the_next_book_update_finds_only_what_the_first_left() {
    // FBC-4qr's done line, second half: what a crossing order takes stays taken from each
    // displayed level until the next book event at that level replaces it.
    let mut v = stp(Bracket::Pessimistic, StpScope::Account);
    v.snapshot(T0, &[(199, 5)], &[(201, 3), (202, 2), (203, 5)]);
    v.send(crossing(Side::Buy, 202, 4, TifTag::Ioc), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.events();
    let taken = [(201, 3, Liquidity3::Taker), (202, 1, Liquidity3::Taker)];
    assert_eq!(takes(&got), taken);
    // The second finds 201 empty and one lot at 202, then goes on to 203.
    v.send(crossing(Side::Buy, 203, 4, TifTag::Ioc), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    let taken = [(202, 1, Liquidity3::Taker), (203, 3, Liquidity3::Taker)];
    assert_eq!(takes(&got), taken, "{got:?}");
    // A post-only bid at 201 no longer crosses: the level is empty until the book says so.
    let bid = v.rest(limit(cid(), Side::Buy, 201, 1), 3, T0 + 20 * MS);
    v.send(cancel(OrderRef::Venue(bid)), 4, T0 + 30 * MS);
    v.tick(T0 + 35 * MS);
    v.events();
    // An offer resting at 203 queues behind the two lots left there, not the five shown.
    let offer = v.rest(limit(cid(), Side::Sell, 203, 1), 5, T0 + 40 * MS);
    assert_eq!(v.ahead(&offer), 2);
    // The book's next event at 201, though it repeats the size, replaces what was taken: a
    // buy finds the three lots again. 202 is still empty, 203 still has two before ours.
    v.level(T0 + 50 * MS, BookSide::Ask, 201, 3);
    v.send(crossing(Side::Buy, 203, 6, TifTag::Ioc), 6, T0 + 60 * MS);
    v.tick(T0 + 65 * MS);
    let got = v.events();
    let taken = [(201, 3, Liquidity3::Taker), (203, 2, Liquidity3::Taker)];
    assert_eq!(takes(&got), taken, "{got:?}");
    assert_eq!(states(&got), [(SELF_TRADE, 5)]);
    // A replacement snapshot restates every level, so nothing taken survives it, even at a
    // level it leaves out that a later delta shows again.
    v.snapshot(T0 + 70 * MS, &[(199, 5)], &[(201, 3), (203, 5)]);
    v.level(T0 + 71 * MS, BookSide::Ask, 202, 2);
    v.send(crossing(Side::Buy, 202, 5, TifTag::Ioc), 7, T0 + 80 * MS);
    v.tick(T0 + 85 * MS);
    let taken = [(201, 3, Liquidity3::Taker), (202, 2, Liquidity3::Taker)];
    assert_eq!(takes(&v.events()), taken);
}

#[test]
fn two_marketable_items_of_one_batch_never_take_the_same_lots() {
    // FBC-nv2's batch (Codex r4186693194): the items are placed in turn, so the second finds
    // only what the first left, and meets a resting item of the same batch as our own order.
    let mut v = stp(Bracket::Pessimistic, StpScope::Account);
    v.snapshot(T0, &[(199, 5)], &[(201, 3), (202, 5)]);
    let items = vec![
        new_order(crossing(Side::Buy, 201, 2, TifTag::Ioc)),
        new_order(crossing(Side::Buy, 201, 2, TifTag::Ioc)),
        new_order(limit(cid(), Side::Buy, 200, 1)),
        new_order(crossing(Side::Sell, 199, 3, TifTag::Ioc)),
    ];
    v.send(VenueCommand::PlaceBatch(items), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.events();
    assert_eq!(
        takes(&got),
        [(201, 2, Liquidity3::Taker), (201, 1, Liquidity3::Taker)],
        "{got:?}"
    );
    assert_eq!(
        states(&got),
        [
            (VenueOrderState::Filled, 2),
            (VenueOrderState::Canceled(CancelReason::Unfilled), 1),
            (VenueOrderState::Open, 0),
            (SELF_TRADE, 0)
        ]
    );
}

#[test]
fn an_amend_that_would_meet_our_own_order_is_expired_after_its_amended_event() {
    // An amend matched again as a new order (decision 0046) meets our own orders as a
    // placement does: amended, then expired where it would trade with ours.
    let mut c = rich_config(Bracket::Pessimistic);
    c.matching.stp_scope = StpScope::Account;
    let mut v = Venue::with(c);
    v.snapshot(T0, &[(199, 5)], &[(203, 5)]);
    let ours = v.rest(limit(cid(), Side::Sell, 201, 1), 1, T0);
    let bid = cid();
    let resting = v.rest(limit(bid, Side::Buy, 199, 2), 2, T0 + 10 * MS);
    let mut to = amend(OrderRef::Venue(resting), Side::Buy, 202, 2, 0);
    to.post_only = false;
    v.send(VenueCommand::Amend(to), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    let got = v.events();
    assert_eq!(outcome_of(&got[0].1), Some((3, ACCEPTED)), "{got:?}");
    assert_eq!(
        states(&got),
        [
            (VenueOrderState::Amended { new_vid: None }, 0),
            (SELF_TRADE, 0)
        ],
        "{got:?}"
    );
    assert_eq!(v.ahead(&ours), 0);
}

#[test]
fn our_order_a_self_trade_fills_in_part_rests_with_the_rest() {
    // With no scope, a crossing order smaller than ours fills it in part; the rest keeps its
    // place, first in its queue, and the next trade at its price fills it.
    let mut v = stp(Bracket::Pessimistic, StpScope::None);
    v.snapshot(T0, &[(199, 5)], &[(202, 5)]);
    let ours = v.rest(limit(cid(), Side::Sell, 201, 3), 1, T0);
    v.send(crossing(Side::Buy, 201, 2, TifTag::Ioc), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(
        takes(&got),
        [(201, 2, Liquidity3::Taker), (201, 2, Liquidity3::Maker)]
    );
    assert_eq!(
        states(&got),
        [(VenueOrderState::Filled, 2), (VenueOrderState::Open, 2)]
    );
    let pos = v.engine.queue_position(&ours).unwrap();
    assert_eq!((pos.remaining, pos.ahead), (lots(1), lots(0)));
    v.trade(T0 + 20 * MS, Aggressor::Buyer, 201, 1);
    let got = v.events();
    assert_eq!(takes(&got), [(201, 1, Liquidity3::Maker)]);
    assert_eq!(states(&got), [(VenueOrderState::Filled, 3)]);
}

#[test]
fn a_crossing_order_meets_our_orders_at_one_price_in_their_arrival_order() {
    // Two of ours at 201, both behind its one public lot. The venue matches in time priority:
    // a buy of three takes that lot, then trades with the earlier of ours, then the later.
    let mut v = stp(Bracket::Pessimistic, StpScope::None);
    v.snapshot(T0, &[(199, 5)], &[(201, 1), (202, 5)]);
    let first = v.rest(limit(cid(), Side::Sell, 201, 1), 1, T0);
    let second = v.rest(limit(cid(), Side::Sell, 201, 2), 2, T0 + 10 * MS);
    assert_eq!((v.ahead(&first), v.ahead(&second)), (1, 1));
    v.send(crossing(Side::Buy, 201, 3, TifTag::Ioc), 3, T0 + 20 * MS);
    v.tick(T0 + 25 * MS);
    let got = v.events();
    assert_eq!(
        takes(&got),
        [
            (201, 3, Liquidity3::Taker),
            (201, 1, Liquidity3::Maker),
            (201, 1, Liquidity3::Maker)
        ],
        "{got:?}"
    );
    assert_eq!(filled(&got)[1..], [first.clone(), second.clone()]);
    // The second rests with one lot, nothing ahead of it.
    let pos = v.engine.queue_position(&second).unwrap();
    assert_eq!((pos.remaining, pos.ahead), (lots(1), lots(0)));
    assert_eq!(v.engine.queue_position(&first), None);
}

// FBC-zr1: a venue that acknowledges in two phases (decision 0099).

/// The stood-in venue's risk window: how long after its provisional acceptance a placement
/// can still be refused.
const WINDOW: u64 = 50 * MS;

const PROVISIONAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Provisional,
};

/// `config` standing in for a venue that acknowledges in two phases, with a window of
/// [`WINDOW`].
fn two_phased(mut config: SimConfig) -> SimConfig {
    config.exec.order.ack = AckModel::TwoPhase {
        risk_reject_window: Duration::from_nanos(WINDOW),
    };
    config
}

fn two_phase() -> Venue {
    Venue::with(two_phased(config(
        Bracket::Pessimistic,
        VenueFeeSign::PositiveIsCost,
        fees(),
    )))
}

/// The rich venue (batches, cancel-all, queries) acknowledging in two phases.
fn two_phase_rich() -> Venue {
    Venue::with(two_phased(rich_config(Bracket::Pessimistic)))
}

/// What a decoded event says of a placement's outcome: its rpc, item index, client and venue
/// ids and outcome.
fn placement_of(
    ev: &ExecEvent,
) -> (
    u64,
    u16,
    Option<ClientOrderId>,
    Option<VenueOrderId>,
    SubmitOutcome,
) {
    let ExecEvent::Outcome {
        rpc,
        item: Some(item),
        outcome,
    } = ev
    else {
        panic!("{ev:?}")
    };
    (rpc.0, item.idx, item.cid, item.vid.clone(), outcome.clone())
}

/// What a decoded asynchronous reject says: the order it names, its operation, and its kind
/// and venue code.
fn async_reject_of(ev: &ExecEvent) -> (OrderRef, OpKind, RejectKind, Option<String>) {
    let ExecEvent::AsyncReject { target, op, reject } = ev else {
        panic!("{ev:?}")
    };
    let code = reject.venue_code.as_deref().map(str::to_owned);
    (target.clone(), *op, reject.kind, code)
}

fn rejected_state(kind: RejectKind) -> VenueOrderState {
    VenueOrderState::Rejected(fbc_core::TerminalReject::new(kind).unwrap())
}

#[test]
fn a_two_phase_placement_is_accepted_provisionally_after_the_latency_then_final_after_its_window() {
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    let sent = T0 + MS;
    v.send(limit(order, Side::Buy, 199, 2), 1, sent);
    v.tick(sent + 4 * MS);
    assert!(v.events().is_empty());
    // Provisionally accepted when it reaches the venue, and resting at once.
    let acted = sent + 5 * MS;
    v.tick(acted);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    let answered = MonoNs(acted) + TO_CLIENT;
    assert!(got.iter().all(|(at, _)| *at == answered));
    let (rpc, idx, got_cid, vid, outcome) = placement_of(&got[0].1);
    assert_eq!(
        (rpc, idx, got_cid, &outcome),
        (1, 0, Some(order), &PROVISIONAL)
    );
    let vid = vid.unwrap();
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Open, 0)));
    // It queues and fills inside the window as any resting order does.
    v.trade(acted + 10 * MS, Aggressor::Seller, 199, 7);
    let got = v.events();
    assert_eq!(fill_of(&got[0].1).map(|f| f.1), Some(2), "{got:?}");
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Filled, 2)));
    // Final once the window has passed since it was accepted, and not before.
    v.tick(acted + WINDOW - 1);
    assert!(v.events().is_empty());
    v.tick(acted + WINDOW);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].0, MonoNs(acted + WINDOW) + TO_CLIENT);
    assert_eq!(
        placement_of(&got[0].1),
        (1, 0, Some(order), Some(vid), ACCEPTED)
    );
    // Nothing more, however long the venue runs.
    v.tick(acted + 100 * WINDOW);
    assert!(v.events().is_empty());
}

#[test]
fn a_risk_reject_configured_inside_the_window_ends_the_order_rejected() {
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    let after = Duration::from_millis(20);
    v.engine
        .risk_reject(order, after, RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 199, 2), 1, T0);
    let acted = T0 + 5 * MS;
    v.tick(acted);
    // Provisionally accepted, and held for the risk check: no order event, nothing resting.
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    let (rpc, idx, got_cid, vid, outcome) = placement_of(&got[0].1);
    assert_eq!(
        (rpc, idx, got_cid, &outcome),
        (1, 0, Some(order), &PROVISIONAL)
    );
    let vid = vid.unwrap();
    assert_eq!(v.engine.queue_position(&vid), None);
    // A trade that would fill it, had it rested, fills nothing.
    v.trade(acted + 5 * MS, Aggressor::Seller, 199, 10);
    assert!(v.events().is_empty());
    v.tick(acted + 20 * MS - 1);
    assert!(v.events().is_empty());
    // Refused at its configured instant: the asynchronous reject of the placement, then the
    // order ended rejected.
    v.tick(acted + 20 * MS);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!(
        got.iter()
            .all(|(at, _)| *at == MonoNs(acted + 20 * MS) + TO_CLIENT)
    );
    assert_eq!(
        async_reject_of(&got[0].1),
        (
            OrderRef::Both(order, vid.clone()),
            OpKind::Place,
            RejectKind::Margin,
            Some("margin".to_owned())
        )
    );
    let o = order_of(&got[1].1);
    assert_eq!(
        (o.cid, o.vid.as_ref(), o.state.clone(), o.cum_filled),
        (
            Some(CidMatch::Ours(order)),
            Some(&vid),
            rejected_state(RejectKind::Margin),
            lots(0)
        )
    );
    // No final acceptance follows, and the venue knows it ended rejected.
    v.tick(acted + 2 * WINDOW);
    assert!(v.events().is_empty());
    v.send(cancel(OrderRef::Client(order)), 2, acted + 2 * WINDOW);
    v.tick(acted + 2 * WINDOW + 5 * MS);
    let got = v.events();
    assert_eq!(
        rejected(&got[0].1),
        Some(RejectKind::AlreadyTerminal(TerminalHint::Rejected))
    );
}

#[test]
fn each_risk_refusal_is_reported_as_its_reject_kind() {
    let kinds = [
        (
            RiskRefusal::PostOnlyWouldCross,
            RejectKind::PostOnlyWouldCross,
            "post_only",
        ),
        (
            RiskRefusal::MinNotional,
            RejectKind::MinNotional,
            "min_notional",
        ),
        (RiskRefusal::Margin, RejectKind::Margin, "margin"),
        (RiskRefusal::Other, RejectKind::Other, "risk"),
    ];
    for (refusal, kind, code) in kinds {
        let mut v = two_phase();
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        let order = cid();
        // A market order too: refused at once, as the window opens.
        v.engine
            .risk_reject(order, Duration::ZERO, refusal)
            .unwrap();
        let market = place(order, Side::Buy, OrderKind::Market, 1, TifTag::Ioc, false);
        v.send(market, 1, T0);
        v.tick(T0 + 5 * MS);
        let got = v.events();
        assert_eq!(got.len(), 3, "{got:?}");
        assert_eq!(outcome_of(&got[0].1), Some((1, PROVISIONAL)));
        let (_, op, got_kind, got_code) = async_reject_of(&got[1].1);
        assert_eq!(
            (op, got_kind, got_code.as_deref()),
            (OpKind::Place, kind, Some(code))
        );
        let o = order_of(&got[2].1);
        assert_eq!((o.state.clone(), o.px), (rejected_state(kind), None));
    }
}

#[test]
fn a_single_phase_venue_answers_a_placement_final_as_before_and_takes_no_risk_reject() {
    let mut v = Venue::new(Bracket::Pessimistic);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    assert_eq!(
        v.engine
            .risk_reject(order, Duration::ZERO, RiskRefusal::Margin),
        Err(SimError::OutsideRiskWindow)
    );
    v.send(limit(order, Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    let (rpc, idx, got_cid, _, outcome) = placement_of(&got[0].1);
    assert_eq!((rpc, idx, got_cid, outcome), (1, 0, Some(order), ACCEPTED));
    assert_eq!(state_of(&got[1].1), Some((VenueOrderState::Open, 0)));
    v.tick(T0 + 100 * WINDOW);
    assert!(v.events().is_empty());
}

#[test]
fn a_risk_reject_is_taken_only_inside_the_window_and_for_an_id_the_venue_can_spell() {
    let mut v = two_phase();
    let window = Duration::from_nanos(WINDOW);
    let past = window + Duration::from_nanos(1);
    assert_eq!(
        v.engine.risk_reject(cid(), past, RiskRefusal::Other),
        Err(SimError::OutsideRiskWindow)
    );
    assert_eq!(
        v.engine.risk_reject(cid(), window, RiskRefusal::Other),
        Ok(())
    );
    // A client id the stood-in venue's format cannot carry names no order it could hold.
    let mut narrow = two_phased(config(
        Bracket::Pessimistic,
        VenueFeeSign::PositiveIsCost,
        fees(),
    ));
    narrow.exec.order.client_id = ClientIdFormat::Numeric { max_digits: 1 };
    let mut engine = SimEngine::new(&narrow);
    assert_eq!(
        engine.risk_reject(cid(), window, RiskRefusal::Other),
        Err(SimError::ClientId)
    );
    for err in [SimError::OutsideRiskWindow, SimError::ClientId] {
        assert!(!err.to_string().is_empty());
    }
}

#[test]
fn a_cancel_during_the_risk_check_withdraws_the_placement() {
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    v.engine
        .risk_reject(order, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.events().len(), 1);
    v.send(cancel(OrderRef::Client(order)), 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.events();
    assert_eq!(outcome_of(&got[0].1), Some((2, ACCEPTED)), "{got:?}");
    assert_eq!(
        state_of(&got[1].1),
        Some((VenueOrderState::Canceled(CancelReason::Requested), 0))
    );
    assert_eq!(order_of(&got[1].1).px, Some(Ticks(199)));
    // Withdrawn: neither its refusal nor a final acceptance follows.
    v.tick(T0 + 5 * MS + 2 * WINDOW);
    assert!(v.events().is_empty());
}

#[test]
fn a_two_phase_batch_is_answered_provisionally_per_item_then_each_item_settles() {
    let mut v = two_phase_rich();
    v.snapshot(T0, &[(199, 5), (198, 5)], &[(201, 5)]);
    let (rests, refused, crosses) = (cid(), cid(), cid());
    v.engine
        .risk_reject(refused, Duration::from_millis(20), RiskRefusal::MinNotional)
        .unwrap();
    let batch = VenueCommand::PlaceBatch(vec![
        new_order(limit(rests, Side::Buy, 199, 1)),
        new_order(limit(refused, Side::Buy, 198, 1)),
        new_order(limit(crosses, Side::Buy, 201, 1)),
    ]);
    v.send(batch, 1, T0);
    let acted = T0 + 5 * MS;
    v.tick(acted);
    let frames = v.frames();
    let items: Vec<_> = frames[0].1.iter().map(placement_of).collect();
    assert_eq!(items.len(), 3, "{frames:?}");
    assert_eq!(
        (items[0].1, items[0].2, &items[0].4),
        (0, Some(rests), &PROVISIONAL)
    );
    assert_eq!(
        (items[1].1, items[1].2, &items[1].4),
        (1, Some(refused), &PROVISIONAL)
    );
    // A post-only order that would cross is refused at once, as on a single-phase venue.
    assert_eq!(items[2].1, 2);
    assert_eq!(refusal(&frames[0].1[2]).0, RejectKind::PostOnlyWouldCross);
    // Only the order that passed rests.
    let rest: Vec<_> = frames[1..].iter().flat_map(|f| f.1.clone()).collect();
    assert_eq!(rest.len(), 1, "{rest:?}");
    assert_eq!(state_of(&rest[0]), Some((VenueOrderState::Open, 0)));
    v.tick(acted + 20 * MS);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    let (target, ..) = async_reject_of(&got[0].1);
    assert_eq!(target, OrderRef::Both(refused, items[1].3.clone().unwrap()));
    assert_eq!(
        state_of(&got[1].1),
        Some((rejected_state(RejectKind::MinNotional), 0))
    );
    v.tick(acted + WINDOW);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        placement_of(&got[0].1),
        (1, 0, Some(rests), items[0].3.clone(), ACCEPTED)
    );
}

#[test]
fn an_order_held_for_its_risk_check_is_queried_resynced_and_cancelled_as_one_the_venue_holds() {
    let mut v = two_phase_rich();
    v.snapshot(T0, &[(199, 5), (198, 5)], &[(201, 5)]);
    let order = cid();
    v.engine
        .risk_reject(order, Duration::from_millis(40), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 198, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    let (_, _, _, vid, _) = placement_of(&v.events()[0].1);
    let vid = vid.unwrap();
    // A query finds it open, as placed.
    let query = VenueCommand::Query(QueryOrder {
        target: OrderRef::Venue(vid.clone()),
        inst: INST,
        placement_nonce: None,
    });
    v.send(query, 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.events();
    let ExecEvent::QueryResult(answer) = &got[0].1 else {
        panic!("{got:?}")
    };
    let found = answer.found().unwrap();
    assert_eq!(
        (&found.vid, found.state.clone(), found.px, found.qty),
        (&vid, VenueOrderState::Open, Some(Ticks(198)), lots(2))
    );
    // A resync lists it among the orders the venue holds.
    v.resync(T0 + 12 * MS);
    v.tick(T0 + 17 * MS);
    let got = v.events();
    let listed: Vec<_> = got
        .iter()
        .filter_map(|(_, ev)| resync_order_of(ev))
        .collect();
    assert_eq!(listed, [(vid.clone(), Side::Buy, 198, 2, 0)], "{got:?}");
    // An instrument cancel-all ends it, and its refusal never follows.
    let all = VenueCommand::CancelAll(CancelScope::Instrument(INST));
    v.send(all, 3, T0 + 18 * MS);
    v.tick(T0 + 23 * MS);
    let got = v.events();
    assert_eq!(
        states(&got),
        [(VenueOrderState::Canceled(CancelReason::Requested), 0)],
        "{got:?}"
    );
    v.tick(T0 + 5 * MS + 2 * WINDOW);
    assert!(v.events().is_empty());
}

#[test]
fn a_close_cancels_a_protected_order_held_for_its_risk_check() {
    let mut config = two_phased(config(
        Bracket::Pessimistic,
        VenueFeeSign::PositiveIsCost,
        fees(),
    ));
    config.exec.order.cancel_on_disconnect = CancelOnDisconnect::PerConnection {
        rearm_on_reconnect: true,
        covers_open_orders: false,
        offers_disarm: true,
    };
    let mut v = Venue::with(config);
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    v.protect(ARM, 1, T0);
    let order = cid();
    v.engine
        .risk_reject(order, Duration::from_millis(40), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 199, 2), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    assert_eq!(v.events().len(), 1);
    v.close(T0 + 20 * MS);
    let got = v.events();
    assert_eq!(
        states(&got),
        [(VenueOrderState::Canceled(CancelReason::Venue), 0)],
        "{got:?}"
    );
    v.open(T0 + 21 * MS);
    v.tick(T0 + 15 * MS + 2 * WINDOW);
    assert!(v.events().is_empty());
}

#[test]
fn a_second_phase_answered_after_a_reconnect_settles_nothing_but_the_order() {
    // The venue settles a placement whether or not its connection lasts, and the host delivers
    // the answer on the next connection (0097); the codec awaits no placement across a
    // reconnect, as Paradex's drops every placement it holds (0092), so only the order's own
    // state is reported.
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5), (198, 5)], &[(201, 5)]);
    let (passes, refused) = (cid(), cid());
    v.engine
        .risk_reject(refused, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(passes, Side::Buy, 199, 1), 1, T0);
    v.send(limit(refused, Side::Buy, 198, 1), 2, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.events().len(), 3);
    v.close(T0 + 10 * MS);
    v.open(T0 + 11 * MS);
    v.tick(T0 + 5 * MS + WINDOW);
    let frames = v.frames();
    assert_eq!(frames.len(), 2, "{frames:?}");
    // The refused order's frame: its order event alone.
    assert_eq!(frames[0].1.len(), 1, "{frames:?}");
    assert_eq!(
        state_of(&frames[0].1[0]),
        Some((rejected_state(RejectKind::Margin), 0))
    );
    // The passed placement's final acceptance: nothing.
    assert!(frames[1].1.is_empty(), "{frames:?}");
}

#[test]
fn a_two_phase_venues_amend_is_answered_provisionally_and_settled_by_its_amended_event() {
    // FBC-2zxk: a two-phase venue's amend is sent, answered provisionally (as Paradex's
    // order.modify reply is), and settled by the amended order's event that follows it at the
    // same instant, with no second phase of its own.
    let mut v = two_phase_rich();
    v.snapshot(T0, &[(199, 5), (198, 4)], &[(201, 5)]);
    let order = cid();
    let vid = v.rest(limit(order, Side::Buy, 199, 2), 1, T0);
    let change = VenueCommand::Amend(amend(
        OrderRef::Both(order, vid.clone()),
        Side::Buy,
        198,
        3,
        0,
    ));
    v.send(change, 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    let due = MonoNs(T0 + 15 * MS) + TO_CLIENT;
    assert!(got.iter().all(|(at, _)| *at == due), "{got:?}");
    assert_eq!(
        placement_of(&got[0].1),
        (2, 0, Some(order), Some(vid.clone()), PROVISIONAL)
    );
    let amended = order_of(&got[1].1);
    assert_eq!(
        (amended.state.clone(), amended.vid.as_ref()),
        (VenueOrderState::Amended { new_vid: None }, Some(&vid))
    );
    assert_eq!((amended.px, amended.qty), (Some(Ticks(198)), Some(lots(3))));
    // The codec awaits no second phase of an amend: a final answer naming it reports nothing,
    // so nothing is held for it on the connection.
    let stray = format!("final|seq=99|ts=1|rpc=2|idx=0|cid=x|vid={}", vid.as_str());
    assert!(v.decode(stray.as_bytes()).unwrap().is_empty());
    // The placement's own second phase still comes, once its window has passed.
    v.tick(T0 + 5 * MS + WINDOW);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)));
    // An amend the venue refuses is refused at once, as on a single-phase venue.
    let none = VenueCommand::Amend(amend(OrderRef::Venue(vid.clone()), Side::Sell, 198, 3, 0));
    v.send(none, 3, T0 + 6 * MS + WINDOW);
    v.tick(T0 + 11 * MS + WINDOW);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        rejected(&got[0].1),
        Some(RejectKind::NotAmendable(NotAmendable::Unsupported))
    );
    assert!(v.encode(&cancel(OrderRef::Client(order)), 4, T0).is_ok());
}

#[test]
fn an_amend_of_a_placement_held_for_its_risk_check_is_refused_and_the_check_still_refuses_it() {
    // A held placement never rests (decision 0099), so there is nothing to amend; it is
    // refused as not amendable, never as unknown to the venue, and stays held for its check.
    let mut v = two_phase_rich();
    v.snapshot(T0, &[(199, 5), (198, 4)], &[(201, 5)]);
    let order = cid();
    v.engine
        .risk_reject(order, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    let vid = v.rest(limit(order, Side::Buy, 199, 2), 1, T0);
    let change = VenueCommand::Amend(amend(
        OrderRef::Both(order, vid.clone()),
        Side::Buy,
        198,
        2,
        0,
    ));
    v.send(change, 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        refusal(&got[0].1),
        (
            RejectKind::NotAmendable(NotAmendable::Unsupported),
            "not_amendable".to_owned()
        )
    );
    v.tick(T0 + 25 * MS);
    let got = v.events();
    assert_eq!(got.len(), 2, "{got:?}");
    let (target, op, kind, _) = async_reject_of(&got[0].1);
    assert_eq!(
        (target, op, kind),
        (
            OrderRef::Both(order, vid),
            OpKind::Place,
            RejectKind::Margin
        )
    );
    assert_eq!(
        state_of(&got[1].1),
        Some((rejected_state(RejectKind::Margin), 0))
    );
    let held = order_of(&got[1].1);
    assert_eq!((held.px, held.qty), (Some(Ticks(199)), Some(lots(2))));
}

#[test]
fn the_codec_refuses_second_phase_answers_it_cannot_read() {
    let mut v = two_phase();
    let frames = [
        // An acceptance whose phase is neither.
        "ack|seq=0|ts=1|rpc=1|cid=x|vid=S0|ph=q",
        // A final acceptance without its venue id, or its item.
        "final|seq=0|ts=1|rpc=1|idx=0|cid=x",
        "final|seq=0|ts=1|rpc=1|cid=x|vid=S0",
        // An amend's provisional acceptance without its rpc, client or venue id, or with an
        // item (decision 0102).
        "amended|seq=0|ts=1|cid=x|vid=S0",
        "amended|seq=0|ts=1|rpc=1|vid=S0",
        "amended|seq=0|ts=1|rpc=1|cid=x",
        "amended|seq=0|ts=1|rpc=1|cid=x|vid=S0\nack|cid=x|vid=S0",
        // A risk reject without its order, with another record, or with no refusal it names.
        "risk|seq=0|ts=1|rpc=1|idx=0|code=margin",
        "risk|seq=0|ts=1|rpc=1|idx=0|code=margin\nfill|fid=F0",
        "risk|seq=0|ts=1|rpc=1|idx=0|code=not_found\norder|cid=x|vid=S0|inst=1|side=B|state=rejected_margin|cum=0|px=199|qty=1|po=1|ro=0",
    ];
    for frame in frames {
        assert!(
            matches!(v.decode(frame.as_bytes()), Err(DecodeError::Malformed(_))),
            "{frame}"
        );
    }
}

#[test]
fn a_placement_held_for_a_risk_reject_that_breaks_the_venues_rules_is_refused_at_once() {
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    v.rest(limit(order, Side::Buy, 199, 1), 1, T0);
    // The same client id again, configured to be refused by the risk check: refused at once,
    // final, as any reused client id is, and nothing is held for the check.
    v.engine
        .risk_reject(order, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 198, 1), 2, T0 + 10 * MS);
    v.tick(T0 + 15 * MS);
    let got = v.events();
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(
        refusal(&got[0].1),
        (RejectKind::Other, "duplicate".to_owned())
    );
    v.tick(T0 + 15 * MS + 20 * MS);
    let got = v.events();
    // Only the first placement's final acceptance, due a window after it arrived.
    assert!(got.is_empty(), "{got:?}");
    v.tick(T0 + 5 * MS + WINDOW);
    let got = v.events();
    assert_eq!(outcome_of(&got[0].1), Some((1, ACCEPTED)), "{got:?}");
}

#[test]
fn a_risk_reject_of_an_order_naming_no_client_id_of_ours_names_it_by_its_venue_id() {
    let mut v = two_phase();
    let ack = "ack|seq=0|ts=1|rpc=9|cid=foreign|vid=S7|ph=p";
    let got = v.decode(ack.as_bytes()).unwrap();
    let (rpc, idx, got_cid, _, outcome) = placement_of(&got[0].1);
    assert_eq!((rpc, idx, got_cid, outcome), (9, 0, None, PROVISIONAL));
    let risk = "risk|seq=1|ts=2|rpc=9|idx=0|code=risk\norder|cid=foreign|vid=S7|inst=1|side=B|\
                state=rejected_risk|cum=0|px=199|qty=1|po=1|ro=0";
    let got = v.decode(risk.as_bytes()).unwrap();
    assert_eq!(got.len(), 2, "{got:?}");
    let (target, op, kind, code) = async_reject_of(&got[0].1);
    let OrderRef::Venue(vid) = target else {
        panic!("{target:?}")
    };
    assert_eq!(
        (vid.as_str(), op, kind, code.as_deref()),
        ("S7", OpKind::Place, RejectKind::Other, Some("risk"))
    );
    assert_eq!(order_of(&got[1].1).state, rejected_state(RejectKind::Other));
}

#[test]
fn a_placement_held_for_a_risk_reject_is_refused_at_once_by_every_rule_an_ordinary_one_is() {
    // Codex r4309341209 on PR #165: the venue's matching-time rules refuse it before the risk
    // check would, as they refuse an ordinary placement: a post-only order that would cross, a
    // resting order where the book does not know its level, and a cross no fee rate charges.
    let mut no_fee = FeeBook::new();
    let (key, entry) = rate(INST, Liquidity::Maker, MAKER_BPS, FeeSource::ConfigOverride);
    no_fee.insert(key, entry);
    let base = || {
        two_phased(config(
            Bracket::Pessimistic,
            VenueFeeSign::PositiveIsCost,
            fees(),
        ))
    };
    let uncharged = two_phased(config(
        Bracket::Pessimistic,
        VenueFeeSign::PositiveIsCost,
        no_fee,
    ));
    let cases = [
        (
            base(),
            limit(cid(), Side::Buy, 201, 1),
            RejectKind::PostOnlyWouldCross,
            "post_only",
        ),
        (
            base(),
            limit(cid(), Side::Buy, 150, 1),
            RejectKind::Other,
            "no_book",
        ),
        (
            uncharged,
            ioc(Side::Buy, 201, 1),
            RejectKind::Other,
            "no_fee",
        ),
    ];
    for (config, cmd, kind, code) in cases {
        let mut v = Venue::with(config);
        v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
        let VenueCommand::Place(o) = &cmd else {
            unreachable!()
        };
        v.engine
            .risk_reject(o.cid, Duration::from_millis(20), RiskRefusal::Margin)
            .unwrap();
        v.send(cmd, 1, T0);
        v.tick(T0 + 5 * MS);
        let got = v.events();
        assert_eq!(got.len(), 1, "{code}: {got:?}");
        assert_eq!(refusal(&got[0].1), (kind, code.to_owned()));
        // Nothing was held for the check, so nothing follows.
        v.tick(T0 + 5 * MS + 2 * WINDOW);
        assert!(v.events().is_empty(), "{code}");
    }
}

#[test]
fn a_withdrawn_placement_is_settled_on_the_wire_so_the_codec_awaits_it_no_longer() {
    // Codex r4309341215 on PR #165: a placement withdrawn before its risk check still gets a
    // second-phase frame, at the instant the check would have refused it, which reports
    // nothing; every provisional acceptance the codec awaits is so settled once.
    let mut v = two_phase();
    v.snapshot(T0, &[(199, 5)], &[(201, 5)]);
    let order = cid();
    v.engine
        .risk_reject(order, Duration::from_millis(20), RiskRefusal::Margin)
        .unwrap();
    v.send(limit(order, Side::Buy, 199, 2), 1, T0);
    v.tick(T0 + 5 * MS);
    assert_eq!(v.frames().len(), 1);
    v.send(cancel(OrderRef::Client(order)), 2, T0 + 6 * MS);
    v.tick(T0 + 11 * MS);
    assert_eq!(v.frames().len(), 2);
    v.tick(T0 + 25 * MS);
    let frames = v.frames();
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0].0, MonoNs(T0 + 25 * MS) + TO_CLIENT);
    assert!(frames[0].1.is_empty(), "{frames:?}");
}

// FBC-n35m: a prune or a clear of one side of the book (decision 0124).

fn side_prune(side: BookSide, lo: i64, hi: i64) -> MdEvent {
    MdEvent::SidePrune {
        inst: INST,
        book: BOOK,
        side,
        lo: Ticks(lo),
        hi: Ticks(hi),
    }
}

fn side_clear(side: BookSide) -> MdEvent {
    MdEvent::SideClear {
        inst: INST,
        book: BOOK,
        side,
    }
}

#[test]
fn a_level_a_side_prune_or_clear_removes_moves_no_simulated_order_under_any_bracket() {
    for bracket in [Bracket::Pessimistic, Bracket::Middle, Bracket::Optimistic] {
        let mut v = Venue::new(bracket);
        v.snapshot(T0, &[(199, 6), (198, 4)], &[(201, 5), (202, 3)]);
        let buy = v.rest(limit(cid(), Side::Buy, 198, 2), 1, T0);
        let sell = v.rest(limit(cid(), Side::Sell, 202, 2), 2, T0 + 10 * MS);
        assert_eq!((v.ahead(&buy), v.ahead(&sell)), (4, 3), "{bracket:?}");

        // The bid at 198, then the ask at 201, leave their side's range, and then every ask
        // goes: none of it is a cancel.
        v.md(T0 + 20 * MS, side_prune(BookSide::Bid, 199, 199))
            .unwrap();
        v.md(T0 + 20 * MS, side_prune(BookSide::Ask, 202, 210))
            .unwrap();
        v.md(T0 + 20 * MS, side_clear(BookSide::Ask)).unwrap();
        assert_eq!((v.ahead(&buy), v.ahead(&sell)), (4, 3), "{bracket:?}");
        let got = v.events();
        assert!(got.is_empty(), "{bracket:?}: {got:?}");

        // Shown again, smaller, each level is one the book did not know: no shrink to credit.
        v.level(T0 + 21 * MS, BookSide::Bid, 198, 1);
        v.level(T0 + 21 * MS, BookSide::Ask, 202, 1);
        assert_eq!((v.ahead(&buy), v.ahead(&sell)), (4, 3), "{bracket:?}");
        let got = v.events();
        assert!(got.is_empty(), "{bracket:?}: {got:?}");

        // With no bid shown, the book knows no size at a bid's price: nothing can rest there
        // until a level arrives.
        v.md(T0 + 22 * MS, side_clear(BookSide::Bid)).unwrap();
        v.send(limit(cid(), Side::Buy, 199, 1), 3, T0 + 22 * MS);
        v.tick(T0 + 27 * MS);
        let got = v.events();
        assert_eq!(got.len(), 1, "{bracket:?}: {got:?}");
        let ExecEvent::Outcome {
            outcome: SubmitOutcome::Rejected(r),
            ..
        } = &got[0].1
        else {
            panic!("{got:?}")
        };
        assert_eq!(
            (r.kind, r.venue_code.as_deref()),
            (RejectKind::Other, Some("no_book"))
        );
        assert_eq!((v.ahead(&buy), v.ahead(&sell)), (4, 3), "{bracket:?}");
    }
}

#[test]
fn a_side_prune_inside_a_snapshot_leaves_the_snapshots_shrink_credited() {
    // As in a_snapshot_that_replaces_the_book_advances_queues_by_its_shrinks, with a prune of
    // the bids right after the snapshot begins. It acts on the replacement only (0124), so the
    // book the snapshot replaces still shows 6 at 199 when the snapshot ends with 3 there: a
    // shrink of 3, credited as a level cancel. Had the prune removed 199 from the book being
    // replaced, the snapshot's end would compare nothing there, and credit nothing.
    let mut filled = Vec::new();
    for bracket in [Bracket::Pessimistic, Bracket::Optimistic] {
        let mut v = Venue::new(bracket);
        v.snapshot(T0, &[(199, 6)], &[(201, 5)]);
        v.send(limit(cid(), Side::Buy, 199, 2), 1, T0);
        v.send(limit(cid(), Side::Sell, 201, 1), 2, T0);
        v.tick(T0 + 5 * MS);
        assert_eq!(v.answers().len(), 4);
        v.trade(T0 + 5 * MS, Aggressor::Buyer, 200, 1);
        v.md(
            T0 + 6 * MS,
            MdEvent::BookSnapshotBegin {
                inst: INST,
                book: BOOK,
                epoch: 2,
            },
        )
        .unwrap();
        v.md(T0 + 6 * MS, side_prune(BookSide::Bid, 150, 198))
            .unwrap();
        v.level(T0 + 6 * MS, BookSide::Bid, 199, 3);
        v.level(T0 + 6 * MS, BookSide::Ask, 201, 5);
        v.md(
            T0 + 6 * MS,
            MdEvent::BookSnapshotEnd {
                inst: INST,
                book: BOOK,
            },
        )
        .unwrap();
        v.trade(T0 + 7 * MS, Aggressor::Seller, 199, 4);
        filled.push(
            v.answers()
                .iter()
                .filter_map(|(_, ev)| fill_of(ev))
                .map(|f| f.1)
                .sum::<i64>(),
        );
    }
    assert_eq!(filled, [0, 1]);
}

// FBC-1632: a trading status the venue's market data reports (decision 0130).

#[test]
fn a_trading_status_changes_no_book_moves_no_queue_and_feeds_no_book_for_an_epochs_end() {
    for bracket in [Bracket::Pessimistic, Bracket::Middle, Bracket::Optimistic] {
        let mut v = Venue::new(bracket);
        v.snapshot(T0, &[(199, 6), (198, 4)], &[(201, 5), (202, 3)]);
        let buy = v.rest(limit(cid(), Side::Buy, 198, 2), 1, T0);
        for status in [TradingStatus::Halted, TradingStatus::Trading] {
            let ev = MdEvent::Status { inst: INST, status };
            v.md_from(3, T0 + 20 * MS, ev).unwrap();
        }
        assert_eq!(v.ahead(&buy), 4, "{bracket:?}");
        let got = v.events();
        assert!(got.is_empty(), "{bracket:?}: {got:?}");
        // From connection 3, it fed no book: that connection's end gaps nothing, and the book
        // still places an order on its known side.
        assert_eq!(v.engine.end_epoch(ConnKey { conn: 3, epoch: 1 }), 0);
        let sell = v.rest(limit(cid(), Side::Sell, 202, 1), 2, T0 + 30 * MS);
        assert_eq!(v.ahead(&sell), 3, "{bracket:?}");
    }
}

#[test]
fn a_side_prune_or_clear_feeds_its_book_for_an_epochs_end() {
    let mut v = Venue::new(Bracket::Middle);
    v.snapshot(T0, &[(199, 6), (198, 4)], &[(201, 5)]);
    v.md_from(1, T0 + MS, side_clear(BookSide::Ask)).unwrap();
    // The clear from connection 1 fed the book last: connection 0's end leaves it, 1's gaps it.
    assert_eq!(v.engine.end_epoch(ConnKey { conn: 0, epoch: 1 }), 0);
    assert_eq!(v.engine.end_epoch(ConnKey { conn: 1, epoch: 1 }), 1);

    // So does a prune, even one a gapped book drops.
    v.md_from(2, T0 + 2 * MS, side_prune(BookSide::Bid, 199, 199))
        .unwrap();
    assert_eq!(v.engine.end_epoch(ConnKey { conn: 1, epoch: 1 }), 0);
    assert_eq!(v.engine.end_epoch(ConnKey { conn: 2, epoch: 1 }), 1);

    // An inverted prune is refused, as the book refuses it.
    v.snapshot(T0 + 3 * MS, &[(199, 6)], &[(201, 5)]);
    assert_eq!(
        v.md(T0 + 4 * MS, side_prune(BookSide::Bid, 200, 199)),
        Err(SimError::Book(fbc_book::BookError::InvertedWindow {
            lo: Ticks(200),
            hi: Ticks(199),
        }))
    );
}

#[test]
fn a_stated_zero_credits_a_cancel_before_its_sides_prune_and_a_scrolled_out_one_none_after_it() {
    // Decision 0124 item 6, on a feed three bids deep. A zero the venue states inside its
    // side's range after the frame, or better than its best end, is a level emptied: sent
    // before the prune it shrinks a level the book knows, a cancel credited by the bracket,
    // while after the prune it reads empty and credits nothing. A zero past the range's deep
    // end may only have scrolled out, its orders still at the venue: sent after the prune it
    // reads unknown and moves no queue, while before the prune it would credit a cancel that
    // never happened.
    let brackets = [Bracket::Pessimistic, Bracket::Middle, Bracket::Optimistic];
    // The size ahead of an order resting at `at`, after a frame stating `at` at zero, pruning
    // the bids to `range` and showing the level `shown`.
    let ahead = |at: i64, range: (i64, i64), shown: (i64, i64), zero_first: bool| {
        brackets.map(|bracket| {
            let mut v = Venue::new(bracket);
            v.snapshot(T0, &[(200, 6), (199, 5), (198, 4)], &[(203, 5)]);
            let buy = v.rest(limit(cid(), Side::Buy, at, 2), 1, T0);
            let t = T0 + 10 * MS;
            if zero_first {
                v.level(t, BookSide::Bid, at, 0);
            }
            v.md(t, side_prune(BookSide::Bid, range.0, range.1))
                .unwrap();
            if !zero_first {
                v.level(t, BookSide::Bid, at, 0);
            }
            v.level(t, BookSide::Bid, shown.0, shown.1);
            let got = v.events();
            assert!(got.is_empty(), "{bracket:?}: {got:?}");
            v.ahead(&buy)
        })
    };
    // 200 empties and 197 scrolls in: the zero at 200 is better than the range 197..=199.
    // Before the prune, six lots leave a level of eight (two of them ours): none, floor(6 × 6
    // / 8) or all six were ahead of the order.
    assert_eq!(ahead(200, (197, 199), (197, 3), true), [6, 2, 0]);
    assert_eq!(ahead(200, (197, 199), (197, 3), false), [6, 6, 6]);
    // 201 scrolls in and pushes 198 out: the zero at 198 is past the range 199..=201. After
    // the prune it credits nothing; before it, four lots would leave a level of six.
    assert_eq!(ahead(198, (199, 201), (201, 2), false), [4, 4, 4]);
    assert_eq!(ahead(198, (199, 201), (201, 2), true), [4, 2, 0]);
}
