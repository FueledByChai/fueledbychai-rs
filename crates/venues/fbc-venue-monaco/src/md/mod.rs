//! The market-data codec for Monaco's public WebSocket (decisions 0002, 0014, 0023 and 0130):
//! one connection to `/ws` on the configured origin carrying each subscribed market's `depth`,
//! `bbo`, `trades`, `market_stats` and `instrument` channels. Its sources are Monaco's WebSocket
//! API page, <https://docs.0xmonaco.com/reference/websockets.md> ([WS]), and its market-data
//! channel reference, <https://docs.0xmonaco.com/reference/details/ws-market.md> ([MKT]), each
//! read 2026-12-17.
//!
//! # Subscriptions
//!
//! A market is named by its pair's UUID, the native id discovery keeps ([`channel`]). The book
//! is `depth:{id}:MARGIN`, the touch `bbo:{id}:MARGIN`, the trades `trades:{id}`, and the mark,
//! index, funding and stats `market_stats:{id}`; every market with any subscription also holds
//! `market_stats:{id}` and `instrument:{id}`, the two channels its trading status comes from. A
//! channel is subscribed when the first subscription needing it is added and unsubscribed when
//! the last goes. Each `subscribe` call sends one `{"type":"Unsubscribe","channels":[..]}` frame
//! for the channels no longer needed, then one `{"type":"Subscribe","channels":[..]}` for those
//! newly needed, each naming at most 1,024 channels (a connection's most [WS], and half the
//! 2,048 one message may name), charged one subscribe request. Every subscription is checked
//! before anything is sent, so a refusal sends nothing. The planner keeps each connection within
//! 1,024 channels and the 341 subscriptions the caps declare, each market whole ([`plan`]).
//!
//! # What is decoded
//!
//! - `depth` ([`depth`]): each Snapshot replaces the book, mid-stream too, and holds its
//!   `book_seq`; a live frame at or below it is passed over, one whose `prev_book_seq` is at or
//!   below it is applied, and one whose `prev_book_seq` is above it means a frame was lost: the
//!   book is gapped (`Health { feed: Book, h: Gap }`, that book alone), and the codec
//!   unsubscribes and subscribes that channel again with frames of its own, the book recovering
//!   at the Snapshot that follows. A live frame in sequence that would leave the book crossed is
//!   taken as a frame lost too, since no book Monaco keeps is crossed. A side the Snapshot flags
//!   incomplete has its levels beyond its deepest one unknown: a live level priced beyond it is
//!   dropped and counted, so no book shows one; a live frame that would leave such a side with
//!   no level gaps the book and resubscribes it too, since that side's best is then unknown. A
//!   frame flagged `stale` (published more than about two seconds late [MKT]) is applied, its
//!   levels being exact as of its `book_seq`, and counted; it reports no health, since
//!   `FeedHealth::Stale` says nothing arrived, and the runtime's silence alarm says that
//!   (decision 0033). The REST book is never a base for it [WS].
//! - `bbo` ([`bbo`]): a [`MdEvent::Touch`] from each frame whose `book_seq` is past the one
//!   held, and from every Snapshot, a side whose price and size are both `null` being empty
//!   (each of the four keys must be present, so a frame that leaves a side out is refused and
//!   never erases the touch or advances the `book_seq` held). A frame whose bid is at or above
//!   its ask, or with a side's price or size alone, pushes no Touch and is counted, and while a
//!   Touch is in force it is invalidated with `Health { feed: Touch, h: Gap }` until the next
//!   frame that gives one, as Hibachi's touch is.
//! - `trades` ([`trades`]): live trades only. A Snapshot's 50 past trades are pushed none of; its
//!   cursor sets the key held, and a `null` one makes the next live trade the base [MKT]. A
//!   trade at or below the key held is dropped; one whose predecessor is not the key held means
//!   a trade was lost: the trades feed is gapped (`Health { feed: Trades, h: Gap }`) and the
//!   channel unsubscribed and subscribed again, live trades passed over until its Snapshot. A
//!   Snapshot mid-stream (the venue lost its place [MKT]) whose cursor is past the key held, or
//!   `null` after a trade was taken, gaps the feed too ([`trades::Cursor::on_snapshot`]). The
//!   aggressor is the side opposite `maker_side`, the resting order's.
//! - `market_stats` ([`stats`]): each frame replaces the last. Its `market_status` is read first
//!   and on its own; then each value of the feeds the market subscribes (the channel is held for
//!   the status whatever is subscribed), each on its own, so a value that cannot be read leaves
//!   out only its own feed's event, counted, and never the status. A value a perpetual's frame
//!   always carries is one that cannot be read when absent or `null`; only `open_interest` may
//!   be left out ("until known"), and it is never `null` either [MKT]. [`MdEvent::Mark`] and
//!   [`MdEvent::Index`]; [`MdEvent::Funding`] from `funding_rate` exactly, in units
//!   of 1e-12 per `funding_interval_seconds` (a unit the page does not state: [`stats`] says how
//!   it is inferred), its `next` from `funding_timestamp`; a rate finer than 1e-12 is never
//!   rounded: that Funding is left out and counted, the rest of the frame still taken.
//!   [`MdEvent::Stats`] from `daily_quote_token_volume` and `open_interest`, each exactly or not
//!   at all.
//! - The trading status ([`status`]): [`MdEvent::Status`] once per change, the more restrictive of
//!   `market_stats`' `market_status` and `instrument`'s row, either alone as soon as it is more
//!   restrictive than trading (post-only included) and trading only once both have been read and
//!   agree (decision 0130 item 1). A source that cannot be read is halted: a `market_stats` frame
//!   of the market whose status is absent, not a string or not one the pages list, or whose stats
//!   cannot be told to be the market's, and an `instrument` row of it that cannot be read, each
//!   until that channel's next good frame. A market whose status channel the venue refuses is
//!   reported halted, since its status can no longer be read; a row whose grids or sizes differ
//!   from the spec in force is reported halted, its book, touch and trades gapped and their frames
//!   passed over, until a row matches the spec in force again: the next row the venue sends, or the
//!   row kept, judged by the spec passed with a book, touch or trades frame (one the consumer
//!   discovered afresh). Then the codec subscribes the book, touch and trades channels it holds
//!   again, so that their snapshots rebuild them.
//!
//! A frame is read whole before anything is pushed or held, and one that is not as documented is
//! refused (`DecodeError`), changing nothing: a depth frame refused leaves the `book_seq` held as
//! it was, so the next frame finds the gap. A key is never read as `null`, nor `null` as a key left
//! out ([`json`]): a field the pages type as "or `null`" (a bbo side's price and size, the trades
//! cursor and `prev_match_index`) must be present, `null` meaning what the page says; one the pages
//! say may be omitted (`open_interest`, an `Error`'s `channel`) is never `null`; and every other
//! field read must be present and not `null`, a live `depth` or `bbo` frame's `timestamp_ms` and
//! `stale`, a live bbo frame's `prev_book_seq`, a trade's `prev_seq` and an `instrument` row's
//! `max_order_size` among them. A `market_stats` or `instrument` frame is refused only when it
//! names no market (its `data` not the documented envelope, or no `trading_pair_id` the codec can
//! read); one that names the market is taken as the status rules above say. `Subscribed`,
//! `Unsubscribed` and `Pong` push nothing.
//!
//! An `Error` naming a channel held refuses its subscriptions as the venue refused them
//! (`Health { h: Refused }`, decision 0042, nothing retried) for `AUTH_REQUIRED`,
//! `SUBSCRIPTION_LIMIT`, `INVALID_SUBSCRIPTION`, `FORBIDDEN` and `RFQ_DISABLED`; a market left
//! with no subscription has its `market_stats` and `instrument` channels unsubscribed too, and
//! nothing more is reported of it. `SNAPSHOT_UNAVAILABLE` gaps the channel's book, touch or
//! trades, sending nothing, the subscription staying open and healing at its next Snapshot [WS].
//! A code the pages do not list does the same, counted, and on a `market_stats` or `instrument`
//! channel halts the market until that channel's next good frame. An `Error` naming a channel of
//! a market this connection asked for and no longer holds is an answer in flight, counted; one
//! naming a market it never asked for answers no request it sent and is refused. An `Error`
//! with no `channel` key (a connection-wide failure [WS]), and a frame `type` the codec does not
//! know, are counted and change nothing; a `channel` that is `null` is refused.
//!
//! Each resubscribe of the codec's own arms a timer of `monaco.resubscribe_wait`
//! ([`crate::KEY_RESUBSCRIBE_WAIT`]). If it fires before that channel's Snapshot, or a
//! `SNAPSHOT_UNAVAILABLE` naming it, has come, the codec asks the runtime for a reconnect, once
//! an epoch, since the runtime's rate limiter may have dropped the resubscribe unsent.
//!
//! The codec sends `{"type":"Ping"}` every 10 seconds, as the examples do [WS], the runtime
//! charging it as a control frame. What it counts is read on the concrete [`MonacoMd`]
//! ([`MonacoMdCounts`]), and so is its own copy of each book ([`MonacoMd::book_copy`]), which a
//! book built from its events equals.

mod bbo;
mod channel;
mod depth;
pub(crate) mod json;
mod stats;
mod status;
mod trades;

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use fbc_core::{
    BookSide, ConfigError, DecodeError, DecodeScope, Effect, Effects, EndpointPlan, ExchTsKind,
    Feed, FeedHealth, HttpFailure, HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId,
    InstrumentSpec, Keepalive, KeepaliveKind, Lvl, MdCodec, MdEvent, MdSink, MdTransport, Money,
    MonoNs, OpKind, PxExact, RateCharge, RawFrame, SpecTable, StreamId, Subscription, TimerTag,
    TradingStatus, TrafficClass, VenueConfig, VenueError, VenueMeta, WallNs, WireSlice, WireUrl,
};
use serde_json::Value;

pub(crate) use self::channel::canonical_uuid;
use self::channel::{Kind, STATUS_CHANNELS};
use self::depth::{Book, Step};
use self::json::{Found, Obj, malformed};
use self::status::{Row, Shown};
use self::trades::{Cursor, Taken};
use crate::caps::{MAX_CHANNELS, max_subscriptions};
use crate::config::Settings;
use crate::discover::whole_steps;
use crate::{BOOK_DEPTH, TOUCH_BBO};

/// The path of the market-data connection on the configured origin [WS].
pub(crate) const WS_PATH: &str = "/ws";

/// The client's keepalive frame [WS].
pub(crate) const PING: &[u8] = br#"{"type":"Ping"}"#;
/// How often it is sent: every 10 s, as Monaco's examples ping [WS].
pub(crate) const PING_EVERY: Duration = Duration::from_secs(10);

/// The endpoints `subs` take: each a connection to `/ws` on the origin, carrying whole markets
/// in instrument order, a market's channels counted as the codec subscribes them, until the next
/// market would take it past 1,024 channels [WS] or past the 341 subscriptions the caps declare a
/// connection carries. Every subscription is checked first; an empty set plans nothing.
pub(crate) fn plan(
    settings: &Settings,
    specs: &SpecTable,
    subs: &BTreeSet<Subscription>,
) -> Result<Vec<EndpointPlan>, VenueError> {
    let mut markets: BTreeMap<InstrumentId, (BTreeSet<Kind>, Vec<Subscription>)> = BTreeMap::new();
    for &sub in subs {
        let (kind, _) = channel::check(specs.get(sub.inst), sub)?;
        let (kinds, subs) = markets.entry(sub.inst).or_default();
        kinds.insert(kind);
        kinds.extend(STATUS_CHANNELS);
        subs.push(sub);
    }
    let url = format!("{}{WS_PATH}", settings.ws_origin);
    let most = usize::try_from(max_subscriptions()).unwrap_or(usize::MAX);
    let mut plans = Vec::new();
    let (mut carried, mut channels) = (Vec::new(), 0);
    let close = |carried: &mut Vec<Subscription>, plans: &mut Vec<EndpointPlan>| {
        let stream = StreamId(u16::try_from(plans.len()).unwrap_or(u16::MAX));
        plans.push(EndpointPlan {
            stream,
            transport: MdTransport::Socket {
                url: WireUrl::plain(url.clone()),
            },
            subs: core::mem::take(carried),
        });
    };
    for (kinds, subs) in markets.into_values() {
        let past = channels + kinds.len() > MAX_CHANNELS || carried.len() + subs.len() > most;
        if past && !carried.is_empty() {
            close(&mut carried, &mut plans);
            channels = 0;
        }
        channels += kinds.len();
        carried.extend(subs);
    }
    if !carried.is_empty() {
        close(&mut carried, &mut plans);
    }
    Ok(plans)
}

/// What the codec counted. Each is a frame, or a level of one, it passed over or found wrong, or
/// an action it took on its own.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct MonacoMdCounts {
    /// `Subscribed` and `Unsubscribed` frames.
    pub acks: u64,
    /// `Pong` frames.
    pub pongs: u64,
    /// Frames of a `type` the codec does not know, passed over.
    pub unknown_frames: u64,
    /// Frames of a channel this connection does not hold (one in flight after an unsubscribe),
    /// passed over.
    pub unheld_frames: u64,
    /// `Error` frames naming no channel.
    pub connection_errors: u64,
    /// Channels the venue refused, each subscription it carried reported `Refused`.
    pub refusals: u64,
    /// `SNAPSHOT_UNAVAILABLE` errors.
    pub snapshots_unavailable: u64,
    /// Errors of a code the pages do not list naming a channel held, each gapping its book, touch
    /// or trades, or, on `market_stats` or `instrument`, halting the market until that channel's
    /// next good frame.
    pub unknown_errors: u64,
    /// Errors naming a channel the codec asked for on this connection and no longer holds (an
    /// answer in flight after an unsubscribe or a refusal), passed over.
    pub unheld_errors: u64,
    /// Live depth frames of a book waiting for its snapshot, passed over.
    pub depth_without_book: u64,
    /// Live depth frames at or below the `book_seq` held, passed over.
    pub old_depth: u64,
    /// Depth frames showing a frame lost, each gapping and resubscribing its book.
    pub depth_gaps: u64,
    /// Live levels priced beyond an incomplete side's deepest snapshot level, dropped.
    pub beyond_bound: u64,
    /// Depth frames that would have left an incomplete side with no level, each gapping and
    /// resubscribing its book.
    pub emptied_sides: u64,
    /// Live depth frames in sequence that would have left the book crossed, each taken as a lost
    /// frame: the book gapped and resubscribed.
    pub crossed_depth: u64,
    /// Unsubscribe and subscribe pairs the codec sent on its own (a book, touch or trades broken,
    /// or a market's spec matched again).
    pub resubscribes: u64,
    /// Reconnects the codec asked for: a resubscribe its snapshot did not answer within
    /// `monaco.resubscribe_wait`.
    pub reconnects: u64,
    /// Depth and bbo frames flagged `stale`, applied.
    pub stale_frames: u64,
    /// Live bbo frames at or below the `book_seq` held, passed over.
    pub old_touches: u64,
    /// Bbo frames with the bid at or above the ask: no Touch.
    pub crossed_touches: u64,
    /// Bbo frames with a side's price or size alone: no Touch.
    pub unsized_touches: u64,
    /// Live trades before the channel's snapshot, passed over.
    pub trades_before_snapshot: u64,
    /// Live trades at or below the key held, dropped.
    pub old_trades: u64,
    /// Trades found missing (a broken link, or a snapshot's cursor past the key held), each
    /// gapping the trades feed.
    pub trade_gaps: u64,
    /// Mark or index prices too precise for an exact price: not pushed.
    pub inexact_prices: u64,
    /// Mark or index prices of a subscribed feed not as the pages state them (absent, `null`,
    /// empty, not a plain decimal string, negative): not pushed.
    pub unreadable_prices: u64,
    /// Funding values of a subscribed feed not as the pages state them (a rate, an interval or a
    /// next settlement time absent or `null`, a rate not a plain decimal string, an interval zero
    /// or not a whole number, a next settlement time not one): no funding pushed.
    pub unreadable_funding: u64,
    /// Volumes and open interests of a subscribed feed not as the pages state them (a volume absent
    /// or `null`, an open interest `null`, either not a plain decimal string): each left out of the
    /// stats. An open interest left out, as the pages say it is until known, is none known.
    pub unreadable_stats: u64,
    /// `market_stats` frames of a market held from which its stats cannot be told (a snapshot
    /// listing it twice, a live frame whose inner stats are absent, not an object or of no or
    /// another pair): the market read as halted, nothing else pushed.
    pub unreadable_stats_frames: u64,
    /// Funding rates finer than 1e-12: not pushed, never rounded.
    pub funding_too_fine: u64,
    /// Volumes finer than a nano of the quote token: left out of the stats.
    pub volume_too_fine: u64,
    /// Open interests off the size step: left out of the stats.
    pub oi_off_step: u64,
    /// `market_status` values absent or not listed by the pages, each read as halted.
    pub unknown_market_status: u64,
    /// Stats snapshots holding nothing for the market.
    pub empty_stats: u64,
    /// Stats snapshot elements of another market, passed over.
    pub other_stats: u64,
    /// Instrument rows of a `change` the pages do not list, each read as halted.
    pub unknown_changes: u64,
    /// Instrument snapshot rows of another market, passed over.
    pub other_rows: u64,
    /// Instrument snapshots with no row of the market, each read as halted.
    pub missing_rows: u64,
    /// `instrument` frames of a market held whose row cannot be read (a field not as the pages
    /// state it, a snapshot listing it twice, a live frame whose inner row is absent, not an
    /// object or of no or another pair): the market read as halted, its grids not judged.
    pub unreadable_rows: u64,
    /// Markets whose instrument row no longer matched the spec: halted, their book, touch and
    /// trades gapped, until a row matches the spec in force again.
    pub spec_mismatches: u64,
    /// Depth, bbo and trades frames of such a market, passed over.
    pub mismatched_frames: u64,
}

/// One subscribed market's state on the connection.
struct Market {
    /// Its pair's UUID, in lowercase.
    uuid: String,
    /// The channels held: subscribed and neither unsubscribed nor refused.
    held: BTreeSet<Kind>,
    /// The channels the venue refused, held back until a subscription needing one is added.
    refused: BTreeSet<Kind>,
    book: Book,
    /// The last book snapshot's epoch.
    epoch: u32,
    /// The bbo `book_seq` held.
    bbo_seq: Option<u64>,
    trades: Cursor,
    shown: Shown,
    /// The last `instrument` row of it read, judged again against the spec in force.
    row: Option<Row>,
    /// Whether the spec in force stopped matching its row: only a row that matches it again
    /// clears it, so that its book, touch and trades are subscribed again then.
    mismatch: bool,
    /// The timers waiting for the snapshot a resubscribe of the codec's own asked for, by
    /// channel.
    waits: BTreeMap<Kind, TimerTag>,
}

impl Market {
    fn new(uuid: String) -> Market {
        Market {
            uuid,
            held: BTreeSet::new(),
            refused: BTreeSet::new(),
            book: Book::new(),
            epoch: 0,
            bbo_seq: None,
            trades: Cursor::Awaiting,
            shown: Shown::default(),
            row: None,
            mismatch: false,
            waits: BTreeMap::new(),
        }
    }

    /// Forgets what `kind` held, as when it is subscribed afresh or let go: a resubscribe's
    /// wait included, since the snapshot it waits for is the new subscription's, or none.
    fn reset(&mut self, kind: Kind) {
        self.waits.remove(&kind);
        match kind {
            Kind::Depth => self.book.forget(),
            Kind::Bbo => self.bbo_seq = None,
            Kind::Trades => self.trades = Cursor::Awaiting,
            Kind::MarketStats => self.shown.market = None,
            Kind::Instrument => {
                self.shown.instrument = None;
                self.row = None;
            }
        }
    }

    /// Whether its status must be reported halted at least.
    fn forced(&self) -> bool {
        self.mismatch || self.refused.iter().any(|k| k.reads_status())
    }
}

/// The codec for one connection epoch of the `/ws` endpoint.
pub struct MonacoMd {
    /// The configuration read: a codec under one the factory would refuse refuses every
    /// subscription with the same error.
    config: Result<(), ConfigError>,
    stream: StreamId,
    asker: Asker,
    /// Whether it asked the runtime for a reconnect: asked once an epoch.
    reconnecting: bool,
    /// The subscriptions taken on this connection.
    active: BTreeSet<Subscription>,
    markets: BTreeMap<InstrumentId, Market>,
    by_uuid: BTreeMap<String, InstrumentId>,
    /// Every pair this connection asked for, by UUID in lowercase: an error naming one let go
    /// since answers a request the codec sent.
    asked: BTreeSet<String>,
    /// The instruments whose Touch is in force: one pushed and not invalidated since. Kept when
    /// the subscription is removed, since nothing is pushed then.
    touches: BTreeSet<InstrumentId>,
    /// The status last reported for each instrument, kept across its subscriptions.
    reported: BTreeMap<InstrumentId, TradingStatus>,
    counts: MonacoMdCounts,
}

/// A book's, touch's or trades' gap.
fn gap(inst: InstrumentId, feed: Feed) -> MdEvent {
    MdEvent::Health {
        inst,
        feed,
        h: FeedHealth::Gap,
    }
}

/// What a frame's events carry: its time and sequence, as the venue sent them. Every time the
/// codec reads is the matching engine's: depth's and bbo's `timestamp_ms`, the exchange's time of
/// the book's step at `book_seq`, and a trade's `executed_at`, its execution time [MKT].
fn meta(exch_ts: Option<fbc_core::ExchNs>, venue_seq: Option<u64>) -> VenueMeta {
    let exch_ts_kind = match exch_ts {
        Some(_) => ExchTsKind::MatchingEngine,
        None => ExchTsKind::Unknown,
    };
    VenueMeta {
        exch_ts,
        exch_ts_kind,
        venue_seq,
    }
}

/// Asks to send `kind` (`Subscribe` or `Unsubscribe`) for `channels`, at most 1,024 a frame,
/// each frame charged one subscribe request, of its instrument where it names one alone.
fn send(stream: StreamId, kind: &str, channels: &[(InstrumentId, String)], fx: &mut Effects) {
    for chunk in channels.chunks(MAX_CHANNELS) {
        let first = chunk.first().map(|(inst, _)| *inst);
        let one = first.filter(|inst| chunk.iter().all(|(i, _)| i == inst));
        let names = Value::from(chunk.iter().map(|(_, n)| n.as_str()).collect::<Vec<_>>());
        // Keys in the order Monaco's examples write them [WS].
        let frame = format!(r#"{{"type":"{kind}","channels":{names}}}"#);
        fx.push(Effect::Send {
            stream,
            frame: WireSlice::plain(frame.into_bytes()),
            rpc: None,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Subscribe, one),
        });
    }
}

/// What the codec's own resubscribes need.
struct Asker {
    stream: StreamId,
    /// `monaco.resubscribe_wait`.
    wait: Duration,
    /// The last timer tag it gave.
    last_tag: u64,
}

impl Asker {
    /// Unsubscribes and subscribes `market`'s `kind` channel again, and waits for its snapshot
    /// on a timer of its own.
    fn again(
        &mut self,
        inst: InstrumentId,
        market: &mut Market,
        kind: Kind,
        counts: &mut MonacoMdCounts,
        fx: &mut Effects,
    ) {
        let channels = [(inst, kind.name(&market.uuid))];
        send(self.stream, "Unsubscribe", &channels, fx);
        send(self.stream, "Subscribe", &channels, fx);
        counts.resubscribes += 1;
        self.last_tag += 1;
        let tag = TimerTag(self.last_tag);
        fx.push(Effect::Timer {
            tag,
            after: self.wait,
        });
        market.waits.insert(kind, tag);
    }
}

/// The book, touch and trades channels: those a spec mismatch passes over.
const DATA_CHANNELS: [Kind; 3] = [Kind::Depth, Kind::Bbo, Kind::Trades];

/// `market`'s spec no longer matches its row: halted (decision 0130), its book, touch and trades
/// gapped, since each is read by grids no longer the venue's, and its frames passed over.
fn mismatch(
    inst: InstrumentId,
    market: &mut Market,
    counts: &mut MonacoMdCounts,
    touches: &mut BTreeSet<InstrumentId>,
    sink: &mut dyn MdSink,
) {
    counts.spec_mismatches += 1;
    market.mismatch = true;
    // Their snapshots are passed over now: a rematch asks for them again.
    market.waits.retain(|kind, _| !DATA_CHANNELS.contains(kind));
    if market.held.contains(&Kind::Depth) {
        market.book.forget();
        sink.push(VenueMeta::NONE, gap(inst, Feed::Book(BOOK_DEPTH)));
    }
    if touches.remove(&inst) {
        sink.push(VenueMeta::NONE, gap(inst, Feed::Touch(TOUCH_BBO)));
    }
    if market.held.contains(&Kind::Trades) {
        market.trades = Cursor::Awaiting;
        sink.push(VenueMeta::NONE, gap(inst, Feed::Trades));
    }
}

/// `market`'s row matches the spec in force again: its book, touch and trades channels held are
/// subscribed again, so that their snapshots rebuild them.
fn rematch(
    inst: InstrumentId,
    market: &mut Market,
    asker: &mut Asker,
    counts: &mut MonacoMdCounts,
    fx: &mut Effects,
) {
    market.mismatch = false;
    for kind in DATA_CHANNELS {
        if market.held.contains(&kind) {
            asker.again(inst, market, kind, counts, fx);
        }
    }
}

/// Reports `market`'s status when it can be and differs from the one last reported.
fn report(
    inst: InstrumentId,
    market: &Market,
    reported: &mut BTreeMap<InstrumentId, TradingStatus>,
    sink: &mut dyn MdSink,
) {
    if let Some(status) = market.shown.status(market.forced())
        && reported.insert(inst, status) != Some(status)
    {
        sink.push(VenueMeta::NONE, MdEvent::Status { inst, status });
    }
}

impl MonacoMd {
    /// A codec writing to `stream` under `cfg`.
    pub fn new(stream: StreamId, cfg: &VenueConfig) -> MonacoMd {
        let settings = Settings::read(cfg);
        MonacoMd {
            // A codec under a configuration refused holds no market, so it never waits.
            asker: Asker {
                stream,
                wait: settings
                    .as_ref()
                    .map_or(Duration::ZERO, |s| s.resubscribe_wait),
                last_tag: 0,
            },
            config: settings.map(|_| ()),
            stream,
            reconnecting: false,
            active: BTreeSet::new(),
            markets: BTreeMap::new(),
            by_uuid: BTreeMap::new(),
            asked: BTreeSet::new(),
            touches: BTreeSet::new(),
            reported: BTreeMap::new(),
            counts: MonacoMdCounts::default(),
        }
    }

    /// What it counted so far.
    pub fn counts(&self) -> MonacoMdCounts {
        self.counts
    }

    /// Its own copy of `inst`'s book, the bids and the asks each best first. A book built from
    /// the events it pushed holds the same levels. `None` while it holds no valid book: before a
    /// snapshot, from a gap until the next snapshot, or with no book subscription of `inst`.
    pub fn book_copy(&self, inst: InstrumentId) -> Option<(Vec<Lvl>, Vec<Lvl>)> {
        let market = self.markets.get(&inst)?;
        market.book.valid().then(|| market.book.best_first())
    }

    /// A `Snapshot` or `Event` frame of a channel.
    fn on_channel(
        &mut self,
        frame: &Obj,
        snapshot: bool,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let (kind, uuid) =
            channel::parse(json::text(frame, "channel")?).ok_or(malformed("channel"))?;
        let inst = self.by_uuid.get(&uuid).copied();
        let Some((inst, market)) = inst.and_then(|i| self.markets.get_mut(&i).map(|m| (i, m)))
        else {
            self.counts.unheld_frames += 1;
            return Ok(());
        };
        if !market.held.contains(&kind) {
            self.counts.unheld_frames += 1;
            return Ok(());
        }
        let spec = specs.get(inst).ok_or(DecodeError::UnknownInstrument)?;
        let counts = &mut self.counts;
        if market.mismatch && DATA_CHANNELS.contains(&kind) {
            counts.mismatched_frames += 1;
            // The spec in force may be one the consumer discovered afresh: the row kept is
            // judged by it as a new row would be.
            if market.row.as_ref().is_some_and(|row| row.matches(spec)) {
                rematch(inst, market, &mut self.asker, counts, fx);
                report(inst, market, &mut self.reported, sink);
            }
            return Ok(());
        }
        match kind {
            Kind::Depth => on_depth(
                inst,
                market,
                spec,
                frame,
                snapshot,
                &mut self.asker,
                counts,
                sink,
                fx,
            ),
            Kind::Bbo => {
                let touches = &mut self.touches;
                on_bbo(inst, market, spec, frame, snapshot, counts, touches, sink)
            }
            Kind::Trades => on_trades(
                inst,
                market,
                spec,
                frame,
                snapshot,
                scope,
                &mut self.asker,
                counts,
                sink,
                fx,
            ),
            Kind::MarketStats => {
                let wanted = |feed: Feed| self.active.contains(&Subscription { inst, feed });
                on_stats(inst, market, spec, frame, snapshot, &wanted, counts, sink)?;
                report(inst, market, &mut self.reported, sink);
                Ok(())
            }
            Kind::Instrument => {
                let (asker, touches) = (&mut self.asker, &mut self.touches);
                on_instrument(
                    inst, market, spec, frame, snapshot, asker, counts, touches, sink, fx,
                )?;
                report(inst, market, &mut self.reported, sink);
                Ok(())
            }
        }
    }

    /// An `Error` frame.
    fn on_error(
        &mut self,
        frame: &Obj,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let code = json::text(frame, "code")?;
        let Some(name) = json::opt_text(frame, "channel")? else {
            self.counts.connection_errors += 1;
            return Ok(());
        };
        let (kind, uuid) = channel::parse(name).ok_or(malformed("an error's channel"))?;
        let inst = self.by_uuid.get(&uuid).copied();
        let Some((inst, market)) = inst.and_then(|i| self.markets.get_mut(&i).map(|m| (i, m)))
        else {
            // A market this connection asked for and has let go since: an answer in flight to a
            // request the codec sent. One it never asked for answers no request it sent
            // (decision 0042).
            if self.asked.contains(&uuid) {
                self.counts.unheld_errors += 1;
                return Ok(());
            }
            return Err(malformed(
                "an error naming a market this connection never asked for",
            ));
        };
        if !market.held.contains(&kind) {
            self.counts.unheld_errors += 1;
            return Ok(());
        }
        match code {
            "AUTH_REQUIRED"
            | "SUBSCRIPTION_LIMIT"
            | "INVALID_SUBSCRIPTION"
            | "FORBIDDEN"
            | "RFQ_DISABLED" => {
                self.counts.refusals += 1;
                market.held.remove(&kind);
                market.refused.insert(kind);
                for &feed in kind.feeds() {
                    if self.active.remove(&Subscription { inst, feed }) {
                        let h = FeedHealth::Refused;
                        sink.push(VenueMeta::NONE, MdEvent::Health { inst, feed, h });
                    }
                }
                market.reset(kind);
                if self.active.iter().any(|s| s.inst == inst) {
                    report(inst, market, &mut self.reported, sink);
                } else {
                    // Nothing of the market is subscribed any more: the channels its status
                    // came from go too, and nothing more is reported of it.
                    let gone: Vec<_> = market
                        .held
                        .iter()
                        .map(|k| (inst, k.name(&market.uuid)))
                        .collect();
                    send(self.stream, "Unsubscribe", &gone, fx);
                    self.by_uuid.remove(&uuid);
                    self.markets.remove(&inst);
                }
            }
            code => {
                let listed = code == "SNAPSHOT_UNAVAILABLE";
                if listed {
                    // The subscription stands and heals at its next snapshot [WS]: a
                    // resubscribe waiting for one has its answer.
                    self.counts.snapshots_unavailable += 1;
                    market.waits.remove(&kind);
                } else {
                    self.counts.unknown_errors += 1;
                }
                // The book, touch or trades are gapped until the next snapshot; a status
                // channel's unlisted error halts the market until its next good frame.
                match kind {
                    Kind::Depth if market.book.valid() => {
                        market.book.forget();
                        sink.push(VenueMeta::NONE, gap(inst, Feed::Book(BOOK_DEPTH)));
                    }
                    Kind::Bbo if self.touches.remove(&inst) => {
                        sink.push(VenueMeta::NONE, gap(inst, Feed::Touch(TOUCH_BBO)));
                    }
                    Kind::Trades if market.trades != Cursor::Awaiting => {
                        market.trades = Cursor::Awaiting;
                        sink.push(VenueMeta::NONE, gap(inst, Feed::Trades));
                    }
                    Kind::MarketStats if !listed => {
                        market.shown.market = Some(TradingStatus::Halted);
                        report(inst, market, &mut self.reported, sink);
                    }
                    Kind::Instrument if !listed => {
                        market.shown.instrument = Some(TradingStatus::Halted);
                        report(inst, market, &mut self.reported, sink);
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

/// A `depth` frame of `market`.
#[allow(clippy::too_many_arguments)]
fn on_depth(
    inst: InstrumentId,
    market: &mut Market,
    spec: &InstrumentSpec,
    frame: &Obj,
    snapshot: bool,
    asker: &mut Asker,
    counts: &mut MonacoMdCounts,
    sink: &mut dyn MdSink,
    fx: &mut Effects,
) -> Result<(), DecodeError> {
    let data = json::object(frame, "data")?;
    let book = BOOK_DEPTH;
    if snapshot {
        let snap = depth::snapshot(data, spec, &market.uuid)?;
        market.epoch = market.epoch.saturating_add(1);
        let (epoch, meta) = (market.epoch, meta(None, Some(snap.seq)));
        sink.push(meta, MdEvent::BookSnapshotBegin { inst, book, epoch });
        for (side, levels) in [(BookSide::Bid, &snap.bids), (BookSide::Ask, &snap.asks)] {
            for Lvl { px, qty } in levels.iter().copied() {
                let level = MdEvent::Level {
                    inst,
                    book,
                    side,
                    px,
                    qty,
                };
                sink.push(meta, level);
            }
        }
        sink.push(meta, MdEvent::BookSnapshotEnd { inst, book });
        market.book.replace(&snap);
        market.waits.remove(&Kind::Depth);
        return Ok(());
    }
    let upd = depth::update(data, spec, &market.uuid)?;
    let meta = meta(upd.ts, Some(upd.seq));
    if !market.book.valid() {
        counts.depth_without_book += 1;
        return Ok(());
    }
    match market.book.update(&upd) {
        Step::Old => counts.old_depth += 1,
        // The book held is no longer the venue's: taken as a frame lost.
        step @ (Step::Lost | Step::Emptied | Step::Crossed) => {
            match step {
                Step::Lost => counts.depth_gaps += 1,
                Step::Emptied => counts.emptied_sides += 1,
                _ => counts.crossed_depth += 1,
            }
            market.book.forget();
            sink.push(meta, gap(inst, Feed::Book(book)));
            asker.again(inst, market, Kind::Depth, counts, fx);
        }
        Step::Taken { levels, dropped } => {
            counts.beyond_bound += dropped;
            counts.stale_frames += u64::from(upd.stale);
            for (side, Lvl { px, qty }) in levels {
                let level = MdEvent::Level {
                    inst,
                    book,
                    side,
                    px,
                    qty,
                };
                sink.push(meta, level);
            }
        }
    }
    Ok(())
}

/// A `bbo` frame of `market`.
#[allow(clippy::too_many_arguments)]
fn on_bbo(
    inst: InstrumentId,
    market: &mut Market,
    spec: &InstrumentSpec,
    frame: &Obj,
    snapshot: bool,
    counts: &mut MonacoMdCounts,
    touches: &mut BTreeSet<InstrumentId>,
    sink: &mut dyn MdSink,
) -> Result<(), DecodeError> {
    let top = bbo::read(json::object(frame, "data")?, spec, &market.uuid, !snapshot)?;
    if snapshot {
        market.waits.remove(&Kind::Bbo);
    } else if market.bbo_seq.is_some_and(|held| top.seq <= held) {
        counts.old_touches += 1;
        return Ok(());
    }
    market.bbo_seq = Some(top.seq);
    counts.stale_frames += u64::from(top.stale);
    let meta = meta(top.ts, Some(top.seq));
    match top.touch() {
        Ok((bid, ask)) => {
            touches.insert(inst);
            let source = TOUCH_BBO;
            sink.push(
                meta,
                MdEvent::Touch {
                    inst,
                    bid,
                    ask,
                    source,
                },
            );
        }
        Err(fault) => {
            match fault {
                bbo::Fault::Unsized => counts.unsized_touches += 1,
                bbo::Fault::Crossed => counts.crossed_touches += 1,
            }
            if touches.remove(&inst) {
                sink.push(meta, gap(inst, Feed::Touch(TOUCH_BBO)));
            }
        }
    }
    Ok(())
}

/// A `trades` frame of `market`.
#[allow(clippy::too_many_arguments)]
fn on_trades(
    inst: InstrumentId,
    market: &mut Market,
    spec: &InstrumentSpec,
    frame: &Obj,
    snapshot: bool,
    scope: &DecodeScope<'_>,
    asker: &mut Asker,
    counts: &mut MonacoMdCounts,
    sink: &mut dyn MdSink,
    fx: &mut Effects,
) -> Result<(), DecodeError> {
    if snapshot {
        let (cursor, missed) = market.trades.on_snapshot(trades::snapshot(frame)?);
        market.trades = cursor;
        market.waits.remove(&Kind::Trades);
        if missed {
            counts.trade_gaps += 1;
            sink.push(VenueMeta::NONE, gap(inst, Feed::Trades));
        }
        return Ok(());
    }
    let t = trades::live(json::object(frame, "data")?, spec, &market.uuid, scope)?;
    let meta = meta(Some(t.ts), Some(t.key.0));
    match market.trades.on_trade(t.key, t.prev) {
        Taken::BeforeSnapshot => counts.trades_before_snapshot += 1,
        Taken::Repeat => counts.old_trades += 1,
        Taken::Next => {
            market.trades = Cursor::Linked(t.key);
            let trade = MdEvent::Trade {
                inst,
                id: Some(t.id),
                aggressor: t.aggressor,
                px: t.px,
                qty: t.qty,
            };
            sink.push(meta, trade);
        }
        Taken::Broken => {
            counts.trade_gaps += 1;
            market.trades = Cursor::Awaiting;
            sink.push(meta, gap(inst, Feed::Trades));
            asker.again(inst, market, Kind::Trades, counts, fx);
        }
    }
    Ok(())
}

/// A `market_stats` frame of `market`: its status, read first and on its own, then each value of
/// the feeds `wanted` says are subscribed. `Err` only for a frame that names no market, which
/// changes nothing.
#[allow(clippy::too_many_arguments)]
fn on_stats(
    inst: InstrumentId,
    market: &mut Market,
    spec: &InstrumentSpec,
    frame: &Obj,
    snapshot: bool,
    wanted: &dyn Fn(Feed) -> bool,
    counts: &mut MonacoMdCounts,
    sink: &mut dyn MdSink,
) -> Result<(), DecodeError> {
    let (found, others) = if snapshot {
        json::listed(frame, &market.uuid)?
    } else {
        (json::carried(frame, &market.uuid)?, 0)
    };
    counts.other_stats += others;
    let stats = match found {
        Found::Ours(stats) => stats,
        Found::Nothing => {
            counts.empty_stats += 1;
            return Ok(());
        }
        Found::Unreadable => {
            // The market's channel, but not stats that are its: its status cannot be read.
            counts.unreadable_stats_frames += 1;
            market.shown.market = Some(TradingStatus::Halted);
            return Ok(());
        }
    };
    let (status, listed) = stats::status(stats);
    counts.unknown_market_status += u64::from(!listed);
    market.shown.market = Some(status);
    let none = VenueMeta::NONE;
    for (feed, key) in [(Feed::Mark, "mark_price"), (Feed::Index, "index_price")] {
        if !wanted(feed) {
            continue;
        }
        match stats::unsigned(stats, key).map(PxExact::from_decimal) {
            Err(_) => counts.unreadable_prices += 1,
            Ok(None) => counts.inexact_prices += 1,
            Ok(Some(px)) if feed == Feed::Mark => sink.push(none, MdEvent::Mark { inst, px }),
            Ok(Some(px)) => sink.push(none, MdEvent::Index { inst, px }),
        }
    }
    if wanted(Feed::Funding) {
        match stats::funding(stats) {
            Err(_) => counts.unreadable_funding += 1,
            Ok(f) => match stats::rate_e12(f.rate) {
                Some(rate_e12) => {
                    let funding = MdEvent::Funding {
                        inst,
                        rate_e12,
                        interval: Some(f.interval),
                        next: Some(f.next),
                    };
                    sink.push(none, funding);
                }
                None => counts.funding_too_fine += 1,
            },
        }
    }
    if wanted(Feed::Stats) {
        let volume = match stats::unsigned(stats, "daily_quote_token_volume") {
            Err(_) => {
                counts.unreadable_stats += 1;
                None
            }
            Ok(volume) => match stats::nanos(volume) {
                Some(nanos) => Some(Money::new(nanos, spec.quote_ccy)),
                None => {
                    counts.volume_too_fine += 1;
                    None
                }
            },
        };
        let oi = match stats::open_interest(stats) {
            Err(_) => {
                counts.unreadable_stats += 1;
                None
            }
            Ok(oi) => match oi.map(|q| whole_steps(q, spec.size_step.get())) {
                Some(Some(lots)) => Some(lots),
                Some(None) => {
                    counts.oi_off_step += 1;
                    None
                }
                None => None,
            },
        };
        if volume.is_some() || oi.is_some() {
            let stats = MdEvent::Stats {
                inst,
                volume_24h_quote: volume,
                oi,
            };
            sink.push(none, stats);
        }
    }
    Ok(())
}

/// An `instrument` frame of `market`: its row's status, and its grids and sizes judged against
/// `spec`, the spec in force. `Err` only for a frame that names no market, which changes nothing.
#[allow(clippy::too_many_arguments)]
fn on_instrument(
    inst: InstrumentId,
    market: &mut Market,
    spec: &InstrumentSpec,
    frame: &Obj,
    snapshot: bool,
    asker: &mut Asker,
    counts: &mut MonacoMdCounts,
    touches: &mut BTreeSet<InstrumentId>,
    sink: &mut dyn MdSink,
    fx: &mut Effects,
) -> Result<(), DecodeError> {
    let (found, others) = if snapshot {
        json::listed(frame, &market.uuid)?
    } else {
        (json::carried(frame, &market.uuid)?, 0)
    };
    counts.other_rows += others;
    let row = match found {
        Found::Ours(row) => status::row(row).ok(),
        Found::Unreadable => None,
        Found::Nothing => {
            // The venue lists the market no more: it cannot be traded.
            counts.missing_rows += 1;
            market.shown.instrument = Some(TradingStatus::Halted);
            market.row = None;
            return Ok(());
        }
    };
    let Some(row) = row else {
        // The market's row, but not one as the pages state it: its status and its grids are
        // unknown, so it is halted, and nothing is judged by it.
        counts.unreadable_rows += 1;
        market.shown.instrument = Some(TradingStatus::Halted);
        market.row = None;
        return Ok(());
    };
    let (status, listed) = row.status;
    counts.unknown_changes += u64::from(!listed);
    market.shown.instrument = Some(status);
    let matches = row.matches(spec);
    market.row = Some(row);
    match (market.mismatch, matches) {
        (false, false) => mismatch(inst, market, counts, touches, sink),
        (true, true) => rematch(inst, market, asker, counts, fx),
        _ => {}
    }
    Ok(())
}

impl MdCodec for MonacoMd {
    /// Nothing to send: the subscriptions follow, and public channels take no authentication
    /// [WS].
    fn on_open(&mut self, _fx: &mut Effects) {}

    /// One `Unsubscribe` frame for the channels no subscription needs any more, then one
    /// `Subscribe` frame for the channels newly needed. Every subscription is checked before
    /// anything is asked for, so a refusal sends nothing; a subscription already taken, or one
    /// not taken removed, changes nothing. A subscription added again after the venue refused its
    /// channel asks for that channel again.
    fn subscribe(
        &mut self,
        add: &[Subscription],
        remove: &[Subscription],
        specs: &SpecTable,
        fx: &mut Effects,
    ) -> Result<(), VenueError> {
        self.config.map_err(VenueError::Config)?;
        let checked = |subs: &[Subscription]| -> Result<Vec<_>, VenueError> {
            subs.iter()
                .map(|&sub| channel::check(specs.get(sub.inst), sub).map(|(k, u)| (sub, k, u)))
                .collect()
        };
        let removes = checked(remove)?;
        let adds = checked(add)?;
        let mut touched = BTreeSet::new();
        for (sub, _, _) in removes {
            self.active.remove(&sub);
            touched.insert(sub.inst);
        }
        for (sub, kind, uuid) in adds {
            touched.insert(sub.inst);
            self.asked.insert(uuid.clone());
            self.by_uuid.insert(uuid.clone(), sub.inst);
            let market = self
                .markets
                .entry(sub.inst)
                .or_insert_with(|| Market::new(uuid));
            if self.active.insert(sub) {
                market.refused.remove(&kind);
                for status in STATUS_CHANNELS {
                    market.refused.remove(&status);
                }
            }
        }
        let (mut gone, mut new) = (Vec::new(), Vec::new());
        for inst in touched {
            let Some(market) = self.markets.get_mut(&inst) else {
                continue;
            };
            let subs = self.active.iter().filter(|s| s.inst == inst);
            let mut desired: BTreeSet<Kind> = subs.filter_map(|s| Kind::of(s.feed)).collect();
            if !desired.is_empty() {
                desired.extend(STATUS_CHANNELS);
            }
            desired.retain(|k| !market.refused.contains(k));
            for &kind in market.held.difference(&desired) {
                gone.push((inst, kind.name(&market.uuid)));
            }
            for &kind in desired.difference(&market.held) {
                new.push((inst, kind.name(&market.uuid)));
            }
            let changed: Vec<Kind> = market
                .held
                .symmetric_difference(&desired)
                .copied()
                .collect();
            for kind in changed {
                market.reset(kind);
            }
            market.held = desired;
            if !self.active.iter().any(|s| s.inst == inst) && market.held.is_empty() {
                self.by_uuid.remove(&market.uuid);
                self.markets.remove(&inst);
            }
        }
        send(self.stream, "Unsubscribe", &gone, fx);
        send(self.stream, "Subscribe", &new, fx);
        Ok(())
    }

    /// One frame, read whole before anything is pushed.
    fn on_frame(
        &mut self,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let RawFrame::Text(text) = f else {
            return Err(malformed("a binary frame"));
        };
        let value: Value = serde_json::from_str(text).map_err(|_| malformed("not JSON"))?;
        let Value::Object(frame) = value else {
            return Err(malformed("not a JSON object"));
        };
        match json::text(&frame, "type")? {
            "Snapshot" => self.on_channel(&frame, true, scope, specs, sink, fx),
            "Event" => self.on_channel(&frame, false, scope, specs, sink, fx),
            "Subscribed" | "Unsubscribed" => {
                self.counts.acks += 1;
                Ok(())
            }
            "Pong" => {
                self.counts.pongs += 1;
                Ok(())
            }
            "Error" => self.on_error(&frame, sink, fx),
            // The pages ask for a default branch [WS].
            _ => {
                self.counts.unknown_frames += 1;
                Ok(())
            }
        }
    }

    /// No market-data request is made over HTTP: the book's base is its socket snapshot [WS].
    fn on_http(
        &mut self,
        _tag: HttpTag,
        _resp: Result<HttpResponse<'_>, HttpFailure>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        _sink: &mut dyn MdSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        Err(malformed("no Monaco market-data request is made"))
    }

    /// A resubscribe's wait: when the snapshot it asked for has not come, nor a
    /// `SNAPSHOT_UNAVAILABLE` naming its channel, the runtime is asked for a reconnect, once an
    /// epoch, since the resubscribe itself may never have been sent (the runtime's rate limiter
    /// drops a frame it has no room for). A wait answered, or whose channel was let go or
    /// subscribed afresh since, does nothing.
    fn on_timer(
        &mut self,
        tag: TimerTag,
        _now: MonoNs,
        _wall: WallNs,
        _sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) {
        let mut waited = false;
        for market in self.markets.values_mut() {
            let before = market.waits.len();
            market.waits.retain(|_, t| *t != tag);
            waited |= market.waits.len() != before;
        }
        if waited && !self.reconnecting {
            self.reconnecting = true;
            self.counts.reconnects += 1;
            fx.push(Effect::Reconnect {
                stream: self.stream,
                reason: "no Monaco snapshot answered a resubscribe",
            });
        }
    }

    /// `{"type":"Ping"}` every 10 s [WS], charged as a control frame: the venue counts every
    /// frame the client sends.
    fn keepalive(&self) -> Option<Keepalive> {
        Some(Keepalive {
            interval: PING_EVERY,
            kind: KeepaliveKind::Frame(WireSlice::plain(PING.to_vec())),
            charge: RateCharge::one(OpKind::Control, None),
        })
    }

    /// Public market data holds no credential.
    fn redact_inbound(&self, _input: Inbound<'_>) -> InboundSpans {
        InboundSpans::NONE
    }
}
