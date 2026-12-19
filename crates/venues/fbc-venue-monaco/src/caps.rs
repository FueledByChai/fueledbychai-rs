//! What Monaco offers, and the limits it enforces (decision 0003: each value cites its source;
//! decision 0015: order and fill capabilities are declared together or not at all, and the factory
//! declares none; decision 0180 item 7: `exec: None` and `Readiness::Record` until its order entry
//! is built). What order entry will declare is [`exec::caps`](crate::exec::caps).
//!
//! The market-data feeds are those the codec in `md/` decodes from the public WebSocket
//! (FBC-e25h): the `depth` book, the `bbo` touch, `trades`, and `market_stats` (mark, index,
//! funding, open interest and volume, and with `instrument` the trading status). Where the pages
//! leave a value open the conservative one is declared, and the comment says so.
//!
//! A connection the venue closes with code 1013 ("slow consumer: stream gapped, resync
//! required") has lost frames on it [WS]: it ends every subscription on it, with no error frame
//! first. The runtime reconnects as for any close, its codec is fresh, every subscription is sent
//! again, and each book and trade feed heals from the snapshot that follows; the books of the
//! closed connection are gapped at its epoch's end (decision 0039).
//!
//! Sources cited, each read 2026-12-17:
//!
//! - [REST] Monaco's REST API page, <https://docs.0xmonaco.com/api-reference.md>, Conventions,
//!   Timestamps: market-data times are Unix milliseconds.
//! - [WS] Monaco's WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>:
//!   "Every message is a JSON text frame tagged by `type`"; one connection carries every
//!   subscription, and "A connection can hold 1,024 channels"; no connection lifetime is stated.
//!   Limits: inbound frames 20 a second sustained with a burst of 1,200 per connection, every
//!   frame counted (`Ping`, `Subscribe` and `Unsubscribe` among them, and protocol pings; pongs
//!   and `Close` not), over which the venue answers `MESSAGE_RATE_LIMIT` and closes with 1008; a
//!   separate inbound byte budget, whose figures it does not give; new connections 6 a minute per
//!   client address, burst 20, else HTTP 429; 50 connections per account (public market data
//!   takes no account). Heartbeats: the client sends `{"type":"Ping"}` on its own timer and the
//!   server answers `{"type":"Pong"}`; the examples ping every 10 s. Keeping a local book: a
//!   depth frame names the `book_seq` of the frame before it (`prev_book_seq`), and one naming a
//!   later frame than the book holds means a frame was lost. Sequenced trades: each trade names
//!   its predecessor's key. Slow-client disconnect: close code 1013.
//! - [MKT] Monaco's market-data channel reference,
//!   <https://docs.0xmonaco.com/reference/details/ws-market.md>: `depth` (up to 1,000 levels a
//!   side, changes batched in 100 ms windows, absolute quantities at `book_seq`, a side cut at
//!   1,000 levels flagged incomplete), `bbo`, `trades` (`trade_id` a UUID, `maker_side` the
//!   resting order's side, `executed_at` an RFC 3339 time), `market_stats` (`mark_price`,
//!   `index_price`, `funding_rate`, `funding_interval_seconds`, `funding_timestamp` in epoch
//!   milliseconds, `open_interest` in base units, `daily_quote_token_volume`, `market_status`)
//!   and `instrument`; `timestamp_ms` on live depth and bbo frames, "Exchange time of the step at
//!   `book_seq`, in epoch milliseconds" (bbo's "As on depth").
//! - [RATE] Monaco's rate limits page, <https://docs.0xmonaco.com/developers/rate-limits.md>,
//!   Reads: public market data is free of the read budget; it lists no budget for
//!   `GET /api/v1/market/pairs`. Its WebSocket budgets are [WS]'s.
//! - [BOOK] Monaco's orderbook rules,
//!   <https://docs.0xmonaco.com/reference/specifications/orderbook-rules.md>: "The hold is 50 ms
//!   on spot and perp markets", "set per deployment, up to 100 ms, and no endpoint reports it";
//!   held: "every new order and every replace that is not post-only, whether or not it would
//!   cross"; not held: cancels, post-only orders, RFQ and the operator's closes.
//! - [STP] Monaco's self-trade prevention page,
//!   <https://docs.0xmonaco.com/reference/details/self-trade-prevention.md>: a mode always
//!   applies (`CANCEL_MAKER` by default), across "every account under your wallet address,
//!   across applications, including every sub-account you open".

use core::time::Duration;

use fbc_core::{
    BookCaps, Cadence, Channel, ConnTopology, Continuity, Encoding, ExchTsKind, FeedSource,
    FundingCaps, LimitScope, MatchingCaps, MdCaps, OpKind, QueueModelQuality, RateLimit, Readiness,
    SeqDomain, SpeedBump, SpeedBumpScope, StpScope, TagSet, TouchSourceCaps, TradeCaps, VenueCaps,
};

/// The longest hold a deployment may set on an order [BOOK].
const MAX_HOLD_MS: u64 = 100;

/// The most channels one market-data connection holds [WS].
pub(crate) const MAX_CHANNELS: usize = 1_024;

/// The most channels one connection needs for one subscription: a book alone on an instrument
/// takes its `depth` channel and, for its trading status, `market_stats` and `instrument`.
pub(crate) const MOST_CHANNELS_PER_SUBSCRIPTION: usize = 3;

/// The most levels a side of a `depth` snapshot holds [MKT].
pub(crate) const MAX_DEPTH: u16 = 1_000;

/// The `depth` channel's name.
pub(crate) const DEPTH_CHANNEL: &str = "depth";
/// The `bbo` channel's name.
pub(crate) const BBO_CHANNEL: &str = "bbo";

/// The window `depth` batches its changes in [MKT].
const DEPTH_BATCH: Duration = Duration::from_millis(100);

/// Inbound frames one connection may send: 20 a second sustained, a burst of 1,200 [WS].
pub(crate) const FRAME_BURST: u32 = 1_200;
/// The window [`FRAME_BURST`] is declared over: the burst at the sustained rate.
pub(crate) const FRAME_WINDOW: Duration = Duration::from_secs(60);

/// New connections a minute per client address [WS].
const CONNECTS_PER_MINUTE: u32 = 6;

/// Monaco's capabilities.
pub(crate) fn caps() -> VenueCaps {
    VenueCaps {
        // Market data only: order entry is gated on its own build and a testnet run (decision
        // 0180 item 7), so no order or fill capability is declared (0015).
        exec: None,
        matching: MatchingCaps {
            // Every new order and replace that is not post-only is held, crossing or not;
            // cancels, post-only orders, RFQ and the operator's closes are not [BOOK].
            // `TakersOnly` would leave out the resting orders that are not post-only, which are
            // held too, so the nearer scope that never understates which orders are held is
            // `AllButCancels`, which overstates it: it counts post-only orders, RFQ and the
            // operator's closes as held though they are not. The hold is 50 ms today, but [BOOK]
            // says a deployment sets it, up to 100 ms, and no endpoint reports it, so the
            // deployment maximum is declared, which never understates the wait.
            speed_bump: Some(SpeedBump {
                delay: Duration::from_millis(MAX_HOLD_MS),
                applies_to: SpeedBumpScope::AllButCancels,
            }),
            // Every account under one wallet address, its sub-accounts included [STP].
            stp_scope: StpScope::Owner,
        },
        md: MdCaps {
            // Every WebSocket message is a JSON text frame [WS].
            encoding: Encoding::Json,
            touch_sources: vec![TouchSourceCaps {
                channel: BBO_CHANNEL,
                // A frame only when the top's price or size changes [MKT]; whether changes are
                // batched as depth's are is not stated, so no cadence is claimed.
                cadence: Cadence::Unknown,
                // Its `book_seq`. The pages say sequences are per channel [MKT], and that a bbo
                // frame can arrive before the depth frame covering the same change, so it is not
                // declared comparable with the book's.
                seq_domain: SeqDomain::Own,
                // `timestamp_ms` is the exchange's time of the book's step at `book_seq`, as on
                // depth [MKT]: the step the matching engine made.
                ts_kind: ExchTsKind::MatchingEngine,
                // The public book's best prices; no other order channel is documented [MKT].
                includes_channels: TagSet::of(&[Channel::Public]),
            }],
            books: vec![BookCaps {
                channel: DEPTH_CHANNEL,
                // At most 1,000 levels a side [MKT].
                max_depth: MAX_DEPTH,
                // Changes batched in 100 ms windows, and nothing sent while nothing changes
                // [MKT]: on changes, at most once per window.
                cadence: Cadence::Capped(DEPTH_BATCH),
                // Each frame names the previous frame's `book_seq` (`prev_book_seq`) [WS].
                continuity: Continuity::PrevId,
                // Not windowed: a snapshot carries up to 1,000 levels a side best first, and a
                // side cut there is flagged incomplete, its levels past the deepest unknown
                // [MKT]; the codec drops live levels past it, so a book never shows one.
                windowed: false,
                // Its snapshots come on the socket; a REST book is no base for it [WS].
                rest_anchor: false,
                // The public book; no other order channel is documented [MKT].
                includes_channels: TagSet::of(&[Channel::Public]),
                // Levels and order counts only, their changes netted over 100 ms [MKT]: no
                // order's place in a queue can be followed, so brackets only.
                queue_model: QueueModelQuality::BracketOnly,
            }],
            // Each trade states the resting order's side, so the aggressor is the other, and a
            // UUID trade id [MKT].
            trades: TradeCaps {
                source: FeedSource::Stream,
                aggressor: true,
                trade_id: true,
            },
            // `funding_rate`, `funding_interval_seconds` and `funding_timestamp`, the next
            // boundary [MKT]. The page states no unit for the rate: it is read as a fraction per
            // interval by inference, from the rate being `premium` over a divisor (the sample's
            // is its premium over 60) and capped to a clamp "per settlement" [MKT].
            funding: FundingCaps {
                source: FeedSource::Stream,
                interval_reported: true,
                next_time_reported: true,
            },
            // `open_interest` and `daily_quote_token_volume` [MKT].
            stats: FeedSource::Stream,
            // `mark_price` and `index_price` [MKT].
            mark: FeedSource::Stream,
            index: FeedSource::Stream,
            // `market_stats`' `market_status` and `instrument`'s rows [MKT] (decision 0130).
            status: FeedSource::Stream,
            // Market-data times are Unix milliseconds [REST], [MKT].
            ts_precision: Duration::from_millis(1),
            // One connection carries any subscriptions, up to 1,024 channels [WS]. A
            // subscription takes up to three channels (`MOST_CHANNELS_PER_SUBSCRIPTION`), so a
            // connection is declared to carry at most a third of that many subscriptions; the
            // planner splits a larger set at whichever of the two it would pass first, keeping
            // each market whole.
            topology: ConnTopology::Shared {
                max_subscriptions: Some(max_subscriptions()),
            },
            // No connection lifetime is stated [WS].
            max_conn_lifetime: None,
        },
        limits: vec![
            // Every frame the client sends on a connection counts against 20 a second with a
            // burst of 1,200 [WS]. A window of 1,200 frames a minute never sends more than that
            // bucket allows (at most 1,200 in any minute, and 1,200 more each minute after), and
            // leaves the codec's own resubscribes room after a burst of subscriptions. Pongs to
            // the server's pings are charged too, though the venue does not count them. The
            // separate byte budget states no figure and is not declared.
            RateLimit {
                scope: LimitScope::Connection,
                ops: TagSet::of(&[OpKind::Subscribe, OpKind::Control]),
                per: FRAME_WINDOW,
                units: FRAME_BURST,
            },
            // New connections: 6 a minute per client address, burst 20 [WS]; six a minute never
            // exceeds it. Public reads over REST are free of any budget [RATE].
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Connect]),
                per: Duration::from_secs(60),
                units: CONNECTS_PER_MINUTE,
            },
        ],
        // Recording only: no order path exists (0180 item 7).
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    }
}

/// The most subscriptions one connection is declared to carry.
pub(crate) fn max_subscriptions() -> u32 {
    u32::try_from(MAX_CHANNELS / MOST_CHANNELS_PER_SUBSCRIPTION).unwrap_or(u32::MAX)
}
