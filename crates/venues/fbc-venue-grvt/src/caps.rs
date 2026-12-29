//! What GRVT offers so far, and the limits it enforces (decision 0003: each value cites its
//! source; decision 0015: order and fill capabilities are declared together or not at all;
//! decision 0194 item 9: `Readiness::Record`). `exec` is `None` here; the factory adds what
//! [`exec::caps`](crate::exec::caps) declares where order entry is on.
//!
//! Where GRVT's pages leave a value open, the conservative one is declared and the comment says so.
//!
//! Sources cited, each read 2026-12-26 but the last, read 2026-12-27:
//!
//! - [API] GRVT's overview, <https://api-docs.grvt.io/>: a feed is "a continuous stream of JSON
//!   objects"; its `event_time` is "in unix nanoseconds"; "For each WebSocket stream, users may
//!   subscribe to multiple feeds"; that time is "stamped by our core cluster", which does not say
//!   at what step; "Sequence Numbers are stamped at the gateway level", each stream's its own. No
//!   connection lifetime is stated.
//! - [STREAMS] GRVT's market-data streams, <https://api-docs.grvt.io/market_data_streams/>: each
//!   stream's rates, depths and fields.
//! - [TRADE] GRVT's trading API, <https://api-docs.grvt.io/trading_api/>: for an order whose
//!   `post_only` is false, "order creation is currently subject to a speedbump of 25ms"; and the
//!   reject reasons `SELF_TRADE_PROTECTION` and `SELF_MATCHED_SUBACCOUNT`, "the order matched with
//!   another order from the same sub account".
//! - [MD] GRVT's market data API, <https://api-docs.grvt.io/market_data_api/>: its ticker call has
//!   "the standard rate limit for this endpoint, per IP address"; its funding call's rate is in
//!   "percentage points", each interval's.
//! - [RATE] GRVT's rate limits,
//!   <https://help.grvt.io/en/articles/9636566> (dated November 5, 2026): REST market data, "All
//!   Others", 500 a minute at every tier; for the market-data WebSocket, 150 "Concurrent Streams"
//!   and 300 "Subscriptions/min" at every tier, not said to be per connection, address or account.

use core::time::Duration;

use fbc_core::{
    BookCaps, Cadence, Channel, ConnTopology, Continuity, Encoding, ExchTsKind, FeedSource,
    FundingCaps, LimitScope, MatchingCaps, MdCaps, OpKind, QueueModelQuality, RateLimit, Readiness,
    SeqDomain, SpeedBump, SpeedBumpScope, StpScope, TagSet, TouchSourceCaps, TradeCaps, VenueCaps,
};

/// The hold on an order that is not post-only [TRADE].
const HOLD_MS: u64 = 25;

/// The most concurrent market-data streams [RATE], one selector of one stream counted as one. That
/// they are counted per connection is a reading: the page does not say.
pub(crate) const MAX_STREAMS: usize = 150;

/// The most streams one subscription can take: its own, and the ticker its market's trading status
/// comes from ([`crate::md`]).
const STREAMS_A_SUBSCRIPTION: usize = 2;

/// The most subscriptions a connection is declared to carry: as many as fit within
/// [`MAX_STREAMS`] whatever they are.
pub(crate) const MAX_SUBSCRIPTIONS: usize = MAX_STREAMS / STREAMS_A_SUBSCRIPTION;

/// The market-data WebSocket subscriptions a minute [RATE].
const SUBSCRIPTIONS_PER_MINUTE: u32 = 300;

/// How often the book stream sends, at the rate the codec asks for [STREAMS].
const BOOK_PULSE: Duration = Duration::from_millis(50);

/// The market-data REST requests a minute, the instrument, mini-ticker and ticker calls apart
/// [RATE].
const REST_PER_MINUTE: u32 = 500;

/// GRVT's capabilities.
pub(crate) fn caps() -> VenueCaps {
    VenueCaps {
        // Market data only: no order or fill capability is declared (0015) unless the configuration turns
        // order entry on (`exec::caps`).
        exec: None,
        matching: MatchingCaps {
            // Every order that is not post-only is held, whether or not it would take [TRADE].
            // `TakersOnly` would leave out the resting ones, so the nearer scope that never
            // understates which orders are held is `AllButCancels`. It counts post-only orders
            // as held though they are not, until FBC-xmll's scope says it exactly (0194).
            speed_bump: Some(SpeedBump {
                delay: Duration::from_millis(HOLD_MS),
                applies_to: SpeedBumpScope::AllButCancels,
            }),
            // The one reject reason that states a reach states the sub-account's [TRADE]; no
            // page says it reaches across the sub-accounts of a main account.
            stp_scope: StpScope::Account,
        },
        md: MdCaps {
            // Every WebSocket message is JSON [API].
            encoding: Encoding::Json,
            // `v1.mini.d` at rate 0, "raw" [STREAMS]: every change, only what changed.
            touch_sources: vec![TouchSourceCaps {
                channel: "v1.mini.d",
                cadence: Cadence::Realtime,
                seq_domain: SeqDomain::Own,
                ts_kind: ExchTsKind::Unknown,
                includes_channels: TagSet::of(&[Channel::Public]),
            }],
            // `v1.book.d`: a snapshot of every level, then the levels that changed, at most once in
            // 50 ms [STREAMS]. GRVT has orders only its own site's users can take
            // (<https://api-docs.grvt.io/trading_streams/>, RPI), and no page says whether the book
            // shows them; it is declared as showing public ones alone until a page or a recording
            // says otherwise.
            books: vec![BookCaps {
                channel: "v1.book.d",
                max_depth: u16::MAX,
                cadence: Cadence::Capped(BOOK_PULSE),
                continuity: Continuity::PrevId,
                windowed: false,
                rest_anchor: false,
                includes_channels: TagSet::of(&[Channel::Public]),
                // Changes are batched, so what happened within a batch is not seen.
                queue_model: QueueModelQuality::BracketOnly,
            }],
            // `v1.trade` [STREAMS]: `is_taker_buyer` gives the aggressor. A `trade_id` is two
            // numbers joined by a hyphen, neither a number nor a UUID, so no `TradeId` holds one
            // and none is reported.
            trades: TradeCaps {
                source: FeedSource::Stream,
                aggressor: true,
                trade_id: false,
            },
            // `v1.ticker.d`: a snapshot was seen on 2026-12-26 to state all three of
            // `funding_rate`, `funding_interval_hours` and `next_funding_time`. The rate is a
            // percentage by [MD] and that day's reading of both, against [STREAMS] and [MD]'s own
            // ticker call, which say centibeeps (`md/ticker.rs`).
            funding: FundingCaps {
                source: FeedSource::Stream,
                interval_reported: true,
                next_time_reported: true,
            },
            // All four from `v1.ticker.d` [STREAMS]; the open interest is rounded down to whole
            // size steps, since it is stated finer than one.
            stats: FeedSource::Stream,
            mark: FeedSource::Stream,
            index: FeedSource::Stream,
            status: FeedSource::Stream,
            // `event_time` is in Unix nanoseconds [API].
            ts_precision: Duration::from_nanos(1),
            // One connection carries many streams and feeds [API], up to [RATE]'s 150, which hold
            // this many subscriptions whatever they are.
            topology: ConnTopology::Shared {
                max_subscriptions: Some(MAX_SUBSCRIPTIONS as u32),
            },
            // No connection lifetime is stated [API].
            max_conn_lifetime: None,
        },
        limits: vec![
            // Discovery's one request is among [RATE]'s "All Others". [RATE] does not say what a
            // public request is counted by; [MD] says a market-data call's limit is per IP address.
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Rest]),
                per: Duration::from_secs(60),
                units: REST_PER_MINUTE,
            },
            // [RATE] does not say what these are counted by either. Per IP address is the widest a
            // public connection can be told by, so it never lets more through than another reading.
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Subscribe]),
                per: Duration::from_secs(60),
                units: SUBSCRIPTIONS_PER_MINUTE,
            },
        ],
        // Market data only, as `exec` is; the factory adds `exec::limits` with it.
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    }
}
