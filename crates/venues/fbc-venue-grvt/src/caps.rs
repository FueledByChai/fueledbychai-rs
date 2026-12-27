//! What GRVT offers so far, and the limits it enforces (decision 0003: each value cites its
//! source; decision 0015: order and fill capabilities are declared together or not at all;
//! decision 0194 item 9: `exec: None` and `Readiness::Record` until its order entry is built).
//!
//! This crate discovers instruments and decodes no feed yet: every feed is declared `None` or
//! empty, and the market-data codec (FBC-asng) declares each with the code that decodes it. The
//! fields `VenueCaps` makes mandatory that no feed decides take GRVT's documented values, or the
//! conservative one where its pages leave a choice.
//!
//! Sources cited, each read 2026-12-26:
//!
//! - [API] GRVT's overview, <https://api-docs.grvt.io/>: a feed is "a continuous stream of JSON
//!   objects"; its `event_time` is "in unix nanoseconds"; "For each WebSocket stream, users may
//!   subscribe to multiple feeds". No connection lifetime is stated.
//! - [TRADE] GRVT's trading API, <https://api-docs.grvt.io/trading_api/>: for an order whose
//!   `post_only` is false, "order creation is currently subject to a speedbump of 25ms"; and the
//!   reject reasons `SELF_TRADE_PROTECTION` and `SELF_MATCHED_SUBACCOUNT`, "the order matched with
//!   another order from the same sub account".
//! - [MD] GRVT's market data API, <https://api-docs.grvt.io/market_data_api/>: its ticker call has
//!   "the standard rate limit for this endpoint, per IP address".
//! - [RATE] GRVT's rate limits,
//!   <https://help.grvt.io/en/articles/9636566> (dated November 5, 2026): REST market data, "All
//!   Others", 500 a minute at every tier; for the market-data WebSocket, 150 "Concurrent Streams"
//!   and 300 "Subscriptions/min" at every tier, not said to be per connection, address or account.

use core::time::Duration;

use fbc_core::{
    ConnTopology, Encoding, FeedSource, FundingCaps, LimitScope, MatchingCaps, MdCaps, OpKind,
    RateLimit, Readiness, SpeedBump, SpeedBumpScope, StpScope, TagSet, TradeCaps, VenueCaps,
};

/// The hold on an order that is not post-only [TRADE].
const HOLD_MS: u64 = 25;

/// The most concurrent market-data streams [RATE].
const MAX_STREAMS: u32 = 150;

/// The market-data REST requests a minute, the instrument, mini-ticker and ticker calls apart
/// [RATE].
const REST_PER_MINUTE: u32 = 500;

/// GRVT's capabilities.
pub(crate) fn caps() -> VenueCaps {
    VenueCaps {
        // Market data only, and none decoded yet: order entry is gated on its own build
        // (decision 0194 item 9), so no order or fill capability is declared (0015).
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
            // No feed is decoded yet (FBC-asng declares each with its codec).
            touch_sources: Vec::new(),
            books: Vec::new(),
            trades: TradeCaps {
                source: FeedSource::None,
                aggressor: false,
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
            // Discovery's `status` is all a consumer has until a feed reports one.
            status: FeedSource::None,
            // `event_time` is in Unix nanoseconds [API].
            ts_precision: Duration::from_nanos(1),
            // One connection carries many streams and feeds [API]. That [RATE]'s 150 concurrent
            // streams are counted per connection is a reading: it does not say. Its 300
            // subscriptions a minute are FBC-asng's to declare, with the codec that subscribes.
            topology: ConnTopology::Shared {
                max_subscriptions: Some(MAX_STREAMS),
            },
            // No connection lifetime is stated [API].
            max_conn_lifetime: None,
        },
        // Discovery's one request is among [RATE]'s "All Others". [RATE] does not say what a
        // public request is counted by; [MD] says a market-data call's limit is per IP address.
        limits: vec![RateLimit {
            scope: LimitScope::Ip,
            ops: TagSet::of(&[OpKind::Rest]),
            per: Duration::from_secs(60),
            units: REST_PER_MINUTE,
        }],
        // Recording only: no order path exists (0194 item 9).
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    }
}
