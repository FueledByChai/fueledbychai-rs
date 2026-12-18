//! What Monaco offers so far, and the limits it enforces (decision 0003: each value cites its
//! source; decision 0015: order and fill capabilities are declared together or not at all, and
//! this crate declares none yet; decision 0180 item 7: `exec: None` and `Readiness::Record`
//! until its order entry is built).
//!
//! This crate discovers instruments and decodes no feed yet: every feed is declared `None` or
//! empty, as Hibachi's first slice declared what it did not decode, and the market-data codec
//! (FBC-e25h) declares each feed with the code that decodes it. The fields `VenueCaps` makes
//! mandatory that no feed decides take the venue's documented values, or the conservative one
//! where the pages leave a choice.
//!
//! Sources cited, each read 2026-12-17:
//!
//! - [REST] Monaco's REST API page, <https://docs.0xmonaco.com/api-reference.md>, Conventions,
//!   Timestamps: market-data times are Unix milliseconds.
//! - [WS] Monaco's WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>:
//!   "Every message is a JSON text frame tagged by `type`"; one connection carries every
//!   subscription, and "A connection can hold 1,024 channels"; no connection lifetime is stated.
//! - [RATE] Monaco's rate limits page, <https://docs.0xmonaco.com/developers/rate-limits.md>,
//!   Reads: public market data is free of the read budget; it lists no budget for
//!   `GET /api/v1/market/pairs`. Its WebSocket budgets belong to the market-data codec.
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
    ConnTopology, Encoding, FeedSource, FundingCaps, MatchingCaps, MdCaps, Readiness, SpeedBump,
    SpeedBumpScope, StpScope, TradeCaps, VenueCaps,
};

/// The longest hold a deployment may set on an order [BOOK].
const MAX_HOLD_MS: u64 = 100;

/// The most channels one market-data connection holds [WS].
const MAX_CHANNELS: u32 = 1_024;

/// Monaco's capabilities.
pub(crate) fn caps() -> VenueCaps {
    VenueCaps {
        // Market data only, and none decoded yet: order entry is gated on its own build and a
        // testnet run (decision 0180 item 7), so no order or fill capability is declared (0015).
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
            // No feed is decoded yet (FBC-e25h declares each with its codec).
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
            // Discovery's `isActive` is all a consumer has until a feed reports a status.
            status: FeedSource::None,
            // Market-data times are Unix milliseconds [REST].
            ts_precision: Duration::from_millis(1),
            // One connection carries every subscription, up to 1,024 channels [WS].
            topology: ConnTopology::Shared {
                max_subscriptions: Some(MAX_CHANNELS),
            },
            // No connection lifetime is stated [WS].
            max_conn_lifetime: None,
        },
        // No budget is listed for public market data, discovery's one kind of request [RATE];
        // the WebSocket budgets are declared with the codec that opens connections (FBC-e25h).
        limits: Vec::new(),
        // Recording only: no order path exists (0180 item 7).
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    }
}
