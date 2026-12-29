//! What GRVT's order entry can do, and the limits on it (decision 0003: each value cites its
//! source). Where the pages leave a value open the cautious one is declared, and the comment says it
//! is a reading.
//!
//! Sources cited, each page read 2026-12-26 but the last, read 2026-12-27:
//!
//! - [TRADE] GRVT's trading API, <https://api-docs.grvt.io/trading_api/>.
//! - [STREAMS] GRVT's trading streams, <https://api-docs.grvt.io/trading_streams/>.
//! - [API] GRVT's overview, <https://api-docs.grvt.io/>.
//! - [RATE] GRVT's rate limits, <https://help.grvt.io/en/articles/9636566>.
//! - [RUN] The owner's run on production of 2026-12-29, `fixtures/grvt/exec-recorded/run-production/`
//!   (decision 0201).

use core::time::Duration;

use fbc_core::{
    AckModel, CancelOnDisconnect, Channel, ClientIdFormat, DeadManScope, ExecCaps, Feature,
    FillCaps, FillSource, LimitScope, NonceScope, OpKind, OrderCaps, OrderKindTag, OrderingKey,
    RateLimit, RefKind, SnapshotReads, SnapshotSource, Support, TagSet, TifTag, VenueFeeSign,
};

/// The shortest and longest timer sent. [TRADE] takes 1,000 to 300,000 ms, but reads a value up to
/// 1,000 as the end of the timer too, so the shortest is 2 s (decision 0196 item 7).
pub(super) const TIMER: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(300)];

/// A decimal number of at least 2^63 (decision 0197), as [TRADE] asks of a client machine.
pub(super) const CLIENT_ID: ClientIdFormat = ClientIdFormat::U64;

/// How far a read, or a refusal after a `PENDING` answer, may lag what GRVT has done. A reading: no
/// page bounds either. [RUN] saw no list behind the stream, on one quiet market, and that is no reason to
/// shorten it (decision 0201 item 2).
pub(super) const LAG: Duration = Duration::from_secs(10);

/// What GRVT's order entry can do. The factory declares it where the configuration turns order entry on
/// (decision 0194 item 9).
pub fn caps() -> ExecCaps {
    let [min_ttl, max_ttl] = TIMER;
    ExecCaps {
        order: OrderCaps {
            // `is_market` exists [TRADE]; this adapter sends limit orders alone (decision 0194
            // item 2).
            kinds: TagSet::of(&[OrderKindTag::Limit]),
            // `GOOD_TILL_TIME` and `IMMEDIATE_OR_CANCEL` [TRADE]. `FILL_OR_KILL` is left out as
            // market orders are.
            //
            // The first version is for post-only good-till-time and IOC (decision 0194 item 2), but
            // a good-till-time order that is not post-only is declared and encoded too.
            // `flag_conflicts` names features refused together, so nothing here can say "GTC with
            // post-only alone", and refusing a form these values declare would make them untrue.
            tifs: TagSet::of(&[TifTag::Gtc, TifTag::Ioc]),
            // `RETAIL_PRICE_IMPROVEMENT` exists [TRADE] and is not sent (decision 0194 item 2).
            channels: TagSet::of(&[Channel::Public]),
            // `post_only` and `reduce_only` [TRADE].
            post_only: true,
            reduce_only: true,
            // 2032: "Post Only can only be set to true for GTT/AON orders" [TRADE].
            flag_conflicts: vec![(Feature::PostOnly, Feature::Ioc)],
            // GRVT has a replace and bulk orders; neither is sent (decision 0194 item 2).
            amend: None,
            // "Either order_id or client_order_id must be provided", of a cancel and of a read
            // alike [TRADE].
            cancel_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
            query_refs: TagSet::of(&[RefKind::Venue, RefKind::Client]),
            // A cancel by our id stands for its time to live, in which "any order creation with a
            // matching client_order_id will be cancelled and not be added to the GRVT matching
            // engine", for "issues where cancellations might arrive before the corresponding
            // orders" [TRADE]. That is said of the cancel itself, so it is believed over the line of
            // `OrderStatus`, "Before an order is open, it cannot be cancelled", which is of the
            // status alone. It holds for 5 s at most: a create later than that may rest, which is
            // why no answer to a cancel is taken as an order's end.
            cancel_before_ack: true,
            // Only an order carries a signature [TRADE].
            cancel_is_signed: false,
            batch_place: None,
            batch_cancel: None,
            // `cancel_all_orders` "may not match new orders in flight" [TRADE] (decision 0194
            // item 6).
            cancel_all_account: Support::Unsupported,
            cancel_all_instrument: Support::Unsupported,
            // `cancel_on_disconnect` "will cancel all open orders for the specified Sub Account ID"
            // [TRADE] (decision 0196), and [RUN] saw it cancel twice, under a second after its time, at the
            // one length used, 90 s. Its answer says only that it was received, and is taken as
            // the acceptance (0196 item 7).
            cancel_on_disconnect: CancelOnDisconnect::DeadMan {
                scope: DeadManScope::Account,
                min_ttl,
                max_ttl,
            },
            // `PENDING`: "sent to the matching engine and is pending a transition to
            // open/filled/rejected", so a refusal may follow the answer. `OPEN` and `FILLED` are
            // final once the order has an id: "Once an order is open, it cannot be rejected"
            // [TRADE]. The window is a reading, since no page bounds how long an order pends.
            //
            // **A cancel's answer is provisional, never final**: "the request has been successfully
            // received and it will process it in the backend" [TRADE]. So it ends no order (decision
            // 0194 item 5).
            ack: AckModel::TwoPhase {
                risk_reject_window: LAG,
            },
            client_id: CLIENT_ID,
            // `client_order_id` on `v1.order`, `v1.state` and `v1.fill` alike [STREAMS].
            cid_echoed_on_events: true,
            // "Users can randomly generate this value", 32 bits [TRADE].
            nonce_scope: NonceScope::Random,
            // `update_time`: "Time at which the order was updated by GRVT", in nanoseconds, on every
            // state and every order read [TRADE]. A stream's sequence number is the gateway's and an
            // order read has none.
            ordering_key: OrderingKey::VenueTs,
            // No page says how far `open_orders` and `positions` lag, or that they are whole. In [RUN]
            // each agreed with the stream at every one of 12 readings (decision 0201 item 2). An order
            // that ends by its absence keeps what it may have filled on the inventory cap until a read
            // shows it ended (decision 0187), and no read ever shows one GRVT never received. So the
            // consumer's settle time must outlast its orders' expiry: then decision 0198's ending comes
            // first (decision 0201 item 2).
            snapshot_source: SnapshotSource::Trustworthy,
            // Orders and positions are two requests [TRADE].
            snapshot_reads: SnapshotReads::Separate,
            snapshot_lag_bound: LAG,
            // Both lists are asked in the one call, as frames, and reported whole (decision 0171
            // item 2).
            resync_on_demand: Support::Native,
            // `v1.order` holds the whole order, `post_only` and `reduce_only` among it [STREAMS].
            events_echo_flags: true,
            // A reading: it has been measured on neither this crate nor GRVT.
            sign_cost_hint_us: 500,
        },
        fills: FillCaps {
            // `v1.fill` [STREAMS].
            source: FillSource::Native,
            // `is_taker` [STREAMS].
            liquidity_flag: true,
            // `realized_pnl`: "The realized PnL of the trade" [STREAMS].
            realized_pnl: true,
            // No field of a fill states one [STREAMS].
            realized_funding: false,
            // `fee`: "negative if maker rebate applied" [STREAMS].
            fee_sign: VenueFeeSign::PositiveIsCost,
            // `fee_currency`: "The currency of the fee paid on the trade" [STREAMS].
            fee_asset_reported: true,
            // `trade_id`: "globally unique" [STREAMS].
            fill_id: true,
            // A subscription may send past ones first, as many as `num_snapshots` says [STREAMS];
            // no page says which, so none is counted on.
            replays_fills_on_reconnect: false,
        },
        // No page states a connection's lifetime [API].
        max_conn_lifetime: None,
    }
}

/// The window of every limit on requests [RATE].
const WINDOW: Duration = Duration::from_secs(10);

/// The limits on GRVT's order requests. They are the execution limits
/// ([`VenueCaps::exec_limits`](fbc_core::VenueCaps::exec_limits)).
///
/// **GRVT counts each by main account, over all its sub-accounts** and whether sent over HTTP or the
/// WebSocket [RATE]. Nothing here can see what another sub-account's session spends: whoever runs
/// several divides them (decision 0194, Consequences).
pub fn limits() -> Vec<RateLimit> {
    use OpKind::{Cancel, CancelAll, Place, Query, Rest, Subscribe};
    vec![
        // 260 creates for each instrument [RATE].
        RateLimit {
            scope: LimitScope::Pair,
            ops: TagSet::of(&[Place]),
            per: WINDOW,
            units: 260,
        },
        // 2,600 cancels [RATE], counted here over every market. That the timer spends them too is
        // a reading: no page says what it spends, and it is the cancel of every order, so it is
        // counted where a session could least afford to be wrong.
        RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[Cancel, CancelAll]),
            per: WINDOW,
            units: 2_600,
        },
        // 50 reads of one order at tier 1, the lowest of nine [RATE]. A higher tier has more, which
        // nothing here can see. The consumer's queries and the codec's own reads of one order share
        // them.
        RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[Query]),
            per: WINDOW,
            units: 50,
        },
        // 25 of every other read of the account, at tier 1 [RATE]: the lists and histories of the
        // resync and of the looks after it. The login counts here too, though no page says that it
        // does.
        RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[Rest]),
            per: WINDOW,
            units: 25,
        },
        // 30 subscriptions a minute on the trading WebSocket at tier 1 [RATE], three a connection.
        RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[Subscribe]),
            per: Duration::from_secs(60),
            units: 30,
        },
    ]
}
