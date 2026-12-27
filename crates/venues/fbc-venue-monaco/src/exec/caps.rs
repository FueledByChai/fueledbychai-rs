//! What Monaco's order entry can do, and the limits on it (decision 0003: each value cites its
//! source). Where the pages leave a value open the cautious one is declared, and the comment says
//! it is an inference.
//!
//! Sources cited, each read 2026-12-17:
//!
//! - [FIELDS] Order fields, <https://docs.0xmonaco.com/reference/details/order-fields.md>.
//! - [LIFE] Order lifecycle, <https://docs.0xmonaco.com/reference/details/order-lifecycle.md>.
//! - [ORDERS] Manage orders, <https://docs.0xmonaco.com/build/manage-orders.md>.
//! - [RUNBOOK] Market maker runbook,
//!   <https://docs.0xmonaco.com/developers/market-maker-runbook.md>.
//! - [ACCOUNT] The account channel reference,
//!   <https://docs.0xmonaco.com/reference/details/ws-account.md>.
//! - [WS] WebSocket API, <https://docs.0xmonaco.com/reference/websockets.md>.
//! - [RATE] Rate limits, <https://docs.0xmonaco.com/developers/rate-limits.md>.
//! - [SIGN] HTTP message signatures,
//!   <https://docs.0xmonaco.com/reference/http-message-signatures.md>.
//! - [SPEC] The OpenAPI document, <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>.

use core::time::Duration;

use fbc_core::{
    AckModel, CancelOnDisconnect, Channel, Charset, ClientIdFormat, DeadManScope, ExecCaps,
    Feature, FillCaps, FillSource, LimitScope, NonceScope, OpKind, OrderCaps, OrderKindTag,
    OrderingKey, RateLimit, RefKind, SnapshotReads, SnapshotSource, Support, TagSet, TifTag,
    VenueFeeSign,
};

use crate::caps::{FRAME_BURST, FRAME_WINDOW};

/// The shortest and longest timer Monaco keeps: "Timeout 5,000 to 900,000 ms" [ORDERS].
pub(super) const TIMER: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(900)];

/// How a client id is written: "Up to 64 characters from `A-Za-z0-9._:-`" [FIELDS], of which ours
/// use letters and digits, 21 of them.
pub(super) const CLIENT_ID: ClientIdFormat = ClientIdFormat::Alnum {
    max_len: 64,
    charset: Charset::Alphanumeric,
};

/// How far a read may lag what Monaco has done.
pub(super) const LAG: Duration = Duration::from_secs(10);

/// What Monaco's order entry can do. The factory declares it when order entry is configured
/// ([`KEY_EXEC_MODE`](super::KEY_EXEC_MODE)).
pub fn caps() -> ExecCaps {
    let [min_ttl, max_ttl] = TIMER;
    ExecCaps {
        order: OrderCaps {
            // Monaco takes market orders too [FIELDS]; this adapter sends limit orders alone
            // (decision 0180 item 2), so that is what is declared.
            kinds: TagSet::of(&[OrderKindTag::Limit]),
            // `GTC`, `IOC` and `FOK` [FIELDS]. FOK is left out as market orders are.
            //
            // The first version sends post-only GTC and IOC (decision 0180 item 2), but a GTC that
            // is not post-only is declared and encoded too. `flag_conflicts` names features refused
            // together, so nothing here can say "GTC with post-only alone", and refusing a form
            // these values declare would make them untrue.
            //
            // Monaco holds a place that is not post-only before it is queued, for the declared
            // `matching.speed_bump`, and "a cancel, cancel-all or `cancelAllAfter` that runs during
            // its hold does not cancel it" [RUNBOOK]. So a place could come to rest after the timer
            // fired: the session refuses one whose request, with that hold after it, may outlast
            // the dead-man margin (decision 0190).
            tifs: TagSet::of(&[TifTag::Gtc, TifTag::Ioc]),
            // One public book; no other channel is documented.
            channels: TagSet::of(&[Channel::Public]),
            // `postOnly` and `reduceOnly` [FIELDS].
            post_only: true,
            reduce_only: true,
            // `postOnly`: "`LIMIT` with `GTC` only" [FIELDS].
            flag_conflicts: vec![(Feature::PostOnly, Feature::Ioc)],
            // Monaco has a replace and batches; an amend is a cancel and a place, one at a time
            // (decision 0180 items 2 and 4).
            amend: None,
            // "Cancels take the exchange `orderId`" [RUNBOOK], and `GET /orders/{orderId}` reads
            // an order by it. Our client id names neither.
            cancel_refs: TagSet::of(&[RefKind::Venue]),
            query_refs: TagSet::of(&[RefKind::Venue]),
            // Each command is an HTTP request, and none reaches the venue in a known order with
            // another (decision 0181 item 7).
            cancel_before_ack: false,
            // Every request is signed with the session key [SIGN].
            cancel_is_signed: true,
            batch_place: None,
            batch_cancel: None,
            // `batch-cancel-all` takes a pair or none [ORDERS]. Neither is sent: a place still in
            // flight can reach Monaco after one, and rest (decision 0180 item 4).
            cancel_all_account: Support::Unsupported,
            cancel_all_instrument: Support::Unsupported,
            // `cancelAllAfter` "cancels your resting orders at a deadline unless you call again
            // first"; "The account timer and each pair's timer are separate", and a delegated
            // session sets a pair's alone [ORDERS] (decision 0182).
            cancel_on_disconnect: CancelOnDisconnect::DeadMan {
                scope: DeadManScope::Instrument,
                min_ttl,
                max_ttl,
            },
            // The answer comes after matching: its `matchResult` holds the immediate fills, and
            // an IOC that cannot fill is `2xx` with the status `REJECTED` [FIELDS], [LIFE]. No
            // page names a check after it that could still refuse the order.
            ack: AckModel::SinglePhase,
            client_id: CLIENT_ID,
            // "Echoed on every event of an order placed with one" [ACCOUNT].
            cid_echoed_on_events: true,
            // A signature is over a timestamp within 30 s, and "Monaco keeps no nonce or replay
            // cache" [SIGN].
            nonce_scope: NonceScope::None,
            // `version`: "A higher `version` is newer state for that order", on every order event,
            // snapshot row and order read [LIFE].
            ordering_key: OrderingKey::VenueSeq,
            // "the snapshot may lag, since order history is written asynchronously" [RUNBOOK], and
            // "A missing row isn't proof of failure, because reads can lag" (every page): an
            // order's absence proves nothing until FBC-u93h measures it.
            snapshot_source: SnapshotSource::Untrustworthy,
            // Orders and positions are two requests, each answered at its own instant.
            snapshot_reads: SnapshotReads::Separate,
            // An inference: no page bounds the lag. Ten seconds is well past the second or so the
            // runbook's "retry shortly" suggests, until FBC-u93h measures it.
            snapshot_lag_bound: LAG,
            // `MonacoExec` serves one asked mid-epoch (decision 0171 item 2).
            resync_on_demand: Support::Native,
            // `post_only` is "Present only as `true`", and `reduce_only` is on `OrderPlaced`
            // alone [ACCOUNT], so an event without one says nothing of the flag.
            events_echo_flags: false,
            // Measured 2026-12-19 in a release build on an Apple M4 Pro: `Session::request` on
            // `place_post_only`'s body, 100,000 times in a row, took 10 us at the median and
            // 17 us at p99. Five times the median, for a slower host.
            sign_cost_hint_us: 50,
        },
        fills: FillCaps {
            // `OrderPartiallyFilled` and `OrderFilled` on the orders channel [ACCOUNT].
            source: FillSource::Native,
            // `role`: `taker` or `maker` [ACCOUNT].
            liquidity_flag: true,
            // No field of a fill states either [ACCOUNT].
            realized_pnl: false,
            realized_funding: false,
            // `fee`: "Negative means a maker rebate" [ACCOUNT].
            fee_sign: VenueFeeSign::PositiveIsCost,
            // `fee` is "in quote units" [ACCOUNT]; no field names the asset.
            fee_asset_reported: false,
            // `trade_id` [ACCOUNT].
            fill_id: true,
            // "the server does not replay missed frames on reconnect" [WS].
            replays_fills_on_reconnect: false,
        },
        // No page states a connection's lifetime [WS].
        max_conn_lifetime: None,
    }
}

/// The limits on Monaco's order entry: what the account may send over HTTP, and the frames on the
/// private stream's connection. They are the execution limits
/// ([`VenueCaps::exec_limits`](fbc_core::VenueCaps::exec_limits)), a list apart from the market
/// data's, whose connection is another one.
///
/// Each number is "a default that can change per environment" (Monaco's rate-limits page).
///
/// **No limit on new connections is declared.** The runtime charges every HTTP request that
/// finds no kept connection one [`OpKind::Connect`] for the one it opens (0018, 0191). Monaco's 6 a minute counts
/// WebSocket handshakes alone (its WebSocket API page), so declared here it would stop orders after
/// six a minute. The consumer's reconnect pacing bounds the handshakes instead, until FBC-rnol lets
/// a limit say which connections it counts.
///
/// The sign-in's own budget is not here: Monaco counts those requests by client address, apart from
/// the account's (the rate-limits page, Authentication).
pub fn limits() -> Vec<RateLimit> {
    use OpKind::{Cancel, CancelAll, Control, Place, Query, Rest, Subscribe};
    // Each window an account's budget is kept in: "A request must fit both the second and the
    // minute window" [RATE]. Reads have a rate and a burst of 100, which is not declared: thirty
    // in any second never exceeds the rate.
    //
    // The timer spends the cancels' budget: "each call costs one risk-reduction item" ([SPEC], the
    // 429 of `cancel-all-after`).
    let account: [(&[OpKind], u64, u32); 5] = [
        (&[Place], 1, 500),
        (&[Place], 60, 15_000),
        (&[Cancel, CancelAll], 1, 1_000),
        (&[Cancel, CancelAll], 60, 30_000),
        (&[Query, Rest], 1, 30),
    ];
    let mut limits: Vec<_> = account
        .iter()
        .map(|(ops, seconds, units)| RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(ops),
            per: Duration::from_secs(*seconds),
            units: *units,
        })
        .collect();
    // Every frame the client sends on the private stream's connection, as the market data's are
    // counted.
    limits.push(RateLimit {
        scope: LimitScope::Connection,
        ops: TagSet::of(&[Subscribe, Control]),
        per: FRAME_WINDOW,
        units: FRAME_BURST,
    });
    limits
}
