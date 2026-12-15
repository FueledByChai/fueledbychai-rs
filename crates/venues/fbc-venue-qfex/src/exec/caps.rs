//! QFEX's order and fill capabilities under decision 0132 item 6's pre-production probe mode
//! and decision 0143 item 2's production one, and, with two values changed, under decision
//! 0166's `production_supervised` and decision 0175's `production_reconnecting`
//! ([`supervised_exec_caps`]), and only there on the factory
//! (decisions 0003, 0015, 0054): each value cites the page it is read from, and where the pages
//! are silent the value is the one under which the OMS and the planner do less. Every other
//! configuration declares `exec: None` (decisions 0117, 0122). The codec with no probe mode
//! (FBC-aecm) is held to these caps by a factory of its tests' own (`tests/unprobed.rs`), which
//! declares them for it; there no departure below applies, and `caps_truthful` breaches nothing.
//! Decision 0166 declares them for that codec under `production_supervised` with the resync's
//! snapshot trustworthy and a 6 s lag bound (its items 5 to 7), every other value as below, and
//! decision 0175 declares the same under `production_reconnecting` (its items 1 and 4).
//!
//! Every value matches what this crate's encoder does (`order.rs` and [`super::QfexExec`]), so
//! a command these caps leave out is refused unsent for the reason they give, and one they
//! declare is sent: decision 0003's `caps_truthful` rule. The departures are
//! `production_probe`'s: the caps are the same there, but without `qfex.exec.production_places`
//! the codec refuses every place, batch place and amend unsent (decision 0145), and with it every
//! place but a post-only GTC or a limit IOC at the instrument's `min_size` (decision 0148 item 4,
//! a second departure from 0003).
//!
//! Sources, named below by their short names, read 2026-11-04 (the enums page again on
//! 2026-12-02):
//!
//! - the trade socket's pages, `https://docs.qfex.com/websocket/channels/trade/<page>` for
//!   `add_order`, `cancel_order`, `get_order`, `get_user_orders`, `cancel_on_disconnect`,
//!   `authenticate` and `order` (order responses);
//! - the [trade AsyncAPI](https://docs.qfex.com/websocket/trade.yaml) ("the AsyncAPI"): its
//!   `AddOrderCommand`, `CancelOnDisconnectCommand`, `OrderResponse` and `FillResponse`;
//! - the [enums page](https://docs.qfex.com/api-reference/enums), the
//!   [order-types page](https://docs.qfex.com/qfex/order-types), the
//!   [architecture page](https://docs.qfex.com/qfex/architecture) and the
//!   [fees page](https://docs.qfex.com/qfex/fees);
//! - FBC-9sk2's captures of QFEX production under decision 0148 (FBC-jdj7), each a directory of
//!   `fixtures/qfex/exec-recorded/` with the run's report and evidence: `drop-production/` (the
//!   drop test), `places-production/` (the crossing post-only and the taker IOC) and
//!   `pages-production/` (stage three's places, cancels and pages), whose README each says
//!   what the run showed and what it did not measure. Their every id is blanked and every
//!   amount zeroed; each fee is kept as its sign.

use core::time::Duration;

use fbc_core::{
    AckModel, CancelOnDisconnect, Channel, ExecCaps, Feature, FillCaps, FillSource, NonceScope,
    OrderCaps, OrderKindTag, OrderingKey, RefKind, SnapshotReads, SnapshotSource, Support, TagSet,
    TifTag, VenueFeeSign,
};

use super::ids::CLIENT_ID_FORMAT;

/// How long after an `ACK` whoever waits for a refusal allows for it, the caps' window: fbc-oms
/// cancels an unflagged crossing IOC nothing has filled no sooner (decision 0156 item 5), the
/// conformance suite's `two_phase_ack` waits it out (decision 0085), and `production_supervised`
/// and `production_reconnecting` take no shorter request deadline (decision 0166 item 3). It
/// decides nothing this codec reads: a `CANCELLED` refuses a place by its `request_id`, however
/// late it comes (decision 0177).
///
/// It is QFEX's 500 ms speed bump ([`crate::probe::SPEED_BUMP`]) plus a margin of 1 s, sized by
/// FBC-jdj7 from the place stages' measured `ACK` times (decision 0132 item 6). On the run's
/// journal clock, from each `add_order`'s write to its `ACK`'s arrival, the 12 post-only places,
/// which wait in no hold, were acknowledged in 109 ms to 161 ms, and the 4 other places in
/// 613 ms to 624 ms, each after the 500 ms hold
/// (`fixtures/qfex/exec-recorded/places-production/evidence.json`, `stage_two`'s `ack_latency`;
/// its README). The one refusal after an `ACK` the run saw, a crossing post-only's `CANCELLED`,
/// carried exactly its `ACK`'s `update_time` in the owner's journal of the run
/// (the committed frames zero it), and came as the frame right after it
/// (`places-production/`'s `-019-` and `-020-`). The 1 s margin is eight times the longest
/// answer measured past the hold (124 ms) and six times the slowest post-only `ACK` (161 ms).
pub const RISK_REJECT_WINDOW: Duration = Duration::from_millis(1_500);

/// The snapshot lag bound under `production_supervised` (decision 0166 item 7, augmenting
/// decision 0109): an upper bound, not a measured lag. Every comparison of the place-stage run
/// agreed at its first read, the largest ending 2199 ms after its submit, speed bump included
/// (`fixtures/qfex/exec-recorded/drop-production/evidence.json`, its `first_agreed_ms`), and 6 s
/// is over 2.7 times that, Paradex's bound too; a longer bound only keeps an ended order counting
/// longer (0109's Alternatives).
pub const SUPERVISED_SNAPSHOT_LAG_BOUND: Duration = Duration::from_secs(6);

/// What order entry offers under `production_supervised` (decision 0166 item 5), and under
/// `production_reconnecting` (decision 0175 item 1, its item 4 the resync's trust): the probe's
/// caps ([`probe_exec_caps`]), every value with its citation, but for the resync's snapshot
/// source and its lag bound. Its ceiling stays `Readiness::Record` (`src/caps.rs`).
pub fn supervised_exec_caps() -> ExecCaps {
    let probe = probe_exec_caps();
    ExecCaps {
        order: OrderCaps {
            // Decision 0166 item 6, amending decision 0132 item 5's declaration as 0094 did: one
            // snapshot an epoch, read after the arm before any place, its page empty and its REST
            // positions counting no open order (fence (b)). Under production_supervised that is
            // one snapshot a process (fence (a)), of an account holding no position; under
            // production_reconnecting every epoch has its own, seeding the positions it states
            // (decision 0175 items 2 to 4), and the trust rests on the consumer's floor and
            // position check too (its item 6). An empty page is what is measured,
            // as 10 of 10 resyncs of the place-stage run showed (`fixtures/qfex/exec-recorded/
            // drop-production/report.md`).
            snapshot_source: SnapshotSource::Trustworthy,
            // Decision 0166 item 7: 6 s, over 2.7 times the largest first agreeing read of the
            // place-stage run (`drop-production/evidence.json`'s `first_agreed_ms`).
            snapshot_lag_bound: SUPERVISED_SNAPSHOT_LAG_BOUND,
            ..probe.order
        },
        ..probe
    }
}

/// What the probe's order entry offers and what its fills report, every field declared.
pub fn probe_exec_caps() -> ExecCaps {
    ExecCaps {
        order: OrderCaps {
            // Decision 0132's v1 scope: limit GTC or IOC, and post-only GTC. The enums page
            // and the AsyncAPI's `AddOrderCommand` list MARKET too, which v1 does not send.
            kinds: TagSet::of(&[OrderKindTag::Limit]),
            // The enums page's OrderTimeInForce lists FOK too, which v1 does not send.
            tifs: TagSet::of(&[TifTag::Gtc, TifTag::Ioc]),
            // No page names a channel but the public book.
            channels: TagSet::of(&[Channel::Public]),
            // The `ALO` order type, "add liquidity only" (enums page, order-types page).
            post_only: true,
            // `add_order` shows `reduce_only` as `0` in its example and as a boolean in its
            // samples, and the AsyncAPI's `AddOrderCommand` does not define it: not sent until
            // a capture settles it.
            reduce_only: false,
            // The order-types page admits ALO with GTC only, and the encoder refuses an ALO
            // IOC as this conflict.
            flag_conflicts: vec![(Feature::PostOnly, Feature::Ioc)],
            // `modify_order` is refused until a capture settles whether its quantity is the
            // total or the remaining (the enums page names `CANNOT_MODIFY_PARTIAL_FILL`), as
            // the owner chose (decision 0132); the place stages sent no modify, and the
            // modify_order page's example answers with a new `order_id` (FBC-jdj7's notes).
            amend: None,
            // `cancel_order` with `cancel_order_id_type` `order_id` "cancels exactly one
            // order"; one by client id "may cancel multiple orders" of the symbol (decision
            // 0132 item 8). Stage three cancelled P1 to P3 this way, each answered by a
            // `CANCELLED` naming its order (`fixtures/qfex/exec-recorded/pages-production/`).
            cancel_refs: TagSet::of(&[RefKind::Venue]),
            // The `get_order` page: it takes a `symbol` and an `order_id`, never a client id. The
            // page and the trade AsyncAPI, read 2026-12-11, answer it in a `get_order_response`,
            // which no capture shows: the codec reads one and pushes nothing, so a query ends
            // `Unknown` at its deadline (decision 0156's Consequences, FBC-1ef2).
            query_refs: TagSet::of(&[RefKind::Venue]),
            // A cancel names the venue's order id (the `cancel_order` page), which only the
            // order's `ACK` carries (the `order` page).
            cancel_before_ack: false,
            // QFEX signs no order frame: the `cancel_order` and `add_order` pages and the
            // AsyncAPI's `AddOrderCommand` carry no signature, and the HMAC signs only the
            // authentication (the `authenticate` page, `src/sign`).
            cancel_is_signed: false,
            // No page of the trade socket documents a batch place.
            batch_place: None,
            // Nor a cancel-many: the `cancel_order` page cancels one order a request.
            batch_cancel: None,
            // `cancel_all_orders` exists, but decision 0132 item 6 declares no cancel-all.
            cancel_all_account: Support::Unsupported,
            // Nor `cancel_all_orders` with its symbol filter: decision 0132 item 6 declares
            // no cancel-all.
            cancel_all_instrument: Support::Unsupported,
            // `cancel_on_disconnect`: an armed connection's drop cancels every open order of
            // the authenticated account, "you need to opt in again whenever you reconnect";
            // decision 0132 items 1 and 2 widen 0121's authority for QFEX's arm. The page
            // documents the opt-in and no request that turns it off, and the codec refuses
            // every disarm unsent (decision 0132 item 1): no disarm offered (decision 0141).
            // The drop test showed it on both accounts (`fixtures/qfex/exec-recorded/
            // drop-production/README.md`): an armed connection's graceful close cancelled X,
            // and its abrupt drop cancelled Y. Its reach over an earlier connection's orders and
            // whether arming cancels open orders were not measured, so `AccountWide` stands on
            // decision 0132 item 6, as decision 0166 item 8 keeps it.
            cancel_on_disconnect: CancelOnDisconnect::AccountWide {
                offers_disarm: false,
            },
            // `add_order` answers with an `order_response` whose status is `ACK`, "Order
            // accepted" (enums page), and non-ALO orders wait in a 500 ms speed bump
            // (architecture page): two-phase, with a window longer than the hold (decision 0132
            // item 6). The place stages captured a crossing post-only's `ACK` followed by its
            // `CANCELLED` (`fixtures/qfex/exec-recorded/places-production/`), so an `ACK` is not
            // final; the window is sized from the measured `ACK` times (RISK_REJECT_WINDOW,
            // FBC-jdj7).
            ack: AckModel::TwoPhase {
                risk_reject_window: RISK_REJECT_WINDOW,
            },
            // The one client-id format the encoder writes every `client_order_id` in
            // (FBC-s8wq). QFEX accepted all 16 of the run's client ids at the format's full
            // length, 36 characters (`fixtures/qfex/exec-recorded/places-production/README.md`).
            client_id: CLIENT_ID_FORMAT,
            // Every `ACK` (16), end (12) and fill (4) the place stages captured echoed its
            // client id byte for byte (`fixtures/qfex/exec-recorded/places-production/
            // README.md` and `evidence.json`, decision 0132 item 8, FBC-jdj7). That is the live
            // `order_response` and `fill_response` frames only: the `get_user_trades` rows QFEX
            // production answered carried no `client_order_id` (`drop-production/README.md`),
            // so a replayed fill is bound to our order by its venue id and names no client id
            // (`resync.rs`).
            cid_echoed_on_events: true,
            // The `add_order`, `cancel_order` and `get_order` pages carry no nonce; the nonces
            // the `authenticate` page signs are random per connection, not per order.
            nonce_scope: NonceScope::None,
            // The AsyncAPI's `OrderResponse` carries no sequence, and no page says its
            // `update_time` orders an order's updates: only a terminal state wins. The captures
            // zero `update_time`, so they cannot say either: not measured (FBC-jdj7).
            ordering_key: OrderingKey::None,
            // Decision 0132 item 5: offset pages with no as-of time, count or has-more field.
            // Decision 0166 item 6 declares it trustworthy under `production_supervised`, on an
            // empty and flat start, and decision 0175 item 4 under `production_reconnecting`, on
            // a start with no order open (`supervised_exec_caps`), and no other mode.
            snapshot_source: SnapshotSource::Untrustworthy,
            // Decision 0132 item 5's three reads: `get_user_orders` pages, REST positions and
            // trade pages.
            snapshot_reads: SnapshotReads::Separate,
            // The Unknown ladder reads it only from a trustworthy source (decision 0109), and
            // zero leaves 0157's retention floor at the consumer's resync bound. Decision 0166
            // item 7 sets 6 s under `production_supervised`, from the place stages' comparisons,
            // and `production_reconnecting` takes it (`supervised_exec_caps`); under either probe mode it stays zero.
            snapshot_lag_bound: Duration::ZERO,
            // Decision 0171 item 2, the owner's choice (a): no resync mid-epoch in any mode
            // (`supervised_exec_caps` takes this). Under `production_supervised` decision 0166
            // item 4's fence (b) ends the epoch on any row or a position not flat, under
            // `production_reconnecting` decision 0175 item 3 on any row, and with no
            // mode decision 0164 item 8 forgets at `ResyncEnd` every order its pages do not list
            // open, a resting order of ours a lagging page leaves out included.
            resync_on_demand: Support::Unsupported,
            // The AsyncAPI's `OrderResponse` echoes the order `type` (so ALO), and every
            // `order_response` and page row the place stages captured carries `type` (`ALO` or
            // `LIMIT`), `time_in_force` and `reduce_only` (`fixtures/qfex/exec-recorded/
            // drop-production/`, `places-production/`, `pages-production/`; FBC-jdj7): each is
            // decoded where a row states it.
            events_echo_flags: true,
            // No order is signed (`cancel_is_signed` above: the `add_order` and
            // `cancel_order` pages), so none waits for a signature.
            sign_cost_hint_us: 0,
        },
        fills: FillCaps {
            // The `fills` channel's `fill_response` (the AsyncAPI's `FillResponse`).
            source: FillSource::Native,
            // The AsyncAPI's `FillResponse` names no liquidity: its `execution_type` is NEW or
            // LIQUIDATION and its `aggressor_side` is not said to be ours. The place stages
            // captured only taker fills, whose `aggressor_side` was their `side`, and no maker
            // fill (`fixtures/qfex/exec-recorded/places-production/README.md`): not measured.
            liquidity_flag: false,
            // The AsyncAPI's `FillResponse` has a `realised_pnl`, a number no page describes,
            // and the captures zero it: not claimed.
            realized_pnl: false,
            // The AsyncAPI's `FillResponse` has no funding member.
            realized_funding: false,
            // The fees page describes every fee, maker and taker, as one we pay, from 0.00%,
            // with no rebate; and each taker fill the place stages captured kept its `fee` as
            // its sign, `1`, a fee we paid (`fixtures/qfex/exec-recorded/places-production/
            // README.md`, decision 0004, FBC-jdj7).
            fee_sign: VenueFeeSign::PositiveIsCost,
            // The AsyncAPI's `FillResponse` names no fee currency, and the captured
            // `fill_response`s carry no currency member (`places-production/`).
            fee_asset_reported: false,
            // `trade_id`, which decision 0132 item 5 keys fills by: each `get_user_trades` row
            // naming an order of ours carried the `trade_id` one of our `fill_response`s
            // carried, exactly (`fixtures/qfex/exec-recorded/places-production/README.md`).
            fill_id: true,
            // The order page: "Live updates are not a replay of missed events". No capture
            // reconnected with a fill missed: not measured.
            replays_fills_on_reconnect: false,
        },
        // The `authenticate` page states only the one-minute authentication deadline and that the
        // server keeps an authenticated connection alive with periodic WebSocket pings, with no
        // lifetime. The hour-long production hold saw no server close; the earlier run's close came
        // during a QFEX outage (`fixtures/qfex/exec-recorded/hold-production/README.md`, decision
        // 0146). A longer lifetime was not measured: no rotation (decision 0160).
        max_conn_lifetime: None,
    }
}
