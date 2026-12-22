//! One order as Monaco's order reads give it (`GetOrderResponse` in its OpenAPI document), read
//! exactly: for an order query, the resync and the codec's own reads.
//!
//! Every property of it is nullable, and `null` is read as a property left out: one the snapshot
//! needs refuses the row, and one it can do without is not stated. Statuses and terminal reasons
//! are those of Monaco's order-lifecycle page,
//! <https://docs.0xmonaco.com/reference/details/order-lifecycle.md>, read 2026-12-17.

use fbc_core::{
    CancelReason, DecodeError, DecodeScope, InstrumentSpec, RejectKind, Side, TerminalReject,
    Ticks, VenueMeta, VenueOrderId, VenueOrderSnapshot, VenueOrderState,
};
use serde_json::Value;

use super::account::Origin;
use crate::md::canonical_uuid;
use crate::md::json::{Obj, malformed, positive_size, price, size, text};

/// Why a cancelled order ended, where fbc-core has a word for it. Every other reason is the
/// venue's: a position that closed too, since the page does not say its orders were reduce-only.
const REASONS: [(&str, CancelReason); 5] = [
    ("USER_REQUESTED", CancelReason::Requested),
    ("CANCEL_ALL_AFTER", CancelReason::Disconnect),
    ("SELF_TRADE_PREVENTION", CancelReason::SelfTrade),
    ("REDUCE_ONLY_EXHAUSTED", CancelReason::ReduceOnly),
    ("LIQUIDATION", CancelReason::Liquidation),
];

/// How an order with `status` stands, cancelled ones for `reason`; `None` for a status the page
/// does not list.
pub(super) fn state(status: &str, reason: Option<&str>) -> Option<VenueOrderState> {
    Some(match status {
        "SUBMITTED" | "PARTIALLY_FILLED" => VenueOrderState::Open,
        "FILLED" | "SETTLED" | "SETTLED_ON_CHAIN" => VenueOrderState::Filled,
        "CANCELLED" => {
            let known = REASONS.iter().find(|(name, _)| Some(*name) == reason);
            VenueOrderState::Canceled(known.map_or(CancelReason::Venue, |(_, why)| *why))
        }
        // "Accepted, then refused before any fill", with no code to say why.
        "REJECTED" => {
            return TerminalReject::new(RejectKind::Other).map(VenueOrderState::Rejected);
        }
        "EXPIRED" => VenueOrderState::Expired,
        _ => return None,
    })
}

/// `m[key]` as `read` takes it, `None` when it is absent or `null`.
pub(super) fn optional<'a, T>(
    m: &'a Obj,
    key: &'static str,
    read: impl FnOnce(&'a Value) -> Option<T>,
) -> Result<Option<T>, DecodeError> {
    m.get(key)
        .filter(|v| !v.is_null())
        .map(|v| read(v).ok_or(malformed(key)))
        .transpose()
}

/// The order id `m[key]`, in the form Monaco writes one, which is the form a cancel names it in.
pub(super) fn venue_id(
    m: &Obj,
    key: &'static str,
    scope: &DecodeScope<'_>,
) -> Result<VenueOrderId, DecodeError> {
    let id = text(m, key)?;
    if canonical_uuid(id).is_none_or(|canonical| canonical != id) {
        return Err(malformed(key));
    }
    scope.venue_order_id(id).map_err(|_| malformed(key))
}

/// The limit price `row` states, on `spec`'s grid; none where it states none, or for an order of the
/// venue's own that is off the grid. Such an order is none of ours, and its fills state their own
/// price, so refusing it for this one would only lose them.
pub(super) fn limit(
    row: &Obj,
    spec: &InstrumentSpec,
    origin: Origin,
) -> Result<Option<Ticks>, DecodeError> {
    let Some(px) = optional(row, "price", Value::as_str)? else {
        return Ok(None);
    };
    match (price(px, spec, "price"), origin) {
        (Err(_), Origin::Venue(_)) => Ok(None),
        (px, _) => px.map(Some),
    }
}

/// The order `row` is, placed by `origin`, and its `version` as the sequence it is stated at. Refused unless it is a
/// perpetual's order on `pair`, the pair of `spec`, with each value exact: a price on its grid, a
/// quantity in its steps and no more filled than that.
pub(super) fn read(
    row: &Obj,
    pair: &str,
    spec: &InstrumentSpec,
    origin: Origin,
    scope: &DecodeScope<'_>,
) -> Result<(VenueMeta, VenueOrderSnapshot), DecodeError> {
    if text(row, "tradingPairId")? != pair {
        return Err(malformed("tradingPairId"));
    }
    if text(row, "tradingMode")? != "MARGIN" {
        return Err(malformed("tradingMode"));
    }
    let side = match text(row, "side")? {
        "BUY" => Side::Buy,
        "SELL" => Side::Sell,
        _ => return Err(malformed("side")),
    };
    let px = limit(row, spec, origin)?;
    // A limit order states its price and a market order has none.
    match (text(row, "orderType")?, px, origin) {
        ("LIMIT", Some(_), _) | ("LIMIT", None, Origin::Venue(_)) | ("MARKET", None, _) => {}
        _ => return Err(malformed("orderType")),
    }
    let qty = positive_size(text(row, "quantity")?, spec, "quantity")?;
    let cum_filled = size(text(row, "filledQuantity")?, spec, "filledQuantity")?;
    if cum_filled > qty {
        return Err(malformed("filledQuantity"));
    }
    let reason = optional(row, "terminalReason", Value::as_str)?;
    let snapshot = VenueOrderSnapshot {
        cid: optional(row, "clientOrderId", Value::as_str)?.map(|id| scope.client_order_id(id)),
        vid: venue_id(row, "id", scope)?,
        inst: spec.id,
        side,
        state: state(text(row, "status")?, reason).ok_or(malformed("status"))?,
        px,
        qty,
        cum_filled,
        post_only: optional(row, "postOnly", Value::as_bool)?,
        reduce_only: optional(row, "reduceOnly", Value::as_bool)?,
    };
    let meta = VenueMeta {
        venue_seq: optional(row, "version", Value::as_u64)?,
        ..VenueMeta::NONE
    };
    Ok((meta, snapshot))
}
