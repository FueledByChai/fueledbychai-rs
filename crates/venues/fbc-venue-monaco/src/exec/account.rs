//! What Monaco says of the account, read exactly: the private channels' events (their payloads
//! are <https://docs.0xmonaco.com/reference/details/ws-account.md>, [ACCOUNT]) and the rows of its
//! REST lists (`UserTrade`, `Position` and `GetOrderResponse` in its OpenAPI document), each read
//! 2026-12-22. A frame's keys are snake_case and a REST row's camelCase.
//!
//! In every one of them `null` is read as a member left out, since a member's absence is given no
//! meaning of its own here: one that is needed refuses the row, and one that is not is not stated.

use fbc_core::{
    AssetSym, CancelReason, CidMatch, DecodeError, DecodeScope, ExchNs, ExchTsKind, Fee, FillEvent,
    FillIdent, FillOrigin, InstrumentId, InstrumentSpec, Liquidity3, Lots, OrderUpdate, PxExact,
    Side, SignedLots, SpecTable, Ticks, VenueFillKind, VenueMeta, VenueNativeId, VenueOrderState,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

use super::order::{self, optional};
use crate::md::canonical_uuid;
use crate::md::json::{Obj, malformed, object, positive_size, rfc3339, signed, size, text};
use crate::md::json::{uint, unsigned};

/// The market of `specs` whose pair is `pair`.
pub(super) fn market<'s>(specs: &'s SpecTable, pair: &str) -> Option<&'s InstrumentSpec> {
    specs.iter().find(
        |spec| matches!(&spec.native_id, Some(VenueNativeId::Text(id)) if id.eq_ignore_ascii_case(pair)),
    )
}

/// Whose doing an order was.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(super) enum Origin {
    /// The account's own, or one placed for it as an order like any other.
    Account,
    /// The venue's: its fills change the account's position and are on no order of ours (0120).
    Venue(VenueFillKind),
}

impl Origin {
    /// `m["origin"]`: "Absent means not reported", and "a value added later must read as an
    /// origin this client does not know yet, not fail the response".
    pub(super) fn of(m: &Obj) -> Result<Origin, DecodeError> {
        Ok(match optional(m, "origin", Value::as_str)? {
            // An auto-deleveraging close is the venue's risk engine closing a position, as a
            // liquidation is, and fbc-core has the one word for both.
            Some("LIQUIDATION" | "ADL") => Origin::Venue(VenueFillKind::Liquidation),
            Some("RFQ") => Origin::Venue(VenueFillKind::BlockTrade),
            _ => Origin::Account,
        })
    }

    /// The venue's where that was `known` before, since a later word of the order may leave it out.
    pub(super) fn or_known(self, known: Option<Origin>) -> Origin {
        match known {
            Some(venue @ Origin::Venue(_)) => venue,
            _ => self,
        }
    }
}

/// One order as an event states it.
pub(super) struct OrderEvent {
    pub vid: String,
    pub origin: Origin,
    pub meta: VenueMeta,
    pub update: OrderUpdate,
    /// It says that the order was placed.
    pub placed: bool,
    /// The one trade the event covers.
    pub fill: Option<Trade>,
    /// It ended the order without saying how much had filled.
    pub fill_unstated: bool,
}

/// One trade of ours, every value held exactly.
#[derive(Clone, Debug)]
pub(super) struct Trade {
    pub id: String,
    pub px: PxExact,
    /// `px` on the market's grid, where it is on it.
    pub ticks: Option<Ticks>,
    pub qty: Lots,
    pub side: Side,
    pub liquidity: Liquidity3,
    /// Positive when we paid it. It is stated in the quote token, in which the market settles.
    pub fee: Fee,
    pub at: ExchNs,
}

impl Trade {
    /// `px` and `fee` as `row` writes them under those keys: refused when either cannot be held
    /// exactly, never rounded.
    fn priced(
        row: &Obj,
        px: &'static str,
        spec: &InstrumentSpec,
        scope: &DecodeScope<'_>,
    ) -> Result<(PxExact, Option<Ticks>, Fee), DecodeError> {
        let stated = unsigned(text(row, px)?, px)?;
        let exact = PxExact::from_decimal(stated)
            .filter(|_| stated > Decimal::ZERO)
            .ok_or(malformed(px))?;
        let fee = signed(text(row, "fee")?, "fee")?
            .checked_mul(NANOS)
            .filter(|fee| fee.fract().is_zero())
            .and_then(|fee| fee.to_i128())
            .ok_or(malformed("fee"))?;
        let ticks = spec.price_grid.ticks_exact(exact);
        Ok((exact, ticks, scope.fee(fee, spec.settle_ccy)?))
    }
}

/// `m[key]` as an order, trade or position id, in the form Monaco writes one.
pub(super) fn id<'a>(m: &'a Obj, key: &'static str) -> Result<&'a str, DecodeError> {
    let id = text(m, key)?;
    match canonical_uuid(id) {
        Some(canonical) if canonical == id => Ok(id),
        _ => Err(malformed(key)),
    }
}

/// The order event `data` holds, `{"order_id","event_type","timestamp","data"}`, on `spec`'s
/// market. `row` is its nested object, and `known` whose doing the order was where that is held.
pub(super) fn order_event(
    data: &Obj,
    row: &Obj,
    known: Option<Origin>,
    spec: &InstrumentSpec,
    scope: &DecodeScope<'_>,
) -> Result<OrderEvent, DecodeError> {
    let vid = id(data, "order_id")?;
    if text(row, "order_id")? != vid {
        return Err(malformed("order_id"));
    }
    let lots = |key| {
        optional(row, key, Value::as_str)?
            .map(|q| size(q, spec, key))
            .transpose()
    };
    let filled = |key| lots(key)?.ok_or(malformed(key));
    let kind = text(data, "event_type")?;
    let fills = matches!(
        kind,
        "OrderMatched" | "OrderPartiallyFilled" | "OrderFilled"
    );
    let (state, cum) = match kind {
        // A replacement carries over what its original had filled.
        "OrderPlaced" => (
            VenueOrderState::Open,
            Some(lots("filled_quantity")?.unwrap_or(Lots::ZERO)),
        ),
        "OrderMatched" | "OrderPartiallyFilled" => {
            (VenueOrderState::Open, Some(filled("filled_quantity")?))
        }
        "OrderFilled" => (VenueOrderState::Filled, Some(filled("filled_quantity")?)),
        "OrderPartiallyCancelled" => (VenueOrderState::Open, Some(filled("filled_quantity")?)),
        "OrderCancelled" => {
            let why = optional(row, "terminal_reason", Value::as_str)?;
            let ended = order::state("CANCELLED", why).ok_or(malformed("terminal_reason"))?;
            (ended, Some(filled("filled_quantity")?))
        }
        // "An `IOC` that cannot fill at all" is accepted, then rejected: it ended unfilled.
        "OrderRejected" => {
            let ended = match optional(row, "time_in_force", Value::as_str)? {
                Some("IOC") => VenueOrderState::Canceled(CancelReason::Unfilled),
                _ => order::state("REJECTED", None).ok_or(malformed("event_type"))?,
            };
            (ended, Some(filled("total_filled")?))
        }
        // "These keys are always present and carry `null` when there is no value".
        "OrderExpired" => (VenueOrderState::Expired, lots("filled_quantity")?),
        _ => return Err(malformed("event_type")),
    };
    let side = side(row, "side", ["BUY", "SELL"])?;
    let origin = Origin::of(row)?.or_known(known);
    let px = order::limit(row, spec, origin)?;
    let qty = positive_size(text(row, "quantity")?, spec, "quantity")?;
    if cum.is_some_and(|cum| cum > qty) {
        return Err(malformed("filled_quantity"));
    }
    let flag = |key| optional(row, key, Value::as_bool);
    let meta = VenueMeta {
        exch_ts: Some(rfc3339(text(data, "timestamp")?, "timestamp")?),
        exch_ts_kind: ExchTsKind::Publish,
        venue_seq: optional(row, "version", Value::as_u64)?,
    };
    Ok(OrderEvent {
        vid: vid.to_owned(),
        origin,
        meta,
        update: OrderUpdate {
            cid: cid(row, "client_order_id", scope)?,
            vid: Some(order::venue_id(data, "order_id", scope)?),
            inst: spec.id,
            side,
            state,
            cum_filled: cum.unwrap_or(Lots::ZERO),
            px,
            qty: Some(qty),
            post_only: flag("post_only")?,
            reduce_only: flag("reduce_only")?,
        },
        placed: kind == "OrderPlaced",
        fill: if fills {
            covered(row, spec, side, scope)?
        } else {
            None
        },
        fill_unstated: cum.is_none(),
    })
}

/// The one trade a fill event covers; none when it covers none, or several, of which it gives only
/// the first one's id and price with the sum of their sizes and fees [ACCOUNT].
fn covered(
    row: &Obj,
    spec: &InstrumentSpec,
    side: Side,
    scope: &DecodeScope<'_>,
) -> Result<Option<Trade>, DecodeError> {
    if uint(row, "trades_count")? != 1 {
        return Ok(None);
    }
    let (px, ticks, fee) = Trade::priced(row, "execution_price", spec, scope)?;
    Ok(Some(Trade {
        id: id(row, "trade_id")?.to_owned(),
        px,
        ticks,
        qty: positive_size(text(row, "last_fill_quantity")?, spec, "last_fill_quantity")?,
        side,
        liquidity: match text(row, "role")? {
            "maker" => Liquidity3::Maker,
            "taker" => Liquidity3::Taker,
            _ => return Err(malformed("role")),
        },
        fee,
        at: rfc3339(text(row, "executed_at")?, "executed_at")?,
    }))
}

fn cid(
    m: &Obj,
    key: &'static str,
    scope: &DecodeScope<'_>,
) -> Result<Option<CidMatch>, DecodeError> {
    Ok(optional(m, key, Value::as_str)?.map(|id| scope.client_order_id(id)))
}

fn side(m: &Obj, key: &'static str, [buy, sell]: [&str; 2]) -> Result<Side, DecodeError> {
    match text(m, key)? {
        s if s == buy => Ok(Side::Buy),
        s if s == sell => Ok(Side::Sell),
        _ => Err(malformed(key)),
    }
}

/// The time and id of a trade-history row, which every row has, on any market.
pub(super) fn trade_key(row: &Obj) -> Result<(&str, ExchNs), DecodeError> {
    let at = rfc3339(text(row, "executedAt")?, "executedAt")?;
    Ok((id(row, "tradeId")?, at))
}

/// A perpetual's row of the trade history.
#[derive(Clone, Debug)]
pub(super) struct Row {
    pub inst: InstrumentId,
    /// The order of ours it filled.
    pub own: String,
    /// The other side's order, when the row says ours was the maker and names it: "A self-trade
    /// reads as MAKER", so its one row then is also all that is said of a taker order of ours.
    pub taker: Option<String>,
    pub trade: Trade,
}

/// The trade-history `row`, on `spec`'s market.
pub(super) fn trade(
    row: &Obj,
    spec: &InstrumentSpec,
    scope: &DecodeScope<'_>,
) -> Result<Row, DecodeError> {
    let (trade, at) = trade_key(row)?;
    let (liquidity, own, taker) = match text(row, "liquidityRole")? {
        "MAKER" => (
            Liquidity3::Maker,
            "makerOrderId",
            optional(row, "takerOrderId", Value::as_str)?,
        ),
        "TAKER" => (Liquidity3::Taker, "takerOrderId", None),
        _ => return Err(malformed("liquidityRole")),
    };
    let (px, ticks, fee) = Trade::priced(row, "price", spec, scope)?;
    Ok(Row {
        inst: spec.id,
        own: id(row, own)?.to_owned(),
        taker: taker.map(str::to_owned),
        trade: Trade {
            id: trade.to_owned(),
            px,
            ticks,
            qty: positive_size(text(row, "quantity")?, spec, "quantity")?,
            side: side(row, "side", ["Buy", "Sell"])?,
            liquidity,
            fee,
            at,
        },
    })
}

/// `trade` on `inst`, of the order `vid` placed as `cid` by `origin`, as the fill it is. Refused
/// when it is of an order and off the market's grid.
pub(super) fn fill(
    trade: &Trade,
    inst: InstrumentId,
    vid: &str,
    (cid, origin): (Option<CidMatch>, Origin),
    replay: bool,
    scope: &DecodeScope<'_>,
) -> Result<(VenueMeta, FillEvent), DecodeError> {
    let origin = match origin {
        Origin::Venue(kind) => FillOrigin::Venue { kind, px: trade.px },
        Origin::Account => FillOrigin::Order {
            cid,
            px: trade.ticks.ok_or(malformed("execution price"))?,
        },
    };
    let event = FillEvent {
        ident: FillIdent::Venue {
            fill: scope.fill_id(&trade.id)?,
            vid: Some(scope.venue_order_id(vid)?),
            cum_after: None,
        },
        origin,
        inst,
        side: trade.side,
        qty: trade.qty,
        liquidity: trade.liquidity,
        fee: trade.fee,
        realized_pnl: None,
        realized_funding: None,
        replay,
    };
    let meta = VenueMeta {
        exch_ts: Some(trade.at),
        exch_ts_kind: ExchTsKind::MatchingEngine,
        venue_seq: None,
    };
    Ok((meta, event))
}

/// Billionths, the unit of a fee and of a balance.
const NANOS: Decimal = Decimal::from_parts(1_000_000_000, 0, 0, false, 0);

/// One position: a pair can have several, one for each risk bucket.
#[derive(Clone, PartialEq, Debug)]
pub(super) struct Held {
    pub inst: InstrumentId,
    /// Nothing once it has ended, whatever size the row states: "on a terminal frame, the lifetime
    /// reduced quantity".
    pub qty: SignedLots,
    pub entry: Option<PxExact>,
    pub ended: bool,
    /// Its revision; "Only a positive version ranks".
    pub version: Option<u64>,
    /// A live frame stated it on this connection.
    pub live: bool,
}

/// The names a position's fields have in a frame, and in a REST row.
pub(super) struct Names {
    pub id: &'static str,
    pub pair: &'static str,
    entry: &'static str,
}
pub(super) const FRAME: Names = Names {
    id: "position_id",
    pair: "trading_pair_id",
    entry: "entry_price",
};
pub(super) const ROW: Names = Names {
    id: "positionId",
    pair: "tradingPairId",
    entry: "entryPrice",
};

/// The position `row` states on `spec`'s market. "Detect closure from `status`, never from `size`".
pub(super) fn position(
    row: &Obj,
    names: &Names,
    spec: &InstrumentSpec,
) -> Result<Held, DecodeError> {
    let ended = match text(row, "status")? {
        "OPEN" | "LIQUIDATING" => false,
        "CLOSED" | "LIQUIDATED" | "EXPIRED" => true,
        _ => return Err(malformed("status")),
    };
    let side = side(row, "side", ["LONG", "SHORT"])?;
    let held = size(text(row, "size")?, spec, "size")?;
    let entry = optional(row, names.entry, Value::as_str)?
        .map(|px| unsigned(px, names.entry))
        .transpose()?;
    Ok(Held {
        inst: spec.id,
        qty: if ended {
            SignedLots(0)
        } else {
            SignedLots::of(side, held)
        },
        // An average, so it can have more digits than a price holds: then it is not stated.
        entry: entry.and_then(PxExact::from_decimal),
        ended,
        version: optional(row, "version", Value::as_u64)?.filter(|v| *v > 0),
        live: false,
    })
}

/// A margin account's equity and free collateral in billionths, rounded down: they are marks the
/// venue computes to more digits than any token has.
pub(super) fn health(row: &Obj) -> Result<(i128, i128), DecodeError> {
    let nanos = |key| {
        signed(text(row, key)?, key)?
            .checked_mul(NANOS)
            .and_then(|v| v.floor().to_i128())
            .ok_or(malformed(key))
    };
    Ok((nanos("equity")?, nanos("free_collateral")?))
}

/// The one asset every market of `specs` settles in, which is what Monaco's collateral is; none
/// when they differ or there is no market.
pub(super) fn collateral(specs: &SpecTable) -> Option<AssetSym> {
    let mut all = specs.iter().map(|spec| spec.settle_ccy);
    let first = all.next()?;
    all.all(|asset| asset == first).then_some(first)
}

/// The nested object of a live frame's `data`.
pub(super) fn nested(data: &Obj) -> Result<&Obj, DecodeError> {
    object(data, "data")
}
