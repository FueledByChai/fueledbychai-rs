//! A fill and a position of the sub-account, as GRVT's private streams and its reads state them
//! alike. Sources, each read 2026-12-26: [STREAMS] <https://api-docs.grvt.io/trading_streams/> and
//! [TRADE] <https://api-docs.grvt.io/trading_api/>.

use fbc_core::{
    AssetSym, CidMatch, DecodeError, DecodeScope, ExchNs, ExchTsKind, ExecEvent, FillEvent,
    FillIdent, FillOrigin, InstrumentSpec, Liquidity3, Lots, Money, PxExact, Side, SignedLots,
    VenueFillKind, VenueMeta, VenueOrderId,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

use super::reply::{ClientId, read_client_id, venue_id};
use crate::md::json::{Obj, boolean, decimal, event_time, lots, malformed, text, ticks};

/// One trade of the account.
#[derive(Clone, Debug)]
pub(super) struct Fill {
    /// GRVT's trade id: "globally unique" [STREAMS], and the same live and in the history.
    pub id: String,
    pub at: ExchNs,
    /// Whose order it filled, by the client id it carries ([`owner`]).
    pub cid: Option<CidMatch>,
    pub vid: Option<VenueOrderId>,
    pub event: FillEvent,
}

impl Fill {
    /// `event_time` is taken for the time of the trade: "All trades sharing a single taker execution
    /// share the same ... event_time" [STREAMS]. A reading: the field alone is "Time at which the
    /// event was emitted". A replayed fill with no such time could not be counted at all.
    pub(super) fn meta(&self) -> VenueMeta {
        VenueMeta {
            exch_ts: Some(self.at),
            exch_ts_kind: ExchTsKind::MatchingEngine,
            venue_seq: None,
        }
    }
}

/// Whose the order of the fill `row` is by its client id, none when it carries none; and that id where
/// it may have been rounded, which says nothing of whose it is.
pub(super) fn owner(row: &Obj, scope: &DecodeScope<'_>) -> (Option<CidMatch>, Option<u64>) {
    match read_client_id(row.get("client_order_id")) {
        None => (None, None),
        Some(ClientId::Is(id)) => (Some(scope.client_order_id(&id)), None),
        Some(ClientId::Rounded(id)) => (None, Some(id)),
    }
}

/// The trade `row` states on `spec`'s market. `ours` says whether an order of GRVT's id is one of ours.
///
/// - One over the RFQ venue is a block trade, at the exact price it states.
/// - One flagged `is_liquidation` is the venue's own (decision 0120), unless it filled an order of
///   ours: the flag says the trade was a liquidation, not whose, so it may be the other side's.
///
/// `replay` is whether it was read from the history.
pub(super) fn fill(
    row: &Obj,
    spec: &InstrumentSpec,
    scope: &DecodeScope<'_>,
    ours: impl Fn(&VenueOrderId) -> bool,
    replay: bool,
) -> Result<Fill, DecodeError> {
    let (cid, rounded) = owner(row, scope);
    // One that cannot be read may be ours, so the trade is not told as no one's.
    if cid.is_none() && rounded.is_none() && !row.get("client_order_id").is_none_or(Value::is_null)
    {
        return Err(malformed("client_order_id"));
    }
    let vid = venue_id(row, scope)?;
    let of_ours = matches!(cid, Some(CidMatch::Ours(_))) || vid.as_ref().is_some_and(ours);
    let price = decimal(text(row, "price")?, "price")?;
    let own = |kind| {
        let px = PxExact::from_decimal(price).filter(|_| price > Decimal::ZERO);
        px.map(|px| FillOrigin::Venue { kind, px })
            .ok_or(malformed("price"))
    };
    let origin = match (boolean(row, "is_liquidation")?, text(row, "venue")?) {
        (true, _) if !of_ours => own(VenueFillKind::Liquidation)?,
        (_, "RFQ") if !of_ours => own(VenueFillKind::BlockTrade)?,
        _ => FillOrigin::Order {
            cid,
            px: ticks(price, spec, "price")?,
        },
    };
    let qty = lots(decimal(text(row, "size")?, "size")?, spec, "size")?;
    if qty == Lots::ZERO {
        return Err(malformed("size"));
    }
    // "The currency of the fee paid on the trade", and the asset the market settles in where a row
    // leaves it out or empty.
    let asset = match row.get("fee_currency").and_then(Value::as_str) {
        None | Some("") => spec.settle_ccy,
        Some(name) => AssetSym::new(name).ok_or(malformed("fee_currency"))?,
    };
    // Positive is a cost. Digits past a billionth are rounded to the higher cost.
    let fee = nanos(row, "fee", |v| v.ceil())?;
    let fee = scope.fee(fee, asset).map_err(|_| malformed("fee"))?;
    // "expressed in quote asset decimal units".
    let pnl = nanos(row, "realized_pnl", |v| v.floor())?;
    let id = text(row, "trade_id")?;
    Ok(Fill {
        id: id.to_owned(),
        at: event_time(row)?,
        cid,
        vid: vid.clone(),
        event: FillEvent {
            ident: FillIdent::Venue {
                fill: scope.fill_id(id).map_err(|_| malformed("trade_id"))?,
                vid,
                cum_after: None,
            },
            origin,
            inst: spec.id,
            side: match boolean(row, "is_buyer")? {
                true => Side::Buy,
                false => Side::Sell,
            },
            qty,
            liquidity: match boolean(row, "is_taker")? {
                true => Liquidity3::Taker,
                false => Liquidity3::Maker,
            },
            fee,
            realized_pnl: Some(Money::new(pnl, spec.settle_ccy)),
            realized_funding: None,
            replay,
        },
    })
}

/// A position of the account: "Negative for short positions" [STREAMS], and zero once closed.
#[derive(Copy, Clone, Debug)]
pub(super) struct Held {
    pub at: ExchNs,
    pub qty: SignedLots,
    pub entry: Option<PxExact>,
}

/// The position `row` states on `spec`'s market.
pub(super) fn position(row: &Obj, spec: &InstrumentSpec) -> Result<Held, DecodeError> {
    let size = signed(row, "size")?;
    let held = lots(size.abs(), spec, "size")?.get();
    Ok(Held {
        at: event_time(row)?,
        qty: SignedLots(if size.is_sign_negative() { -held } else { held }),
        // An average, so one with more digits than a price holds, or none, is not stated.
        entry: text(row, "entry_price")
            .and_then(|px| decimal(px, "entry_price"))
            .ok()
            .filter(|px| held != 0 && *px > Decimal::ZERO)
            .and_then(PxExact::from_decimal),
    })
}

/// The decimal `row[key]`, which may be negative.
fn signed(row: &Obj, key: &'static str) -> Result<Decimal, DecodeError> {
    let text = text(row, key)?;
    match text.strip_prefix('-') {
        Some(rest) => decimal(rest, key).map(|v| -v),
        None => decimal(text, key),
    }
}

/// The signed decimal `row[key]` in billionths, `round`ed to a whole one.
fn nanos(
    row: &Obj,
    key: &'static str,
    round: impl Fn(Decimal) -> Decimal,
) -> Result<i128, DecodeError> {
    let scaled = signed(row, key)?.checked_mul(Decimal::from(1_000_000_000));
    scaled
        .and_then(|v| round(v).to_i128())
        .ok_or(malformed(key))
}

/// `held` on `spec`'s market, as an event.
pub(super) fn stated(held: Held, spec: &InstrumentSpec) -> (VenueMeta, ExecEvent) {
    let meta = VenueMeta {
        exch_ts: Some(held.at),
        exch_ts_kind: ExchTsKind::Unknown,
        venue_seq: None,
    };
    let event = ExecEvent::Position {
        inst: spec.id,
        qty: held.qty,
        avg_entry: held.entry,
    };
    (meta, event)
}
