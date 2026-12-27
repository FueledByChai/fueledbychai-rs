//! `v1.trade`: one market's trades (GRVT's market-data streams,
//! <https://api-docs.grvt.io/market_data_streams/>, Trade): `is_taker_buyer`, `price`, `size` and
//! `venue`, among others, each frame one trade.

use fbc_core::{Aggressor, DecodeError, InstrumentSpec, Lots, Ticks};

use super::json::{self, Obj, malformed};

/// A trade on the order book.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Trade {
    pub(crate) aggressor: Aggressor,
    pub(crate) px: Ticks,
    pub(crate) qty: Lots,
}

/// The trade `feed` states, or `None` when its `venue` is not the order book: GRVT also lists
/// trades agreed through requests for quotes (`RFQ`), which took nothing from the book.
pub(crate) fn read(feed: &Obj, spec: &InstrumentSpec) -> Result<Option<Trade>, DecodeError> {
    if json::text(feed, "venue")? != "ORDERBOOK" {
        return Ok(None);
    }
    let px = json::decimal(json::text(feed, "price")?, "price")?;
    let qty = json::decimal(json::text(feed, "size")?, "size")?;
    if qty.is_zero() {
        return Err(malformed("size"));
    }
    Ok(Some(Trade {
        aggressor: match json::boolean(feed, "is_taker_buyer")? {
            true => Aggressor::Buyer,
            false => Aggressor::Seller,
        },
        px: json::ticks(px, spec, "price")?,
        qty: json::lots(qty, spec, "size")?,
    }))
}
