//! `v1.mini.d`: one market's best bid and offer (GRVT's market-data streams,
//! <https://api-docs.grvt.io/market_data_streams/>, Mini Ticker Delta). A snapshot states every
//! field; a change states those that changed, and one left out has not. So the touch is merged
//! ([`Top`]): `best_bid_price`, `best_bid_size`, `best_ask_price` and `best_ask_size` onto what
//! this subscription gave before.
//!
//! The page writes a field with no value as `''`. GRVT was also seen to write `0.0` for a price
//! that does not apply (`forward_price` on a perpetual), so a price or a size of zero is read as
//! none too: no order rests at a price of zero, or for no size.

use fbc_core::{DecodeError, InstrumentSpec, Lots, Lvl, Ticks};
use rust_decimal::Decimal;

use super::json::{self, Obj, malformed};

/// What is known of one field.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Known<T> {
    /// Never received on this subscription.
    Not,
    /// Stated as having no value.
    Absent,
    Is(T),
}

/// The best bid and offer merged so far.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Top {
    bid: (Known<Ticks>, Known<Lots>),
    ask: (Known<Ticks>, Known<Lots>),
}

/// Why there is no touch to report.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Fault {
    /// A side whose price or size is not known, or with one and not the other.
    Partial,
    /// The bid at or above the ask.
    Crossed,
}

impl Top {
    /// Nothing received yet.
    pub(crate) const EMPTY: Top = Top {
        bid: (Known::Not, Known::Not),
        ask: (Known::Not, Known::Not),
    };

    /// This with the fields `feed` states, or `None` when it states none of the four.
    pub(crate) fn merged(
        self,
        feed: &Obj,
        spec: &InstrumentSpec,
    ) -> Result<Option<Top>, DecodeError> {
        let mut top = self;
        let px = |key| field(feed, key, |d| json::ticks(d, spec, key));
        let qty = |key| field(feed, key, |d| json::lots(d, spec, key));
        let mut stated = false;
        for (side, px_key, qty_key) in [
            (&mut top.bid, "best_bid_price", "best_bid_size"),
            (&mut top.ask, "best_ask_price", "best_ask_size"),
        ] {
            if let Some(px) = px(px_key)? {
                (side.0, stated) = (px, true);
            }
            if let Some(qty) = qty(qty_key)? {
                (side.1, stated) = (qty, true);
            }
        }
        Ok(stated.then_some(top))
    }

    /// The touch, each side `None` when it holds no order, or why there is none.
    pub(crate) fn touch(&self) -> Result<(Option<Lvl>, Option<Lvl>), Fault> {
        let side = |side| match side {
            (Known::Is(px), Known::Is(qty)) => Ok(Some(Lvl { px, qty })),
            (Known::Absent, Known::Absent) => Ok(None),
            _ => Err(Fault::Partial),
        };
        match (side(self.bid)?, side(self.ask)?) {
            (Some(bid), Some(ask)) if bid.px >= ask.px => Err(Fault::Crossed),
            touch => Ok(touch),
        }
    }
}

/// `feed[key]` where it is stated: absent when `''` or zero, otherwise as `read` reads it.
fn field<T>(
    feed: &Obj,
    key: &'static str,
    read: impl Fn(Decimal) -> Result<T, DecodeError>,
) -> Result<Option<Known<T>>, DecodeError> {
    let Some(value) = feed.get(key) else {
        return Ok(None);
    };
    let text = value.as_str().ok_or(malformed(key))?;
    if text.is_empty() {
        return Ok(Some(Known::Absent));
    }
    let value = json::decimal(text, key)?;
    if value.is_zero() {
        return Ok(Some(Known::Absent));
    }
    read(value).map(|v| Some(Known::Is(v)))
}
