//! The `bbo` channel: one market's best bid and offer (Monaco's market-data channel reference,
//! <https://docs.0xmonaco.com/reference/details/ws-market.md>, BBO). A Snapshot's `data` is
//! `trading_pair_id`, `trading_mode`, `book_seq`, `best_bid`, `bid_qty`, `best_ask` and
//! `ask_qty`, a side's price and size `null` when it is empty; a live frame adds
//! `prev_book_seq`, `timestamp_ms` and `stale`. Each frame restates the top, so any frame whose
//! `book_seq` is past the one held is applied, and a Snapshot replaces it whatever its
//! `book_seq`.
//!
//! A Touch is pushed only from a frame whose two sides are each empty or fully stated and whose
//! bid is below its ask, as Hibachi's touch is: a side with its price or its size alone, which
//! the pages never show, or a crossed top pushes none and invalidates the Touch in force.

use fbc_core::{DecodeError, ExchNs, InstrumentSpec, Lvl};

use super::channel::MODE;
use super::json::{self, Obj, malformed, present};

/// One side of a frame.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Half {
    /// Price and size both `null`: no order on the side.
    Empty,
    Level(Lvl),
    /// Its price or its size alone.
    Unsized,
}

/// Why a frame gives no Touch.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Fault {
    /// A side with its price or its size alone.
    Unsized,
    /// The bid at or above the ask.
    Crossed,
}

/// A frame read whole.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Top {
    pub seq: u64,
    pub ts: Option<ExchNs>,
    pub bid: Half,
    pub ask: Half,
    pub stale: bool,
}

impl Top {
    /// The touch it states, each side `None` when empty, or why it states none.
    pub(crate) fn touch(&self) -> Result<(Option<Lvl>, Option<Lvl>), Fault> {
        let side = |half: Half| match half {
            Half::Empty => Ok(None),
            Half::Level(lvl) => Ok(Some(lvl)),
            Half::Unsized => Err(Fault::Unsized),
        };
        let (bid, ask) = (side(self.bid)?, side(self.ask)?);
        match (bid, ask) {
            (Some(b), Some(a)) if b.px >= a.px => Err(Fault::Crossed),
            _ => Ok((bid, ask)),
        }
    }
}

/// One side: its price on the grid and its size above zero, each read where present.
fn side(
    data: &Obj,
    px_key: &'static str,
    qty_key: &'static str,
    spec: &InstrumentSpec,
) -> Result<Half, DecodeError> {
    let px = present(data, px_key)
        .map(|_| json::price(json::text(data, px_key)?, spec, px_key))
        .transpose()?;
    let qty = present(data, qty_key)
        .map(|_| json::positive_size(json::text(data, qty_key)?, spec, qty_key))
        .transpose()?;
    Ok(match (px, qty) {
        (None, None) => Half::Empty,
        (Some(px), Some(qty)) => Half::Level(Lvl { px, qty }),
        _ => Half::Unsized,
    })
}

/// A frame's `data` read whole; a live frame's (`live`) carries its time and staleness.
pub(crate) fn read(
    data: &Obj,
    spec: &InstrumentSpec,
    uuid: &str,
    live: bool,
) -> Result<Top, DecodeError> {
    if !json::text(data, "trading_pair_id")?.eq_ignore_ascii_case(uuid) {
        return Err(malformed("trading_pair_id"));
    }
    if json::text(data, "trading_mode")? != MODE {
        return Err(malformed("trading_mode"));
    }
    let (ts, stale) = if live {
        let ts = json::opt_uint(data, "timestamp_ms")?
            .map(|ms| json::exch_millis(ms, "timestamp_ms"))
            .transpose()?;
        (ts, json::opt_bool(data, "stale")?.unwrap_or(false))
    } else {
        (None, false)
    };
    Ok(Top {
        seq: json::uint(data, "book_seq")?,
        ts,
        bid: side(data, "best_bid", "bid_qty", spec)?,
        ask: side(data, "best_ask", "ask_qty", spec)?,
        stale,
    })
}
