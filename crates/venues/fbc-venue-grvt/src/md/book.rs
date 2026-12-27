//! `v1.book.d`: one market's book (GRVT's market-data streams,
//! <https://api-docs.grvt.io/market_data_streams/>, Orderbook Delta). A `feed` holds `event_time`,
//! `instrument`, and `bids` and `asks`, each a list of levels of `price`, `size` and `num_orders`.
//! A snapshot lists every level; a change lists those that changed, a size of zero removing one.
//!
//! The codec keeps its own copy of the levels to tell when a change leaves the book crossed, which
//! no book GRVT keeps is, so it is taken as a frame lost.

use std::collections::BTreeMap;

use fbc_core::{BookSide, DecodeError, InstrumentSpec, Lots, Lvl, Ticks};

use super::json::{self, Obj, malformed};

/// One market's levels by price, each of a size above zero.
#[derive(Clone, Eq, PartialEq, Debug, Default)]
pub(crate) struct Book {
    bids: BTreeMap<Ticks, Lots>,
    asks: BTreeMap<Ticks, Lots>,
}

/// A frame's levels, each side in the frame's order.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Levels {
    pub(crate) bids: Vec<Lvl>,
    pub(crate) asks: Vec<Lvl>,
}

impl Levels {
    /// Every level with its side, bids first.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (BookSide, Lvl)> + '_ {
        let bids = self.bids.iter().map(|l| (BookSide::Bid, *l));
        bids.chain(self.asks.iter().map(|l| (BookSide::Ask, *l)))
    }
}

impl Book {
    /// The book a snapshot states, or why it states none: a level of no size, a price listed twice
    /// on a side, or a crossed top.
    pub(crate) fn from_snapshot(levels: &Levels) -> Result<Book, DecodeError> {
        let mut book = Book::default();
        if levels.iter().any(|(_, l)| l.qty == Lots::ZERO) {
            return Err(malformed("a snapshot level of no size"));
        }
        book.apply(levels);
        if book.bids.len() != levels.bids.len() || book.asks.len() != levels.asks.len() {
            return Err(malformed("a price listed twice on a side of a snapshot"));
        }
        if book.crossed() {
            return Err(malformed("a crossed book snapshot"));
        }
        Ok(book)
    }

    /// Sets each level, or removes it where its size is zero.
    pub(crate) fn apply(&mut self, levels: &Levels) {
        for (side, lvl) in levels.iter() {
            let book = match side {
                BookSide::Bid => &mut self.bids,
                BookSide::Ask => &mut self.asks,
            };
            if lvl.qty == Lots::ZERO {
                book.remove(&lvl.px);
            } else {
                book.insert(lvl.px, lvl.qty);
            }
        }
    }

    /// Whether the best bid is at or above the best ask.
    pub(crate) fn crossed(&self) -> bool {
        match (self.bids.keys().next_back(), self.asks.keys().next()) {
            (Some(bid), Some(ask)) => bid >= ask,
            _ => false,
        }
    }

    /// The levels, each side best first.
    pub(crate) fn best_first(&self) -> (Vec<Lvl>, Vec<Lvl>) {
        let lvl = |(px, qty): (&Ticks, &Lots)| Lvl { px: *px, qty: *qty };
        (
            self.bids.iter().rev().map(lvl).collect(),
            self.asks.iter().map(lvl).collect(),
        )
    }
}

/// One side's levels.
fn side(feed: &Obj, key: &'static str, spec: &InstrumentSpec) -> Result<Vec<Lvl>, DecodeError> {
    let level = |row: &serde_json::Value| {
        let row = row.as_object().ok_or(malformed(key))?;
        let px = json::decimal(json::text(row, "price")?, "price")?;
        let qty = json::decimal(json::text(row, "size")?, "size")?;
        Ok(Lvl {
            px: json::ticks(px, spec, "price")?,
            qty: json::lots(qty, spec, "size")?,
        })
    };
    json::array(feed, key)?.iter().map(level).collect()
}

/// A frame's levels, read whole.
pub(crate) fn read(feed: &Obj, spec: &InstrumentSpec) -> Result<Levels, DecodeError> {
    Ok(Levels {
        bids: side(feed, "bids", spec)?,
        asks: side(feed, "asks", spec)?,
    })
}
