//! The `depth` channel: one market's book, kept as Monaco's page on keeping a local book says
//! (its WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>, and its
//! market-data channel reference, <https://docs.0xmonaco.com/reference/details/ws-market.md>,
//! Depth).
//!
//! - A Snapshot (`data`: `trading_pair_id`, `trading_mode`, `book_seq`, `bids` and `asks` best
//!   first, at most 1,000 levels a side, and `bids_complete` and `asks_complete`) replaces the
//!   book, mid-stream too, and its `book_seq` is held.
//! - A live frame (`book_seq`, `prev_book_seq`, `timestamp_ms`, `bids`, `asks`, `stale`) lists
//!   only the levels that changed, as many as changed: the 1,000-level cap is a snapshot's. One
//!   whose `book_seq` is at or below the held one is ignored; one whose `prev_book_seq` is at or
//!   below the held one is applied, and its `book_seq` held; one whose `prev_book_seq` is above
//!   it means a frame was lost.
//! - Quantities are absolute at `book_seq`, and `"0"` removes a level.
//! - A side flagged incomplete was cut at its deepest level, and the levels beyond it are
//!   unknown: a live level priced beyond it is dropped, so the book never shows one.
//!
//! The codec keeps its own copy of the levels, so that it can tell before anything is pushed
//! that a frame would leave the book crossed, which no book Monaco keeps is, or an incomplete
//! side with no level left, which no longer says where the side's best is. Either is taken as a
//! frame lost: the book held is no longer the venue's.

use std::collections::BTreeMap;

use fbc_core::{BookSide, DecodeError, ExchNs, InstrumentSpec, Lots, Lvl, Ticks};

use super::channel::MODE;
use super::json::{self, Obj, malformed};
use crate::caps::MAX_DEPTH;

/// One side's levels by price.
pub(crate) type Side = BTreeMap<Ticks, Lots>;

/// A book's state.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) enum Phase {
    /// No snapshot since the subscription, or since the codec found the book broken: live
    /// frames are passed over until a snapshot comes.
    Awaiting,
    /// Built from a snapshot and every frame since.
    Valid {
        /// The `book_seq` held.
        seq: u64,
        /// The deepest bid the snapshot showed, when its bid side was incomplete.
        bid_floor: Option<Ticks>,
        /// The deepest ask the snapshot showed, when its ask side was incomplete.
        ask_ceiling: Option<Ticks>,
    },
}

/// One market's book.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Book {
    pub phase: Phase,
    pub bids: Side,
    pub asks: Side,
}

/// A Snapshot read whole.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Snapshot {
    pub seq: u64,
    /// Best first.
    pub bids: Vec<Lvl>,
    pub asks: Vec<Lvl>,
    pub bids_complete: bool,
    pub asks_complete: bool,
}

/// A live frame read whole.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Update {
    pub seq: u64,
    pub prev: u64,
    pub ts: Option<ExchNs>,
    pub bids: Vec<Lvl>,
    pub asks: Vec<Lvl>,
    pub stale: bool,
}

/// What a live frame does to a valid book.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) enum Step {
    /// Older than the book: passed over.
    Old,
    /// A frame was lost before it.
    Lost,
    /// Taken: the levels to push, each side in the frame's order, and how many were dropped
    /// past an incomplete side's deepest level.
    Taken {
        levels: Vec<(BookSide, Lvl)>,
        dropped: u64,
    },
    /// It would leave an incomplete side with no level.
    Emptied,
    /// It would leave the book crossed.
    Crossed,
}

impl Book {
    /// A book waiting for its first snapshot.
    pub(crate) fn new() -> Book {
        Book {
            phase: Phase::Awaiting,
            bids: Side::new(),
            asks: Side::new(),
        }
    }

    /// Waits for the next snapshot, forgetting the levels.
    pub(crate) fn forget(&mut self) {
        *self = Book::new();
    }

    /// Whether it is valid.
    pub(crate) fn valid(&self) -> bool {
        matches!(self.phase, Phase::Valid { .. })
    }

    /// Replaces the book with `snap`.
    pub(crate) fn replace(&mut self, snap: &Snapshot) {
        let side = |levels: &[Lvl]| levels.iter().map(|l| (l.px, l.qty)).collect::<Side>();
        self.bids = side(&snap.bids);
        self.asks = side(&snap.asks);
        // The deepest level of a side cut short: the lowest bid, the highest ask.
        let bid_floor = (!snap.bids_complete).then(|| self.bids.keys().next().copied());
        let ask_ceiling = (!snap.asks_complete).then(|| self.asks.keys().next_back().copied());
        self.phase = Phase::Valid {
            seq: snap.seq,
            bid_floor: bid_floor.flatten(),
            ask_ceiling: ask_ceiling.flatten(),
        };
    }

    /// What `upd` does to the book; the book changes only when it is [`Step::Taken`]. Panics on
    /// a book that is not valid: the caller passes such frames over first.
    pub(crate) fn update(&mut self, upd: &Update) -> Step {
        let Phase::Valid {
            seq,
            bid_floor,
            ask_ceiling,
        } = self.phase
        else {
            unreachable!("a live frame is only applied to a valid book")
        };
        if upd.seq <= seq {
            return Step::Old;
        }
        if upd.prev > seq {
            return Step::Lost;
        }
        let mut dropped = 0;
        let mut levels = Vec::new();
        let (mut bids, mut asks) = (self.bids.clone(), self.asks.clone());
        for (side, lvls, book) in [
            (BookSide::Bid, &upd.bids, &mut bids),
            (BookSide::Ask, &upd.asks, &mut asks),
        ] {
            for lvl in lvls {
                let beyond = match side {
                    BookSide::Bid => bid_floor.is_some_and(|floor| lvl.px < floor),
                    BookSide::Ask => ask_ceiling.is_some_and(|ceiling| lvl.px > ceiling),
                };
                if beyond {
                    dropped += 1;
                    continue;
                }
                if lvl.qty == Lots::ZERO {
                    book.remove(&lvl.px);
                } else {
                    book.insert(lvl.px, lvl.qty);
                }
                levels.push((side, *lvl));
            }
        }
        if crossed(&bids, &asks) {
            return Step::Crossed;
        }
        if (bid_floor.is_some() && bids.is_empty()) || (ask_ceiling.is_some() && asks.is_empty()) {
            return Step::Emptied;
        }
        self.bids = bids;
        self.asks = asks;
        self.phase = Phase::Valid {
            seq: upd.seq,
            bid_floor,
            ask_ceiling,
        };
        Step::Taken { levels, dropped }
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

/// Whether the best bid is at or above the best ask.
fn crossed(bids: &Side, asks: &Side) -> bool {
    match (bids.keys().next_back(), asks.keys().next()) {
        (Some(bid), Some(ask)) => bid >= ask,
        _ => false,
    }
}

/// The pair and mode a frame's `data` names, checked against the channel's.
fn market(data: &Obj, uuid: &str) -> Result<(), DecodeError> {
    let pair = json::text(data, "trading_pair_id")?;
    if !pair.eq_ignore_ascii_case(uuid) {
        return Err(malformed("trading_pair_id"));
    }
    if json::text(data, "trading_mode")? != MODE {
        return Err(malformed("trading_mode"));
    }
    Ok(())
}

/// One side's levels, as the frame lists them: each a `price` on the grid and a `quantity` in
/// whole steps, no price twice. A snapshot's are at most [`MAX_DEPTH`], their quantities all
/// above zero, and best first; a live frame's are as many as changed.
fn levels(
    data: &Obj,
    key: &'static str,
    side: BookSide,
    spec: &InstrumentSpec,
    snapshot: bool,
) -> Result<Vec<Lvl>, DecodeError> {
    let rows = json::array(data, key)?;
    if snapshot && rows.len() > usize::from(MAX_DEPTH) {
        return Err(malformed("more than 1,000 levels on a side"));
    }
    let mut out: Vec<Lvl> = Vec::with_capacity(rows.len());
    let mut seen = std::collections::BTreeSet::new();
    for row in rows {
        let row = row.as_object().ok_or(malformed(key))?;
        let px = json::price(json::text(row, "price")?, spec, "price")?;
        let qty = if snapshot {
            json::positive_size(json::text(row, "quantity")?, spec, "quantity")?
        } else {
            json::size(json::text(row, "quantity")?, spec, "quantity")?
        };
        if !seen.insert(px) {
            return Err(malformed("a price listed twice on a side"));
        }
        if snapshot && let Some(last) = out.last() {
            let ordered = match side {
                BookSide::Bid => px < last.px,
                BookSide::Ask => px > last.px,
            };
            if !ordered {
                return Err(malformed("a snapshot side not best first"));
            }
        }
        out.push(Lvl { px, qty });
    }
    Ok(out)
}

/// A Snapshot's `data`, read and checked whole: its market, levels best first, an incomplete
/// side holding a level, and a book not crossed.
pub(crate) fn snapshot(
    data: &Obj,
    spec: &InstrumentSpec,
    uuid: &str,
) -> Result<Snapshot, DecodeError> {
    market(data, uuid)?;
    let snap = Snapshot {
        seq: json::uint(data, "book_seq")?,
        bids: levels(data, "bids", BookSide::Bid, spec, true)?,
        asks: levels(data, "asks", BookSide::Ask, spec, true)?,
        bids_complete: json::boolean(data, "bids_complete")?,
        asks_complete: json::boolean(data, "asks_complete")?,
    };
    // A side cut short holds its 1,000 levels; one holding none says nothing of where it is.
    if (!snap.bids_complete && snap.bids.is_empty())
        || (!snap.asks_complete && snap.asks.is_empty())
    {
        return Err(malformed("an incomplete side with no level"));
    }
    if let (Some(bid), Some(ask)) = (snap.bids.first(), snap.asks.first())
        && bid.px >= ask.px
    {
        return Err(malformed("a crossed depth snapshot"));
    }
    Ok(snap)
}

/// A live frame's `data`, read whole.
pub(crate) fn update(data: &Obj, spec: &InstrumentSpec, uuid: &str) -> Result<Update, DecodeError> {
    market(data, uuid)?;
    let ts = json::opt_uint(data, "timestamp_ms")?
        .map(|ms| json::exch_millis(ms, "timestamp_ms"))
        .transpose()?;
    Ok(Update {
        seq: json::uint(data, "book_seq")?,
        prev: json::uint(data, "prev_book_seq")?,
        ts,
        bids: levels(data, "bids", BookSide::Bid, spec, false)?,
        asks: levels(data, "asks", BookSide::Ask, spec, false)?,
        stale: json::opt_bool(data, "stale")?.unwrap_or(false),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(px: i64, qty: i64) -> Lvl {
        Lvl {
            px: Ticks(px),
            qty: Lots::new(qty).unwrap(),
        }
    }

    fn snap(bids: &[(i64, i64)], asks: &[(i64, i64)], complete: (bool, bool)) -> Snapshot {
        Snapshot {
            seq: 10,
            bids: bids.iter().map(|&(p, q)| lvl(p, q)).collect(),
            asks: asks.iter().map(|&(p, q)| lvl(p, q)).collect(),
            bids_complete: complete.0,
            asks_complete: complete.1,
        }
    }

    fn upd(seq: u64, prev: u64, bids: &[(i64, i64)], asks: &[(i64, i64)]) -> Update {
        Update {
            seq,
            prev,
            ts: None,
            bids: bids.iter().map(|&(p, q)| lvl(p, q)).collect(),
            asks: asks.iter().map(|&(p, q)| lvl(p, q)).collect(),
            stale: false,
        }
    }

    /// The codec passes a live frame over while its book awaits a snapshot; applying one to such
    /// a book is a fault of the codec's, never a frame's.
    #[test]
    #[should_panic(expected = "a live frame is only applied to a valid book")]
    fn a_live_frame_is_never_applied_to_a_book_awaiting_its_snapshot() {
        let _ = Book::new().update(&upd(11, 10, &[(5, 1)], &[]));
    }

    #[test]
    fn a_live_frame_is_old_lost_taken_or_crossed() {
        let mut book = Book::new();
        book.replace(&snap(&[(100, 1), (99, 2)], &[(101, 1)], (true, true)));
        assert_eq!(book.update(&upd(10, 9, &[], &[])), Step::Old);
        assert_eq!(book.update(&upd(12, 11, &[], &[])), Step::Lost);
        let before = book.clone();
        assert_eq!(book.update(&upd(11, 10, &[(101, 1)], &[])), Step::Crossed);
        assert_eq!(book, before);
        // An overlapping frame (its prev below the held seq) is applied.
        let step = book.update(&upd(11, 5, &[(100, 0)], &[(102, 3)]));
        assert_eq!(
            step,
            Step::Taken {
                levels: vec![(BookSide::Bid, lvl(100, 0)), (BookSide::Ask, lvl(102, 3))],
                dropped: 0
            }
        );
        assert_eq!(
            book.best_first(),
            (vec![lvl(99, 2)], vec![lvl(101, 1), lvl(102, 3)])
        );
    }

    #[test]
    fn an_incomplete_side_drops_levels_beyond_it_and_refuses_to_empty() {
        let mut book = Book::new();
        book.replace(&snap(
            &[(100, 1), (98, 2)],
            &[(101, 1), (103, 1)],
            (false, false),
        ));
        let step = book.update(&upd(11, 10, &[(97, 5), (99, 1)], &[(104, 5), (102, 1)]));
        assert_eq!(
            step,
            Step::Taken {
                levels: vec![(BookSide::Bid, lvl(99, 1)), (BookSide::Ask, lvl(102, 1))],
                dropped: 2
            }
        );
        let before = book.clone();
        assert_eq!(
            book.update(&upd(12, 11, &[(100, 0), (99, 0), (98, 0)], &[])),
            Step::Emptied
        );
        assert_eq!(book, before);
        assert!(book.valid());
        book.forget();
        assert!(!book.valid());
    }
}
