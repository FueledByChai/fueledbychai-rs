//! The `trades` channel of one market, sequenced (Monaco's WebSocket API page,
//! <https://docs.0xmonaco.com/reference/websockets.md>, Sequenced trades, and its market-data
//! channel reference, <https://docs.0xmonaco.com/reference/details/ws-market.md>, Trades).
//!
//! A Snapshot's `data` is the newest 50 trades and its `cursor`, beside `data`, the key
//! (`seq`, `match_index`) of the newest trade the live frames continue from, or `null` when the
//! market has none; the codec pushes none of those past trades and holds the cursor. A live
//! frame's `data` is `event_type` `trade`, `trading_pair_id`, `trading_mode`, the trade under
//! `data` (`trade_id`, `price`, `quantity`, `maker_side`, `executed_at`), its key and the key of
//! the market's trade before it (`prev_seq`, an integer, and `prev_match_index`, an integer or
//! `null`, `null` for a trade with no known predecessor). [MKT] is that reference. The cursor and
//! both keys of the link must be present, `null` only where the page allows it: a key left out
//! refuses the frame, which changes nothing, and is never read as no predecessor or no cursor.

use fbc_core::{Aggressor, DecodeError, DecodeScope, ExchNs, InstrumentSpec, Lots, Ticks, TradeId};

use super::channel::MODE;
use super::json::{self, Obj, malformed};

/// A trade's key: its `seq` and `match_index`.
pub(crate) type Key = (u64, u64);

/// Where a market's trades stand.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Cursor {
    /// No snapshot since the subscription, or since the codec found a trade missing: live
    /// trades are passed over.
    Awaiting,
    /// The key the next live trade must link to: the last trade taken's, or the snapshot's
    /// cursor.
    Linked(Key),
    /// No key to link to: the snapshot's cursor was `null`, the server having applied no trade
    /// since it last read the market's history, so the next live trade is the base [MKT]. A
    /// trade at or below the key held, when one is, is still dropped.
    Loose(Option<Key>),
}

impl Cursor {
    /// Where a snapshot whose cursor is `cursor` leaves the trades, and whether trades may have
    /// been missed. The first snapshot is the base. One mid-stream, which the server sends when
    /// it loses its place [MKT], moves the key forward to a cursor past it (the trades between
    /// were missed: they are in the snapshot's past trades, which are not pushed), keeps it for a
    /// cursor at or below it (the live frames repeat what was taken), and, for a `null` cursor,
    /// keeps it for dropping repeats but links the next trade to nothing, the trades taken since
    /// the last link possibly missed.
    pub(crate) fn on_snapshot(self, cursor: Option<Key>) -> (Cursor, bool) {
        let held = match self {
            Cursor::Awaiting => {
                return (cursor.map_or(Cursor::Loose(None), Cursor::Linked), false);
            }
            Cursor::Linked(key) => Some(key),
            Cursor::Loose(held) => held,
        };
        match (held, cursor) {
            (Some(h), Some(c)) if c <= h => (self, false),
            (_, Some(c)) => (Cursor::Linked(c), true),
            (held, None) => (Cursor::Loose(held), held.is_some()),
        }
    }

    /// What a live trade keyed `key` and linked to `prev` does.
    pub(crate) fn on_trade(self, key: Key, prev: Option<Key>) -> Taken {
        match self {
            Cursor::Awaiting => Taken::BeforeSnapshot,
            Cursor::Linked(held) | Cursor::Loose(Some(held)) if key <= held => Taken::Repeat,
            Cursor::Linked(held) if prev != Some(held) => Taken::Broken,
            _ => Taken::Next,
        }
    }
}

/// What a live trade does.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Taken {
    /// Before the channel's snapshot: passed over.
    BeforeSnapshot,
    /// At or below the key held: dropped.
    Repeat,
    /// Not linked to the key held: a trade was lost.
    Broken,
    /// The next trade: pushed, its key held.
    Next,
}

/// A live trade read whole.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Trade {
    pub key: Key,
    /// The trade before it, `None` when it has no known predecessor.
    pub prev: Option<Key>,
    pub id: TradeId,
    pub aggressor: Aggressor,
    pub px: Ticks,
    pub qty: Lots,
    pub ts: ExchNs,
}

/// A Snapshot read whole: its `data` an array of trades, and its `cursor`.
pub(crate) fn snapshot(frame: &Obj) -> Result<Option<Key>, DecodeError> {
    for trade in json::array(frame, "data")? {
        trade.as_object().ok_or(malformed("data"))?;
    }
    // An object, or `null` when the server has applied no trade since it last read the market's
    // history; never left out.
    match json::nullable(frame, "cursor")? {
        None => Ok(None),
        Some(cursor) => {
            let cursor = cursor.as_object().ok_or(malformed("cursor"))?;
            Ok(Some((
                json::uint(cursor, "seq")?,
                json::uint(cursor, "match_index")?,
            )))
        }
    }
}

/// A live frame's `data` read whole.
pub(crate) fn live(
    data: &Obj,
    spec: &InstrumentSpec,
    uuid: &str,
    scope: &DecodeScope<'_>,
) -> Result<Trade, DecodeError> {
    if json::text(data, "event_type")? != "trade" {
        return Err(malformed("event_type"));
    }
    if !json::text(data, "trading_pair_id")?.eq_ignore_ascii_case(uuid) {
        return Err(malformed("trading_pair_id"));
    }
    if json::text(data, "trading_mode")? != MODE {
        return Err(malformed("trading_mode"));
    }
    let key = (json::uint(data, "seq")?, json::uint(data, "match_index")?);
    // `prev_seq` is an integer on every trade; `prev_match_index` an integer or `null`, `null`
    // meaning no known predecessor, whatever `prev_seq` says.
    let prev_seq = json::uint(data, "prev_seq")?;
    let prev = json::nullable_uint(data, "prev_match_index")?.map(|index| (prev_seq, index));
    let trade = json::object(data, "data")?;
    let id = scope
        .trade_id_uuid(json::text(trade, "trade_id")?)
        .map_err(DecodeError::IdRefused)?;
    // The resting order's side; the aggressor took the other.
    let aggressor = match json::text(trade, "maker_side")? {
        "BUY" => Aggressor::Seller,
        "SELL" => Aggressor::Buyer,
        _ => return Err(malformed("maker_side")),
    };
    Ok(Trade {
        key,
        prev,
        id,
        aggressor,
        px: json::price(json::text(trade, "price")?, spec, "price")?,
        qty: json::positive_size(json::text(trade, "quantity")?, spec, "quantity")?,
        ts: json::rfc3339(json::text(trade, "executed_at")?, "executed_at")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_snapshot_bases_the_trades() {
        assert_eq!(
            Cursor::Awaiting.on_snapshot(Some((5, 0))),
            (Cursor::Linked((5, 0)), false)
        );
        assert_eq!(
            Cursor::Awaiting.on_snapshot(None),
            (Cursor::Loose(None), false)
        );
    }

    #[test]
    fn a_snapshot_mid_stream_reports_what_may_be_missed() {
        let linked = Cursor::Linked((5, 1));
        assert_eq!(linked.on_snapshot(Some((5, 1))), (linked, false));
        assert_eq!(linked.on_snapshot(Some((4, 9))), (linked, false));
        assert_eq!(
            linked.on_snapshot(Some((6, 0))),
            (Cursor::Linked((6, 0)), true)
        );
        assert_eq!(
            linked.on_snapshot(None),
            (Cursor::Loose(Some((5, 1))), true)
        );
        let loose = Cursor::Loose(None);
        assert_eq!(loose.on_snapshot(None), (loose, false));
        assert_eq!(
            loose.on_snapshot(Some((1, 0))),
            (Cursor::Linked((1, 0)), true)
        );
        let loose = Cursor::Loose(Some((5, 1)));
        assert_eq!(loose.on_snapshot(Some((5, 0))), (loose, false));
    }

    #[test]
    fn a_live_trade_is_passed_over_dropped_broken_or_taken() {
        assert_eq!(
            Cursor::Awaiting.on_trade((1, 0), None),
            Taken::BeforeSnapshot
        );
        let linked = Cursor::Linked((5, 1));
        assert_eq!(linked.on_trade((5, 1), Some((5, 0))), Taken::Repeat);
        assert_eq!(linked.on_trade((5, 2), Some((5, 1))), Taken::Next);
        assert_eq!(linked.on_trade((6, 0), Some((5, 2))), Taken::Broken);
        assert_eq!(linked.on_trade((6, 0), None), Taken::Broken);
        assert_eq!(
            Cursor::Loose(None).on_trade((1, 0), Some((0, 7))),
            Taken::Next
        );
        let loose = Cursor::Loose(Some((5, 1)));
        assert_eq!(loose.on_trade((5, 0), None), Taken::Repeat);
        assert_eq!(loose.on_trade((9, 0), Some((8, 0))), Taken::Next);
    }
}
