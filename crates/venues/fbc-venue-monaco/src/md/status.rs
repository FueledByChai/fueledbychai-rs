//! A market's trading status (decision 0130), from two channels (Monaco's market-data channel
//! reference, <https://docs.0xmonaco.com/reference/details/ws-market.md>):
//!
//! - `market_stats`' `market_status` ([`super::stats::market_status`]);
//! - `instrument`'s rows: a Snapshot's `data` lists rows (each `change` `listing`), a live
//!   frame's `data` is `trading_pair_id` and one row under `data`. Each row is the market's
//!   whole configuration. A `delisting` row is delisted; any other is trading while `is_active`
//!   is true and halted while it is false; a `change` the pages do not list (`halt` and `unhalt`
//!   are reserved) is halted and flagged. A row of the market that cannot be read is halted.
//!   Each row's `tick_size`, `quantity_step_size` and `min_order_size` are compared with the spec
//!   the codec decodes by, and its `max_order_size` too when the spec states a largest order: a
//!   market whose configuration does not match the spec in force is halted until a row matches
//!   it again ([`Row::matches`]).
//!
//! The status reported is the more restrictive of the two once both are known, and as soon as
//! either alone is more restrictive than trading (post-only included), so it is the status the
//! market data shows now (decision 0130 item 1) even while the other channel has said nothing.
//! Trading is reported only once both have been read and neither is more restrictive.

use fbc_core::{DecodeError, InstrumentSpec, TradingStatus};
use rust_decimal::Decimal;

use super::json::{self, Obj};

/// How restrictive a status is: each admits less than the one before.
pub(crate) fn rank(status: TradingStatus) -> u8 {
    match status {
        TradingStatus::Trading => 0,
        TradingStatus::PostOnly => 1,
        TradingStatus::ReduceOnly => 2,
        TradingStatus::CancelOnly => 3,
        TradingStatus::Halted => 4,
        TradingStatus::Delisted => 5,
    }
}

/// The more restrictive of `a` and `b`.
pub(crate) fn worst(a: TradingStatus, b: TradingStatus) -> TradingStatus {
    if rank(b) > rank(a) { b } else { a }
}

/// What a market's channels have shown of its status.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub(crate) struct Shown {
    /// `market_stats`' last `market_status`.
    pub market: Option<TradingStatus>,
    /// `instrument`'s last row.
    pub instrument: Option<TradingStatus>,
}

impl Shown {
    /// The status to report, if one can be: the more restrictive of the two once both are
    /// shown, either alone when it is more restrictive than trading, and at least halted when
    /// `forced` (a status channel refused, or the spec no longer matching).
    pub(crate) fn status(self, forced: bool) -> Option<TradingStatus> {
        let known = match (self.market, self.instrument) {
            (Some(a), Some(b)) => Some(worst(a, b)),
            (one, other) => one.or(other).filter(|s| *s != TradingStatus::Trading),
        };
        if forced {
            let shown = self.market.into_iter().chain(self.instrument);
            Some(shown.fold(TradingStatus::Halted, worst))
        } else {
            known
        }
    }
}

/// One `instrument` row of the market, read whole.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Row {
    /// The status the row shows, and whether its `change` was one the pages list.
    pub status: (TradingStatus, bool),
    pub tick: Decimal,
    pub step: Decimal,
    pub min: Decimal,
    pub max: Decimal,
}

impl Row {
    /// Whether it states the grids and sizes `spec` holds: the tick, the size step and the
    /// smallest order always, and the largest order when the spec states one. A spec stating
    /// none, as discovery reads one from a REST pair whose `maxOrderSize` is `null`, takes any
    /// row's: the WebSocket types `max_order_size` as a decimal string, never `null`, so a spec
    /// rediscovered from REST would otherwise never match again, and the codec reads no price or
    /// size by the largest order. A spec stating one and a row stating another differ.
    pub(crate) fn matches(&self, spec: &InstrumentSpec) -> bool {
        let step = spec.size_step.get();
        let in_units = |lots: fbc_core::Lots| Decimal::from(lots.get()).checked_mul(step);
        self.tick == spec.price_grid.finest()
            && self.step == step
            && Some(self.min) == in_units(spec.min_size)
            && spec
                .max_order_size
                .is_none_or(|max| Some(self.max) == in_units(max))
    }
}

/// A row of the market, read whole.
pub(crate) fn row(row: &Obj) -> Result<Row, DecodeError> {
    let decimal = |key: &'static str| json::unsigned(json::text(row, key)?, key);
    let active = json::boolean(row, "is_active")?;
    let status = match json::text(row, "change")? {
        "delisting" => (TradingStatus::Delisted, true),
        "listing" | "config_change" if active => (TradingStatus::Trading, true),
        "listing" | "config_change" => (TradingStatus::Halted, true),
        _ => (TradingStatus::Halted, false),
    };
    Ok(Row {
        status,
        tick: decimal("tick_size")?,
        step: decimal("quantity_step_size")?,
        min: decimal("min_order_size")?,
        // A "decimal string" (MKT, Instrument), where the same table types the fields that may be
        // `null` as "string or `null`": absent or `null`, the row cannot be read.
        max: decimal("max_order_size")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use TradingStatus::*;

    #[test]
    fn the_more_restrictive_status_is_reported_once_it_can_be() {
        let shown = |market, instrument| Shown { market, instrument };
        assert_eq!(shown(None, None).status(false), None);
        // One source alone: trading says nothing; anything more restrictive is reported.
        for s in [PostOnly, ReduceOnly, CancelOnly, Halted, Delisted] {
            assert_eq!(shown(Some(s), None).status(false), Some(s));
            assert_eq!(shown(None, Some(s)).status(false), Some(s));
        }
        assert_eq!(shown(Some(Trading), None).status(false), None);
        assert_eq!(shown(None, Some(Trading)).status(false), None);
        assert_eq!(
            shown(Some(Trading), Some(Trading)).status(false),
            Some(Trading)
        );
        assert_eq!(
            shown(Some(Trading), Some(PostOnly)).status(false),
            Some(PostOnly)
        );
        assert_eq!(
            shown(Some(PostOnly), Some(Trading)).status(false),
            Some(PostOnly)
        );
        assert_eq!(
            shown(Some(Halted), Some(Delisted)).status(false),
            Some(Delisted)
        );
        assert_eq!(shown(None, None).status(true), Some(Halted));
        assert_eq!(
            shown(Some(Trading), Some(Trading)).status(true),
            Some(Halted)
        );
        assert_eq!(shown(None, Some(Delisted)).status(true), Some(Delisted));
        for s in [Trading, PostOnly, ReduceOnly, CancelOnly, Halted, Delisted] {
            assert_eq!(worst(s, Trading), s);
            assert_eq!(worst(Delisted, s), Delisted);
        }
    }
}
