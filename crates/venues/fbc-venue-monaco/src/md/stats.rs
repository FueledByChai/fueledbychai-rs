//! The `market_stats` channel of one market (Monaco's market-data channel reference,
//! <https://docs.0xmonaco.com/reference/details/ws-market.md>, Market stats). Each frame is the
//! market's whole state, replacing the last: a live frame's `data` is `trading_pair_id` and the
//! stats under `data`, and, as the page says, "A per-market subscription gets one element: that
//! market's latest complete frame, in the live per-market `data.data` shape." Every decimal is a
//! string. "Optional fields are omitted, not `null`", and of those read here only
//! `open_interest` is optional on a perpetual: it is "Omitted, never zero, until known, while
//! every other field still arrives." So each other value read here must be present and none may
//! be `null`; absent or `null`, it is a value that cannot be read, as one not as documented is.
//! An `open_interest` left out is none known, and a `null` one cannot be read.
//!
//! Read here: `market_status` first and on its own, then, only for the feeds the market
//! subscribes, each value on its own: `mark_price` and `index_price` (the oracle's mark and
//! index), `funding_rate` (the estimated rate of the next settlement, or the settled rate once
//! the window has closed), `funding_interval_seconds` (the settlement interval, in whole
//! seconds), `funding_timestamp` (the next funding boundary, epoch milliseconds), `open_interest`
//! (one side's, in base units) and `daily_quote_token_volume` (the 24-hour volume in the quote
//! token). A value that cannot be read leaves out only its own feed's event; it never keeps the
//! status from being read.
//!
//! The page states no unit for `funding_rate`. It is read as a fraction per
//! `funding_interval_seconds`, by inference: the page gives the rate as `premium` divided by a
//! premium divisor (60, or 15 on commodity markets), its sample's `funding_rate` is its
//! `premium` divided by 60, and it calls the clamp the rate is capped to "the maximum funding rate
//! per settlement", a settlement being one interval.

use core::time::Duration;

use super::json::{self, Obj, malformed};
use fbc_core::{DecodeError, TradingStatus, WallNs};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

/// Units of 1e-12 in one.
const E12: i64 = 1_000_000_000_000;
/// Nanos (1e-9) in one.
const E9: i64 = 1_000_000_000;

/// The funding a frame states.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Funding {
    /// The rate, a fraction per interval.
    pub rate: Decimal,
    pub interval: Duration,
    pub next: WallNs,
}

/// `market_status` as a trading status: `TRADABLE` trading, `POST_ONLY` post-only, and
/// `HALTED`, `NOT_READY` and `UNKNOWN` halted. The pages give the names alone; a value they do
/// not list, or none, is read as halted and flagged.
pub(crate) fn market_status(status: Option<&str>) -> (TradingStatus, bool) {
    match status {
        Some("TRADABLE") => (TradingStatus::Trading, true),
        Some("POST_ONLY") => (TradingStatus::PostOnly, true),
        Some("HALTED" | "NOT_READY" | "UNKNOWN") => (TradingStatus::Halted, true),
        _ => (TradingStatus::Halted, false),
    }
}

/// `stats`' `market_status`, read on its own: absent, `null` or not a string is no status the
/// pages list.
pub(crate) fn status(stats: &Obj) -> (TradingStatus, bool) {
    market_status(stats.get("market_status").and_then(Value::as_str))
}

/// The plain, non-negative decimal string `key` states, a field every frame of a perpetual
/// carries.
pub(crate) fn unsigned(stats: &Obj, key: &'static str) -> Result<Decimal, DecodeError> {
    json::unsigned(json::text(stats, key)?, key)
}

/// `open_interest`, the plain, non-negative decimal string, `None` when it is left out as the
/// page says it is until known.
pub(crate) fn open_interest(stats: &Obj) -> Result<Option<Decimal>, DecodeError> {
    json::opt_text(stats, "open_interest")?
        .map(|t| json::unsigned(t, "open_interest"))
        .transpose()
}

/// The funding `stats` states, every frame of a perpetual carrying all three of its fields: the
/// rate a signed plain decimal string, the interval a whole number of seconds above zero and the
/// next settlement epoch milliseconds.
pub(crate) fn funding(stats: &Obj) -> Result<Funding, DecodeError> {
    let rate = json::signed(json::text(stats, "funding_rate")?, "funding_rate")?;
    let interval = match json::uint(stats, "funding_interval_seconds")? {
        0 => return Err(malformed("funding_interval_seconds")),
        s => Duration::from_secs(s),
    };
    let next = json::wall_millis(json::uint(stats, "funding_timestamp")?, "funding_timestamp")?;
    Ok(Funding {
        rate,
        interval,
        next,
    })
}

/// `rate` in units of 1e-12, `None` when it is finer than that or too large: never rounded.
pub(crate) fn rate_e12(rate: Decimal) -> Option<i64> {
    whole(rate, E12).and_then(|units| units.to_i64())
}

/// `amount` in nanos (1e-9), `None` when it is finer than that or too large: never rounded.
pub(crate) fn nanos(amount: Decimal) -> Option<i128> {
    whole(amount, E9).and_then(|units| units.to_i128())
}

/// `value` times `scale` when that is a whole number.
fn whole(value: Decimal, scale: i64) -> Option<Decimal> {
    // Multiplying by a power of ten is exact: the mantissa is multiplied and its scale lowered,
    // and a product past `Decimal`'s 96-bit mantissa is `None`, never rounded.
    let units = value.checked_mul(Decimal::from(scale))?;
    units.fract().is_zero().then_some(units)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_listed_status_maps_and_any_other_is_halted_and_flagged() {
        assert_eq!(
            market_status(Some("TRADABLE")),
            (TradingStatus::Trading, true)
        );
        assert_eq!(
            market_status(Some("POST_ONLY")),
            (TradingStatus::PostOnly, true)
        );
        for halted in ["HALTED", "NOT_READY", "UNKNOWN"] {
            assert_eq!(market_status(Some(halted)), (TradingStatus::Halted, true));
        }
        assert_eq!(
            market_status(Some("tradable")),
            (TradingStatus::Halted, false)
        );
        assert_eq!(market_status(None), (TradingStatus::Halted, false));
    }

    #[test]
    fn rates_and_amounts_are_exact_or_refused() {
        let d = |s: &str| Decimal::from_str_exact(s).unwrap();
        assert_eq!(rate_e12(d("0.00012")), Some(120_000_000));
        assert_eq!(rate_e12(d("-0.000000000001")), Some(-1));
        assert_eq!(rate_e12(d("0.0000000000001")), None);
        assert_eq!(rate_e12(d("10000000")), None);
        assert_eq!(nanos(d("1.000000001")), Some(1_000_000_001));
        assert_eq!(nanos(d("1.0000000001")), None);
        assert_eq!(nanos(d("79228162514264337593543950335")), None);
    }

    #[test]
    fn products_past_the_mantissa_are_refused_never_rounded() {
        let d = |s: &str| Decimal::from_str_exact(s).unwrap();
        // 28 significant digits at 1e-12: exact.
        let fine = d("1234567890123456.789012345678");
        assert_eq!(whole(fine, E12), Some(d("1234567890123456789012345678")));
        // A product past the 96-bit mantissa, once no scale is left to lower: `None`.
        assert_eq!(whole(Decimal::MAX, E12), None);
        assert_eq!(whole(d("7922816251426433759354395033.5"), E12), None);
    }
}
