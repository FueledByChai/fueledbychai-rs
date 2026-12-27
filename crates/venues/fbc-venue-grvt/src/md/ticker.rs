//! `v1.ticker.d`: one market's mark and index price, funding, volume, open interest and trading
//! status (GRVT's market-data streams, <https://api-docs.grvt.io/market_data_streams/>, Ticker
//! Delta). A snapshot states every field; a change states those that changed, and one left out has
//! not. Each value is read on its own, so one that cannot be read hides no other, the status least
//! of all.
//!
//! `funding_rate` is a percentage: `0.01` is 0.01 percent, one basis point, an interval of
//! `funding_interval_hours`. GRVT's market data API page
//! (<https://api-docs.grvt.io/market_data_api/>, Funding Rate) gives the settled rate "in
//! percentage points". Read 2026-12-26, that call's last settled rates and this stream's current
//! one were on one scale, 0.01 for both among them, over 8 hours. The stream's own page disagrees,
//! and so does the ticker call on the market data API page: both say "centibeeps", under which that
//! rate would be a hundred-millionth. The rate's sign is passed through as stated: the pages do not
//! say who pays when an ordinary perpetual's is positive. A market whose rate is left out, as the
//! pages say a stable perpetual's is, reports no funding.
//!
//! The open interest was seen that day with nine decimals, finer than a market's size step, so it
//! is reported rounded down to whole steps.

use core::time::Duration;

use fbc_core::{Lots, PxExact, TradingStatus, WallNs};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

use super::json::{self, Obj};
use crate::discover::{plain_decimal, steps_within, trading_status};

/// Units of 1e-12 in one percent.
const E12_IN_A_PERCENT: i64 = 10_000_000_000;

/// One value of a frame.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Stated<T> {
    /// Left out: it has not changed.
    No,
    /// `''`: it has no value.
    Empty,
    /// Not as the page writes it.
    Unreadable,
    Is(T),
}

impl<T> Stated<T> {
    /// Sets `held` to what is stated, none where nothing usable is; whether anything was.
    pub(crate) fn onto(self, held: &mut Option<T>) -> bool {
        match self {
            Stated::No => return false,
            Stated::Empty | Stated::Unreadable => *held = None,
            Stated::Is(value) => *held = Some(value),
        }
        true
    }
}

/// The values merged so far on this subscription, each `None` until received.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub(crate) struct Values {
    pub(crate) mark: Option<PxExact>,
    pub(crate) index: Option<PxExact>,
    /// The 24-hour volume takers bought, in the quote currency.
    pub(crate) bought: Option<Decimal>,
    /// The 24-hour volume takers sold, in the quote currency.
    pub(crate) sold: Option<Decimal>,
    /// The open interest, rounded down to whole size steps.
    pub(crate) open_interest: Option<Lots>,
    /// The funding rate, in percent an interval.
    pub(crate) funding_rate: Option<Decimal>,
    pub(crate) funding_interval: Option<Duration>,
    /// The next funding time as last stated, which may have passed since.
    pub(crate) next_funding: Option<WallNs>,
}

/// What `key` states, as `read` reads it.
fn stated<T>(feed: &Obj, key: &str, read: impl FnOnce(&Value) -> Option<T>) -> Stated<T> {
    match feed.get(key) {
        None => Stated::No,
        Some(Value::String(s)) if s.is_empty() => Stated::Empty,
        Some(value) => read(value).map_or(Stated::Unreadable, Stated::Is),
    }
}

/// The plain, non-negative decimal string `key` states.
pub(crate) fn number(feed: &Obj, key: &str) -> Stated<Decimal> {
    stated(feed, key, |v| plain_decimal(v.as_str()?))
}

/// The open interest: the most whole steps of `step` within the amount stated in the base currency.
pub(crate) fn open_interest(feed: &Obj, step: Decimal) -> Stated<Lots> {
    stated(feed, "open_interest", |v| {
        steps_within(plain_decimal(v.as_str()?)?, step)
    })
}

/// The funding rate, in percent: a plain decimal string, a `-` ahead of a negative one.
pub(crate) fn funding_rate(feed: &Obj) -> Stated<Decimal> {
    stated(feed, "funding_rate", |v| {
        let text = v.as_str()?;
        match text.strip_prefix('-') {
            Some(size) => plain_decimal(size).map(|d| -d),
            None => plain_decimal(text),
        }
    })
}

/// The funding interval: a whole number of hours above zero.
pub(crate) fn funding_interval(feed: &Obj) -> Stated<Duration> {
    const KEY: &str = "funding_interval_hours";
    stated(feed, KEY, |v| {
        let hours = json::count(Some(v), KEY).ok().filter(|h| *h > 0)?;
        hours.checked_mul(3_600).map(Duration::from_secs)
    })
}

/// The next funding time, in nanoseconds since the Unix epoch.
pub(crate) fn next_funding(feed: &Obj) -> Stated<WallNs> {
    const KEY: &str = "next_funding_time";
    stated(feed, KEY, |v| {
        let ns = json::count(Some(v), KEY).ok()?;
        i64::try_from(ns).ok().map(WallNs)
    })
}

/// `percent` in units of 1e-12, `None` when it is finer than that or too large: never rounded.
pub(crate) fn rate_e12(percent: Decimal) -> Option<i64> {
    // Multiplying by a power of ten is exact: a product past what a `Decimal` holds loses only the
    // zeros it gained, or is `None`.
    let units = percent.checked_mul(Decimal::from(E12_IN_A_PERCENT))?;
    units
        .fract()
        .is_zero()
        .then_some(units)
        .and_then(|u| u.to_i64())
}

/// The price `key` states, exactly. Zero is no price: GRVT was seen to write `0.0` for one that
/// does not apply.
pub(crate) fn price(feed: &Obj, key: &str) -> Stated<PxExact> {
    match number(feed, key) {
        Stated::No => Stated::No,
        Stated::Empty => Stated::Empty,
        Stated::Unreadable => Stated::Unreadable,
        Stated::Is(px) if px.is_zero() => Stated::Empty,
        Stated::Is(px) => PxExact::from_decimal(px).map_or(Stated::Unreadable, Stated::Is),
    }
}

/// The trading status `feed` states, and whether GRVT's page lists it; `None` when it states none.
/// One not listed, `''` and one that is no string among them, is read as halted.
pub(crate) fn status(feed: &Obj) -> Option<(TradingStatus, bool)> {
    let stated = feed.get("status")?;
    let listed = stated.as_str().and_then(trading_status);
    Some((listed.unwrap_or(TradingStatus::Halted), listed.is_some()))
}

/// Whether `a` admits less than `b`.
pub(crate) fn stricter(a: TradingStatus, b: TradingStatus) -> bool {
    let rank = |status| match status {
        TradingStatus::Trading => 0,
        TradingStatus::PostOnly => 1,
        TradingStatus::ReduceOnly => 2,
        TradingStatus::CancelOnly => 3,
        TradingStatus::Halted => 4,
        TradingStatus::Delisted => 5,
    };
    rank(a) > rank(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_status_admits_less_than_the_one_before() {
        use TradingStatus::*;
        let ranked = [Trading, PostOnly, ReduceOnly, CancelOnly, Halted, Delisted];
        for (i, a) in ranked.into_iter().enumerate() {
            for (j, b) in ranked.into_iter().enumerate() {
                assert_eq!(stricter(a, b), i > j, "{a:?} {b:?}");
            }
        }
    }

    #[test]
    fn a_percentage_is_exact_in_the_unit_or_refused() {
        let e12 = |s: &str| rate_e12(Decimal::from_str_exact(s).unwrap());
        assert_eq!(e12("0.01"), Some(100_000_000));
        assert_eq!(e12("-0.0125"), Some(-125_000_000));
        assert_eq!(e12("0.0000000001"), Some(1));
        assert_eq!(e12("0.00000000001"), None);
        // As many digits as a `Decimal` holds, the last alone too fine.
        assert_eq!(e12("0.0100000000000000000000000001"), None);
        assert_eq!(e12("0.0100000000000000000000000000"), Some(100_000_000));
        assert_eq!(e12("922337203.6854775807"), Some(i64::MAX));
        assert_eq!(e12("922337203.6854775808"), None);
        assert_eq!(e12("79228162514264337593543950335"), None);
    }
}
