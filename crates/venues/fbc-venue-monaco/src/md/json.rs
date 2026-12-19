//! Reading the fields of Monaco's market-data frames, and the values of its order answers
//! (`crate::exec`, whose rule for `null` is its own). Keys are snake_case, every decimal is a
//! JSON string, and a time is an integer of epoch milliseconds or an RFC 3339 string, as each
//! field says (Monaco's market-data channel reference,
//! <https://docs.0xmonaco.com/reference/details/ws-market.md>, Conventions).
//!
//! A key is never read as `null` nor `null` as an absent key, since the pages give each its own
//! meaning. A field the pages type as "or `null`" ([`nullable`]) must be present, `null` carrying
//! the meaning the page gives it. A field the pages say may be omitted ([`opt_text`]) is read as
//! absent only when its key is, and `null` is refused, since Market stats says "Optional fields
//! are omitted, not `null`". Every other field must be present and not `null`.

use fbc_core::{DecodeError, ExchNs, InstrumentSpec, Lots, PxExact, Ticks, WallNs};
use rust_decimal::Decimal;
use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::discover::{plain_decimal, whole_steps};

/// A JSON object.
pub(crate) type Obj = Map<String, Value>;

/// Nanoseconds in a millisecond.
const NANOS_PER_MILLI: i64 = 1_000_000;

/// The refusal naming `what`.
pub(crate) fn malformed(what: &'static str) -> DecodeError {
    DecodeError::Malformed(what)
}

/// `m[key]`, a field the pages type as "or `null`": `None` when it is `null`, and refused by
/// its name when its key is absent.
pub(crate) fn nullable<'a>(
    m: &'a Obj,
    key: &'static str,
) -> Result<Option<&'a Value>, DecodeError> {
    let v = m.get(key).ok_or(malformed(key))?;
    Ok((!v.is_null()).then_some(v))
}

/// The object `m[key]`.
pub(crate) fn object<'a>(m: &'a Obj, key: &'static str) -> Result<&'a Obj, DecodeError> {
    m.get(key).and_then(Value::as_object).ok_or(malformed(key))
}

/// The array `m[key]`.
pub(crate) fn array<'a>(m: &'a Obj, key: &'static str) -> Result<&'a [Value], DecodeError> {
    m.get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(malformed(key))
}

/// The string `m[key]`.
pub(crate) fn text<'a>(m: &'a Obj, key: &'static str) -> Result<&'a str, DecodeError> {
    m.get(key).and_then(Value::as_str).ok_or(malformed(key))
}

/// The string `m[key]`, a field the pages say may be omitted: `None` when its key is absent,
/// and refused when it is `null` or not a string.
pub(crate) fn opt_text<'a>(m: &'a Obj, key: &'static str) -> Result<Option<&'a str>, DecodeError> {
    m.get(key)
        .map(|v| v.as_str().ok_or(malformed(key)))
        .transpose()
}

/// The non-negative integer `m[key]`, read exactly.
pub(crate) fn uint(m: &Obj, key: &'static str) -> Result<u64, DecodeError> {
    m.get(key).and_then(Value::as_u64).ok_or(malformed(key))
}

/// The non-negative integer `m[key]`, a field the pages type as "integer or `null`": `None`
/// when it is `null`, and refused when its key is absent.
pub(crate) fn nullable_uint(m: &Obj, key: &'static str) -> Result<Option<u64>, DecodeError> {
    nullable(m, key)?
        .map(|v| v.as_u64().ok_or(malformed(key)))
        .transpose()
}

/// The boolean `m[key]`.
pub(crate) fn boolean(m: &Obj, key: &'static str) -> Result<bool, DecodeError> {
    m.get(key).and_then(Value::as_bool).ok_or(malformed(key))
}

/// A decimal string with no sign, read exactly (`crate::discover`'s reading of a decimal).
pub(crate) fn unsigned(text: &str, what: &'static str) -> Result<Decimal, DecodeError> {
    plain_decimal(text).ok_or(malformed(what))
}

/// A decimal string with an optional leading `-`, read exactly; no `+`, exponent or space.
pub(crate) fn signed(text: &str, what: &'static str) -> Result<Decimal, DecodeError> {
    match text.strip_prefix('-') {
        Some(rest) => unsigned(rest, what).map(|d| -d),
        None => unsigned(text, what),
    }
}

/// A price on `spec`'s grid: positive, and exactly a whole number of its ticks.
pub(crate) fn price(
    text: &str,
    spec: &InstrumentSpec,
    what: &'static str,
) -> Result<Ticks, DecodeError> {
    let px = unsigned(text, what)?;
    if px <= Decimal::ZERO {
        return Err(malformed(what));
    }
    PxExact::from_decimal(px)
        .and_then(|px| spec.price_grid.ticks_exact(px))
        .ok_or(malformed(what))
}

/// A quantity in `spec`'s size steps, exactly a whole number of them (zero included).
pub(crate) fn size(
    text: &str,
    spec: &InstrumentSpec,
    what: &'static str,
) -> Result<Lots, DecodeError> {
    whole_steps(unsigned(text, what)?, spec.size_step.get()).ok_or(malformed(what))
}

/// A quantity in `spec`'s size steps greater than zero.
pub(crate) fn positive_size(
    text: &str,
    spec: &InstrumentSpec,
    what: &'static str,
) -> Result<Lots, DecodeError> {
    size(text, spec, what).and_then(|lots| {
        if lots == Lots::ZERO {
            Err(malformed(what))
        } else {
            Ok(lots)
        }
    })
}

/// Epoch milliseconds as the venue's timestamp.
pub(crate) fn exch_millis(ms: u64, what: &'static str) -> Result<ExchNs, DecodeError> {
    nanos(ms).map(ExchNs).ok_or(malformed(what))
}

/// Epoch milliseconds as a wall time.
pub(crate) fn wall_millis(ms: u64, what: &'static str) -> Result<WallNs, DecodeError> {
    nanos(ms).map(WallNs).ok_or(malformed(what))
}

/// `ms` in nanoseconds, when it fits.
fn nanos(ms: u64) -> Option<i64> {
    i64::try_from(ms).ok()?.checked_mul(NANOS_PER_MILLI)
}

/// An RFC 3339 time as the venue's timestamp.
pub(crate) fn rfc3339(text: &str, what: &'static str) -> Result<ExchNs, DecodeError> {
    let at = OffsetDateTime::parse(text, &Rfc3339).map_err(|_| malformed(what))?;
    i64::try_from(at.unix_timestamp_nanos())
        .map(ExchNs)
        .map_err(|_| malformed(what))
}

/// What a `market_stats` or `instrument` frame holds of one market's element (Monaco's
/// market-data channel reference, Market stats and Instrument).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Found<'a> {
    /// The market's element.
    Ours(&'a Obj),
    /// None: a Snapshot listing no element of it.
    Nothing,
    /// One that cannot be told to be the market's: a Snapshot listing it twice, or a live frame
    /// whose inner element is absent, not an object, or names no pair or another.
    Unreadable,
}

/// The element of the market `uuid` a Snapshot's `data` lists, and how many of another market
/// it lists. `Err`, the frame naming no market, when `data` is not a list of objects each naming
/// its pair in `trading_pair_id`.
pub(crate) fn listed<'a>(frame: &'a Obj, uuid: &str) -> Result<(Found<'a>, u64), DecodeError> {
    let (mut ours, mut twice, mut others) = (None, false, 0);
    for element in array(frame, "data")? {
        let element = element.as_object().ok_or(malformed("data"))?;
        if text(element, "trading_pair_id")?.eq_ignore_ascii_case(uuid) {
            twice |= ours.replace(element).is_some();
        } else {
            others += 1;
        }
    }
    let found = match ours {
        _ if twice => Found::Unreadable,
        Some(element) => Found::Ours(element),
        None => Found::Nothing,
    };
    Ok((found, others))
}

/// The element a live frame carries for the market `uuid` under `data.data`, itself naming the
/// pair. `Err`, the frame naming no market, when its `data` is not an object naming the market's
/// pair in `trading_pair_id`.
pub(crate) fn carried<'a>(frame: &'a Obj, uuid: &str) -> Result<Found<'a>, DecodeError> {
    let data = object(frame, "data")?;
    if !text(data, "trading_pair_id")?.eq_ignore_ascii_case(uuid) {
        return Err(malformed("trading_pair_id"));
    }
    let ours = data
        .get("data")
        .and_then(Value::as_object)
        .filter(|element| {
            element
                .get("trading_pair_id")
                .and_then(Value::as_str)
                .is_some_and(|pair| pair.eq_ignore_ascii_case(uuid))
        });
    Ok(ours.map_or(Found::Unreadable, Found::Ours))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const A: &str = "5f0e0000-0000-4000-8000-000000000001";
    const B: &str = "5f0e0000-0000-4000-8000-000000000003";

    #[test]
    fn a_snapshot_lists_the_markets_element_once_or_is_unreadable() {
        let frame = obj(json!({"data": [{"trading_pair_id": B}, {"trading_pair_id": A}]}));
        let (ours, others) = listed(&frame, A).unwrap();
        let names = |found: Found| match found {
            Found::Ours(element) => element.get("trading_pair_id").cloned(),
            _ => None,
        };
        assert_eq!(names(ours), Some(Value::from(A)));
        assert_eq!(names(Found::Nothing), None);
        assert_eq!(others, 1);
        let twice = obj(json!({"data": [{"trading_pair_id": A}, {"trading_pair_id": A}]}));
        assert_eq!(listed(&twice, A).unwrap(), (Found::Unreadable, 0));
        assert_eq!(
            listed(&obj(json!({"data": []})), A).unwrap(),
            (Found::Nothing, 0)
        );
        for unnamed in [
            json!({"data": [{"trading_pair_id": 1}]}),
            json!({"data": [{}]}),
            json!({"data": ["x"]}),
            json!({"data": {}}),
        ] {
            assert!(listed(&obj(unnamed.clone()), A).is_err(), "{unnamed}");
        }
    }

    #[test]
    fn a_live_frame_names_its_market_and_carries_its_element() {
        let ours = obj(json!({"data": {"trading_pair_id": A, "data": {"trading_pair_id": A}}}));
        assert!(matches!(carried(&ours, A), Ok(Found::Ours(_))));
        for unreadable in [
            json!({"data": {"trading_pair_id": A, "data": {"trading_pair_id": B}}}),
            json!({"data": {"trading_pair_id": A, "data": {}}}),
            json!({"data": {"trading_pair_id": A, "data": null}}),
            json!({"data": {"trading_pair_id": A}}),
        ] {
            assert_eq!(
                carried(&obj(unreadable.clone()), A),
                Ok(Found::Unreadable),
                "{unreadable}"
            );
        }
        for unnamed in [
            json!({"data": {"trading_pair_id": B, "data": {"trading_pair_id": A}}}),
            json!({"data": {"data": {"trading_pair_id": A}}}),
            json!({"data": []}),
        ] {
            assert!(carried(&obj(unnamed.clone()), A).is_err(), "{unnamed}");
        }
    }

    fn obj(v: Value) -> Obj {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn fields_are_read_by_type_and_null_is_never_an_absent_key() {
        let m = obj(json!({"s": "x", "n": 3, "b": true, "z": null, "neg": -1, "o": {}, "a": []}));
        assert_eq!(text(&m, "s"), Ok("x"));
        assert_eq!(text(&m, "n"), Err(malformed("n")));
        assert_eq!(text(&m, "z"), Err(malformed("z")));
        assert_eq!(text(&m, "absent"), Err(malformed("absent")));
        // A field that may be omitted: absent is none, `null` is refused.
        assert_eq!(opt_text(&m, "absent"), Ok(None));
        assert_eq!(opt_text(&m, "s"), Ok(Some("x")));
        assert_eq!(opt_text(&m, "z"), Err(malformed("z")));
        assert_eq!(opt_text(&m, "n"), Err(malformed("n")));
        // A field typed "or `null`": `null` is none, absent is refused.
        assert_eq!(nullable(&m, "z"), Ok(None));
        assert_eq!(nullable(&m, "s"), Ok(Some(&json!("x"))));
        assert_eq!(nullable(&m, "absent"), Err(malformed("absent")));
        assert_eq!(nullable_uint(&m, "z"), Ok(None));
        assert_eq!(nullable_uint(&m, "n"), Ok(Some(3)));
        assert_eq!(nullable_uint(&m, "s"), Err(malformed("s")));
        assert_eq!(nullable_uint(&m, "absent"), Err(malformed("absent")));
        assert_eq!(uint(&m, "n"), Ok(3));
        assert_eq!(uint(&m, "neg"), Err(malformed("neg")));
        assert_eq!(uint(&m, "z"), Err(malformed("z")));
        assert_eq!(boolean(&m, "b"), Ok(true));
        assert_eq!(boolean(&m, "s"), Err(malformed("s")));
        assert_eq!(boolean(&m, "z"), Err(malformed("z")));
        assert_eq!(boolean(&m, "absent"), Err(malformed("absent")));
        assert!(object(&m, "o").is_ok());
        assert_eq!(object(&m, "a"), Err(malformed("a")));
        assert!(array(&m, "a").is_ok());
        assert_eq!(array(&m, "o"), Err(malformed("o")));
    }

    #[test]
    fn decimals_are_exact_and_signed_only_by_a_leading_minus() {
        assert_eq!(signed("-0.25", "x"), Ok(Decimal::new(-25, 2)));
        assert_eq!(signed("0.25", "x"), Ok(Decimal::new(25, 2)));
        for bad in ["+1", "1e3", " 1", "--1", "-", "", "1.", ".5"] {
            assert_eq!(signed(bad, "x"), Err(malformed("x")), "{bad}");
        }
        assert_eq!(unsigned("-1", "x"), Err(malformed("x")));
    }

    #[test]
    fn times_convert_exactly_or_are_refused() {
        assert_eq!(
            exch_millis(1_767_225_600_123, "t"),
            Ok(ExchNs(1_767_225_600_123_000_000))
        );
        assert_eq!(wall_millis(1, "t"), Ok(WallNs(1_000_000)));
        assert_eq!(exch_millis(u64::MAX, "t"), Err(malformed("t")));
        assert_eq!(wall_millis(u64::MAX / 2, "t"), Err(malformed("t")));
        assert_eq!(
            rfc3339("2026-01-01T00:00:00.5Z", "t"),
            Ok(ExchNs(1_767_225_600_500_000_000))
        );
        assert_eq!(rfc3339("2026-01-01 00:00:00", "t"), Err(malformed("t")));
        assert_eq!(rfc3339("+999999-01-01T00:00:00Z", "t"), Err(malformed("t")));
        // A valid time past what nanoseconds since the epoch hold in an i64 (2262).
        assert_eq!(rfc3339("9999-12-31T23:59:59Z", "t"), Err(malformed("t")));
    }
}
