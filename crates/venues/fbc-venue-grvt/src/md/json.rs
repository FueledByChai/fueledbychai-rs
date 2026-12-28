//! Reading the fields of the frames GRVT sends in their full form, market data's ([STREAMS]
//! <https://api-docs.grvt.io/market_data_streams/>) and order entry's alike: every decimal, time and
//! sequence number a JSON string. A sequence number is read as a JSON number too, since the page's
//! examples of a subscribe answer show one.

use fbc_core::{DecodeError, ExchNs, InstrumentSpec, Lots, PxExact, Ticks};
use rust_decimal::Decimal;
use serde_json::{Map, Value};

use crate::discover::{plain_decimal, whole_steps};

/// A JSON object.
pub(crate) type Obj = Map<String, Value>;

/// The refusal naming `what`.
pub(crate) fn malformed(what: &'static str) -> DecodeError {
    DecodeError::Malformed(what)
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

/// The boolean `m[key]`.
pub(crate) fn boolean(m: &Obj, key: &'static str) -> Result<bool, DecodeError> {
    m.get(key).and_then(Value::as_bool).ok_or(malformed(key))
}

/// A whole, non-negative number, written as digits in a string or as a JSON number.
pub(crate) fn count(value: Option<&Value>, what: &'static str) -> Result<u64, DecodeError> {
    let read = match value {
        Some(Value::String(s)) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse().ok()
        }
        Some(Value::Number(n)) => n.as_u64(),
        _ => None,
    };
    read.ok_or(malformed(what))
}

/// `event_time`: nanoseconds since the Unix epoch.
pub(crate) fn event_time(feed: &Obj) -> Result<ExchNs, DecodeError> {
    const KEY: &str = "event_time";
    let ns = count(feed.get(KEY), KEY)?;
    i64::try_from(ns).map(ExchNs).map_err(|_| malformed(KEY))
}

/// A decimal string with no sign, exponent or space, read exactly.
pub(crate) fn decimal(text: &str, what: &'static str) -> Result<Decimal, DecodeError> {
    plain_decimal(text).ok_or(malformed(what))
}

/// `px` on `spec`'s grid: above zero, and exactly a whole number of its ticks.
pub(crate) fn ticks(
    px: Decimal,
    spec: &InstrumentSpec,
    what: &'static str,
) -> Result<Ticks, DecodeError> {
    Some(px)
        .filter(|px| *px > Decimal::ZERO)
        .and_then(PxExact::from_decimal)
        .and_then(|px| spec.price_grid.ticks_exact(px))
        .ok_or(malformed(what))
}

/// `qty` in `spec`'s size steps, exactly a whole number of them, zero included.
pub(crate) fn lots(
    qty: Decimal,
    spec: &InstrumentSpec,
    what: &'static str,
) -> Result<Lots, DecodeError> {
    whole_steps(qty, spec.size_step.get()).ok_or(malformed(what))
}

/// Whether a frame names an order, a trade, a position, a request or an error, at any depth and in
/// any case: by a member's name, an `id` or a `code` among them, since GRVT names a request by its
/// `id` and a refusal by its `code`, or by the `stream` or the `method` it says it is of.
pub(crate) fn names_state(m: &Obj) -> bool {
    fn within(v: &Value) -> bool {
        match v {
            Value::Object(m) => names_state(m),
            Value::Array(items) => items.iter().any(within),
            _ => false,
        }
    }
    fn state(name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        [
            "order", "trade", "position", "fill", "request", "error", "reject", "code",
        ]
        .iter()
        .any(|state| name.contains(state))
    }
    m.iter().any(|(name, v)| {
        let kind = matches!(name.as_str(), "stream" | "method");
        state(name)
            || name.eq_ignore_ascii_case("id")
            || (kind && v.as_str().is_some_and(state))
            || within(v)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_count_is_digits_in_a_string_or_a_whole_number() {
        assert_eq!(count(Some(&json!("1234567")), "n"), Ok(1_234_567));
        assert_eq!(count(Some(&json!(7)), "n"), Ok(7));
        for bad in [
            json!(""),
            json!("+7"),
            json!("7.0"),
            json!(-7),
            json!(7.5),
            json!(null),
            json!("99999999999999999999"),
        ] {
            assert_eq!(count(Some(&bad), "n"), Err(malformed("n")), "{bad}");
        }
        assert_eq!(count(None, "n"), Err(malformed("n")));
    }

    #[test]
    fn an_event_time_past_what_nanoseconds_hold_is_refused() {
        let feed = |t: Value| json!({"event_time": t}).as_object().unwrap().clone();
        let at = json!("1790000000000000001");
        assert_eq!(event_time(&feed(at)), Ok(ExchNs(1_790_000_000_000_000_001)));
        let late = json!("9223372036854775808");
        assert_eq!(event_time(&feed(late)), Err(malformed("event_time")));
    }
}
