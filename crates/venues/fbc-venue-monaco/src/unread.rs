//! The tolerant reader (decision 0186): a member Monaco adds beside those read here is passed
//! over, never refused, and named once at WARN, so the owner learns of it and nothing stops. Only
//! one that may list more orders or positions, beside an answer read as the whole list of them,
//! still refuses it.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use fbc_core::DecodeError;
use serde_json::Value;

use crate::md::json::{Obj, malformed};

/// The most distinct members named in one process; past it nothing more is logged.
const MOST: usize = 256;

/// The longest member name written as it is.
const LONGEST: usize = 40;

static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());

/// Names once each member of `m`, found where `place` says, that is not in `read`. A name is
/// written only when it is letters and underscores, as Monaco writes its own; any other could be
/// an id.
pub(crate) fn note_others(place: &'static str, m: &Obj, read: &[&str]) {
    for name in m.keys().filter(|name| !read.contains(&name.as_str())) {
        let plain = |b: u8| b.is_ascii_alphabetic() || b == b'_';
        let shown = match name.len() {
            1..=LONGEST if name.bytes().all(plain) => name,
            _ => "<a name not shown>",
        };
        let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() < MOST && seen.insert((place, shown.to_owned())) {
            log::warn!(
                "Monaco sent a member fbc does not read, `{shown}` in {place}; it is passed over \
                 (decision 0186)"
            );
        }
    }
}

/// As [`note_others`], for an answer read as the account's whole list: refused when a member not
/// read is an array holding an item, which may be more of them.
pub(crate) fn whole_list(place: &'static str, m: &Obj, read: &[&str]) -> Result<(), DecodeError> {
    let lists = |v: &Value| v.as_array().is_some_and(|items| !items.is_empty());
    if m.iter()
        .any(|(name, v)| !read.contains(&name.as_str()) && lists(v))
    {
        return Err(malformed("a second list"));
    }
    note_others(place, m, read);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_member_not_read_is_named_once_and_an_unlike_name_is_not_written() {
        let m = json!({"read": 1, "added_later": 2, "5a5a5a5a": 3});
        let m = m.as_object().unwrap();
        note_others("an unread test", m, &["read"]);
        note_others("an unread test", m, &["read"]);
        let seen = SEEN.lock().unwrap();
        let ours: Vec<_> = seen
            .iter()
            .filter(|(place, _)| *place == "an unread test")
            .map(|(_, name)| name.as_str())
            .collect();
        assert_eq!(ours, ["<a name not shown>", "added_later"]);
    }

    #[test]
    fn only_a_second_list_that_holds_something_refuses_a_whole_list() {
        for (m, taken) in [
            (json!({"orders": [1], "more": [2]}), false),
            (
                json!({"orders": [1], "more": [], "total": 1, "x": {}}),
                true,
            ),
        ] {
            let read = whole_list("a list test", m.as_object().unwrap(), &["orders"]);
            assert_eq!(read.is_ok(), taken, "{m}");
        }
    }
}
