//! The tolerant reader (decision 0186): a member GRVT adds beside those read here is passed over,
//! never refused, and named once at WARN. Beside it, the one line that says an answer held markets
//! whose status is missing or not known.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use serde_json::{Map, Value};

/// The most distinct members named in one process; past it nothing more is logged.
const MOST: usize = 256;

/// The longest member name or status written as it is.
const LONGEST: usize = 40;

static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());

/// Names once each member of `m`, found where `place` says, that is not in `read`. A name is
/// written only when it is lowercase letters, digits and underscores, as GRVT writes its own,
/// starting with a letter; any other could be an id.
pub(crate) fn note_others(place: &'static str, m: &Map<String, Value>, read: &[&str]) {
    for name in m.keys().filter(|name| !read.contains(&name.as_str())) {
        let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_';
        let shown = match name.len() {
            1..=LONGEST if name.as_bytes()[0].is_ascii_lowercase() && name.bytes().all(plain) => {
                name
            }
            _ => "<a name not shown>",
        };
        let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() < MOST && seen.insert((place, shown.to_owned())) {
            log::warn!(
                "GRVT sent a member fbc does not read, `{shown}` in {place}; it is passed over \
                 (decision 0186)"
            );
        }
    }
}

/// Says once for an answer that it held markets, one of `stated` for each, whose `status` is
/// missing (`None`) or not one GRVT's page lists, and names the first of them. A status is written
/// only when it is capital letters and underscores, as GRVT writes its own; any other could be an
/// id.
pub(crate) fn note_statuses(stated: &[Option<&str>]) {
    let Some(first) = stated.first() else {
        return;
    };
    let plain = |b: u8| b.is_ascii_uppercase() || b == b'_';
    let shown = match first {
        None => "no status".to_owned(),
        Some(s) if (1..=LONGEST).contains(&s.len()) && s.bytes().all(plain) => format!("`{s}`"),
        Some(_) => "a status not shown".to_owned(),
    };
    let (count, markets) = match stated.len() {
        1 => (1, "market"),
        n => (n, "markets"),
    };
    log::warn!(
        "GRVT listed {count} {markets} with a status missing or not known to fbc, the first with \
         {shown}; each is read as halted"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_member_not_read_is_named_once_and_an_unlike_name_is_not_written() {
        let m = json!({"read": 1, "added_2": 2, "5a5a5a5a": 3, "Id": 4});
        let m = m.as_object().unwrap();
        note_others("an unread test", m, &["read"]);
        note_others("an unread test", m, &["read"]);
        let seen = SEEN.lock().unwrap();
        let ours: Vec<_> = seen
            .iter()
            .filter(|(place, _)| *place == "an unread test")
            .map(|(_, name)| name.as_str())
            .collect();
        assert_eq!(ours, ["<a name not shown>", "added_2"]);
    }
}
