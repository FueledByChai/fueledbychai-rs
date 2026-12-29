//! What a sample says of a member it does not read (decision 0186 item 2). Included by path by the samples
//! that read a venue's answers themselves, and by their tests.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use serde_json::Value;

/// Names once at WARN each member of `answer`, what `place` says `venue` sent, that is not in `known`: it is
/// passed over. A name is written only when it is letters and underscores, since any other could be an id.
pub fn name_others(venue: &str, place: &'static str, answer: &Value, known: &[&str]) {
    static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());
    let members = answer.as_object().into_iter().flat_map(|all| all.keys());
    for name in members.filter(|name| !known.contains(&name.as_str())) {
        let plain = |b: u8| b.is_ascii_alphabetic() || b == b'_';
        let shown = match name.len() {
            1..=40 if name.bytes().all(plain) => name,
            _ => "<a name not shown>",
        };
        let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() < 256 && seen.insert((place, shown.to_owned())) {
            log::warn!(
                "{venue} sent a member the sample does not read, `{shown}` in {place}; it is passed over \
                 (decision 0186)"
            );
        }
    }
}
