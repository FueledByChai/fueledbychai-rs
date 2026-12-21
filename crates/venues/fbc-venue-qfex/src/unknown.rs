//! The tolerant reader (decision 0186): a member QFEX adds that this crate does not read is
//! passed over, never refused, and named once in the `log` facade's WARN level, so the owner
//! learns of it without trading stopping. Only a member that may list open orders or positions
//! beside an answer read as the account's whole list of them ([`lists`]) still refuses it.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use crate::exec::json::{Member, Node};

/// The most distinct members named in one process; past it, nothing more is logged.
const MOST: usize = 256;

/// The longest member name logged as it is written.
const LONGEST: usize = 40;

static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());

/// Names `member`, found where `place` says and not read, at WARN, once per place and name in
/// the process. A name is written only when it is 1 to 40 lowercase letters, digits and
/// underscores, as QFEX writes its members; any other, which could be an id, is shown as
/// `<a name not shown>`. It reads no clock and changes nothing a codec decodes.
pub(crate) fn note(place: &'static str, member: &str) {
    let shown = if !member.is_empty()
        && member.len() <= LONGEST
        && member
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        member
    } else {
        "<a name not shown>"
    };
    let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
    if seen.len() < MOST && seen.insert((place, shown.to_owned())) {
        log::warn!(
            "QFEX added a member fbc does not read, `{shown}` in {place}; it is ignored \
             (decision 0186)"
        );
    }
}

/// Names once each member of `members` that is not among `read`, the members the caller reads at
/// that level, so a frame passed with members QFEX added still names them (decision 0186 item 2).
pub(crate) fn note_others(place: &'static str, members: &[Member<'_>], read: &[&str]) {
    for (name, _) in members {
        if !read.contains(&name.as_ref()) {
            note(place, name);
        }
    }
}

/// Whether `value`, a member this crate does not read, may list open orders or positions: an
/// array holding at least one item. Beside an answer read as the account's whole list of them,
/// such a member refuses the answer (decision 0186 item 3); an empty array, an object, a string,
/// a number, a literal or null is passed over.
pub(crate) fn lists(value: &Node<'_>) -> bool {
    value.items().is_some_and(|items| !items.is_empty())
}

/// The member names that say a frame is about an order, a fill or a position, or answers a
/// request, at any depth: a frame naming one may refuse or report something the codec must not
/// miss.
const STATE_NAMES: [&str; 16] = [
    "order_id",
    "client_order_id",
    "trade_id",
    "fill_id",
    "position",
    "positions",
    "orders",
    "quantity_remaining",
    "err",
    "ack",
    "error",
    "errors",
    "error_code",
    "incoming_message",
    "request_id",
    "status",
];

/// Whether `top`, a frame's top-level members (as the journal keeps them, so its string values
/// may be blanked and only names are read), names any member of [`STATE_NAMES`] at any depth: a
/// frame QFEX added that the codec may not pass over, since it may say something about an order,
/// a fill or a position, or answer a request, which the codec would then miss.
pub(crate) fn about_state(top: &[Member<'_>]) -> bool {
    fn names(members: &[Member<'_>]) -> bool {
        members
            .iter()
            .any(|(name, value)| STATE_NAMES.contains(&name.as_ref()) || within(value))
    }
    fn within(node: &Node<'_>) -> bool {
        match (node.members(), node.items()) {
            (Some(members), _) => names(members),
            (_, Some(items)) => items.iter().any(within),
            _ => false,
        }
    }
    names(top)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_name_is_noted_once_and_an_unlike_name_is_not_written() {
        note("a test", "next_cursor");
        note("a test", "next_cursor");
        note("a test", "5a5a5a5a-0000-4000-8000-000000000000");
        let seen = SEEN.lock().unwrap();
        assert!(seen.contains(&("a test", "next_cursor".to_owned())));
        assert!(seen.contains(&("a test", "<a name not shown>".to_owned())));
        assert!(!seen.iter().any(|(_, name)| name.contains("5a5a")));
    }

    #[test]
    fn the_members_beside_those_read_are_noted_and_those_read_are_not() {
        let root = crate::exec::json::parse(r#"{"subscribed":"balances","balances_v2":1}"#)
            .expect("an object");
        let top = root.members().expect("members");
        note_others("a note_others test", top, &["subscribed"]);
        let seen = SEEN.lock().unwrap();
        assert!(seen.contains(&("a note_others test", "balances_v2".to_owned())));
        assert!(!seen.contains(&("a note_others test", "subscribed".to_owned())));
    }
}
