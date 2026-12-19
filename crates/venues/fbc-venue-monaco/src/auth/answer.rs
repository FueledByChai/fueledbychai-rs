//! Monaco's answers to a sign-in: what each is read for, and which of its bytes the journal must
//! not keep (decisions 0028 and 0184 item 5). The private socket's answer to `Authenticate` is
//! redacted here too ([`redact_handshake`]).
//!
//! Reading and redacting start from one walk of the JSON, [`Answer::read`], so they cannot see an
//! answer differently. A replay hands the cycle the journaled answer, where each byte named by
//! [`spans`] reads as the digit `2`: a named string is a string of `2`s of the same length, and any
//! other named value a number of them. So nothing here is decided by a named value beyond what that
//! leaves: that it is there, whether it is a string, and how long it is.
//!
//! What the journal keeps in clear is short, and every other value is named, whatever its key is
//! called:
//!
//! - `expiresAt` and `isActive`, whatever they hold. A malformed expiry refuses the answer; named,
//!   it would read as a number, which a replay could take. `isActive` follows the same rule.
//! - `ownerUserId` where it is the configured owner's, since decision 0184 lets that one id alone
//!   stay.
//! - Our own session public key inside the challenge's `message`, with the character on each side
//!   of it: [`our_key`] decides by those two whether the message names the key.
//! - `error`, `code` and `statusCode` of a refusal while they look like a code.

use core::ops::Range;

use fbc_core::{InboundSpans, RawFrame, WallNs};
use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::step::Why;

/// The longest number or literal read, in bytes. A longer one could stop being a number once
/// each of its bytes is a `2`, and the replayed answer would read otherwise than the live one.
const LONGEST_LITERAL: usize = 64;

/// The longest message the wallet signs, in bytes as the answer writes it, which is never shorter
/// than the text it spells. A replay sees that length too.
const LONGEST_MESSAGE: usize = 4096;

/// The `code`s Monaco documents for signing in and for access, and the classes that carry no code,
/// read from `error` (<https://docs.0xmonaco.com/reference/errors.md>, REST). The first three are
/// in its table of sign-in and access codes
/// (<https://docs.0xmonaco.com/reference/details/error-codes.md>). The two about invite codes are
/// not: the OpenAPI document names them where `verify_signature` answers 403
/// (<https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>).
const CODES: [&str; 8] = [
    "ACCOUNT_DEACTIVATED",
    "ADDRESS_RESTRICTED",
    "ACCOUNT_RESTRICTED",
    "INVITE_CODE_REQUIRED",
    "INVITE_CODE_INVALID",
    "REGION_RESTRICTED",
    "OPERATIONS_BLOCKED",
    "RATE_LIMIT_EXCEEDED",
];

#[derive(Copy, Clone, Eq, PartialEq)]
enum Kind {
    Object,
    Array,
    /// A string.
    Text,
    /// A number, `true`, `false` or `null`.
    Literal,
}

/// One value of an answer.
struct Node<'a> {
    /// Its name as written between the quotes, when it sits in an object.
    key: Option<&'a str>,
    kind: Kind,
    /// Where it is: a string's characters between its quotes, a literal's whole text, or the
    /// bracket that opens an object or array.
    at: Range<usize>,
    /// The index after the last value inside it, or after its own when it holds none.
    end: usize,
}

/// An answer's JSON: every value in the order it is written, the root object first, so what an
/// object or array holds follows it. A value is named by its index.
struct Answer<'a> {
    text: &'a str,
    nodes: Vec<Node<'a>>,
}

/// The root object's index.
const ROOT: usize = 0;

impl<'a> Answer<'a> {
    /// `body` when it is one JSON object that a `u32` can address, with no literal longer than
    /// [`LONGEST_LITERAL`].
    fn read(body: &'a [u8]) -> Option<Answer<'a>> {
        let text = core::str::from_utf8(body).ok()?;
        u32::try_from(text.len()).ok()?;
        // The walk below takes valid JSON only.
        serde_json::from_str::<Value>(text).ok()?;
        let nodes = walk(text);
        let long = |n: &Node<'_>| n.kind == Kind::Literal && n.at.len() > LONGEST_LITERAL;
        let expected = nodes[ROOT].kind == Kind::Object && !nodes.iter().any(long);
        expected.then_some(Answer { text, nodes })
    }

    /// What the value `at` is written as.
    fn written(&self, at: usize) -> &'a str {
        &self.text[self.nodes[at].at.clone()]
    }

    /// The values directly inside the object or array `of`, in order. Each step passes over all a
    /// value holds, so the rows of a list are each read once, however many there are.
    fn inside(&self, of: usize) -> impl Iterator<Item = usize> + '_ {
        let (first, end) = (of + 1, self.nodes[of].end);
        let next = |at: &usize| self.nodes.get(*at).map(|node| node.end);
        core::iter::successors(Some(first), next).take_while(move |at| *at < end)
    }

    /// The value named `key` in the object `of`, if there is one; refused when there are two.
    fn optional(&self, of: usize, key: &'static str) -> Result<Option<usize>, Why> {
        let named = |at: &usize| self.nodes[*at].key == Some(key);
        let mut found = self.inside(of).filter(named);
        match (found.next(), found.next()) {
            (_, Some(_)) => Err(Why::Malformed(key)),
            (one, None) => Ok(one),
        }
    }

    /// The same, refused when there is none.
    fn required(&self, of: usize, key: &'static str) -> Result<usize, Why> {
        self.optional(of, key)?.ok_or(Why::Malformed(key))
    }

    /// The string named `key`, as written between its quotes; refused when it is empty.
    fn string(&self, of: usize, key: &'static str) -> Result<&'a str, Why> {
        let at = self.required(of, key)?;
        let written = self.written(at);
        let found = self.nodes[at].kind == Kind::Text && !written.is_empty();
        found.then_some(written).ok_or(Why::Malformed(key))
    }

    /// The root's `expiresAt`: whole seconds since the Unix epoch. Monaco writes it as a number in
    /// some answers and as a string of digits in others, so either is read in each.
    fn expiry(&self) -> Result<WallNs, Why> {
        const KEY: &str = "expiresAt";
        let text = self.written(self.required(ROOT, KEY)?);
        let digits = text.bytes().all(|b| b.is_ascii_digit());
        let seconds = digits.then(|| text.parse::<i64>().ok()).flatten();
        // An instant past what nanoseconds can hold (milliseconds taken for seconds, say) is
        // refused rather than cut.
        seconds
            .and_then(|s| s.checked_mul(1_000_000_000))
            .map(WallNs)
            .ok_or(Why::Malformed(KEY))
    }
}

/// Every value of `text`, which is valid JSON.
fn walk(text: &str) -> Vec<Node<'_>> {
    let bytes = text.as_bytes();
    let mut nodes: Vec<Node<'_>> = Vec::new();
    // The objects and arrays still open, the innermost last.
    let mut open: Vec<usize> = Vec::new();
    // The name read and not yet given to its value.
    let mut key: Option<&str> = None;
    let mut at = 0;
    while at < bytes.len() {
        let (kind, span, next) = match bytes[at] {
            b'{' => (Kind::Object, at..at + 1, at + 1),
            b'[' => (Kind::Array, at..at + 1, at + 1),
            b'"' => {
                let end = string_end(bytes, at + 1);
                let named = open.last().is_some_and(|&w| nodes[w].kind == Kind::Object);
                if named && key.is_none() {
                    key = Some(&text[at + 1..end]);
                    at = end + 1;
                    continue;
                }
                (Kind::Text, at + 1..end, end + 1)
            }
            b'}' | b']' => {
                if let Some(closed) = open.pop() {
                    nodes[closed].end = nodes.len();
                }
                at += 1;
                continue;
            }
            b' ' | b'\t' | b'\n' | b'\r' | b',' | b':' => {
                at += 1;
                continue;
            }
            _ => {
                let ends = |b: &u8| b" \t\n\r,]}".contains(b);
                let len = bytes[at..].iter().position(ends);
                let end = len.map_or(bytes.len(), |len| at + len);
                (Kind::Literal, at..end, end)
            }
        };
        if matches!(kind, Kind::Object | Kind::Array) {
            open.push(nodes.len());
        }
        nodes.push(Node {
            key: key.take(),
            kind,
            at: span,
            end: nodes.len() + 1,
        });
        at = next;
    }
    nodes
}

/// Where the string whose characters start at `at` ends: its closing quote.
fn string_end(bytes: &[u8], mut at: usize) -> usize {
    while bytes[at] != b'"' {
        at += if bytes[at] == b'\\' { 2 } else { 1 };
    }
    at
}

/// Where a JSON string's characters, as `written`, name `key`, which is hex digits: each place
/// where they hold it with no hex digit, of either case, on either side. Each range is the key with
/// the whole character before it and after it, where there is one. A replay judges by those, so
/// [`spans`] leaves them in clear.
///
/// A character is what the JSON writes for one: a letter, or an escape. The key never starts inside
/// an escape, whose digits spell something else. Next to it, an escape that ends in a hex digit
/// (`\b`, `\f`, `\u00e9`) is one before it, and any `\u` escape is one after it, since it may spell
/// one.
fn our_key(written: &str, key: &str) -> Vec<Range<usize>> {
    let bytes = written.as_bytes();
    let (mut found, mut before, mut at) = (Vec::new(), 0, 0);
    while at < bytes.len() {
        let rest = &bytes[at..];
        if let Some(after) = rest.strip_prefix(key.as_bytes()) {
            let more = match after {
                [b'\\', b'u', ..] => true,
                [next, ..] => next.is_ascii_hexdigit(),
                [] => false,
            };
            if !more && !bytes[before..at].last().is_some_and(u8::is_ascii_hexdigit) {
                found.push(before..at + key.len() + character(after));
            }
        }
        (before, at) = (at, at + character(rest));
    }
    found
}

/// How many bytes the first character of `written` takes: an escape, or a letter in UTF-8. None
/// when nothing is left.
fn character(written: &[u8]) -> usize {
    match written {
        [] => 0,
        [b'\\', b'u', ..] => 6,
        [b'\\', ..] => 2,
        [first, ..] => first.leading_ones().max(1) as usize,
    }
}

/// The challenge's answer, its message naming our session key.
pub(super) struct Challenge {
    /// The nonce as its JSON string is written, which is how it is handed back.
    pub(super) nonce: String,
    /// The text the wallet signs.
    pub(super) message: String,
    pub(super) expires: WallNs,
}

/// The answer to `challenge`, for the session public key `key`.
///
/// Its message must name that key ([`our_key`]) in one place at least. Monaco does not publish the
/// text, so nothing else in it is judged: another run of 64 hex digits could be an id of Monaco's,
/// and refusing it could refuse a genuine challenge.
pub(super) fn challenge(body: &[u8], key: &str) -> Result<Challenge, Why> {
    const MESSAGE: &str = "message";
    let answer = Answer::read(body).ok_or(Why::Malformed("body"))?;
    let nonce = answer.string(ROOT, "nonce")?.to_owned();
    let written = answer.string(ROOT, MESSAGE)?;
    if written.len() > LONGEST_MESSAGE {
        return Err(Why::Malformed(MESSAGE));
    }
    let expires = answer.expiry()?;
    if our_key(written, key).is_empty() {
        return Err(Why::NotOurKey);
    }
    let quoted = format!("\"{written}\"");
    Ok(Challenge {
        nonce,
        message: serde_json::from_str(&quoted).map_err(|_| Why::Malformed(MESSAGE))?,
        expires,
    })
}

/// The expiry in an answer read for nothing else: `verify`'s and `refresh`'s.
pub(super) fn expiry(body: &[u8]) -> Result<WallNs, Why> {
    Answer::read(body).ok_or(Why::Malformed("body"))?.expiry()
}

/// When `owner`'s delegation to the agent ends, from the answer to `owners`: `None` when it states
/// no end. Rows of other owners are passed over; of several for this one, the one that lasts
/// longest counts. Refused when none is active.
pub(super) fn delegation(body: &[u8], owner: &str) -> Result<Option<WallNs>, Why> {
    let answer = Answer::read(body).ok_or(Why::Malformed("body"))?;
    // Anything but a list has no rows, and nor does one left out.
    let list = answer.optional(ROOT, "owners")?;
    let list = list.filter(|&list| answer.nodes[list].kind == Kind::Array);
    let mut longest: Option<WallNs> = None;
    for row in list.into_iter().flat_map(|list| answer.inside(list)) {
        let id = answer.optional(row, "ownerUserId")?;
        if !id.is_some_and(|id| is_owner(answer.written(id), owner)) {
            continue;
        }
        let end = match answer.written(answer.required(row, "isActive")?) {
            "true" => delegation_end(&answer, row)?,
            "false" => continue,
            _ => return Err(Why::Malformed("isActive")),
        };
        longest = longest.max(Some(end));
    }
    let longest = longest.ok_or(Why::NoDelegation)?;
    Ok((longest != NO_END).then_some(longest))
}

/// What a delegation that states no end counts as: later than any that does.
const NO_END: WallNs = WallNs(i64::MAX);

/// When the delegation of `row` ends: RFC 3339 in `expiresAt`, absent or `null` when unset.
fn delegation_end(answer: &Answer<'_>, row: usize) -> Result<WallNs, Why> {
    const KEY: &str = "expiresAt";
    let Some(at) = answer.optional(row, KEY)? else {
        return Ok(NO_END);
    };
    match (answer.nodes[at].kind, answer.written(at)) {
        (Kind::Literal, "null") => Ok(NO_END),
        (Kind::Text, text) => {
            let at = OffsetDateTime::parse(text, &Rfc3339).map_err(|_| Why::Malformed(KEY))?;
            // Past what nanoseconds in 64 bits can say, a later end is as good as none, and an
            // earlier one is long over.
            let end = at.unix_timestamp_nanos();
            let nearest = if end < 0 { WallNs(i64::MIN) } else { NO_END };
            Ok(i64::try_from(end).map_or(nearest, WallNs))
        }
        _ => Err(Why::Malformed(KEY)),
    }
}

/// The expiry of the session that acts for `owner`, from the answer to the round that opened it.
pub(super) fn opened(body: &[u8], owner: &str) -> Result<WallNs, Why> {
    let answer = Answer::read(body).ok_or(Why::Malformed("body"))?;
    if !is_owner(answer.string(ROOT, "ownerUserId")?, owner) {
        return Err(Why::NotOurOwner);
    }
    answer.expiry()
}

/// Whether `id` is `owner`, a UUID in lowercase: Monaco may write it in either case.
fn is_owner(id: &str, owner: &str) -> bool {
    id.eq_ignore_ascii_case(owner)
}

/// The documented code a refusal carries, or the class when it has none, from [`CODES`] alone.
pub(super) fn code(body: &[u8]) -> Option<&'static str> {
    let answer = Answer::read(body)?;
    ["code", "error"].into_iter().find_map(|key| {
        let written = answer.written(answer.optional(ROOT, key).ok().flatten()?);
        CODES.into_iter().find(|code| *code == written)
    })
}

/// The bytes of an answer the journal must not keep. `key` is the session public key the
/// challenge now waited for was asked with, left in clear where its `message` names it.
pub(super) fn spans(body: &[u8], owner: &str, key: Option<&str>) -> Vec<Range<u32>> {
    let clear = |name: &str, written: &str| match name {
        "expiresAt" | "isActive" => true,
        "ownerUserId" => is_owner(written, owner),
        "error" | "code" | "statusCode" => is_code(written),
        _ => false,
    };
    hidden(body, key, clear)
}

/// What of a frame that answers the private socket's `Authenticate` the journal keeps only as keyed
/// hashes: `{"type":"Authenticated","user_id","address"}`, or an `Error` with a `code` and a
/// `message` (<https://docs.0xmonaco.com/reference/websockets.md>). Every value but `type`, and a
/// `code` that looks like one. A frame that is not a JSON object is named whole.
///
/// The order-entry codec will name it in [`ExecCodec::redact_inbound`](fbc_core::ExecCodec), where
/// it knows which frame answers the handshake (FBC-rpu3).
pub fn redact_handshake(frame: RawFrame<'_>) -> InboundSpans {
    let body = match frame {
        RawFrame::Text(text) => text.as_bytes(),
        RawFrame::Binary(bytes) => bytes,
    };
    let clear = |name: &str, written: &str| match name {
        "type" => true,
        "code" => is_code(written),
        _ => false,
    };
    InboundSpans::frame(hidden(body, None, clear))
}

/// The bytes of every string, number and literal of `body` but those `clear` lets stay, given the
/// name and how the value is written, and but `key` where a `message` names it ([`our_key`]). A
/// body that is not a JSON object is named whole.
fn hidden(body: &[u8], key: Option<&str>, clear: impl Fn(&str, &str) -> bool) -> Vec<Range<u32>> {
    let mut named: Vec<Range<usize>> = Vec::new();
    let Some(answer) = Answer::read(body) else {
        named.push(0..body.len());
        return offsets(named);
    };
    for (at, node) in answer.nodes.iter().enumerate() {
        let (name, written) = (node.key.unwrap_or_default(), answer.written(at));
        if matches!(node.kind, Kind::Object | Kind::Array) || clear(name, written) {
            continue;
        }
        let key = key.filter(|_| name == "message");
        let mut from = node.at.start;
        for kept in key.map_or_else(Vec::new, |key| our_key(written, key)) {
            // Two keys may share the one character between them: nothing is named there.
            named.push(from..node.at.start + kept.start);
            from = node.at.start + kept.end;
        }
        named.push(from..node.at.end);
    }
    offsets(named)
}

/// `named` as the journal takes spans, without the empty ones. An answer read is one a `u32`
/// addresses; of a longer body, which nothing reads, all it can address is named.
fn offsets(named: Vec<Range<usize>>) -> Vec<Range<u32>> {
    let offset = |at: usize| u32::try_from(at).unwrap_or(u32::MAX);
    let filled = named.into_iter().filter(|span| !span.is_empty());
    filled
        .map(|span| offset(span.start)..offset(span.end))
        .collect()
}

/// Whether `text` looks like one of Monaco's codes, or a status: capitals, digits and underscores.
fn is_code(text: &str) -> bool {
    let code = |b: u8| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_';
    text.len() <= 40 && text.bytes().all(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A list's rows, and a row's values, are found by stepping over what each holds: no lookup in
    /// one row sees another, so reading all of them takes time linear in the answer.
    #[test]
    fn a_lookup_sees_the_values_directly_inside_and_steps_over_the_rest() {
        let text = r#"{"a":[{"b":1,"c":{"b":2,"d":[3]}},[],{},{"b":4}],"b":5}"#;
        let answer = Answer::read(text.as_bytes()).unwrap();
        let inside = |of: usize| {
            let values = answer.inside(of);
            values
                .map(|at| (at, answer.written(at)))
                .collect::<Vec<_>>()
        };
        assert_eq!(inside(ROOT), [(1, "["), (12, "5")]);
        assert_eq!(inside(1), [(2, "{"), (8, "["), (9, "{"), (10, "{")]);
        assert_eq!(inside(2), [(3, "1"), (4, "{")]);
        assert_eq!(inside(4), [(5, "2"), (6, "[")]);
        assert_eq!(inside(6), [(7, "3")]);
        assert_eq!(inside(10), [(11, "4")]);
        for empty in [3, 5, 7, 8, 9, 11, 12] {
            assert_eq!(inside(empty), [], "{empty}");
        }
    }
}
