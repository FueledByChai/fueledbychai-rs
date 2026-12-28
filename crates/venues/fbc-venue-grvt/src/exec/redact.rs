//! What the journal must not keep of a frame of the trading WebSocket (decisions 0009 and 0028).
//!
//! GRVT repeats the account in almost everything it sends. Named here, by the member that holds it:
//!
//! - every account id: the sub-account's, and a main account's, as a `builder` is;
//! - every wallet address, whatever member holds it, a `signer` first;
//! - every signature, and every cookie;
//! - an error's message, where it may name any of these;
//! - of a member's own name, the account's id and any address in it.
//!
//! What a decoder replay needs stays: every value the codec reads ([`KEPT`]). Nothing it decodes depends
//! on a blanked byte, but for where a page starts ([`PAGE`]).
//!
//! What GRVT writes in some other form cannot be seen here: an account id or an address encoded in a
//! cursor, in base64 say, stays as it is.

use core::ops::Range;

use fbc_core::InboundSpans;

use super::GrvtOrders;

/// The members whose value is hidden whole.
const HIDDEN: [&str; 13] = [
    "sub_account_id",
    "main_account_id",
    "account_id",
    "funding_account_address",
    "address",
    "signer",
    "builder",
    "r",
    "s",
    "cookie",
    "signature",
    "from_sub_account_id",
    "to_sub_account_id",
];

/// The members the codec reads, kept as they are whatever they hold.
const KEPT: [&str; 33] = [
    "order_id",
    "client_order_id",
    "trade_id",
    "sequence_number",
    "prev_sequence_number",
    "stream",
    "num_snapshots",
    "first_sequence_number",
    "id",
    "code",
    "status",
    "instrument",
    "is_buying_asset",
    "size",
    "limit_price",
    "is_market",
    "post_only",
    "reduce_only",
    "reject_reason",
    "traded_size",
    "create_time",
    "update_time",
    "event_time",
    "is_buyer",
    "is_taker",
    "is_liquidation",
    "venue",
    "price",
    "fee",
    "fee_currency",
    "realized_pnl",
    "entry_price",
    "ack",
];

/// Where a page starts, in GRVT's own text: kept but for an account or an address in it. A replay hands
/// the codec another text of the same length there, as good as this one, since it only sends it back.
const PAGE: [&str; 2] = ["next", "cursor"];

/// What names a stream's subject: the account, or the account and an instrument. The account alone is
/// hidden.
const SELECTORS: [&str; 3] = ["selector", "subs", "unsubs"];

/// The parts of `frame` to redact, for the account of `orders`.
pub(super) fn spans(frame: &str, orders: &GrvtOrders) -> InboundSpans {
    let mut named: Vec<Range<u32>> = Vec::new();
    // The member a value stands under; an item of an array stands under the array's. Beneath it, the one
    // each object or array around it stands under, in force again once what is inside that ends.
    let mut member = "";
    let mut around = Vec::new();
    let mut at = 0;
    while let Some(token) = token(frame, at) {
        at = token.end;
        let text = &frame[token.text.clone()];
        let parts = match token.kind {
            Kind::Opens => {
                around.push(member);
                continue;
            }
            Kind::Closes => {
                member = around.pop().unwrap_or("");
                continue;
            }
            // No name read here holds an account or an address, so none is changed by this.
            Kind::Name => {
                member = text;
                orders.told_in(text)
            }
            Kind::Value => hidden(member, text, orders),
        };
        let start = token.text.start;
        for part in parts {
            named.push(place(start + part.start)..place(start + part.end));
        }
    }
    InboundSpans::frame(named)
}

/// All of a frame of `len` bytes.
pub(super) fn whole(len: usize) -> InboundSpans {
    let all = 0..place(len);
    InboundSpans::frame(
        Some(all)
            .filter(|all| !all.is_empty())
            .into_iter()
            .collect(),
    )
}

/// A frame a u32 cannot address is one the journal refuses whatever is named of it.
fn place(at: usize) -> u32 {
    u32::try_from(at).unwrap_or(u32::MAX)
}

/// The parts of `text`, the value of `member`, to be hidden.
fn hidden(member: &str, text: &str, orders: &GrvtOrders) -> Vec<Range<usize>> {
    let all = 0..text.len();
    if text.is_empty() || KEPT.contains(&member) {
        return Vec::new();
    }
    if HIDDEN.contains(&member) || (member == "message" && !orders.may_show(text)) {
        return vec![all];
    }
    if PAGE.contains(&member) || SELECTORS.contains(&member) {
        return orders.told_in(text);
    }
    match orders.told_in(text).is_empty() {
        true => Vec::new(),
        false => vec![all],
    }
}

/// A string, a number or a word outside one, or where an object or an array begins or ends.
struct Token {
    /// Where its text is, without the quotes.
    text: Range<usize>,
    end: usize,
    kind: Kind,
}

enum Kind {
    Name,
    Value,
    Opens,
    Closes,
}

/// The first token of `frame` from `at` on. A string cut short ends with the frame.
fn token(frame: &str, at: usize) -> Option<Token> {
    let bytes = frame.as_bytes();
    let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'+' | b'.');
    let begins = |b: u8| plain(b) || matches!(b, b'"' | b'{' | b'}' | b'[' | b']');
    let start = at + bytes[at..].iter().position(|b| begins(*b))?;
    if let Some(kind) = match bytes[start] {
        b'{' | b'[' => Some(Kind::Opens),
        b'}' | b']' => Some(Kind::Closes),
        _ => None,
    } {
        let end = start + 1;
        let text = start..end;
        return Some(Token { text, end, kind });
    }
    let find = |from: usize, of: &dyn Fn(u8) -> bool| {
        let found = bytes[from..].iter().position(|b| of(*b));
        found.map_or(bytes.len(), |n| from + n)
    };
    if bytes[start] != b'"' {
        let end = find(start, &|b| !plain(b));
        return Some(Token {
            text: start..end,
            end,
            kind: Kind::Value,
        });
    }
    let mut close = start + 1;
    loop {
        close = find(close, &|b| b == b'"' || b == b'\\');
        if bytes.get(close) != Some(&b'\\') {
            break;
        }
        close = (close + 2).min(bytes.len());
    }
    let end = (close + 1).min(bytes.len());
    let after = find(end, &|b| !b.is_ascii_whitespace());
    Some(Token {
        text: start + 1..close,
        end,
        kind: match bytes.get(after) {
            Some(b':') => Kind::Name,
            _ => Kind::Value,
        },
    })
}
