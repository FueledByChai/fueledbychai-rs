//! The codec's own reads of the account, over the trading WebSocket, one at a time ([TRADE]
//! <https://api-docs.grvt.io/trading_api/>, read 2026-12-26).
//!
//! | Read | Method | What it is for |
//! | - | - | - |
//! | the open orders | `v1/open_orders` | the resync, and orders whose end was missed |
//! | the positions | `v1/positions` | the resync |
//! | the order history | `v1/order_history` | how an order that is open no more ended |
//! | the fill history | `v1/fill_history` | every trade missed while disconnected |
//! | one order | `v1/order` | an order neither list settles |
//! | the account | `v1/account_summary` | the time by GRVT's clock, before decision 0198 ends an order |
//!
//! # A history of many pages
//!
//! An order that stood for weeks has its histories read from before it was placed, which may take
//! hundreds of pages. No more than [`PACE`] go out between two ticks. A page that is refused, or that the
//! buckets had no room for, is asked for again: what the pages before it held is kept, and so is the
//! place it starts at. Of each page a look keeps nothing: what is new in it is told at once.
//!
//! The histories are read whole, with none of GRVT's filters by market. A market named otherwise there
//! than here would leave its trades out in silence, and an order that filled could then be called gone.

use std::collections::VecDeque;

use fbc_core::{
    DecodeError, ExchNs, InstrumentId, OpKind, OrderRef, RateCharge, WallNs, encode_cid,
};
use serde_json::Value;

use super::account::{Fill, Held};
use super::caps::{CLIENT_ID, LAG};
use super::reply::Row;
use super::unsettled::Expired;
use crate::md::json::{Obj, malformed};
use crate::unread::note_others;

/// The most rows of a history page: "Max 1000" [TRADE].
const PAGE: u32 = 1_000;

/// The most lists and pages asked for between two ticks, 10 s apart. So 16 at most go out within any 10
/// s of the 25 GRVT gives the main account, and 9 are left for a login, an on-demand resync's two lists
/// and what else runs on the account.
pub(super) const PACE: u32 = 8;

/// How many times in a row a look asks for one page before it gives itself up, for a later look to start
/// over: GRVT may no longer take the place it starts at. One refused for its rate does not count.
const PAGE_TRIES: u32 = 12;
/// The same of a read of one order or of the clock, which the look goes on without.
const TRIES: u32 = 3;

/// One of the reads.
#[derive(Clone, PartialEq, Debug)]
pub(super) enum What {
    Open,
    Positions,
    Orders,
    Fills,
    One(OrderRef),
    Clock,
}

impl What {
    pub fn method(&self) -> &'static str {
        match self {
            What::Open => "v1/open_orders",
            What::Positions => "v1/positions",
            What::Orders => "v1/order_history",
            What::Fills => "v1/fill_history",
            What::One(_) => "v1/order",
            What::Clock => "v1/account_summary",
        }
    }

    /// What it spends: the budget of order reads, or that of every other read of the account.
    pub fn charge(&self) -> RateCharge {
        RateCharge::one(
            match self {
                What::One(_) => OpKind::Query,
                _ => OpKind::Rest,
            },
            None,
        )
    }

    /// Whether it is a list, which is worth nothing unless it is whole.
    pub fn is_list(&self) -> bool {
        !matches!(self, What::One(_) | What::Clock)
    }

    /// Whether it comes in pages.
    pub fn is_paged(&self) -> bool {
        matches!(self, What::Orders | What::Fills)
    }

    /// What it asks for beside the account, as members to follow it, but for the page: a history from
    /// `from`, with no end, so up to the instant it is answered.
    pub fn params(&self, from: ExchNs) -> String {
        match self {
            What::Open | What::Positions | What::Clock => String::new(),
            What::Orders | What::Fills => {
                format!(r#","start_time":"{}","limit":{PAGE}"#, from.0.max(0),)
            }
            What::One(target) => match (target.venue(), target.client()) {
                (Some(vid), _) => format!(r#","order_id":"{}""#, vid.as_str()),
                (None, cid) => {
                    // Placed here, so it was written once already.
                    let cid = cid.and_then(|cid| encode_cid(&CLIENT_ID, cid).ok());
                    format!(r#","client_order_id":"{}""#, cid.unwrap_or_default())
                }
            },
        }
    }
}

/// What a reading is for.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(super) enum Kind {
    /// The epoch's resync, reported whole.
    Resync,
    /// A look at what the streams may not have told, of which only what is new is reported.
    Look,
}

/// Reads made one after the other. A resync's are acted on once each was answered; what a look's hold is
/// told as it comes.
#[derive(Debug)]
pub(super) struct Reading {
    pub kind: Kind,
    /// The wall time it was started at, so before any of it was asked.
    pub started: WallNs,
    /// How far back its histories go.
    pub from: ExchNs,
    /// The latest time a stream had given when it was started, so GRVT's clock was at least there.
    pub heard: Option<ExchNs>,
    /// The read made now, and those after it.
    pub what: What,
    rest: VecDeque<What>,
    /// The id it was asked under, unless it waits for the next tick.
    pub asked: Option<u32>,
    /// How many times in a row it was asked in vain.
    tries: u32,
    /// Where the page read now starts, and where every one of the same history before it did.
    pub cursors: Vec<String>,
    /// Whether it holds the order history, and so every list a look has: once it is over it read both
    /// histories whole.
    pub lists: bool,
    /// Whether it holds the fill history, and so once it is over read that whole.
    pub fills_too: bool,
    /// The number of its open list ([`Book::list_asked`](super::book::Book::list_asked)).
    pub list: u64,
    /// The time GRVT stated, until this machine's clock is judged by it.
    pub stated: Option<ExchNs>,
    /// This machine's clock is no more than the lag bound ahead of GRVT's.
    pub clock_is_good: bool,
    /// What a resync's lists held.
    pub open: Vec<(InstrumentId, Row)>,
    pub positions: Vec<(InstrumentId, Held)>,
    /// What of a resync's histories is new: the orders followed that ended, and the trades.
    pub orders: Vec<(InstrumentId, Row)>,
    pub fills: Vec<Fill>,
    /// The orders asked for by one id and answered "nothing found".
    pub nothing: Vec<OrderRef>,
}

impl Reading {
    pub fn new(
        kind: Kind,
        started: WallNs,
        from: ExchNs,
        heard: Option<ExchNs>,
        what: What,
        rest: VecDeque<What>,
    ) -> Reading {
        let holds = |list| what == list || rest.contains(&list);
        Reading {
            kind,
            started,
            from,
            heard,
            lists: holds(What::Orders),
            fills_too: holds(What::Fills),
            what,
            rest,
            asked: None,
            tries: 0,
            cursors: Vec::new(),
            list: 0,
            stated: None,
            clock_is_good: false,
            open: Vec::new(),
            positions: Vec::new(),
            orders: Vec::new(),
            fills: Vec::new(),
            nothing: Vec::new(),
        }
    }

    /// Whether GRVT answered "nothing found" to the id of `order`, with histories that go back to at least
    /// 10 s before it was sent.
    pub fn found_nothing_of(&self, order: &Expired) -> bool {
        self.nothing.contains(&OrderRef::Client(order.cid))
            && self.from.0 <= order.sent.0.saturating_sub(LAG.as_nanos() as i64)
    }

    /// The read asked now was refused, or not answered in time: it is made again, the same page of it.
    /// Whether the reading goes on. A resync is worth nothing without it, and the session gives that up.
    pub fn again(&mut self) -> bool {
        self.asked = None;
        self.tries += 1;
        let most = if self.what.is_list() {
            PAGE_TRIES
        } else {
            TRIES
        };
        if self.kind == Kind::Resync || self.tries < most {
            return true;
        }
        !self.what.is_list() && self.answered(None)
    }

    /// The read asked now was refused for its rate, which says nothing against it.
    pub fn limited(&mut self) {
        self.tries = 0;
    }

    /// The read asked now was answered, `next` saying where its next page starts, if there is one.
    /// Whether anything is left to read.
    pub fn answered(&mut self, next: Option<String>) -> bool {
        self.asked = None;
        self.tries = 0;
        if let Some(next) = next {
            self.cursors.push(next);
            return true;
        }
        self.cursors.clear();
        let Some(what) = self.rest.pop_front() else {
            return false;
        };
        self.what = what;
        true
    }
}

/// The rows of a list answered in `body`, and where its next page starts.
///
/// `result` is the list itself, or an object holding it as its own `result`: GRVT's page gives both
/// members at the top, and an answer recorded in a comment of its own SDK nests the first.
///
/// Refused when the list may not be whole: when an open-orders or positions answer has a member not read
/// here that is an array holding an item, which may be more of them (decision 0186), or names a next page,
/// since GRVT's page gives them none; when a history does not say whether there is one; and when a history
/// names a page it named before.
pub(super) fn list<'a>(
    body: &'a Obj,
    what: &What,
    cursors: &[String],
) -> Result<(&'a [Value], Option<String>), DecodeError> {
    let (rows, holder) = match body.get("result") {
        Some(Value::Array(rows)) => (rows, body),
        Some(Value::Object(result)) => match result.get("result") {
            Some(Value::Array(rows)) => (rows, result),
            _ => return Err(malformed("result")),
        },
        _ => return Err(malformed("result")),
    };
    const READ: [&str; 6] = ["jsonrpc", "result", "next", "id", "method", "error"];
    for m in [body, holder] {
        let second = |(name, value): (&String, &Value)| {
            !READ.contains(&name.as_str()) && value.as_array().is_some_and(|a| !a.is_empty())
        };
        if !what.is_paged() && m.iter().any(second) {
            return Err(malformed("a second list"));
        }
        note_others("a list of the account's", m, &READ);
    }
    let next = [body, holder].iter().find_map(|m| m.get("next"));
    let next = match (next, what) {
        (None | Some(Value::Null), What::Open | What::Positions) => None,
        (Some(Value::String(next)), _) if next.is_empty() => None,
        (Some(Value::String(next)), What::Orders | What::Fills) if !cursors.contains(next) => {
            Some(next.clone())
        }
        _ => return Err(malformed("next")),
    };
    Ok((rows, next))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fbc_core::{CidMatch, Namespace, decode_cid};

    /// The codec never plans a look that reaches back less far than the orders it is for, so nothing
    /// it can be sent shows that one which did would end none.
    #[test]
    fn histories_that_start_too_late_say_nothing_of_an_order() {
        let sent = 1_790_000_000_000_000_000;
        let lag = 10_000_000_000;
        let CidMatch::Ours(cid) = decode_cid(&CLIENT_ID, Namespace::new(7), "9224360184359420471")
        else {
            panic!("not ours");
        };
        let order = Expired {
            cid,
            inst: InstrumentId::new(1),
            sent: WallNs(sent),
            named: false,
        };
        let look = |from: i64, nothing: &[OrderRef]| {
            let started = WallNs(sent + 3_600 * lag);
            let (from, rest) = (ExchNs(from), VecDeque::new());
            let mut look = Reading::new(Kind::Look, started, from, None, What::Open, rest);
            look.nothing = nothing.to_vec();
            look.found_nothing_of(&order)
        };
        let ours = [OrderRef::Client(order.cid)];
        assert!(look(0, &ours));
        assert!(look(sent - lag, &ours));
        assert!(!look(sent - lag + 1, &ours));
        assert!(!look(sent, &ours));
        assert!(!look(0, &[]));
    }
}
