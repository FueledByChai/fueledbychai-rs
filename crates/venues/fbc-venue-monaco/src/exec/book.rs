//! The account's orders as Monaco has stated them, and which of their trades were reported: what
//! says which trades are still owed, and which orders to read by their id.
//!
//! A fill event covering several trades gives only the first one's id and price, with the sum of
//! the sizes and fees, so its trades are read from the trade history, which lists each. An order
//! *owes* trades while it states more filled than the trades heard of it. Each trade is reported
//! once, whichever of the two brings it first.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use fbc_core::{
    CidMatch, ClientOrderId, DecodeError, DecodeScope, ExchNs, FillEvent, Lots, MonoNs, VenueMeta,
};

use super::account::{self, Origin, Row};

/// One order.
#[derive(Clone, Debug)]
pub(super) struct Order {
    pub cid: Option<CidMatch>,
    pub origin: Origin,
    /// The most Monaco has stated filled.
    pub filled: Lots,
    /// What the trades heard of it come to.
    heard: Lots,
    pub ended: bool,
    /// It ended with no word of how much had filled.
    pub unstated: bool,
    /// How many resyncs had been asked when it was first held.
    since_ask: u64,
    doubt: Option<Doubt>,
    /// Its placement was heard, and with it what it carried over from an order it replaced.
    placed: bool,
    /// When all its trades were first read and came short of what it filled.
    short: Option<MonoNs>,
}

/// An order held open may have ended unheard: it is read by its id until a read made long enough
/// after the doubt arose says that it rests.
#[derive(Copy, Clone, Debug, Default)]
struct Doubt {
    /// When it was first read for that.
    first_read: Option<MonoNs>,
}

/// What a frame, a row or an answer says of an order.
#[derive(Clone, Debug)]
pub(super) struct Stated {
    pub cid: Option<CidMatch>,
    pub origin: Origin,
    /// `None` when it does not say.
    pub filled: Option<Lots>,
    pub ended: bool,
}

/// A trade reported, and the order it is of.
#[derive(Debug)]
struct Seen {
    vid: String,
    at: ExchNs,
}

/// Every order held, by Monaco's id, and every trade reported.
#[derive(Debug, Default)]
pub(super) struct Book {
    orders: BTreeMap<String, Order>,
    seen: BTreeMap<String, Seen>,
    /// Trades of orders not held yet, whose client id and origin the order's own row says.
    parked: BTreeMap<String, Vec<Row>>,
    asks: u64,
}

impl Book {
    pub fn get(&self, vid: &str) -> Option<&Order> {
        self.orders.get(vid)
    }

    /// Whose order `vid` is, when it is held.
    pub fn whose(&self, vid: &str) -> Option<(Option<CidMatch>, Origin)> {
        self.get(vid).map(|order| (order.cid, order.origin))
    }

    /// Whose doing `vid` was, when it is held.
    pub fn origin(&self, vid: &str) -> Option<Origin> {
        self.get(vid).map(|order| order.origin)
    }

    /// Takes what is stated of `vid`. What it filled only grows, and an order that ended stays
    /// ended.
    pub fn state(&mut self, vid: &str, stated: Stated) {
        let since_ask = self.asks;
        let order = self.orders.entry(vid.to_owned()).or_insert(Order {
            cid: stated.cid,
            origin: stated.origin,
            filled: Lots::ZERO,
            heard: Lots::ZERO,
            ended: false,
            unstated: false,
            since_ask,
            doubt: None,
            placed: false,
            short: None,
        });
        order.cid = order.cid.or(stated.cid);
        // A place's answer says nothing of the origin, and an event may leave it out.
        if stated.origin != Origin::Account {
            order.origin = stated.origin;
        }
        let filled = stated.filled.unwrap_or(Lots::ZERO);
        if filled > order.filled {
            order.filled = filled;
            order.short = None;
        }
        if stated.ended {
            order.unstated = stated.filled.is_none() && (order.unstated || !order.ended);
            order.ended = true;
            order.doubt = None;
        }
    }

    /// Whether `vid` states more filled than the trades heard of it.
    pub fn owes(&self, vid: &str) -> bool {
        self.get(vid).is_some_and(|o| o.filled > o.heard)
    }

    /// `rows`' trades not reported yet, each once.
    pub fn fresh(&self, rows: Vec<Row>) -> Vec<Row> {
        let mut ids = BTreeSet::new();
        let new =
            |row: &Row| !self.seen.contains_key(&row.trade.id) && ids.insert(row.trade.id.clone());
        rows.into_iter().filter(new).collect()
    }

    /// The fill each of `rows` is, `whose` saying whose order it is of.
    pub fn fills(
        rows: &[Row],
        whose: impl Fn(&str) -> Option<(Option<CidMatch>, Origin)>,
        replay: bool,
        scope: &DecodeScope<'_>,
    ) -> Result<Vec<(VenueMeta, FillEvent)>, DecodeError> {
        rows.iter()
            .filter_map(|row| Some((row, whose(&row.own)?)))
            .map(|(row, who)| account::fill(&row.trade, row.inst, &row.own, who, replay, scope))
            .collect()
    }

    /// Notes `row`'s trade reported, and counts it on each order of ours it filled.
    pub fn reported(&mut self, row: &Row) {
        let seen = Seen {
            vid: row.own.clone(),
            at: row.trade.at,
        };
        self.seen.insert(row.trade.id.clone(), seen);
        for vid in [Some(&row.own), row.taker.as_ref()].into_iter().flatten() {
            if let Some(order) = self.orders.get_mut(vid) {
                let heard = order.heard.checked_add(row.trade.qty);
                order.heard = heard.unwrap_or(order.heard);
            }
        }
    }

    /// `vid` was placed, `carried` of it filled before by the order it replaced, whose trades those
    /// were.
    pub fn placed(&mut self, vid: &str, carried: Lots) {
        self.listed(vid, carried);
        if let Some(order) = self.orders.get_mut(vid) {
            order.placed = true;
        }
    }

    /// Whether `vid` still owes trades, all of its own having been read at `at`.
    ///
    /// One whose placement was not heard may have replaced another, and nothing says what it
    /// carried over: what a read made `lag` after the first still does not list is taken for that.
    pub fn still_owes(&mut self, vid: &str, at: MonoNs, lag: Duration) -> bool {
        let Some(order) = self.orders.get_mut(vid).filter(|o| o.filled > o.heard) else {
            return false;
        };
        let first = *order.short.get_or_insert(at);
        if order.placed || at - first < lag {
            return true;
        }
        order.heard = order.filled;
        false
    }

    /// The history's whole answer for `vid` comes to `total`, and its trades were all reported,
    /// some of them so long ago that the order's count was begun after them.
    pub fn listed(&mut self, vid: &str, total: Lots) {
        if let Some(order) = self.orders.get_mut(vid) {
            order.heard = order.heard.max(total);
        }
    }

    /// Keeps `row` until its order is read.
    pub fn park(&mut self, row: Row) {
        self.parked.entry(row.own.clone()).or_default().push(row);
    }

    pub fn parked(&self, vid: &str) -> Option<&[Row]> {
        self.parked.get(vid).map(Vec::as_slice)
    }

    pub fn unpark(&mut self, vid: &str) {
        self.parked.remove(vid);
    }

    /// A resync is asked: its number, for [`missing`](Self::missing).
    pub fn asked(&mut self) -> u64 {
        self.asks += 1;
        self.asks
    }

    /// The orders held open since before resync `ask` was asked that `listed` leaves out.
    pub fn missing(&self, ask: u64, listed: &BTreeSet<String>) -> Vec<String> {
        self.orders
            .iter()
            .filter(|(vid, o)| !o.ended && o.since_ask < ask && !listed.contains(*vid))
            .map(|(vid, _)| vid.clone())
            .collect()
    }

    /// `vid`, if held open, may have ended unheard.
    pub fn doubt(&mut self, vid: &str) {
        if let Some(order) = self.orders.get_mut(vid).filter(|o| !o.ended) {
            order.doubt = Some(Doubt::default());
        }
    }

    /// `vid` is read by its id at `now`.
    pub fn read_at(&mut self, vid: &str, now: MonoNs) {
        if let Some(doubt) = self.orders.get_mut(vid).and_then(|o| o.doubt.as_mut()) {
            doubt.first_read.get_or_insert(now);
        }
    }

    /// Whether `vid`, whose row was read at `at`, must be read again: it is still in doubt, since
    /// a read may lag by `lag`, or its end still states no fill.
    pub fn unsettled(&mut self, vid: &str, at: MonoNs, lag: Duration) -> bool {
        let Some(order) = self.orders.get_mut(vid) else {
            return false;
        };
        if let Some(Doubt { first_read }) = order.doubt {
            match first_read {
                Some(first) if at - first >= lag => order.doubt = None,
                _ => return true,
            }
        }
        order.unstated
    }

    /// Lets go of each order that has ended and owes nothing, but one whose place is still to be
    /// answered: that answer would hold it again as one that rests.
    pub fn release(&mut self, awaited: impl Fn(ClientOrderId) -> bool) {
        self.orders.retain(|_, o| {
            let awaits = matches!(o.cid, Some(CidMatch::Ours(cid)) if awaited(cid));
            !o.ended || o.unstated || o.filled > o.heard || awaits
        });
    }

    /// Forgets the trades before `at`, but those of an order still held.
    pub fn forget_before(&mut self, at: ExchNs) {
        let orders = &self.orders;
        self.seen
            .retain(|_, seen| seen.at >= at || orders.contains_key(&seen.vid));
    }

    #[cfg(test)]
    pub fn sizes(&self) -> [usize; 3] {
        [self.orders.len(), self.seen.len(), self.parked.len()]
    }
}

#[cfg(test)]
mod tests {
    use fbc_core::{AssetSym, InstrumentId, Liquidity3, Namespace, PxExact, Side, Ticks, dispatch};
    use rust_decimal::Decimal;

    use super::account::Trade;
    use super::*;

    const LAG: Duration = Duration::from_secs(10);

    fn lots(n: i64) -> Lots {
        Lots::new(n).unwrap()
    }

    fn at(seconds: u64) -> MonoNs {
        MonoNs(seconds * 1_000_000_000)
    }

    fn stated(filled: Option<i64>, ended: bool) -> Stated {
        Stated {
            cid: None,
            origin: Origin::Account,
            filled: filled.map(lots),
            ended,
        }
    }

    /// A trade of `qty` lots of `own`, against `taker` where that is ours too.
    fn row(id: &str, own: &str, taker: Option<&str>, qty: i64, at: i64) -> Row {
        let mut caps = crate::caps::caps();
        caps.exec = Some(crate::exec::caps());
        let usdc = AssetSym::new("USDC").unwrap();
        let fee = dispatch(&caps, Namespace::new(1), |scope| scope.fee(1, usdc)).unwrap();
        Row {
            inst: InstrumentId::new(1),
            own: own.to_owned(),
            taker: taker.map(str::to_owned),
            trade: Trade {
                id: id.to_owned(),
                px: PxExact::from_decimal(Decimal::ONE).unwrap(),
                ticks: Some(Ticks(1)),
                qty: lots(qty),
                side: Side::Buy,
                liquidity: Liquidity3::Maker,
                fee,
                at: ExchNs(at),
            },
        }
    }

    #[test]
    fn an_order_owes_what_it_states_filled_past_the_trades_heard() {
        let mut book = Book::default();
        assert!(!book.owes("a"), "not held");
        book.state("a", stated(Some(3), false));
        assert!(book.owes("a"));
        book.reported(&row("t1", "a", None, 2, 0));
        assert!(book.owes("a"));
        // What it filled never falls.
        book.state("a", stated(Some(1), false));
        assert_eq!(book.get("a").unwrap().filled, lots(3));
        book.reported(&row("t2", "a", None, 1, 0));
        assert!(!book.owes("a"));
        // Trades of long ago, all listed at once.
        book.state("b", stated(Some(9), true));
        book.listed("b", lots(9));
        assert!(!book.owes("b"));
    }

    #[test]
    fn only_an_order_whose_placement_was_not_heard_may_have_carried_over_what_it_lacks() {
        let mut book = Book::default();
        for vid in ["seen", "replaced"] {
            book.state(vid, stated(Some(3), false));
            assert!(book.still_owes(vid, at(1), LAG));
        }
        book.placed("seen", lots(1));
        // More filled since is waited for anew.
        book.state("replaced", stated(Some(4), false));
        assert!(book.still_owes("replaced", at(11), LAG));
        assert!(book.still_owes("replaced", at(20), LAG));
        assert!(!book.still_owes("replaced", at(21), LAG));
        assert!(!book.owes("replaced"));
        assert!(book.still_owes("seen", at(99), LAG));
        assert!(!book.still_owes("never held", at(99), LAG));
    }

    #[test]
    fn a_trade_is_fresh_once_and_a_self_trade_counts_on_both_orders() {
        let mut book = Book::default();
        book.state("a", stated(Some(2), true));
        book.state("b", stated(Some(2), true));
        let self_trade = row("t1", "a", Some("b"), 2, 0);
        let rows = vec![self_trade.clone(), self_trade.clone()];
        assert_eq!(book.fresh(rows.clone()).len(), 1);
        book.reported(&self_trade);
        assert!(!book.owes("a") && !book.owes("b"));
        assert!(book.fresh(rows).is_empty());
    }

    #[test]
    fn what_has_ended_and_owes_nothing_is_let_go_and_its_trades_with_time() {
        let mut book = Book::default();
        for vid in ["rests", "owes", "unstated", "done"] {
            book.state(vid, stated(Some(0), false));
        }
        book.state("owes", stated(Some(1), true));
        book.state("unstated", stated(None, true));
        book.state("done", stated(Some(1), true));
        book.reported(&row("t1", "done", None, 1, 5));
        book.reported(&row("t2", "rests", None, 1, 5));
        book.release(|_| false);
        assert!(book.get("done").is_none());
        assert_eq!(book.sizes(), [3, 2, 0]);
        // A trade is remembered as far back as the history is read, or while its order is held.
        book.forget_before(ExchNs(5));
        assert_eq!(book.sizes(), [3, 2, 0]);
        book.forget_before(ExchNs(6));
        assert_eq!(book.sizes(), [3, 1, 0]);

        // Its end stated whole at last, or the trades it owed heard.
        book.state("unstated", stated(Some(0), true));
        book.reported(&row("t3", "owes", None, 1, 7));
        book.release(|_| false);
        assert_eq!(book.sizes()[0], 1);

        book.park(row("t4", "unheard", None, 1, 7));
        assert_eq!(book.parked("unheard").map(<[Row]>::len), Some(1));
        book.unpark("unheard");
        assert_eq!(book.sizes()[2], 0);
    }

    #[test]
    fn an_order_whose_place_is_not_answered_yet_is_kept_though_it_ended() {
        let mut caps = crate::caps::caps();
        caps.exec = Some(crate::exec::caps());
        let format = crate::exec::caps().order.client_id;
        let dir = std::env::temp_dir().join(format!("fbc-monaco-book-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let account = fbc_core::AccountKey::new(3);
        let lease = fbc_core::NamespaceLease::acquire(&dir, account, Namespace::new(1)).unwrap();
        let cid = fbc_core::CidMint::new(lease, format, 0, 0, fbc_core::WallNs(0))
            .mint()
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let wire = fbc_core::encode_cid(&format, cid).unwrap();
        let ours = dispatch(&caps, Namespace::new(1), |scope| {
            scope.client_order_id(&wire)
        });

        let mut book = Book::default();
        let ended = Stated {
            cid: Some(ours),
            ..stated(Some(0), true)
        };
        book.state("a", ended);
        book.release(|awaited| awaited == cid);
        assert!(book.get("a").is_some());
        // Its answer says only that it was accepted: it stays ended.
        book.state("a", stated(None, false));
        assert!(book.get("a").unwrap().ended);
        book.release(|_| false);
        assert!(book.get("a").is_none());
    }

    #[test]
    fn a_snapshot_misses_only_what_was_held_open_before_it_was_asked() {
        let mut book = Book::default();
        book.state("before", stated(Some(0), false));
        book.state("listed", stated(Some(0), false));
        book.state("ended", stated(Some(1), true));
        let ask = book.asked();
        book.state("after", stated(Some(0), false));
        let listed = BTreeSet::from(["listed".to_owned()]);
        assert_eq!(book.missing(ask, &listed), ["before"]);
        let ask = book.asked();
        assert_eq!(book.missing(ask, &listed), ["after", "before"]);
    }

    #[test]
    fn an_order_in_doubt_is_read_until_a_read_as_long_after_the_first_as_reads_lag() {
        let mut book = Book::default();
        book.state("a", stated(Some(0), false));
        assert!(!book.unsettled("a", at(1), LAG), "no doubt of it");
        book.doubt("a");
        book.read_at("a", at(1));
        assert!(book.unsettled("a", at(1), LAG));
        book.read_at("a", at(11));
        assert!(!book.unsettled("a", at(11), LAG));
        // Doubted again, the wait starts again; its end settles it.
        book.doubt("a");
        book.read_at("a", at(20));
        assert!(book.unsettled("a", at(20), LAG));
        book.state("a", stated(Some(0), true));
        assert!(!book.unsettled("a", at(20), LAG));
        assert!(!book.unsettled("never held", at(20), LAG));
    }
}
