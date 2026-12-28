//! The orders the codec follows and the trades it has reported, across connections: which orders may
//! have ended unheard, which traded more than the trades known here, and which trades were told already.
//!
//! It learns of an order from what the codec pushes ([`Watched`]), so it holds nothing the consumer was
//! not told. An order's end or fill missed here is found by a read, never assumed.

use std::collections::BTreeMap;

use fbc_core::{
    AckLevel, CidMatch, ClientOrderId, ExchNs, ExecEvent, ExecSink, InstrumentId, ItemRef, Lots,
    OpKind, OrderRef, Reject, RpcId, SubmitOutcome, VenueMeta, VenueOrderId, VenueOrderState,
    WallNs,
};

use super::account::Fill;
use super::reply::Row;

/// The most ticks between two tries at an order the reads settle nothing of.
const LONGEST_GAP: u64 = 64;
/// The most ticks between two searches of the histories for an order GRVT finds no more: about three
/// hours. Each reads them from when the order was placed, which may be hundreds of pages.
const LONGEST_SEARCH: u64 = 1_024;
const PROVISIONAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Provisional,
};
const FINAL: SubmitOutcome = SubmitOutcome::Accepted {
    ack: AckLevel::Final,
};

/// How many ticks an order's end is remembered, so that a list from before it is not taken for the
/// order resting: more than the lag bound, one tick being that long. It is remembered longer while a
/// read is under way, since that may have been asked before the end.
const REMEMBERED: u64 = 3;

/// An order followed.
#[derive(Clone, Debug)]
pub(super) struct Rec {
    pub cid: Option<ClientOrderId>,
    pub vid: Option<VenueOrderId>,
    /// The request that placed it and when, for one this codec placed.
    pub placed: Option<(RpcId, WallNs)>,
    /// Its place's answer came, or can come no more.
    answered: bool,
    /// What its place's answer named, when that accepted it only provisionally and nothing has said
    /// since whether it stands.
    provisional: Option<ItemRef>,
    /// When GRVT received it, for one not placed by this codec: every trade of it is after that.
    created: Option<ExchNs>,
    /// The most it was stated to have traded.
    stated: i64,
    /// What it had traded when it was first seen here, of which not every trade may be known. See
    /// [`Book::owes`].
    before: i64,
    /// How many open lists had been asked for when GRVT's id of it was first known.
    known: Option<u64>,
    ended: bool,
    /// It may have ended unheard: the connection it was last seen resting on is gone, or a list
    /// leaves it out.
    doubt: bool,
    /// The tick it is due a read at, and how long after that the next.
    next: u64,
    gap: u64,
    /// While it is in doubt, though GRVT gave it an id, and a read by that id found nothing: the tick
    /// the histories are to be searched for it at, from when it was placed, and how long after that the
    /// next.
    search: Option<(u64, u64)>,
}

impl Rec {
    /// Whether it may have ended unheard.
    pub fn doubted(&self) -> bool {
        self.doubt && !self.ended
    }

    pub fn has_ended(&self) -> bool {
        self.ended
    }

    /// A time no trade of it is before, when one is known.
    pub fn began(&self) -> Option<ExchNs> {
        self.placed.map(|(_, sent)| ExchNs(sent.0)).or(self.created)
    }

    /// Whether the histories are to be searched for it at `tick`.
    fn is_sought(&self, tick: u64) -> bool {
        self.search.is_some_and(|(at, _)| tick >= at)
    }

    /// The tick since which it has been due.
    pub fn waiting_since(&self) -> u64 {
        self.next
    }

    /// How a read names it.
    pub fn target(&self) -> Option<OrderRef> {
        match (&self.vid, self.cid) {
            (Some(vid), _) => Some(OrderRef::Venue(vid.clone())),
            (None, Some(cid)) => Some(OrderRef::Client(cid)),
            (None, None) => None,
        }
    }

    fn is(&self, cid: Option<ClientOrderId>, vid: Option<&VenueOrderId>) -> bool {
        (cid.is_some() && self.cid == cid) || (vid.is_some() && self.vid.as_ref() == vid)
    }

    /// It may have ended unheard, and is due a read at once.
    fn put_in_doubt(&mut self) {
        (self.doubt, self.next, self.gap) = (true, 0, 1);
    }
}

/// A trade known: told, or, of an order not placed here, from before every trade was told.
#[derive(Clone, Debug)]
struct Trade {
    at: ExchNs,
    cid: Option<ClientOrderId>,
    vid: Option<VenueOrderId>,
    qty: i64,
}

/// What was told of a place before its answer came: what that answer then comes to, and GRVT's id.
type Early = (SubmitOutcome, Option<VenueOrderId>);

/// What a row makes of its order's place. Nothing while it is open under no id of GRVT's, since it
/// may still be refused.
fn verdict(
    state: &VenueOrderState,
    vid: Option<&VenueOrderId>,
    reason: Option<&str>,
) -> Option<SubmitOutcome> {
    match state {
        VenueOrderState::Rejected(why) => Some(SubmitOutcome::Rejected(Reject {
            kind: why.kind(),
            venue_code: reason.map(Into::into),
            raw: Default::default(),
        })),
        VenueOrderState::Open if vid.is_none() => None,
        _ => Some(FINAL),
    }
}

/// See the module.
#[derive(Debug, Default)]
pub(super) struct Book {
    recs: Vec<Rec>,
    /// Each trade known, by its id.
    trades: BTreeMap<String, Trade>,
    /// By the request of each place not answered yet whose order was told of already.
    early: BTreeMap<RpcId, Early>,
    /// The orders that ended lately, each with the tick it did at.
    gone: Vec<(VenueOrderId, u64)>,
    /// How many ticks have passed.
    tick: u64,
    /// How many open lists were asked for.
    lists: u64,
}

impl Book {
    pub fn iter(&self) -> impl Iterator<Item = &Rec> {
        self.recs.iter()
    }

    pub fn find(&self, cid: Option<CidMatch>, vid: Option<&VenueOrderId>) -> Option<&Rec> {
        let cid = ours(cid);
        self.recs.iter().find(|rec| rec.is(cid, vid))
    }

    fn find_mut(
        &mut self,
        cid: Option<ClientOrderId>,
        vid: Option<&VenueOrderId>,
    ) -> Option<&mut Rec> {
        self.recs.iter_mut().find(|rec| rec.is(cid, vid))
    }

    /// Whether `vid` is an order of ours.
    pub fn is_ours(&self, vid: &VenueOrderId) -> bool {
        self.find(None, Some(vid))
            .is_some_and(|rec| rec.cid.is_some())
    }

    /// Whether `vid` ended lately, or ended and is still followed.
    pub fn is_gone(&self, vid: &VenueOrderId) -> bool {
        let ended = |rec: &Rec| rec.ended && rec.vid.as_ref() == Some(vid);
        self.gone.iter().any(|(gone, _)| gone == vid) || self.recs.iter().any(ended)
    }

    /// Whether `row`, of an order listed open, says something not told: the order was not followed, may
    /// have ended, or traded more.
    pub fn is_news(&self, row: &Row) -> bool {
        match self.find(row.cid, row.vid.as_ref()) {
            Some(rec) => !rec.ended && (rec.doubt || row.filled.get() > rec.stated),
            None => !row.vid.as_ref().is_some_and(|vid| self.is_gone(vid)),
        }
    }

    /// `cid` was encoded, as request `rpc` at `sent`: from here on it may rest.
    pub fn placed(&mut self, cid: ClientOrderId, rpc: RpcId, sent: WallNs) {
        self.recs.push(Rec {
            cid: Some(cid),
            vid: None,
            placed: Some((rpc, sent)),
            answered: false,
            provisional: None,
            created: None,
            stated: 0,
            before: 0,
            known: None,
            ended: false,
            doubt: false,
            next: 0,
            gap: 1,
            search: None,
        });
    }

    /// A new connection: the end of any order may have been missed, and no answer to a request of an
    /// earlier one comes.
    pub fn reconnected(&mut self) {
        self.early.clear();
        for rec in &mut self.recs {
            rec.answered = true;
            rec.put_in_doubt();
        }
    }

    /// One more tick: ends old enough are forgotten, but for as long as a list is being read.
    pub fn ticked(&mut self, reading: bool) {
        self.tick += 1;
        let tick = self.tick;
        self.gone
            .retain(|(_, at)| reading || tick - at < REMEMBERED);
    }

    /// An open list is asked for: its number.
    pub fn list_asked(&mut self) -> u64 {
        self.lists += 1;
        self.lists
    }

    /// The open list of number `list` holds `open`. An order known to rest before it was asked for,
    /// and left out of it, may have ended unheard.
    pub fn list_answered(&mut self, list: u64, open: &[(InstrumentId, Row)]) {
        for rec in &mut self.recs {
            let known = !rec.ended && !rec.doubt && rec.known.is_some_and(|known| known < list);
            let rests =
                |(_, row): &(_, Row)| row.vid == rec.vid && row.state == VenueOrderState::Open;
            if known && !open.iter().any(rests) {
                rec.put_in_doubt();
            }
        }
    }

    /// Whether the trades known of `rec` leave some of what it traded out, so that one may have been
    /// missed.
    ///
    /// An order placed here starts from nothing, and each trade of it is told. One first seen having
    /// traded already owes nothing for that alone: the history that every resync and first look read
    /// tells what is recent of it. But once it trades more, every trade of it must be known, the ones
    /// from before included. So those may be read again for nothing, and none is ever taken for one that
    /// was missed.
    pub fn owes(&self, rec: &Rec) -> bool {
        owes(rec, &self.trades)
    }

    /// Whether `rec` is due a read.
    pub fn due(&self, rec: &Rec) -> bool {
        self.tick >= rec.next
    }

    /// A look takes `cid` or `vid` up: it is due again only after twice as long as before, so one that
    /// no read settles costs little and keeps no other waiting.
    pub fn looked_for(&mut self, cid: Option<ClientOrderId>, vid: Option<&VenueOrderId>) {
        let tick = self.tick;
        if let Some(rec) = self.find_mut(cid, vid) {
            rec.next = tick + rec.gap;
            rec.gap = (rec.gap * 2).min(LONGEST_GAP);
        }
    }

    /// GRVT finds nothing under `vid`, its own id of an order followed, which says nothing of how that
    /// ended: only its history can still tell. It is searched at the next look, back to when the order was
    /// placed, since the end may be from before every other read of it.
    pub fn found_nothing(&mut self, vid: &VenueOrderId) {
        let tick = self.tick;
        if let Some(rec) = self.find_mut(None, Some(vid)) {
            rec.search.get_or_insert((tick, 1));
        }
    }

    /// Whether the histories are to be searched for `rec` now.
    pub fn sought(&self, rec: &Rec) -> bool {
        rec.is_sought(self.tick)
    }

    /// Both histories were read whole, `reach` being the earliest an order can have been placed at for
    /// them to go back far enough. Each order they were to be searched for and that they did not end is
    /// searched for again only after twice as long as before.
    pub fn searched(&mut self, reach: ExchNs) {
        let tick = self.tick;
        for rec in self.recs.iter_mut().filter(|rec| rec.is_sought(tick)) {
            if rec.began().is_none_or(|at| at >= reach)
                && let Some((at, gap)) = &mut rec.search
            {
                *at = tick + *gap;
                *gap = (*gap * 2).min(LONGEST_SEARCH);
            }
        }
    }

    /// `cid` is not in doubt: a read found nothing under it and GRVT never named it, so only its
    /// expiry or its first event settles it.
    pub fn never_named(&mut self, cid: ClientOrderId) {
        if let Some(rec) = self.find_mut(Some(cid), None) {
            rec.doubt = false;
        }
    }

    /// Whether `fill` is known already.
    pub fn knows(&self, fill: &Fill) -> bool {
        self.trades.contains_key(&fill.id)
    }

    /// Whether `fill` is to be told, once: one not known yet. One read from the history that is older
    /// than `since`, before which every trade was told, is told only of an order placed here, whose
    /// trades are all remembered. Of another order followed it is only counted.
    pub fn fill(&mut self, fill: &Fill, since: ExchNs) -> bool {
        if self.knows(fill) {
            return false;
        }
        let cid = ours(fill.cid);
        let rec = self
            .recs
            .iter_mut()
            .find(|rec| rec.is(cid, fill.vid.as_ref()));
        let placed = rec.as_ref().and_then(|rec| rec.placed);
        let told = !fill.event.replay || fill.at >= since || placed.is_some();
        if !told && rec.is_none() {
            return false;
        }
        if let Some(rec) = rec {
            // The first GRVT says of it, so how it stands is still to be read.
            rec.doubt |= fill.event.replay && rec.vid.is_none();
            if rec.vid.is_none() {
                rec.vid.clone_from(&fill.vid);
                rec.known = Some(self.lists);
            }
            if let Some((rpc, _)) = placed.filter(|_| !rec.answered) {
                self.early.entry(rpc).or_insert((FINAL, fill.vid.clone()));
            }
        }
        let trade = Trade {
            at: fill.at,
            cid,
            vid: fill.vid.clone(),
            qty: fill.event.qty.get(),
        };
        self.trades.insert(fill.id.clone(), trade);
        self.sweep();
        told
    }

    /// GRVT received the order of `cid` or `vid` at `at`, where it said when.
    pub fn received(
        &mut self,
        cid: Option<CidMatch>,
        vid: Option<&VenueOrderId>,
        at: Option<ExchNs>,
    ) {
        if let Some(rec) = self.find_mut(ours(cid), vid) {
            rec.created = rec.created.or(at);
        }
    }

    /// Forgets the trades before `since`, but for those of an order still followed.
    pub fn forget_trades(&mut self, since: ExchNs) {
        let recs = &self.recs;
        self.trades.retain(|_, trade| {
            trade.at >= since || recs.iter().any(|rec| rec.is(trade.cid, trade.vid.as_ref()))
        });
    }

    /// An order that ended with every trade of it known is followed no more.
    fn sweep(&mut self) {
        let trades = &self.trades;
        self.recs.retain(|rec| !rec.ended || owes(rec, trades));
    }

    /// No answer comes to the place of `cid`: it timed out long ago, or was never sent.
    pub fn unanswerable(&mut self, cid: ClientOrderId) {
        if let Some(rec) = self.find_mut(Some(cid), None) {
            rec.answered = true;
        }
    }

    /// What `row` makes of an order whose place was accepted only provisionally: accepted for good, or,
    /// when GRVT refused it after all, an asynchronous reject. Either is told before the order's own
    /// event, and once. When the place is not answered yet, its answer is told as that instead.
    pub fn final_phase(&mut self, row: &Row) -> Option<ExecEvent> {
        let verdict = verdict(&row.state, row.vid.as_ref(), row.reason.as_deref())?;
        let rec = self.find_mut(ours(row.cid), row.vid.as_ref())?;
        let (rpc, _) = rec.placed?;
        let Some(item) = rec.provisional.take() else {
            if !rec.answered {
                self.early.insert(rpc, (verdict, row.vid.clone()));
            }
            return None;
        };
        Some(match (verdict, item.cid) {
            (SubmitOutcome::Rejected(reject), Some(cid)) => ExecEvent::AsyncReject {
                target: OrderRef::Client(cid),
                op: OpKind::Place,
                reject,
            },
            (outcome, _) => ExecEvent::Outcome {
                rpc,
                item: Some(ItemRef {
                    vid: row.vid.clone().or(item.vid),
                    ..item
                }),
                outcome,
            },
        })
    }

    /// Learns from an event told. `settles` is as for [`Watched`].
    fn saw(&mut self, event: &ExecEvent, settles: bool) {
        match event {
            ExecEvent::Outcome { rpc, item, outcome } => {
                self.early.remove(rpc);
                let lists = self.lists;
                let placed = |rec: &Rec| rec.placed.is_some_and(|(placed, _)| placed == *rpc);
                let Some(at) = self.recs.iter().position(placed) else {
                    return;
                };
                let rec = &mut self.recs[at];
                rec.answered = true;
                if *outcome == PROVISIONAL {
                    rec.provisional.clone_from(item);
                }
                if let SubmitOutcome::Rejected(_) = outcome {
                    self.recs.remove(at);
                } else if let Some(vid) = item.as_ref().and_then(|item| item.vid.as_ref()) {
                    rec.vid.get_or_insert_with(|| vid.clone());
                    rec.known.get_or_insert(lists);
                }
            }
            ExecEvent::Order(order) => self.stands(
                order.cid,
                order.vid.as_ref(),
                &order.state,
                order.cum_filled,
                settles,
            ),
            ExecEvent::ResyncOrder(row) => self.listed(row),
            ExecEvent::QueryResult(answer) => {
                if let Some(row) = answer.found() {
                    self.listed(row);
                }
            }
            _ => {}
        }
    }

    /// A row read, which may lag: that it shows the order open settles no doubt.
    fn listed(&mut self, row: &fbc_core::VenueOrderSnapshot) {
        self.stands(row.cid, Some(&row.vid), &row.state, row.cum_filled, false);
    }

    fn stands(
        &mut self,
        cid: Option<CidMatch>,
        vid: Option<&VenueOrderId>,
        state: &VenueOrderState,
        filled: Lots,
        settles: bool,
    ) {
        let cid = ours(cid);
        let open = *state == VenueOrderState::Open;
        let (tick, lists) = (self.tick, self.lists);
        if let Some(rec) = self.find_mut(cid, vid) {
            if rec.vid.is_none() && vid.is_some() {
                rec.vid = vid.cloned();
                rec.known = Some(lists);
            }
            rec.stated = rec.stated.max(filled.get());
            rec.ended |= !open;
            rec.doubt &= !settles;
            if !rec.doubt {
                rec.search = None;
            }
            if let Some((rpc, _)) = rec.placed.filter(|_| !rec.answered)
                && let Some(verdict) = verdict(state, vid, None)
            {
                self.early.entry(rpc).or_insert((verdict, vid.cloned()));
            }
        } else if let Some(vid) = vid.filter(|vid| open && !self.is_gone(vid)) {
            self.recs.push(Rec {
                cid,
                vid: Some(vid.clone()),
                placed: None,
                answered: true,
                provisional: None,
                created: None,
                stated: filled.get(),
                before: filled.get(),
                known: Some(lists),
                ended: false,
                doubt: !settles,
                next: 0,
                gap: 1,
                search: None,
            });
        }
        if let Some(vid) = vid.filter(|_| !open) {
            self.gone.push((vid.clone(), tick));
        }
        self.sweep();
    }
}

/// See [`Book::owes`].
fn owes(rec: &Rec, trades: &BTreeMap<String, Trade>) -> bool {
    let of = trades
        .values()
        .filter(|trade| rec.is(trade.cid, trade.vid.as_ref()));
    let known = of.fold(0i64, |sum, trade| sum.saturating_add(trade.qty));
    rec.stated > rec.before.max(known)
}

/// The id of an order of ours.
pub(super) fn ours(cid: Option<CidMatch>) -> Option<ClientOrderId> {
    match cid {
        Some(CidMatch::Ours(cid)) => Some(cid),
        _ => None,
    }
}

/// The consumer's sink, everything pushed to it seen by the book.
pub(super) struct Watched<'a> {
    pub book: &'a mut Book,
    pub sink: &'a mut dyn ExecSink,
    /// Whether an order event that says an order is open is of now, so that its end would be heard.
    pub settles: bool,
}

impl ExecSink for Watched<'_> {
    /// A provisional acceptance that comes after the order was shown to stand, or to have ended, is
    /// told as what that makes of it.
    fn push(&mut self, meta: VenueMeta, mut event: ExecEvent) {
        if let ExecEvent::Outcome {
            rpc,
            item: Some(item),
            outcome,
        } = &mut event
            && *outcome == PROVISIONAL
            && let Some((verdict, vid)) = self.book.early.remove(rpc)
        {
            item.vid = vid;
            *outcome = verdict;
        }
        self.book.saw(&event, self.settles);
        self.sink.push(meta, event);
    }
}
