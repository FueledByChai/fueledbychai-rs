//! The order-entry codec, [`GrvtExec`]: one connection to the trading WebSocket, on which every
//! command, every private stream and every read of the codec's own goes (decision 0194).
//!
//! # An epoch
//!
//! 1. The runtime logs in and opens the connection with what the login gave
//!    ([`login`](ExecCodec::login), decision 0195). Nothing on the socket authenticates it.
//! 2. The codec subscribes the private streams, each for the whole sub-account. The connection is
//!    reported authenticated only once each was answered and sent the snapshots its answer announced.
//!    One refused, or not up within the request timeout, ends the epoch.
//! 3. The session asks the resync: the open orders, the positions, and both histories back to before
//!    the last fill history read whole began. It is reported whole, or not at all.
//! 4. Every [`LAG`] after that the codec looks whether anything is left to settle, and reads for it.
//!    The first look is always made: a list read as the epoch opened may be from before the streams.
//!    Long histories take it many times that ([`PACE`]), and no other look starts meanwhile.
//! 5. Every five minutes ([`SWEEP`]) a look reads the open orders and the fill history though nothing
//!    seems amiss.
//!
//! # The streams
//!
//! | Stream | What it is for |
//! | - | - |
//! | `v1.order` | how each order stands, and its end |
//! | `v1.fill` | each trade |
//! | `v1.position` | each position GRVT holds, for the consumer to compare with its own |
//!
//! `v1.state` and `v1.cancel` are left out. The first repeats part of what `v1.order` states and names
//! no market or side. The second tells how a cancel request fared, and no answer to a cancel ends an
//! order (decision 0194 item 5).
//!
//! **A loss ends the epoch.** Each stream numbers what it sends. A number that is not one past the last,
//! or a frame that cannot be read, means something may have been missed, and the next epoch's resync
//! reads it. The same number again is passed over.
//!
//! **One lost says nothing until the stream's next frame**, which may come much later or never. So no
//! time a stream gave proves that the trades before it were told. Only the fill history does, read whole
//! from where the last one left off ([`GrvtExec`]'s `since`), and it is read every five minutes however
//! quiet the streams are. The open orders with it show an order whose end was lost so. A position whose
//! frame was lost is told by the next resync.
//!
//! # A place's second phase
//!
//! A place answered `PENDING` is accepted provisionally. The first that shows its order resting under an
//! id of GRVT's, or how it ended, accepts it for good, or reports an asynchronous reject when GRVT refused
//! it, just before the order's own event ([`Book::final_phase`]; decisions 0085 and 0092). When that came
//! first, the answer itself is told as what it made of the place.
//!
//! # What the reads rely on
//!
//! No page of GRVT's says that `open_orders` or `positions` is whole, that either has a limit, or how
//! far any read lags. So the snapshot is declared untrustworthy, and an order known to rest that a list
//! leaves out is not ended by that but read by itself. A list is refused when it may not be whole
//! ([`reads`](super::reads)).

use core::time::Duration;
use std::collections::VecDeque;

use fbc_core::{
    CidMatch, ConfigError, ConnState, CtxCall, DecodeError, DecodeScope, Effect, Effects,
    EncodeCtx, EncodeReceipt, ExchNs, ExecCodec, ExecEvent, ExecSink, HttpFailure, HttpResponse,
    HttpTag, Inbound, InboundSpans, InstrumentId, LoginPlan, NotSentReason, OpKind, OrderRef,
    PathStamps, PlanError, RateCharge, RawFrame, RpcId, Secrets, SpecTable, StreamId, TimerTag,
    TrafficClass, VenueCommand, VenueConfig, VenueMeta, VenueOrderState, WallNs, WireSlice,
};
use serde_json::Value;

use super::account::{Fill, Held, fill, owner, position, stated};
use super::book::{Book, Rec, Watched, ours};
use super::caps::LAG;
use super::encode::OWN_IDS;
use super::reads::{Kind, PACE, Reading, What, list};
use super::reply::{Failure, Row, hold, holding, instrument, last_updated, read_order, venue_id};
use super::{GrvtOrders, ORDER_STREAM, redact};
use crate::auth::{Credentials, Login};
use crate::config::{KEY_EXEC_MODE, order_entry};
use crate::md::json::{Obj, array, count, event_time, malformed, names_state, object, text};
use crate::sign::PRODUCTION_CHAIN_ID;
use crate::unread::note_others;

/// How far a history is read back before the time the last one began, or before an order was placed. A
/// clock of this machine's a few seconds off GRVT's and GRVT's records lagging by up to [`LAG`] are well
/// within it. What it brings a second time is told once, by its trade id.
const OVERLAP_NS: i64 = 60_000_000_000;

/// How many ticks after a fill history was begun the next is read, if nothing has asked for one: five
/// minutes. It costs two lists, and one page for each 1,000 trades of the account since the last.
const SWEEP: u32 = 30;

/// The most orders read one by one in one look, of the 50 order reads GRVT gives the main account in 10
/// s.
const ONE_BY_ONE: usize = 10;

/// The timer that ends an epoch whose streams are not up.
const OPENING: TimerTag = TimerTag(0);
/// The timer of the looks. A read's own timer has the read's id as its tag.
const TICK: TimerTag = TimerTag(1);

/// The private streams, each with what of a frame it holds.
const STREAMS: [&str; 3] = ["v1.order", "v1.fill", "v1.position"];

/// The members of a stream's frame [STREAMS].
const FRAME: [&str; 5] = [
    "stream",
    "selector",
    "sequence_number",
    "feed",
    "prev_sequence_number",
];
/// The members of an answer that is not a list.
const ANSWER: [&str; 5] = ["jsonrpc", "result", "error", "id", "method"];

/// "You need to authenticate prior to using this functionality": the login no longer counts.
const NOT_SIGNED_IN: u64 = 1000;

/// One private stream of the connection.
#[derive(Debug, Default)]
struct Sub {
    /// The id it was asked for under.
    id: u32,
    /// How many snapshots its answer announced, and the first number after them; none until then.
    answered: Option<(u64, u64)>,
    /// The snapshots it sent.
    snapshots: u64,
    /// The first number it sent, and the last.
    numbered: Option<(u64, u64)>,
}

impl Sub {
    fn is_up(&self) -> bool {
        self.answered
            .is_some_and(|(announced, _)| self.snapshots >= announced)
    }

    /// Whether its frames follow what its answer said. One may come before the answer.
    fn follows(&self) -> bool {
        match (self.answered, self.numbered) {
            (Some((_, says)), Some((first, _))) => says == first,
            _ => true,
        }
    }
}

/// A resync the consumer asked for mid-epoch (decision 0171).
#[derive(Debug)]
struct OnDemand {
    watermark: WallNs,
    /// What each list was last asked under, or, after a refusal for its rate, what its timer has.
    ids: [u32; 2],
    /// The number of its open list ([`Book::list_asked`]).
    list: u64,
    open: Option<Vec<(InstrumentId, Row)>>,
    positions: Option<Vec<(InstrumentId, Held)>>,
}

impl OnDemand {
    /// Its lists, in the order of `ids`.
    const LISTS: [What; 2] = [What::Open, What::Positions];

    /// Which list goes by `id`.
    fn at(&self, id: u32) -> Option<usize> {
        self.ids.iter().position(|asked| *asked == id)
    }

    /// The same, if it is not answered yet.
    fn waits_at(&self, id: u32) -> Option<usize> {
        let answered = [self.open.is_some(), self.positions.is_some()];
        self.at(id).filter(|at| !answered[*at])
    }
}

/// One connection.
#[derive(Debug, Default)]
struct Conn {
    subs: [Sub; 3],
    live: bool,
    /// A reconnect was asked for: nothing after it is read.
    over: bool,
    /// The epoch's own resync was asked.
    resynced: bool,
    reading: Option<Reading>,
    /// How many of its lists and pages were asked for since the last tick.
    paced: u32,
    /// How many ticks ago the last reading that holds the fill history began.
    swept: u32,
    on_demand: Option<OnDemand>,
}

/// GRVT's order-entry codec. See the module.
#[derive(Debug)]
pub struct GrvtExec {
    orders: GrvtOrders,
    login: Login,
    book: Book,
    conn: Conn,
    /// The last id of the codec's own.
    id: u32,
    /// Every trade before this was told, by GRVT's clock. It moves only when a fill history from it was
    /// read whole, to before the time that was when it began. Zero before the first connection.
    since: ExchNs,
    /// A look since the epoch opened read the lists whole.
    settled: bool,
    /// The latest time a stream gave, on any market, as [`heard_by`](Self::heard_by) corrects it.
    newest: Option<ExchNs>,
    unknown_frames: u64,
    elsewhere: u64,
}

impl GrvtExec {
    /// Reads the account's credentials and `cfg`'s settings of the orders and the login. Refused unless
    /// [`KEY_EXEC_MODE`] turns order entry on, on origins it may run on. Each value refused is named by
    /// its key alone.
    pub fn new(cfg: &VenueConfig, creds: Secrets) -> Result<GrvtExec, ConfigError> {
        if order_entry(cfg)?.is_none() {
            return Err(ConfigError::Missing(KEY_EXEC_MODE));
        }
        let creds = Credentials::read(cfg, creds, PRODUCTION_CHAIN_ID)?;
        Ok(GrvtExec {
            orders: GrvtOrders::new(cfg, creds.signer, creds.sub_account)?,
            login: creds.login,
            book: Book::default(),
            conn: Conn::default(),
            id: *OWN_IDS.end(),
            since: ExchNs(0),
            settled: false,
            newest: None,
            unknown_frames: 0,
            elsewhere: 0,
        })
    }

    /// The order requests and what is known of them, such as how many orders were ended as never
    /// received ([`GrvtOrders::never_received`]).
    pub fn orders(&self) -> &GrvtOrders {
        &self.orders
    }

    /// How many frames of a kind the codec does not read were passed over (decision 0186).
    pub fn unknown_frames(&self) -> u64 {
        self.unknown_frames
    }

    /// How many events and position rows were on a market the spec table lacks, so that nothing could
    /// be told of them.
    pub fn elsewhere(&self) -> u64 {
        self.elsewhere
    }

    fn next_id(&mut self) -> u32 {
        self.id = match self.id.checked_add(1) {
            Some(id) => id,
            None => *OWN_IDS.start(),
        };
        self.id
    }

    fn send(&self, frame: WireSlice, charge: RateCharge, fx: &mut Effects) {
        fx.push(Effect::Send {
            stream: ORDER_STREAM,
            frame,
            rpc: None,
            class: TrafficClass::Normal,
            charge,
        });
    }

    /// Ends the epoch: what the streams did not say, the next one reads.
    fn reconnect(&mut self, reason: &'static str, fx: &mut Effects) {
        self.conn.over = true;
        fx.push(Effect::Reconnect {
            stream: ORDER_STREAM,
            reason,
        });
    }

    /// Notes something on a market the spec table lacks.
    fn elsewhere_is(&mut self, what: &str) {
        self.elsewhere += 1;
        if self.elsewhere == 1 {
            log::warn!(
                "GRVT sent {what} on a market the spec table lacks: it is counted and not told, and \
                 so is every one after it"
            );
        }
    }

    // The streams.

    /// The answer to the subscription at `at`, or what refuses it.
    fn on_subscribed(
        &mut self,
        at: usize,
        body: &Obj,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        note_others("a private subscription's answer", body, &ANSWER);
        if refused(body, RateCharge::one(OpKind::Subscribe, None), fx).is_some() {
            self.reconnect("GRVT refused a private stream", fx);
            return Ok(());
        }
        let result = object(body, "result")?;
        note_others(
            "the result of a private subscription",
            result,
            &[
                "stream",
                "subs",
                "unsubs",
                "num_snapshots",
                "first_sequence_number",
                "latest_sequence_number",
            ],
        );
        // One selector was asked for, so each list has one item.
        let one = |key| match array(result, key)? {
            [one] => Ok(one),
            _ => Err(malformed(key)),
        };
        if text(result, "stream")? != STREAMS[at] {
            return Err(malformed("stream"));
        }
        one("subs")?;
        let announced = count(Some(one("num_snapshots")?), "num_snapshots")?;
        let first = "first_sequence_number";
        self.conn.subs[at].answered = Some((announced, count(Some(one(first)?), first)?));
        Ok(())
    }

    /// A frame of the stream at `at`: its number judged, and then what it holds told.
    fn on_feed(
        &mut self,
        at: usize,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        note_others("a private stream's frame", body, &FRAME);
        let seq = count(body.get("sequence_number"), "sequence_number")?;
        let sub = &mut self.conn.subs[at];
        // "All snapshot payloads will have a sequence number of 0. All delta payloads will have a
        // sequence number of 1+".
        if seq == 0 {
            sub.snapshots += 1;
        } else {
            let (first, last) = match sub.numbered {
                Some((_, last)) if seq == last => return Ok(()),
                Some((first, last)) => (first, Some(last)),
                None => (seq, None),
            };
            let prev = count(body.get("prev_sequence_number"), "prev_sequence_number")?;
            let next = last.is_none_or(|last| last.checked_add(1) == Some(seq) && prev == last);
            sub.numbered = Some((first, seq));
            if !next || !sub.follows() {
                self.reconnect("a private stream lost a frame", fx);
                return Ok(());
            }
        }
        let feed = object(body, "feed")?;
        match STREAMS[at] {
            "v1.order" => self.on_order(feed, seq == 0, scope, specs, sink),
            "v1.fill" => self.on_fill(feed, seq == 0, scope, specs, sink),
            _ => self.on_position(feed, specs, sink),
        }
    }

    /// Reports the connection authenticated once every stream is up, and starts the looks.
    fn come_up(&mut self, sink: &mut dyn ExecSink, fx: &mut Effects) {
        if self.conn.over || self.conn.live {
            return;
        }
        if !self.conn.subs.iter().all(Sub::follows) {
            self.reconnect("a private stream lost its first frame", fx);
        } else if self.conn.subs.iter().all(Sub::is_up) {
            self.conn.live = true;
            fx.push(Effect::Timer {
                tag: TICK,
                after: LAG,
            });
            sink.push(
                VenueMeta::NONE,
                ExecEvent::Conn {
                    stream: ORDER_STREAM,
                    state: ConnState::Authenticated,
                },
            );
        }
    }

    /// No page says how old a snapshot is, so one that shows an order open settles nothing: the first
    /// look reads it.
    fn on_order(
        &mut self,
        order: &Obj,
        snapshot: bool,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let read = instrument(order).and_then(|name| match specs.by_symbol(name) {
            Some(spec) => Ok(Some((spec.id, read_order(order, spec, scope)?))),
            None => Ok(None),
        });
        // One that rests under no id of GRVT's yet may still be refused.
        let settled = |row: &Row| row.vid.is_some() || row.state != VenueOrderState::Open;
        let settled = matches!(&read, Ok(Some((_, Some(row)))) if settled(row));
        // Whatever of the frame cannot be read, GRVT has the order it names.
        self.orders.told_of(order, scope, settled);
        match read? {
            Some((inst, Some(row))) => self.tell(row, inst, !snapshot, sink),
            Some((_, None)) => {}
            None => self.elsewhere_is("an order's event"),
        }
        // On any market, or an account that trades only on others would read ever longer histories.
        self.newest = self.newest.max(last_updated(order));
        Ok(())
    }

    fn on_fill(
        &mut self,
        row: &Obj,
        snapshot: bool,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        self.names(row, scope);
        if snapshot {
            // A past trade. No page says how far back a snapshot goes, and the history the resync
            // reads holds each one not told.
            return Ok(());
        }
        let Some(spec) = specs.by_symbol(text(row, "instrument")?) else {
            self.elsewhere_is("a trade");
            self.newest = self.newest.max(event_time(row).ok());
            return Ok(());
        };
        let fill = fill(row, spec, scope, |vid| self.book.is_ours(vid), false)?;
        self.newest = self.newest.max(Some(fill.at));
        self.trade(fill, sink);
        Ok(())
    }

    fn on_position(
        &mut self,
        row: &Obj,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let Some(spec) = specs.by_symbol(text(row, "instrument")?) else {
            self.elsewhere_is("a position");
            return Ok(());
        };
        let held = position(row, spec)?;
        let (meta, event) = stated(held, spec);
        sink.push(meta, event);
        Ok(())
    }

    /// Tells the places held that the trade `row` names one of them.
    fn names(&mut self, row: &Obj, scope: &DecodeScope<'_>) {
        match owner(row, scope) {
            (Some(CidMatch::Ours(cid)), _) => self.orders.named(cid),
            (_, Some(rounded)) => self.orders.named_rounded(rounded),
            _ => {}
        }
    }

    /// Tells `fill`, unless it was told already.
    fn trade(&mut self, fill: Fill, sink: &mut dyn ExecSink) {
        if self.book.fill(&fill, self.since) {
            let meta = fill.meta();
            sink.push(meta, ExecEvent::Fill(fill.event));
        }
        if let Some(cid) = ours(fill.cid) {
            self.orders.heard(cid);
        }
    }

    /// Tells how the order `row` shows stands, after what that makes of a place accepted only
    /// provisionally. `settles` is as for [`Watched`].
    fn tell(&mut self, row: Row, inst: InstrumentId, settles: bool, sink: &mut dyn ExecSink) {
        if let Some(phase) = self.book.final_phase(&row) {
            sink.push(row.meta, phase);
        }
        let (cid, vid, created) = (row.cid, row.vid.clone(), row.created);
        self.watched(sink, settles).push(row.meta, row.update(inst));
        self.book.received(cid, vid.as_ref(), created);
    }

    fn watched<'a>(&'a mut self, sink: &'a mut dyn ExecSink, settles: bool) -> Watched<'a> {
        Watched {
            book: &mut self.book,
            sink,
            settles,
        }
    }

    // The reads.

    /// Whether a read of the order `target` names would say anything: it may have ended unheard, or
    /// nothing has told how it stands.
    fn is_open_to_a_read(&self, target: &OrderRef) -> bool {
        let cid = target.client();
        let rec = self.book.find(cid.map(CidMatch::Ours), target.venue());
        rec.is_some_and(|rec| rec.doubted() || self.untold(rec))
            || cid.is_some_and(|cid| self.orders.held(cid).is_some())
    }

    /// Whether GRVT has `rec` by an answer that told nothing of how it stands.
    fn untold(&self, rec: &Rec) -> bool {
        let settled = |cid| self.orders.held(cid).is_none();
        !rec.has_ended() && rec.vid.is_none() && rec.cid.is_some_and(settled)
    }

    /// Asks the read that is next, if there is one and it is not asked already. A list or a page past the
    /// tick's share waits for the next tick.
    fn ask(&mut self, fx: &mut Effects) {
        loop {
            let Some(reading) = &self.conn.reading else {
                return;
            };
            match &reading.what {
                // An order told of since needs no read of its own.
                What::One(target) if !self.is_open_to_a_read(target) => {}
                _ => break,
            }
            // A look that ends on such a read holds no list, so nothing waits for its end.
            let next = self.conn.reading.take();
            self.conn.reading = next.and_then(|mut r| r.answered(None).then_some(r));
        }
        let id = self.next_id();
        let Conn { reading, paced, .. } = &mut self.conn;
        let Some(reading) = reading.as_mut().filter(|reading| reading.asked.is_none()) else {
            return;
        };
        let what = &reading.what;
        if !matches!(what, What::One(_)) {
            if *paced >= PACE {
                return;
            }
            *paced += 1;
        }
        if *what == What::Open {
            reading.list = self.book.list_asked();
        }
        let cursor = reading.cursors.last().map_or("", String::as_str);
        let cursor = what.is_paged().then_some(cursor);
        let frame = self
            .orders
            .read(what.method(), &what.params(reading.from), cursor, id);
        let charge = what.charge();
        reading.asked = Some(id);
        self.send(frame, charge, fx);
        // A frame the buckets have no room for is never written, and no one says so. So every read
        // has a timer, and one that is not answered by then is made again.
        fx.push(Effect::Timer {
            tag: TimerTag(id.into()),
            after: self.orders.rpc_timeout,
        });
    }

    /// What `body` answers the read asked now with. An answer that cannot be read leaves it waiting,
    /// so its timer makes it again.
    fn on_read(
        &mut self,
        mut reading: Reading,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        match self.take_read(&mut reading, body, scope, specs, sink, fx) {
            Ok(false) => self.finish(reading, sink),
            Ok(true) => {
                self.conn.reading = Some(reading);
                self.ask(fx);
            }
            Err(err) => {
                self.conn.reading = Some(reading);
                return Err(err);
            }
        }
        Ok(())
    }

    /// Takes the answer to the read asked now, and says whether anything is left to read. What a look's
    /// read holds is told here, once all of the answer was read; a resync's is kept for its end.
    fn take_read(
        &mut self,
        reading: &mut Reading,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<bool, DecodeError> {
        if !reading.what.is_list() {
            note_others("a read of the account's", body, &ANSWER);
        }
        if let Some(error) = body.get("error").filter(|error| !error.is_null()) {
            let failure = Failure::read(error.as_object().ok_or(malformed("error"))?);
            if failure.limited() {
                fx.push(hold(reading.what.charge()));
                reading.limited();
                return Ok(true);
            }
            return Ok(match &reading.what {
                What::One(target) => {
                    if failure.nothing_found() {
                        if let Some(cid) = target.client()
                            && self.orders.held(cid) == Some(false)
                        {
                            self.book.never_named(cid);
                        }
                        reading.nothing.push(target.clone());
                    }
                    reading.answered(None)
                }
                What::Clock => reading.answered(None),
                // The rest is worth nothing without it: its timer makes the read again.
                _ => true,
            });
        }
        let is_look = reading.kind == Kind::Look;
        match reading.what {
            What::Clock => {
                // Judged by the clock of the next timer: [`ExecCodec::on_timer`].
                let summary = object(body, "result")?;
                let summary = holding(summary, "event_time").ok_or(malformed("event_time"))?;
                reading.stated = Some(event_time(summary)?);
                if let Some(id) = reading.asked {
                    fx.push(Effect::Timer {
                        tag: TimerTag(id.into()),
                        after: Duration::ZERO,
                    });
                }
                return Ok(true);
            }
            What::One(_) => {
                let order = object(body, "result")?;
                let order = holding(order, "state").ok_or(malformed("state"))?;
                if let Some((inst, row)) = self.order_row(order, false, scope, specs)? {
                    self.stood(row, inst, sink);
                }
                return Ok(reading.answered(None));
            }
            _ => {}
        }
        let (rows, next) = list(body, &reading.what, &reading.cursors)?;
        let rows = rows
            .iter()
            .map(|row| row.as_object().ok_or(malformed("a row")));
        match reading.what {
            What::Open => {
                let open = self.open_rows(rows, scope, specs)?;
                self.book.list_answered(reading.list, &open);
                if is_look {
                    // A look is asked [`LAG`] after the streams were up, so what it shows open was open
                    // then, and its end since would have been heard.
                    for (inst, row) in open {
                        if self.book.is_news(&row) {
                            self.tell(row, inst, true, sink);
                        }
                    }
                } else {
                    reading.open = open;
                }
            }
            What::Positions => reading.positions = self.position_rows(rows, specs)?,
            What::Orders => {
                let rows = rows.map(|row| self.order_row(row?, false, scope, specs));
                let rows: Vec<_> = rows
                    .filter_map(Result::transpose)
                    .collect::<Result<_, _>>()?;
                // A history lags, so that it shows an order open settles nothing.
                let ended = |(_, row): &(InstrumentId, Row)| row.state != VenueOrderState::Open;
                let rows = rows.into_iter().filter(ended);
                if is_look {
                    rows.for_each(|(inst, row)| self.stood(row, inst, sink));
                } else {
                    reading.orders.extend(rows);
                }
            }
            _ => {
                let mut fills = Vec::new();
                for row in rows {
                    let row = row?;
                    self.names(row, scope);
                    match specs.by_symbol(text(row, "instrument")?) {
                        Some(spec) => {
                            let ours = |vid: &_| self.book.is_ours(vid);
                            fills.push(fill(row, spec, scope, ours, true)?);
                        }
                        None => self.elsewhere_is("a trade"),
                    }
                }
                if is_look {
                    fills.into_iter().for_each(|fill| self.trade(fill, sink));
                } else {
                    let new = |fill: &Fill| !self.book.knows(fill);
                    reading.fills.extend(fills.into_iter().filter(new));
                }
            }
        }
        Ok(reading.answered(next))
    }

    /// Tells how an order followed stands by a read, unless it was told to have ended.
    fn stood(&mut self, row: Row, inst: InstrumentId, sink: &mut dyn ExecSink) {
        let followed = self.book.find(row.cid, row.vid.as_ref());
        if followed.is_some_and(|rec| !rec.has_ended()) {
            let cid = ours(row.cid);
            self.tell(row, inst, true, sink);
            if let Some(cid) = cid {
                self.orders.heard(cid);
            }
        }
    }

    /// The order `row` states: none when its state decides nothing, or, unless it is an open one, when
    /// it is of an order not followed here.
    fn order_row(
        &mut self,
        row: &Obj,
        open: bool,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
    ) -> Result<Option<(InstrumentId, Row)>, DecodeError> {
        self.orders.told_of(row, scope, false);
        if !open {
            let (cid, _) = match object(row, "metadata") {
                Ok(metadata) => owner(metadata, scope),
                Err(_) => (None, None),
            };
            if self
                .book
                .find(cid, venue_id(row, scope)?.as_ref())
                .is_none()
            {
                return Ok(None);
            }
        }
        let spec = specs.by_symbol(instrument(row)?);
        let spec = spec.ok_or(malformed("an order on a market the spec table lacks"))?;
        Ok(read_order(row, spec, scope)?.map(|row| (spec.id, row)))
    }

    /// The rows of the open orders, each of which must have GRVT's id and no other's. One still
    /// `PENDING` rests nowhere yet, so it is left out: its next event tells it.
    fn open_rows<'a>(
        &mut self,
        rows: impl Iterator<Item = Result<&'a Obj, DecodeError>>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
    ) -> Result<Vec<(InstrumentId, Row)>, DecodeError> {
        let mut open: Vec<(InstrumentId, Row)> = Vec::new();
        for row in rows {
            let Some((inst, row)) = self.order_row(row?, true, scope, specs)? else {
                continue;
            };
            if row.vid.is_none() || open.iter().any(|(_, other)| other.vid == row.vid) {
                return Err(malformed("order_id"));
            }
            open.push((inst, row));
        }
        Ok(open)
    }

    /// The positions, one for each market.
    fn position_rows<'a>(
        &mut self,
        rows: impl Iterator<Item = Result<&'a Obj, DecodeError>>,
        specs: &SpecTable,
    ) -> Result<Vec<(InstrumentId, Held)>, DecodeError> {
        let mut positions: Vec<(InstrumentId, Held)> = Vec::new();
        for row in rows {
            let row = row?;
            let Some(spec) = specs.by_symbol(text(row, "instrument")?) else {
                self.elsewhere_is("a position");
                continue;
            };
            if positions.iter().any(|(inst, _)| *inst == spec.id) {
                return Err(malformed("a second position on one market"));
            }
            positions.push((spec.id, position(row, spec)?));
        }
        Ok(positions)
    }

    /// Tells a snapshot's rows. An order that ended lately is left out: a list may be from before.
    fn snapshot(
        &mut self,
        watermark: WallNs,
        open: Vec<(InstrumentId, Row)>,
        positions: Vec<(InstrumentId, Held)>,
        sink: &mut dyn ExecSink,
    ) {
        let mut sink = self.watched(sink, false);
        sink.push(VenueMeta::NONE, ExecEvent::ResyncBegin { watermark });
        for (inst, row) in open {
            let vid = row.vid.clone().filter(|vid| !sink.book.is_gone(vid));
            if let Some(vid) = vid.filter(|_| row.state == VenueOrderState::Open) {
                let (cid, created, meta) = (row.cid, row.created, row.meta);
                let listed = row.listed(inst, vid.clone());
                sink.push(meta, ExecEvent::ResyncOrder(listed));
                sink.book.received(cid, Some(&vid), created);
            }
        }
        for (inst, held) in positions {
            let row = ExecEvent::ResyncPosition {
                inst,
                qty: held.qty,
                avg_entry: held.entry,
            };
            sink.push(VenueMeta::NONE, row);
        }
    }

    /// Every read of `reading` was answered: tells what a resync's gave, and acts on its having been
    /// whole.
    fn finish(&mut self, reading: Reading, sink: &mut dyn ExecSink) {
        let told_to = reading.heard.filter(|_| reading.fills_too).map(before);
        match reading.kind {
            Kind::Resync => {
                self.snapshot(reading.started, reading.open, reading.positions, sink);
                for fill in reading.fills {
                    self.trade(fill, sink);
                }
                sink.push(VenueMeta::NONE, ExecEvent::ResyncEnd);
                for (inst, row) in reading.orders {
                    self.stood(row, inst, sink);
                }
            }
            Kind::Look if reading.lists => {
                self.end_never_received(&reading, sink);
                self.settled = true;
            }
            Kind::Look => {}
        }
        // Each trade it held was told by now.
        if let Some(told_to) = told_to {
            self.since = self.since.max(told_to);
            self.book.forget_trades(self.since);
        }
    }

    /// Ends each order GRVT never received, of those a look found nothing under, on decision 0198's terms.
    /// Every read of `look` was asked after it started and answered, so the rest of them is here:
    ///
    /// - the order was due when the look started. One that fell due while it was under way waits for the
    ///   next;
    /// - both histories were read whole, from at least 10 s before the order was sent;
    /// - nothing named the order: [`GrvtOrders::end_never_received`] refuses one that was;
    /// - this machine's clock is no more than 10 s ahead of a time GRVT stated for this look. With no such
    ///   time nothing is ended.
    fn end_never_received(&mut self, look: &Reading, sink: &mut dyn ExecSink) {
        for order in self.orders.expired(look.started) {
            if !look.found_nothing_of(&order) {
                continue;
            }
            if !look.clock_is_good {
                log::warn!(
                    "an order GRVT shows no trace of is not ended: this machine's clock is not known \
                     to be within 10 s of GRVT's (decision 0198)"
                );
                return;
            }
            self.book.unanswerable(order.cid);
            let mut sink = Watched {
                book: &mut self.book,
                sink: &mut *sink,
                settles: true,
            };
            self.orders
                .end_never_received(order.cid, look.started, &mut sink);
        }
    }

    /// The latest time a stream gave, for a reading that starts at `now`. One later than `now` is taken
    /// for `now`, for good: a single wild time would otherwise put `since` past every trade to come.
    fn heard_by(&mut self, now: WallNs) -> Option<ExchNs> {
        self.newest = self.newest.min(Some(ExchNs(now.0)));
        self.newest
    }

    /// Starts a look, if there is anything to look for.
    fn look(&mut self, ctx: &EncodeCtx) {
        let mut from = self.since;
        let mut lists = !self.settled;
        let sweep = self.conn.swept >= SWEEP;
        let mut clock = false;
        // Each to be read by itself, the one waiting longest first.
        let mut one_by_one = Vec::new();
        let mut owing = Vec::new();
        let expired = self.orders.expired(ctx.wall);
        for rec in self.book.iter().filter(|rec| self.book.due(rec)) {
            let expired = expired.iter().find(|order| Some(order.cid) == rec.cid);
            let owes = self.book.owes(rec);
            if owes || expired.is_some() {
                lists = true;
                from = rec.began().map_or(from, |at| from.min(before(at)));
            }
            if !rec.doubted() && !self.untold(rec) && expired.is_none() {
                owing.extend(owes.then(|| rec.clone()));
                continue;
            }
            clock |= expired.is_some_and(|order| !order.named);
            one_by_one.push(rec.clone());
        }
        one_by_one.sort_by_key(Rec::waiting_since);
        one_by_one.truncate(ONE_BY_ONE);
        // The open orders before the orders one by one, since each they show is not read again. The
        // histories last: they are never left out, as another read is on a timer, which can tell nothing,
        // so the look always ends on an answer.
        let mut plan = VecDeque::new();
        if clock {
            plan.push_back(What::Clock);
        }
        if lists || sweep {
            plan.push_back(What::Open);
        }
        plan.extend(one_by_one.iter().filter_map(Rec::target).map(What::One));
        if lists {
            plan.push_back(What::Orders);
        }
        if lists || sweep {
            plan.push_back(What::Fills);
            // One given up is made again no sooner than one that was whole, so that a history GRVT
            // refuses keeps no other look waiting for long.
            self.conn.swept = 0;
        }
        for rec in one_by_one.iter().chain(&owing) {
            self.book.looked_for(rec.cid, rec.vid.as_ref());
        }
        if let Some(first) = plan.pop_front() {
            let heard = self.heard_by(ctx.wall);
            let look = Reading::new(Kind::Look, ctx.wall, from, heard, first, plan);
            self.conn.reading = Some(look);
        }
    }

    /// Asks an on-demand resync: both lists in this one call, neither again. It replaces one not
    /// answered, whose answers then name ids nothing waits for.
    fn resync_again(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        let ids = OnDemand::LISTS.map(|what| self.ask_list(&what, fx));
        self.conn.on_demand = Some(OnDemand {
            watermark: ctx.wall,
            ids,
            list: self.book.list_asked(),
            open: None,
            positions: None,
        });
    }

    /// Asks a list of an on-demand resync: its id.
    fn ask_list(&mut self, what: &What, fx: &mut Effects) -> u32 {
        let id = self.next_id();
        let frame = self.orders.read(what.method(), "", None, id);
        self.send(frame, what.charge(), fx);
        id
    }

    /// A list of `resync` was refused for its rate, so it is asked again once the request timeout is
    /// over, as one of the epoch's own is.
    fn ask_later(&mut self, mut resync: OnDemand, at: usize, fx: &mut Effects) {
        let id = self.next_id();
        resync.ids[at] = id;
        self.conn.on_demand = Some(resync);
        fx.push(Effect::Timer {
            tag: TimerTag(id.into()),
            after: self.orders.rpc_timeout,
        });
    }

    /// Asks the list at `at` of the on-demand resync again, and goes on doing so until it is answered: the
    /// buckets may have no room for it yet, and no one says so.
    fn ask_again(&mut self, at: usize, fx: &mut Effects) {
        let what = &OnDemand::LISTS[at];
        let id = self.ask_list(what, fx);
        let list = (*what == What::Open).then(|| self.book.list_asked());
        if let Some(resync) = &mut self.conn.on_demand {
            resync.ids[at] = id;
            resync.list = list.unwrap_or(resync.list);
            fx.push(Effect::Timer {
                tag: TimerTag(id.into()),
                after: self.orders.rpc_timeout,
            });
        }
    }

    /// The answer to `what`, one list of the on-demand resync.
    fn on_demand(
        &mut self,
        mut resync: OnDemand,
        what: What,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let (rows, _) = list(body, &what, &[])?;
        let rows = rows
            .iter()
            .map(|row| row.as_object().ok_or(malformed("a row")));
        if what == What::Open {
            let open = self.open_rows(rows, scope, specs)?;
            self.book.list_answered(resync.list, &open);
            resync.open = Some(open);
        } else {
            resync.positions = Some(self.position_rows(rows, specs)?);
        }
        match resync {
            OnDemand {
                watermark,
                open: Some(open),
                positions: Some(positions),
                ..
            } => {
                self.snapshot(watermark, open, positions, sink);
                sink.push(VenueMeta::NONE, ExecEvent::ResyncEnd);
            }
            _ => self.conn.on_demand = Some(resync),
        }
        Ok(())
    }

    /// Reads a frame that is not a stream's.
    fn on_answer(
        &mut self,
        frame: &str,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let error = body.get("error").and_then(Value::as_object);
        let failure = error.map(Failure::read);
        let id = body.get("id").and_then(Value::as_u64);
        let own = id
            .and_then(|id| u32::try_from(id).ok())
            .filter(|id| OWN_IDS.contains(id));
        // A refusal by region counts whichever request it answers.
        if own.is_none() || failure.is_some() {
            let mut sink = Watched {
                book: &mut self.book,
                sink: &mut *sink,
                settles: true,
            };
            let held = self.orders.on_answer(frame, scope, specs, &mut sink, fx);
            if failure.is_some_and(|failure| failure.code == Some(NOT_SIGNED_IN)) {
                self.reconnect("GRVT says the connection is not logged in", fx);
                return Ok(());
            }
            // One with an id answers a request that timed out.
            if own.is_none() && (held || id.is_some()) {
                return Ok(());
            }
        }
        let Some(id) = own else {
            return self.on_other(body);
        };
        if let Some(at) = self.conn.subs.iter().position(|sub| sub.id == id) {
            return self.on_subscribed(at, body, fx);
        }
        let asked = |reading: &Reading| reading.asked == Some(id);
        if let Some(reading) = self.conn.reading.take_if(|reading| asked(reading)) {
            return self.on_read(reading, body, scope, specs, sink, fx);
        }
        let on_demand = self.conn.on_demand.as_ref();
        if let Some(at) = on_demand.and_then(|resync| resync.at(id))
            && let Some(resync) = self.conn.on_demand.take()
        {
            let what = OnDemand::LISTS[at].clone();
            match refused(body, what.charge(), fx) {
                None => return self.on_demand(resync, what, body, scope, specs, sink),
                Some(Refused::ForItsRate) => self.ask_later(resync, at, fx),
                // The resync is left unanswered, and the session ends the epoch at its deadline.
                Some(Refused::Otherwise) => {}
            }
        }
        // The late answer of a read made again or replaced.
        Ok(())
    }

    /// A frame of a kind not read here is passed over, unless it may tell of the account's orders,
    /// trades or positions (decision 0186).
    fn on_other(&mut self, body: &Obj) -> Result<(), DecodeError> {
        if names_state(body) {
            return Err(malformed("a frame of a kind not known"));
        }
        note_others("a frame of a kind not read", body, &FRAME);
        self.unknown_frames += 1;
        Ok(())
    }
}

impl ExecCodec for GrvtExec {
    fn nonces_for(&self, _call: CtxCall) -> u16 {
        0
    }

    fn on_open(&mut self, _stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.orders.on_new_connection();
        self.book.reconnected();
        if self.since == ExchNs(0) {
            self.since = before(ExchNs(ctx.wall.0));
        }
        self.settled = false;
        self.conn = Conn::default();
        for (at, stream) in STREAMS.into_iter().enumerate() {
            let id = self.next_id();
            self.conn.subs[at].id = id;
            let frame = self.orders.subscription(stream, id);
            self.send(frame, RateCharge::one(OpKind::Subscribe, None), fx);
        }
        fx.push(Effect::Timer {
            tag: OPENING,
            after: self.orders.rpc_timeout,
        });
    }

    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        let receipt = self.orders.encode(cmd, rpc, specs, ctx, t, fx)?;
        if let VenueCommand::Place(order) = cmd {
            self.book.placed(order.cid, rpc, ctx.wall);
        }
        Ok(receipt)
    }

    /// A frame of a private stream that cannot be read ends the epoch, since what it told is lost.
    fn on_frame(
        &mut self,
        _stream: StreamId,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        if self.conn.over {
            return Ok(());
        }
        let RawFrame::Text(frame) = f else {
            return Err(malformed("a binary frame"));
        };
        let body: Obj = serde_json::from_str(frame).map_err(|_| malformed("a frame"))?;
        let subs = self.conn.subs.iter();
        let id = body.get("id").and_then(Value::as_u64);
        let subscribing = subs.clone().any(|sub| Some(u64::from(sub.id)) == id);
        let read = if body.contains_key("feed") {
            let named = body.get("stream").and_then(Value::as_str);
            match STREAMS.iter().position(|stream| Some(*stream) == named) {
                Some(at) => self.on_feed(at, &body, scope, specs, sink, fx),
                None => return self.on_other(&body),
            }
        } else {
            let read = self.on_answer(frame, &body, scope, specs, sink, fx);
            if !subscribing {
                return read;
            }
            read
        };
        match read {
            Ok(()) => self.come_up(sink, fx),
            Err(_) => self.reconnect("a private stream's frame could not be read", fx),
        }
        read
    }

    /// The codec asks for no HTTP request.
    fn on_http(
        &mut self,
        _tag: HttpTag,
        _resp: Result<HttpResponse<'_>, HttpFailure>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        _sink: &mut dyn ExecSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        Ok(())
    }

    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        match tag {
            OPENING => {
                if !self.conn.live {
                    self.reconnect("the private streams did not come up in time", fx);
                }
            }
            TICK => {
                let reads = self.conn.reading.is_some();
                self.book.ticked(reads || self.conn.on_demand.is_some());
                self.conn.paced = 0;
                self.conn.swept += 1;
                if !reads && self.conn.resynced {
                    self.look(ctx);
                }
                self.ask(fx);
                fx.push(Effect::Timer {
                    tag: TICK,
                    after: LAG,
                });
            }
            TimerTag(id) => {
                let on_demand = self.conn.on_demand.as_ref().zip(u32::try_from(id).ok());
                if let Some(at) = on_demand.and_then(|(resync, id)| resync.waits_at(id)) {
                    return self.ask_again(at, fx);
                }
                let asked = |reading: &mut Reading| reading.asked.map(u64::from) == Some(id);
                let Some(mut reading) = self.conn.reading.take_if(asked) else {
                    return;
                };
                let goes_on = match reading.stated.take() {
                    // Stated before now, so this clock is ahead by no more than the difference.
                    Some(at) => {
                        let ahead = ctx.wall.0.saturating_sub(at.0);
                        reading.clock_is_good = ahead <= LAG.as_nanos() as i64;
                        reading.answered(None)
                    }
                    None => reading.again(),
                };
                if goes_on {
                    self.conn.reading = Some(reading);
                    self.ask(fx);
                }
            }
        }
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        let mut sink = Watched {
            book: &mut self.book,
            sink,
            settles: false,
        };
        self.orders.on_rpc_timeout(rpc, &mut sink);
    }

    /// The epoch's own, one read at a time with both histories; and after it each one asked for.
    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        if self.conn.resynced {
            return self.resync_again(ctx, fx);
        }
        self.conn.resynced = true;
        let rest = [What::Positions, What::Orders, What::Fills].into();
        let (since, heard) = (self.since, self.heard_by(ctx.wall));
        let resync = Reading::new(Kind::Resync, ctx.wall, since, heard, What::Open, rest);
        self.conn.reading = Some(resync);
        self.ask(fx);
    }

    /// Of a binary frame everything: GRVT sends none, so nothing says what one would hold.
    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        match input {
            Inbound::Frame(RawFrame::Text(frame)) => redact::spans(frame, &self.orders),
            Inbound::Frame(RawFrame::Binary(frame)) => redact::whole(frame.len()),
            Inbound::Http(..) => InboundSpans::NONE,
        }
    }

    fn login(&self, _stream: StreamId, _ctx: &EncodeCtx) -> Result<LoginPlan, PlanError> {
        self.login.plan()
    }
}

/// Why GRVT refused a request.
enum Refused {
    ForItsRate,
    Otherwise,
}

/// Whether `body` refuses the request it answers. One for its rate holds the budget `charge` spent.
fn refused(body: &Obj, charge: RateCharge, fx: &mut Effects) -> Option<Refused> {
    let error = body.get("error").filter(|error| !error.is_null())?;
    let failure = error.as_object().map(Failure::read);
    if !failure.is_some_and(|failure| failure.limited()) {
        return Some(Refused::Otherwise);
    }
    fx.push(hold(charge));
    Some(Refused::ForItsRate)
}

/// How far back a history is read for what is no earlier than `at`.
fn before(at: ExchNs) -> ExchNs {
    ExchNs(at.0.saturating_sub(OVERLAP_NS))
}
