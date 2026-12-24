//! [`MonacoExec`], Monaco's order-entry codec: the sign-in, the private stream, the orders sent
//! over HTTP and the resync, together (decision 0190).
//!
//! # The connection
//!
//! It opens, signs in where no session is held ([`SignInCycle`]), authenticates the socket with
//! the session, and subscribes `orders`, `positions` and `account`. It is reported authenticated
//! once each has its snapshot, or Monaco says it cannot read one. From then the session gives it
//! commands and asks the resync.
//!
//! An epoch lives on one session: when Monaco refuses the session, or a sign-in replaces it, the
//! codec asks for a reconnect. A sign-in that will not pass by itself does the same, since the
//! next opening starts a new one.
//!
//! # Fills, each once
//!
//! A fill event of one trade is that trade, reported live. One of several gives only the first's
//! id and price with the sums, so it states the order alone, and the trades are read by the
//! order's id. So is any trade an order states filled and no event gave ([`Book`]). Each is
//! reported as a replayed fill at the time Monaco matched it.
//!
//! # What is read, and when
//!
//! The first resync of an epoch reads the open orders, the open positions and the trade history
//! back to the last known fill. One asked later reads the orders and positions alone.
//!
//! A read may lag by [`caps::LAG`](super::caps::LAG), so what the first says may be from before the
//! stream was live, and nothing on the stream would ever correct it. That long after it ended the
//! same three lists are read once more, a second look that reports no resync: only what it adds.
//!
//! Reads of the codec's own go one at a time, from a timer:
//!
//! - the trades of an order that owes some;
//! - an order held open that a snapshot leaves out, or whose cancel was refused: it may have ended
//!   while the stream was down, and Monaco replays nothing. It is read until its row says that it
//!   ended, or that it still rests in a read made the snapshot's lag bound after the first;
//! - an order not held that the second look, a read by its id or the consumer's query finds open: it
//!   ended here, or was never heard of;
//! - the order of a trade that names one not held, for whose it is.
//!
//! What a read does not settle is read again after [`KEY_RECHECK_WAIT`].

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use fbc_core::{
    AssetSym, CidMatch, ConfigError, ConnState, CtxCall, DecodeError, DecodeScope, Effect, Effects,
    EncodeCtx, EncodeReceipt, ExchNs, ExecCodec, ExecEvent, ExecSink, HttpFailure, HttpMethod,
    HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId, Lots, Money, MonoNs, NotSentReason,
    OpKind, PathStamps, PxExact, RateCharge, RawFrame, Reject, RejectKind, RpcId, Secrets,
    SignedLots, SpecTable, StreamId, SubmitOutcome, TimerTag, TrafficClass, VenueCommand,
    VenueConfig, VenueMeta, VenueOrderSnapshot, VenueOrderState, WallNs, WireSlice,
};
use serde_json::Value;

use super::account::{self, Held, Names, Origin, Row};
use super::book::{Book, Stated};
use super::order::{self, optional};
use super::reply::{hold, retry_after};
use super::{Asked, MonacoOrders};
use crate::auth::{SessionNumber, SignInCycle, Step, Then, redact_handshake};
use crate::config::{KEY_EXEC_MODE, KEY_RECHECK_WAIT, KEY_REST_TIMEOUT, millis, order_entry};
use crate::md::json::{Obj, array, malformed, object, rfc3339, text};
use crate::md::{PING, PING_EVERY};
use crate::unread::{note_others, whole_list};

/// The private channels, each subscribed bare: every market's.
const CHANNELS: [&str; 3] = ["orders", "positions", "account"];

/// The most rows a list gives at once, and what each list is asked for.
const PAGE: usize = 1_000;

/// How far before the last known fill the history is read again: a trade may be written to it
/// after a later one. No page bounds that; a minute is far past the lag its runbook speaks of.
const OVERLAP: i64 = 60_000_000_000;

const PING_TIMER: TimerTag = TimerTag(1);
/// Something is to be read now.
const NOW_TIMER: TimerTag = TimerTag(2);
/// What was not settled is to be read again.
const LATER_TIMER: TimerTag = TimerTag(3);
/// The second look is due.
const LOOK_TIMER: TimerTag = TimerTag(4);
/// Added to a counter: a connection's deadlines.
const DEADLINES: u64 = 1 << 32;

/// Where the connection stands.
#[derive(Clone, Eq, PartialEq, Debug)]
enum Phase {
    /// No session yet.
    SigningIn,
    Authenticating,
    /// These channels have no snapshot yet.
    Subscribing(BTreeSet<&'static str>),
    Live,
}

#[derive(Debug)]
struct Conn {
    stream: StreamId,
    phase: Phase,
    /// The session it authenticated with.
    session: Option<SessionNumber>,
    /// The timer that ends a handshake Monaco does not answer.
    deadline: Option<TimerTag>,
    /// How far back its first resync read the history, once that has ended.
    resynced: Option<ExchNs>,
    /// How long until its second look, where the timer for it is still to be set.
    look: Option<Duration>,
    /// The number of its second look, once that has ended.
    looked: Option<u64>,
    /// It has had its open positions, from the stream or a resync: until then what is held of them
    /// is from before it, and none is reported.
    positioned: bool,
    /// The margin accounts whose health was stated on it.
    accounts: BTreeMap<String, Health>,
}

/// A margin account's health, and when Monaco sampled it: nothing for a snapshot's, which any live
/// frame supersedes.
#[derive(Copy, Clone, Debug)]
struct Health {
    equity: i128,
    free: i128,
    sampled: Option<(ExchNs, u64)>,
}

/// A read of the codec's own.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
enum Want {
    /// The order's row, by its id.
    Order(String),
    /// The order's trades.
    Trades(String),
}

/// The one in flight.
#[derive(Debug)]
struct Reading {
    tag: HttpTag,
    want: Want,
    at: MonoNs,
    /// The pages of trades read so far.
    pages: Pages,
}

/// Pages of the trade history, newest first.
#[derive(Debug, Default)]
struct Pages {
    rows: Vec<Row>,
    /// The page to ask next, by the token the last one gave.
    next: Option<String>,
    /// The newest trade listed, on any market.
    newest: Option<ExchNs>,
}

/// Which reading of the lists one is.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Kind {
    /// The epoch's own resync.
    Epoch,
    /// One asked later.
    OnDemand,
    /// The second look, which nobody asked.
    Look,
}

/// A reading of the lists asked and not ended.
#[derive(Debug)]
struct Resync {
    kind: Kind,
    ask: u64,
    watermark: WallNs,
    orders: Part<Vec<Listed>>,
    positions: Part<Vec<(String, Held)>>,
    /// The history back to `since`; an on-demand one reads none.
    history: Option<History>,
}

/// An order as the snapshot lists it.
type Listed = (VenueMeta, VenueOrderSnapshot, Origin);

/// A read, and what it gave once it did.
#[derive(Debug)]
struct Part<T> {
    tag: HttpTag,
    read: Option<T>,
}

#[derive(Debug)]
struct History {
    /// The page in flight.
    tag: Option<HttpTag>,
    since: ExchNs,
    pages: Pages,
}

impl Resync {
    /// Whether `tag` is a read of it.
    fn asked(&self, tag: HttpTag) -> bool {
        let paged = self.history.as_ref().and_then(|h| h.tag);
        tag == self.orders.tag || tag == self.positions.tag || paged == Some(tag)
    }
}

impl History {
    fn done(&self) -> bool {
        self.tag.is_none() && self.pages.next.is_none()
    }
}

/// Why a read gave no body.
enum Unread {
    /// Its row is not there, which proves nothing: it may not be readable yet.
    Missing,
    /// Monaco refused the session.
    Session,
    Failed,
}

/// Monaco's order-entry codec, for one account.
#[derive(Debug)]
pub struct MonacoExec {
    timeout: Duration,
    recheck: Duration,
    cycle: SignInCycle,
    orders: MonacoOrders,
    conn: Option<Conn>,
    /// Counts the tags of its requests and deadlines, so none is given twice.
    tags: u64,
    /// The last known fill: the newest trade of the last history read, at first the first opening.
    known: Option<ExchNs>,
    resync: Option<Resync>,
    /// The second look, apart from the resync, whose reads the session may never write: then no
    /// answer to them comes, and nothing else may wait for one (decision 0171 item 2).
    look: Option<Resync>,
    book: Book,
    /// Each position stated, by Monaco's id.
    positions: BTreeMap<String, Held>,
    reading: Option<Reading>,
    /// To be read now, in order.
    queue: VecDeque<Want>,
    /// An order's trades past a full page, and what was read so far.
    more: Option<(Want, Pages)>,
    /// To be read again at the next [`LATER_TIMER`].
    later: BTreeSet<Want>,
    /// Whether each timer is set.
    now_set: bool,
    later_set: bool,
    unknown_frames: u64,
}

/// What an epoch ends for.
struct End {
    why: &'static str,
    /// Monaco's own refusal, if it gave one.
    refusal: Option<Reject>,
}

impl From<&'static str> for End {
    fn from(why: &'static str) -> End {
        End { why, refusal: None }
    }
}

const SESSION_OVER: &str = "the Monaco session ended";

impl MonacoExec {
    /// For the account `creds` and `cfg` name, with nothing opened. Refused naming the key that is
    /// missing or cannot work, never a value: the mode's where it does not turn order entry on,
    /// and an origin's that is neither the mode's nor a loopback host (decisions 0190, 0193).
    pub fn new(cfg: &VenueConfig, creds: Secrets) -> Result<MonacoExec, ConfigError> {
        if !order_entry(cfg)? {
            return Err(ConfigError::Missing(KEY_EXEC_MODE));
        }
        Ok(MonacoExec {
            timeout: millis(cfg, KEY_REST_TIMEOUT)?,
            recheck: millis(cfg, KEY_RECHECK_WAIT)?,
            orders: MonacoOrders::new(cfg)?,
            cycle: SignInCycle::new(cfg, creds)?,
            conn: None,
            tags: 0,
            known: None,
            resync: None,
            look: None,
            book: Book::default(),
            positions: BTreeMap::new(),
            reading: None,
            queue: VecDeque::new(),
            more: None,
            later: BTreeSet::new(),
            now_set: false,
            later_set: false,
            unknown_frames: 0,
        })
    }

    /// Frames of a kind this codec does not read, passed over (decision 0186).
    pub fn unknown_frames(&self) -> u64 {
        self.unknown_frames
    }

    /// A number no request or deadline had before, below the bits the order requests' and the
    /// sign-in's tags have.
    fn count(&mut self) -> u64 {
        self.tags += 1;
        self.tags
    }

    fn live(&self) -> bool {
        matches!(&self.conn, Some(conn) if conn.phase == Phase::Live)
    }

    // The connection.

    /// Asks for the connection again.
    fn drop_conn(&mut self, reason: &'static str, fx: &mut Effects) {
        if let Some(Conn { stream, .. }) = self.conn.take() {
            fx.push(Effect::Reconnect { stream, reason });
        }
    }

    /// As [`drop_conn`](Self::drop_conn), reporting it closed, after the refusal it ends on.
    fn close(&mut self, end: End, sink: &mut dyn ExecSink, fx: &mut Effects) {
        let Some(Conn { stream, .. }) = self.conn else {
            return;
        };
        if let Some(refusal) = end.refusal {
            sink.push(VenueMeta::NONE, ExecEvent::UncorrelatedError(refusal));
        }
        let state = ConnState::Closed;
        sink.push(VenueMeta::NONE, ExecEvent::Conn { stream, state });
        self.drop_conn(end.why, fx);
    }

    fn send(&self, stream: StreamId, frame: WireSlice, op: OpKind, fx: &mut Effects) {
        fx.push(Effect::Send {
            stream,
            frame,
            rpc: None,
            class: TrafficClass::Safety,
            charge: RateCharge::one(op, None),
        });
    }

    /// Gives Monaco the REST timeout to answer the step of the handshake just sent.
    fn set_deadline(&mut self, fx: &mut Effects) {
        let tag = TimerTag(DEADLINES + self.count());
        if let Some(conn) = &mut self.conn {
            conn.deadline = Some(tag);
        }
        let after = self.timeout;
        fx.push(Effect::Timer { tag, after });
    }

    /// Authenticates the socket, once there is a session to do it with.
    fn authenticate(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        let (Some(conn), Some(session)) = (&mut self.conn, self.cycle.session(ctx.wall)) else {
            return;
        };
        if conn.phase != Phase::SigningIn {
            return;
        }
        conn.phase = Phase::Authenticating;
        conn.session = Some(session.number());
        let (stream, frame) = (conn.stream, session.authenticate(ctx));
        self.send(stream, frame, OpKind::Control, fx);
        self.set_deadline(fx);
    }

    fn subscribe(&mut self, fx: &mut Effects) {
        let Some(conn) = &mut self.conn else {
            return;
        };
        conn.phase = Phase::Subscribing(CHANNELS.into());
        let stream = conn.stream;
        let channels = CHANNELS.map(|c| format!("\"{c}\"")).join(",");
        let frame = format!(r#"{{"type":"Subscribe","channels":[{channels}]}}"#);
        let frame = WireSlice::plain(frame.into_bytes());
        self.send(stream, frame, OpKind::Subscribe, fx);
        self.set_deadline(fx);
    }

    /// `channel` has its snapshot, or will have none. The last of them makes the connection live.
    fn baselined(&mut self, channel: &str, sink: &mut dyn ExecSink) {
        let Some(conn) = &mut self.conn else {
            return;
        };
        let Phase::Subscribing(waiting) = &mut conn.phase else {
            return;
        };
        waiting.remove(channel);
        if waiting.is_empty() {
            conn.phase = Phase::Live;
            conn.deadline = None;
            let (stream, state) = (conn.stream, ConnState::Authenticated);
            sink.push(VenueMeta::NONE, ExecEvent::Conn { stream, state });
        }
    }

    /// Why the epoch ends after the sign-in did `step`, if it does.
    fn after(&self, step: Step) -> Option<&'static str> {
        let conn = self.conn.as_ref()?;
        if conn.phase == Phase::SigningIn {
            return matches!(step, Step::Failed(failure) if failure.then == Then::Stopped)
                .then_some("Monaco's sign-in failed and will not pass by itself");
        }
        // Expired or not: this asks which session is held.
        let held = self.cycle.session(WallNs(i64::MIN)).map(|s| s.number());
        (held != conn.session).then_some(SESSION_OVER)
    }

    /// Monaco refused the session this epoch lives on.
    fn session_refused(&mut self, fx: &mut Effects) {
        if let Some(number) = self.conn.as_ref().and_then(|conn| conn.session) {
            let _ = self.cycle.session_refused(number, fx);
        }
    }

    // Reads.

    /// Asks `GET path` signed, under a new tag; `None` with no session to sign it.
    fn get(&mut self, path: &str, ctx: &EncodeCtx, fx: &mut Effects) -> Option<HttpTag> {
        let tag = HttpTag(self.count());
        let session = self.cycle.session(ctx.wall)?;
        let body = WireSlice::plain(Vec::new());
        fx.push(Effect::Http {
            tag,
            req: session.request(ctx, HttpMethod::Get, path, body),
            rpc: None,
            timeout: self.timeout,
            class: TrafficClass::Safety,
            charge: READ,
        });
        Some(tag)
    }

    fn want(&mut self, want: Want) {
        let reading = self.reading.as_ref().is_some_and(|r| r.want == want);
        let more = self.more.as_ref().is_some_and(|(w, _)| *w == want);
        if !reading && !more && !self.queue.contains(&want) {
            self.later.remove(&want);
            self.queue.push_back(want);
        }
    }

    /// Asks for `vid`'s trades if it owes any.
    fn want_owed(&mut self, vid: &str) {
        let want = Want::Trades(vid.to_owned());
        if self.book.owes(vid) && !self.later.contains(&want) {
            self.want(want);
        }
    }

    /// Whether the history has a page to ask.
    fn page_due(&self) -> bool {
        let histories = [&self.resync, &self.look].map(|r| r.as_ref()?.history.as_ref());
        let due = |h: &History| h.tag.is_none() && h.pages.next.is_some();
        histories.into_iter().flatten().any(due)
    }

    /// Where a reading of `kind` is held.
    fn lists(&mut self, kind: Kind) -> &mut Option<Resync> {
        match kind {
            Kind::Look => &mut self.look,
            Kind::Epoch | Kind::OnDemand => &mut self.resync,
        }
    }

    /// Ends each call: lets go of what is settled, and sets the timers for what is not.
    fn settle(&mut self, fx: &mut Effects) {
        let orders = &self.orders;
        self.book.release(|cid| orders.awaits_place(cid));
        if !self.live() {
            return;
        }
        let any = self.more.is_some() || !self.queue.is_empty();
        let due = self.reading.is_none() && any;
        if !self.now_set && (due || self.page_due()) {
            self.now_set = true;
            let (tag, after) = (NOW_TIMER, Duration::ZERO);
            fx.push(Effect::Timer { tag, after });
        }
        if !self.later_set && !self.later.is_empty() {
            self.later_set = true;
            let (tag, after) = (LATER_TIMER, self.recheck);
            fx.push(Effect::Timer { tag, after });
        }
        if let Some(after) = self.conn.as_mut().and_then(|conn| conn.look.take()) {
            let tag = LOOK_TIMER;
            fx.push(Effect::Timer { tag, after });
        }
    }

    /// The second look is to be made `after` this.
    fn look_after(&mut self, after: Duration) {
        if let Some(conn) = &mut self.conn {
            conn.look = Some(after);
        }
    }

    /// Asks what is due: the history's next page, or else the first read in the queue.
    fn read_next(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        if !self.live() {
            return;
        }
        for kind in [Kind::Epoch, Kind::Look] {
            let history = self.lists(kind).as_mut().and_then(|r| r.history.as_mut());
            if let Some(history) = history
                && history.tag.is_none()
                && let Some(token) = history.pages.next.take()
            {
                let tag = self.get(&history_path(None, &token), ctx, fx);
                if let Some(resync) = self.lists(kind)
                    && let Some(history) = &mut resync.history
                {
                    history.tag = tag;
                }
                if tag.is_none() {
                    self.drop_conn(SESSION_OVER, fx);
                }
                return;
            }
        }
        if self.reading.is_some() {
            return;
        }
        if let Some((want, mut pages)) = self.more.take() {
            let token = pages.next.take().unwrap_or_default();
            self.read(want, pages, &token, ctx, fx);
            return;
        }
        while let Some(want) = self.queue.pop_front() {
            // What it owed may have come another way since.
            let settled = matches!(&want, Want::Trades(vid) if !self.book.owes(vid));
            if !settled {
                return self.read(want, Pages::default(), "", ctx, fx);
            }
        }
    }

    /// Asks for `want`, from the page `token` starts, after `pages`.
    fn read(&mut self, want: Want, pages: Pages, token: &str, ctx: &EncodeCtx, fx: &mut Effects) {
        let path = match &want {
            Want::Order(vid) => format!("/api/v1/orders/{vid}"),
            Want::Trades(vid) => history_path(Some(vid), token),
        };
        let Some(tag) = self.get(&path, ctx, fx) else {
            self.queue.push_front(want);
            return self.drop_conn(SESSION_OVER, fx);
        };
        if let Want::Order(vid) = &want {
            self.book.read_at(vid, ctx.mono);
        }
        let at = ctx.mono;
        self.reading = Some(Reading {
            tag,
            want,
            at,
            pages,
        });
    }

    /// The object a read of ours was answered with, or why it gave none. A 429 holds the reads.
    fn answer(
        resp: Result<HttpResponse<'_>, HttpFailure>,
        fx: &mut Effects,
    ) -> Result<Result<Obj, DecodeError>, Unread> {
        let resp = resp.map_err(|_| Unread::Failed)?;
        let body = serde_json::from_slice::<Obj>(resp.body).ok();
        match resp.status {
            200 => return Ok(body.ok_or(malformed("body"))),
            429 => {
                let wait = retry_after(&resp, body.as_ref());
                hold(Some(READ), body.as_ref(), wait, fx);
            }
            _ => {}
        }
        Err(match resp.status {
            401 => Unread::Session,
            404 => Unread::Missing,
            _ => Unread::Failed,
        })
    }

    /// The answer to the codec's own read in flight.
    fn on_read(
        &mut self,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let Some(Reading {
            want, at, pages, ..
        }) = self.reading.take()
        else {
            return Ok(());
        };
        let body = match Self::answer(resp, fx) {
            Ok(body) => body,
            Err(unread) => {
                self.later.insert(want);
                if matches!(unread, Unread::Session) {
                    self.session_refused(fx);
                    self.close(SESSION_OVER.into(), sink, fx);
                }
                return Ok(());
            }
        };
        let read = body.and_then(|body| match &want {
            Want::Order(vid) => self.on_order_row(vid, at, &body, scope, specs, sink),
            Want::Trades(vid) => self.on_trades(vid, at, pages, &body, scope, specs, sink),
        });
        // Settled or read again: what cannot be decoded now may be a row half written.
        match read {
            Ok(false) => Ok(()),
            Ok(true) => {
                self.later.insert(want);
                Ok(())
            }
            Err(err) => {
                self.later.insert(want);
                Err(err)
            }
        }
    }

    /// `vid`'s own row, asked at `at`: how it stands, and whose its parked trades are. Whether it
    /// is to be read again.
    fn on_order_row(
        &mut self,
        vid: &str,
        at: MonoNs,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<bool, DecodeError> {
        let Some((meta, row, origin)) = listed(body, &self.book, scope, specs)? else {
            // On a market the consumer does not hold, so nothing here is of it.
            self.book.unpark(vid);
            return Ok(false);
        };
        if row.vid.as_str() != vid {
            return Err(malformed("id"));
        }
        let rows = self
            .book
            .fresh(self.book.parked(vid).unwrap_or_default().to_vec());
        let cid = self.book.get(vid).and_then(|o| o.cid).or(row.cid);
        let fills = Book::fills(&rows, |_| Some((cid, origin)), true, scope)?;

        let held = self.book.get(vid).is_some();
        self.book.state(vid, stated(&row, origin));
        if !held {
            // It may have ended, and been let go, since the reading this row lags behind.
            self.book.doubt(vid);
        }
        self.book.unpark(vid);
        rows.iter().for_each(|row| self.book.reported(row));
        if origin == Origin::Account {
            sink.push(meta, ExecEvent::Order(update(row)));
        }
        push_fills(fills, sink);
        self.want_owed(vid);
        Ok(self.book.unsettled(vid, at, super::caps::LAG))
    }

    /// A page of `vid`'s trades, asked at `at`, after `pages`. Whether they are to be read again.
    #[allow(clippy::too_many_arguments)]
    fn on_trades(
        &mut self,
        vid: &str,
        at: MonoNs,
        mut pages: Pages,
        body: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<bool, DecodeError> {
        pages.take(body, None, scope, specs)?;
        // The filter is Monaco's, and a row of another order would be counted on this one.
        if pages.rows.iter().any(|row| row.own != vid) {
            return Err(malformed("orderId"));
        }
        let total = pages.rows.iter().try_fold(Lots::ZERO, |sum, row| {
            sum.checked_add(row.trade.qty).ok_or(malformed("quantity"))
        })?;
        // Its older trades are on the next page, if there is one.
        let short = self.book.get(vid).is_some_and(|o| o.filled > total);
        if short && pages.next.is_some() {
            self.more = Some((Want::Trades(vid.to_owned()), pages));
            return Ok(false);
        }
        let rows = self.book.fresh(pages.rows);
        let fills = Book::fills(&rows, |vid| self.book.whose(vid), true, scope)?;
        rows.iter().for_each(|row| self.book.reported(row));
        self.book.listed(vid, total);
        push_fills(fills, sink);
        Ok(self.book.still_owes(vid, at, super::caps::LAG))
    }

    // The resync.

    /// An answer to a read of the resync, `Ok` when `tag` is none of its.
    fn on_resync(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let asked = [&self.resync, &self.look].into_iter().flatten();
        let Some(resync) = asked.into_iter().find(|resync| resync.asked(tag)) else {
            // Of a resync that another replaced.
            return Ok(());
        };
        let (kind, watermark) = (resync.kind, resync.watermark);
        let body = match Self::answer(resp, fx) {
            Ok(body) => body,
            Err(unread) => {
                *self.lists(kind) = None;
                // The sign-in this starts ends the epoch, whichever read it was.
                if matches!(unread, Unread::Session) {
                    self.session_refused(fx);
                }
                match kind {
                    Kind::Epoch => {
                        self.close("a read of Monaco's resync failed".into(), sink, fx);
                    }
                    Kind::OnDemand => {
                        sink.push(VenueMeta::NONE, ExecEvent::ResyncFailed { watermark });
                    }
                    Kind::Look => self.look_after(self.recheck),
                }
                return Ok(());
            }
        };
        let read = self.take_list(kind, tag, body, scope, specs);
        let read = read.and_then(|()| self.end_resync(kind, scope, sink));
        // As nobody waits for the second look, it is made again whole.
        if read.is_err() && kind == Kind::Look {
            self.look = None;
            self.look_after(self.recheck);
        }
        read
    }

    /// Takes the list `body` is, which answers the read `tag` of the reading of `kind`.
    fn take_list(
        &mut self,
        kind: Kind,
        tag: HttpTag,
        body: Result<Obj, DecodeError>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
    ) -> Result<(), DecodeError> {
        let body = body?;
        let resync = match kind {
            Kind::Look => &mut self.look,
            Kind::Epoch | Kind::OnDemand => &mut self.resync,
        };
        let Some(resync) = resync else {
            return Ok(());
        };
        if tag == resync.orders.tag {
            let rows = whole_page("the orders list", &body, "orders")?;
            let rows = rows.iter().map(|row| listed(row, &self.book, scope, specs));
            resync.orders.read = Some(
                rows.filter_map(Result::transpose)
                    .collect::<Result<_, _>>()?,
            );
        } else if tag == resync.positions.tag {
            let rows = whole_page("the positions list", &body, "positions")?;
            let rows = rows.iter().map(|row| position(row, &account::ROW, specs));
            let rows = rows.filter_map(Result::transpose);
            resync.positions.read = Some(rows.collect::<Result<_, _>>()?);
        } else if let Some(history) = &mut resync.history {
            let since = history.since;
            history.pages.take(&body, Some(since), scope, specs)?;
            history.tag = None;
        }
        Ok(())
    }

    /// Reports the resync whole once each of its reads is answered, or what the second look adds.
    fn end_resync(
        &mut self,
        kind: Kind,
        scope: &DecodeScope<'_>,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let done = self.lists(kind).as_ref().is_some_and(|r| {
            r.orders.read.is_some()
                && r.positions.read.is_some()
                && r.history.as_ref().is_none_or(History::done)
        });
        if !done {
            return Ok(());
        }
        let Some(resync) = self.lists(kind).take() else {
            return Ok(());
        };
        let orders = resync.orders.read.unwrap_or_default();
        let (pages, since) = resync
            .history
            .map(|h| (h.pages, Some(h.since)))
            .unwrap_or_default();
        let trades = self.book.fresh(pages.rows);
        let owner: BTreeMap<&str, _> = orders
            .iter()
            .map(|(_, row, origin)| (row.vid.as_str(), (row.cid, *origin)))
            .collect();
        let whose = |vid: &str| self.book.whose(vid).or_else(|| owner.get(vid).copied());
        let (held, unknown): (Vec<Row>, Vec<Row>) = trades
            .into_iter()
            .partition(|row| whose(&row.own).is_some());
        let fills = Book::fills(&held, whose, true, scope)?;

        let looks = kind == Kind::Look;
        let mut push = |meta, event| sink.push(meta, event);
        if !looks {
            let watermark = resync.watermark;
            push(VenueMeta::NONE, ExecEvent::ResyncBegin { watermark });
        }
        let (mut listed, mut unheld) = (BTreeSet::new(), Vec::new());
        for (meta, row, origin) in orders {
            let vid = row.vid.as_str().to_owned();
            if self.book.get(&vid).is_none() {
                unheld.push(vid.clone());
            }
            self.book.state(&vid, stated(&row, origin));
            listed.insert(vid);
            if !looks {
                push(meta, ExecEvent::ResyncOrder(row));
            } else if origin == Origin::Account {
                push(meta, ExecEvent::Order(update(row)));
            }
        }
        let positions = resync.positions.read.unwrap_or_default();
        if !looks {
            for (inst, (qty, avg_entry)) in sums(positions.iter().map(|(_, held)| held)) {
                let row = ExecEvent::ResyncPosition {
                    inst,
                    qty,
                    avg_entry,
                };
                push(VenueMeta::NONE, row);
            }
        }
        held.iter().for_each(|row| self.book.reported(row));
        push_fills(fills, sink);
        if !looks {
            sink.push(VenueMeta::NONE, ExecEvent::ResyncEnd);
        }
        // One asked before a second look that has ended may be from before the stream was live, and
        // the look and the stream since say all it could.
        let looked = self.conn.as_ref().and_then(|conn| conn.looked);
        if looked.is_none_or(|look| resync.ask > look) {
            self.read_positions(positions, looks, sink);
        }

        if let Some(conn) = &mut self.conn {
            match kind {
                Kind::Epoch => {
                    conn.resynced = since;
                    conn.look = Some(super::caps::LAG);
                }
                Kind::OnDemand => {}
                Kind::Look => conn.looked = Some(resync.ask),
            }
        }
        for vid in &listed {
            self.want_owed(vid);
        }
        // Of an epoch's first list nothing newer is known. After that an order placed since is held
        // from the stream, so one that is not may have ended and been let go.
        if kind != Kind::Epoch {
            for vid in unheld {
                self.doubt(&vid);
            }
        }
        for vid in self.book.missing(resync.ask, &listed) {
            self.doubt(&vid);
        }
        for row in unknown {
            self.want(Want::Order(row.own.clone()));
            self.book.park(row);
        }
        if let Some(since) = since {
            self.known = self.known.max(pages.newest);
            self.book.forget_before(since);
        }
        Ok(())
    }

    /// `vid` may have ended unheard: reads it by its id.
    fn doubt(&mut self, vid: &str) {
        self.book.doubt(vid);
        self.want(Want::Order(vid.to_owned()));
    }

    // Frames.

    /// An order event, `data` its envelope.
    fn on_order(
        &mut self,
        data: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let row = account::nested(data)?;
        // A spot order is on no market here, and neither is a perpetual's the consumer left out.
        if text(row, "trading_mode")? != "MARGIN" {
            return Ok(());
        }
        let Some(spec) = account::market(specs, text(row, "trading_pair_id")?) else {
            return Ok(());
        };
        let known = self.book.origin(text(data, "order_id")?);
        let event = account::order_event(data, row, known, spec, scope)?;
        let (vid, origin) = (event.vid, event.origin);
        let mut update = event.update;
        let known = self.book.get(&vid);
        update.cid = update.cid.or(known.and_then(|o| o.cid));
        if event.fill_unstated {
            update.cum_filled = known.map_or(Lots::ZERO, |o| o.filled);
        }
        let row = event.fill.map(|trade| Row {
            inst: spec.id,
            own: vid.clone(),
            taker: None,
            trade,
        });
        let rows = self.book.fresh(row.into_iter().collect());
        let fills = Book::fills(&rows, |_| Some((update.cid, origin)), false, scope)?;

        let stated = Stated {
            cid: update.cid,
            origin,
            filled: (!event.fill_unstated).then_some(update.cum_filled),
            ended: ended(&update.state),
        };
        let placed = event.placed && self.book.get(&vid).is_none();
        self.book.state(&vid, stated);
        if placed {
            // What it carries over from the order it replaced was that order's trades.
            self.book.placed(&vid, update.cum_filled);
        }
        rows.iter().for_each(|row| self.book.reported(row));
        if origin == Origin::Account {
            sink.push(event.meta, ExecEvent::Order(update));
        }
        push_fills(fills, sink);
        self.want_owed(&vid);
        if self.book.get(&vid).is_some_and(|o| o.unstated) {
            self.want(Want::Order(vid));
        }
        Ok(())
    }

    /// A live position frame's row.
    fn on_position(
        &mut self,
        row: &Obj,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let Some((id, new)) = position(row, &account::FRAME, specs)? else {
            return Ok(());
        };
        let new = Held { live: true, ..new };
        if let Some(held) = self.positions.get_mut(&id) {
            // Only an older frame of it says nothing of how it stands now.
            held.live |= new.version.is_none() || new.version >= held.version;
            let newer = match (new.version, held.version) {
                // An equal one is the same frame sent again.
                (Some(new), Some(held)) => new > held,
                (Some(_), None) => true,
                // A refresh of its collateral alone, which changes neither value read here.
                (None, _) => new.ended,
            };
            // "never reopen a terminal one"
            if !newer || (held.ended && !new.ended) {
                return Ok(());
            }
        }
        let inst = new.inst;
        self.positions.insert(id, new);
        if self.conn.as_ref().is_some_and(|conn| conn.positioned) {
            self.push_positions([inst].into(), sink);
        }
        Ok(())
    }

    /// The positions snapshot: every open one.
    fn on_positions(
        &mut self,
        rows: &[Value],
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let rows = rows.iter().map(|row| {
            let row = row.as_object().ok_or(malformed("data"))?;
            position(row, &account::FRAME, specs)
        });
        let rows = rows.filter_map(Result::transpose);
        let rows = rows.collect::<Result<_, _>>()?;
        let stated = self.merge_positions(rows, false);
        self.push_positions(stated, sink);
        Ok(())
    }

    /// The open positions a resync read, the second look's `last`: each market they change, or
    /// every one if the connection has had none yet, is reported.
    fn read_positions(&mut self, rows: Vec<(String, Held)>, last: bool, sink: &mut dyn ExecSink) {
        let positioned = self.conn.as_ref().is_some_and(|conn| conn.positioned);
        let before = sums(self.positions.values());
        let mut stated = self.merge_positions(rows, last);
        if positioned {
            let now = sums(self.positions.values());
            stated.retain(|inst| now.get(inst) != before.get(inst));
        }
        self.push_positions(stated, sink);
    }

    /// Takes `rows`, every open position as Monaco's recorded state has it, which "can trail the
    /// live stream". So a position held at a later version than its row stays as it is, one that
    /// ended is never opened again, and what `rows` leave out is closed unless the stream stated it
    /// on this connection. Those that ended before it are let go only by the `last` reading, since
    /// an older frame of one may still come. The markets of all that were or are held.
    fn merge_positions(&mut self, rows: Vec<(String, Held)>, last: bool) -> BTreeSet<InstrumentId> {
        let mut stated: BTreeSet<_> = self.positions.values().map(|held| held.inst).collect();
        let mut listed = BTreeSet::new();
        for (id, mut row) in rows {
            stated.insert(row.inst);
            if let Some(held) = self.positions.get(&id) {
                let ranked = held.live || row.version.is_some();
                let later = ranked && held.version > row.version;
                if later || (held.ended && !row.ended) {
                    row = held.clone();
                }
                row.live = held.live;
            }
            listed.insert(id.clone());
            self.positions.insert(id, row);
        }
        self.positions
            .retain(|id, held| held.live || listed.contains(id) || (held.ended && !last));
        if let Some(conn) = &mut self.conn {
            conn.positioned = true;
        }
        stated
    }

    fn push_positions(&self, insts: BTreeSet<InstrumentId>, sink: &mut dyn ExecSink) {
        let sums = sums(self.positions.values());
        for inst in insts {
            let flat = (SignedLots(0), None);
            let (qty, avg_entry) = sums.get(&inst).copied().unwrap_or(flat);
            let position = ExecEvent::Position {
                inst,
                qty,
                avg_entry,
            };
            sink.push(VenueMeta::NONE, position);
        }
    }

    /// The health of margin accounts, `live` or a snapshot's, which no live one gives way to.
    ///
    /// It is reported while there is one account to report, in the one asset the markets settle
    /// in: the event has no room for two.
    fn on_health(
        &mut self,
        rows: &[&Obj],
        live: bool,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<(), DecodeError> {
        let read = |row: &&Obj| {
            let (equity, free) = account::health(row)?;
            let sampled = if live {
                let at = rfc3339(text(row, "updated_at")?, "updated_at")?;
                let sequence = optional(row, "sequence", Value::as_u64)?;
                Some((at, sequence.unwrap_or(0)))
            } else {
                None
            };
            let health = Health {
                equity,
                free,
                sampled,
            };
            Ok((account::id(row, "margin_account_id")?.to_owned(), health))
        };
        let rows: Vec<_> = rows.iter().map(read).collect::<Result<_, DecodeError>>()?;
        let Some(conn) = &mut self.conn else {
            return Ok(());
        };
        for (id, health) in rows {
            let held = conn.accounts.get(&id);
            if held.is_none_or(|held| health.sampled > held.sampled) {
                conn.accounts.insert(id, health);
            }
        }
        let mut all = conn.accounts.values();
        if let (Some(health), None, Some(asset)) =
            (all.next(), all.next(), account::collateral(specs))
        {
            sink.push(VenueMeta::NONE, balance(health, asset));
        }
        Ok(())
    }

    /// A frame of a kind not read here: refused where it may say of an order, a position or a
    /// request, or refuse something, and passed over otherwise (decision 0186 item 4).
    fn on_other(&mut self, frame: &Obj) -> Result<(), DecodeError> {
        if names_state(frame) {
            return Err(malformed("a frame of a kind not read"));
        }
        self.unknown_frames += 1;
        note_others("a frame not read", frame, &["type", "channel", "data"]);
        if let Some(data) = frame.get("data").and_then(Value::as_object) {
            note_others("a frame not read", data, &["event_type", "data"]);
        }
        Ok(())
    }

    /// A live event on `channel`. Whether it is of a kind read here.
    fn on_event(
        &mut self,
        channel: &str,
        data: &Obj,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
    ) -> Result<bool, DecodeError> {
        match (channel, text(data, "event_type")?) {
            ("orders", kind) if kind.starts_with("Order") => {
                self.on_order(data, scope, specs, sink)?;
            }
            ("positions", "position_update") => {
                self.on_position(account::nested(data)?, specs, sink)?;
            }
            // The mark, and no size.
            ("positions", "position_valuation") => {}
            ("account", "account_update") => {
                self.on_health(&[account::nested(data)?], true, specs, sink)?;
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// Monaco's `Error` frame: why the epoch ends on it, if it does.
    fn on_error(
        &mut self,
        frame: &Obj,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<Option<End>, DecodeError> {
        let Some(conn) = &self.conn else {
            return Ok(None);
        };
        let (stream, code) = (conn.stream, text(frame, "code")?);
        if code == "SNAPSHOT_UNAVAILABLE"
            && let Some(channel) = optional(frame, "channel", Value::as_str)?
        {
            // The channel's live frames flow, and the resync reads its rows over REST.
            self.baselined(channel, sink);
            return Ok(None);
        }
        // An answer to `Authenticate` is journaled without its message, so nothing here depends on
        // it (decision 0028).
        let message = match conn.phase {
            Phase::Authenticating => None,
            _ => optional(frame, "message", Value::as_str)?,
        };
        let refusal = Reject {
            kind: RejectKind::Other,
            venue_code: Some(code.into()),
            raw: message.unwrap_or_default().into(),
        };
        let why = match code {
            "SESSION_INVALID" | "AUTH_FAILED" => {
                self.session_refused(fx);
                "Monaco refused the session on the socket"
            }
            "MESSAGE_RATE_LIMIT" => {
                fx.push(Effect::RateLimited {
                    stream,
                    charge: None,
                    retry_after: None,
                });
                "Monaco closes the socket for the frames sent on it"
            }
            // These close it, or leave it with no private channel.
            "ACCOUNT_DEACTIVATED"
            | "ACCOUNT_RESTRICTED"
            | "CONNECTION_LIMIT"
            | "AUTH_REQUIRED"
            | "SUBSCRIPTION_LIMIT"
            | "INVALID_SUBSCRIPTION" => "Monaco refused the private stream",
            _ if !self.live() => "Monaco refused the handshake",
            _ => {
                sink.push(VenueMeta::NONE, ExecEvent::UncorrelatedError(refusal));
                return Ok(None);
            }
        };
        let refusal = Some(refusal);
        Ok(Some(End { why, refusal }))
    }
}

impl ExecCodec for MonacoExec {
    /// None: Monaco's signatures take no nonce.
    fn nonces_for(&self, _call: CtxCall) -> u16 {
        0
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.known.get_or_insert(ExchNs(ctx.wall.0));
        self.conn = Some(Conn {
            stream,
            phase: Phase::SigningIn,
            session: None,
            deadline: None,
            resynced: None,
            look: None,
            looked: None,
            positioned: false,
            accounts: BTreeMap::new(),
        });
        self.positions.values_mut().for_each(|p| p.live = false);
        self.orders.on_new_connection();
        // The last epoch's answers and timers never come: what they were for is read again.
        (self.resync, self.look) = (None, None);
        let reading = self.reading.take().map(|r| r.want);
        let more = self.more.take().map(|(want, _)| want);
        let later = core::mem::take(&mut self.later);
        for want in reading.into_iter().chain(more).chain(later) {
            self.want(want);
        }
        (self.now_set, self.later_set) = (false, false);

        let (tag, after) = (PING_TIMER, PING_EVERY);
        fx.push(Effect::Timer { tag, after });
        let _ = self.cycle.on_open(ctx, fx);
        self.authenticate(ctx, fx);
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
        if !self.live() {
            return Err(NotSentReason::Disconnected);
        }
        let session = self.cycle.session(ctx.wall);
        let session = session.ok_or(NotSentReason::Disconnected)?;
        self.orders.encode(session, cmd, rpc, specs, ctx, t, fx)
    }

    fn on_frame(
        &mut self,
        _stream: StreamId,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let RawFrame::Text(frame) = f else {
            return Err(malformed("a binary frame"));
        };
        let frame: Obj = serde_json::from_str(frame).map_err(|_| malformed("frame"))?;
        // `orders`, or `positions:{trading_pair_id}` on a live frame.
        let channel = |frame: &Obj| -> Result<_, DecodeError> {
            let channel = text(frame, "channel")?;
            let bare = channel.split(':').next().unwrap_or(channel);
            Ok(CHANNELS.into_iter().find(|ours| *ours == bare))
        };
        match text(&frame, "type")? {
            "Event" => {
                let Some(channel) = channel(&frame)? else {
                    return self.on_other(&frame);
                };
                let data = object(&frame, "data")?;
                if !self.on_event(channel, data, scope, specs, sink)? {
                    return self.on_other(&frame);
                }
                note_others("an event", &frame, &["type", "channel", "data"]);
            }
            "Snapshot" => {
                let Some(channel) = channel(&frame)? else {
                    return self.on_other(&frame);
                };
                let read = ["type", "channel", "data", "timestamp"];
                note_others("a snapshot", &frame, &read);
                let rows = array(&frame, "data")?;
                match channel {
                    "positions" => self.on_positions(rows, specs, sink)?,
                    "account" => {
                        let rows = rows.iter().map(|row| row.as_object());
                        let rows: Option<Vec<_>> = rows.collect();
                        let rows = rows.ok_or(malformed("data"))?;
                        self.on_health(&rows, false, specs, sink)?;
                    }
                    // The resync reads the orders, once the stream is live.
                    _ => {}
                }
                self.baselined(channel, sink);
            }
            "Error" => {
                if let Some(end) = self.on_error(&frame, sink, fx)? {
                    self.close(end, sink, fx);
                }
            }
            "Authenticated" => {
                if matches!(&self.conn, Some(conn) if conn.phase == Phase::Authenticating) {
                    self.subscribe(fx);
                }
            }
            "Subscribed" | "Unsubscribed" | "Pong" => {}
            _ => return self.on_other(&frame),
        }
        self.settle(fx);
        Ok(())
    }

    fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let read = if SignInCycle::owns_request(tag) {
            let step = self.cycle.on_answer(tag, resp, fx);
            if let Some(why) = self.after(step) {
                self.close(why.into(), sink, fx);
            }
            Ok(())
        } else if MonacoOrders::owns_request(tag) {
            self.on_order_answer(tag, resp, scope, specs, sink, fx);
            Ok(())
        } else if self.reading.as_ref().is_some_and(|r| r.tag == tag) {
            self.on_read(resp, scope, specs, sink, fx)
        } else {
            self.on_resync(tag, resp, scope, specs, sink, fx)
        };
        self.settle(fx);
        read
    }

    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        if SignInCycle::owns_timer(tag) {
            let step = self.cycle.on_timer(tag, ctx, fx);
            match self.after(step) {
                Some(why) => self.drop_conn(why, fx),
                None => self.authenticate(ctx, fx),
            }
            return;
        }
        match tag {
            PING_TIMER => {
                if let Some(conn) = &self.conn {
                    let frame = WireSlice::plain(PING.to_vec());
                    self.send(conn.stream, frame, OpKind::Control, fx);
                    let after = PING_EVERY;
                    fx.push(Effect::Timer { tag, after });
                }
            }
            NOW_TIMER => {
                self.now_set = false;
                self.read_next(ctx, fx);
            }
            LATER_TIMER => {
                self.later_set = false;
                for want in core::mem::take(&mut self.later) {
                    self.want(want);
                }
            }
            LOOK_TIMER => {
                let since = self.conn.as_ref().and_then(|conn| conn.resynced);
                if since.is_some() {
                    self.read_lists(Kind::Look, since, ctx, fx);
                }
            }
            _ => {
                if matches!(&self.conn, Some(conn) if conn.deadline == Some(tag)) {
                    self.drop_conn("Monaco did not answer the handshake in time", fx);
                }
            }
        }
        self.settle(fx);
    }

    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.orders.on_rpc_timeout(rpc, sink);
    }

    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        if self.conn.as_ref().is_some_and(|c| c.resynced.is_some()) {
            return self.read_lists(Kind::OnDemand, None, ctx, fx);
        }
        let known = self.known.unwrap_or(ExchNs(ctx.wall.0));
        let since = ExchNs(known.0.saturating_sub(OVERLAP));
        self.read_lists(Kind::Epoch, Some(since), ctx, fx);
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        match input {
            Inbound::Frame(frame) => match &self.conn {
                Some(conn) if conn.phase == Phase::Authenticating => redact_handshake(frame),
                _ => InboundSpans::NONE,
            },
            Inbound::Http(tag, resp) if SignInCycle::owns_request(tag) => {
                self.cycle.redact_inbound(resp)
            }
            Inbound::Http(..) => InboundSpans::NONE,
        }
    }
}

impl MonacoExec {
    /// Asks the open orders, the open positions and, with `since`, the trade history back to there.
    fn read_lists(&mut self, kind: Kind, since: Option<ExchNs>, ctx: &EncodeCtx, fx: &mut Effects) {
        let ask = self.book.asked();
        let list = format!("pageSize={PAGE}&pageToken=");
        let orders =
            format!("/api/v1/orders?tradingMode=MARGIN&status=SUBMITTED,PARTIALLY_FILLED&{list}");
        let positions = format!("/api/v1/positions?status=OPEN&{list}");
        let reads = (self.get(&orders, ctx, fx), self.get(&positions, ctx, fx));
        let (Some(orders), Some(positions)) = reads else {
            return self.drop_conn(SESSION_OVER, fx);
        };
        let history = since.map(|since| History {
            tag: self.get(&history_path(None, ""), ctx, fx),
            since,
            pages: Pages::default(),
        });
        *self.lists(kind) = Some(Resync {
            kind,
            ask,
            watermark: ctx.wall,
            orders: Part {
                tag: orders,
                read: None,
            },
            positions: Part {
                tag: positions,
                read: None,
            },
            history,
        });
    }

    /// The answer to an order request, and what it says of the order beside its outcome.
    fn on_order_answer(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) {
        let (placed, cancelled) = match self.orders.asked(tag) {
            Some(Asked::Place { cid, .. }) => (Some(*cid), None),
            Some(Asked::Cancel { vid, .. }) => (None, Some(vid.clone())),
            _ => (None, None),
        };
        let mut said = Said(Vec::new());
        let refused = self.orders.on_http(tag, resp, scope, specs, &mut said, fx);
        for (_, event) in &said.0 {
            match event {
                ExecEvent::Outcome {
                    item: Some(item),
                    outcome: SubmitOutcome::Accepted { .. },
                    ..
                } => {
                    if let (Some(cid), Some(vid)) = (placed, &item.vid) {
                        let stated = Stated {
                            cid: Some(CidMatch::Ours(cid)),
                            origin: Origin::Account,
                            filled: Some(Lots::ZERO),
                            ended: false,
                        };
                        self.book.state(vid.as_str(), stated);
                        self.book.placed(vid.as_str(), Lots::ZERO);
                    }
                }
                // Monaco answers so when the order has ended, or it has not stored it yet, and only
                // the words tell the two apart.
                ExecEvent::Outcome {
                    outcome: SubmitOutcome::Rejected(reject),
                    ..
                } if !matches!(reject.kind, RejectKind::RateLimited { .. }) => {
                    if let Some(vid) = &cancelled {
                        self.doubt(vid.as_str());
                    }
                }
                ExecEvent::Order(update) => {
                    if let Some(vid) = &update.vid {
                        let stated = Stated {
                            cid: update.cid,
                            origin: Origin::Account,
                            filled: Some(update.cum_filled),
                            ended: ended(&update.state),
                        };
                        self.book.state(vid.as_str(), stated);
                    }
                }
                // It may say of a fill, or an end, that no event gave.
                ExecEvent::QueryResult(answer) => {
                    if let Some(row) = answer.found() {
                        let vid = row.vid.as_str();
                        let held = self.book.get(vid).is_some();
                        self.book.state(vid, stated(row, Origin::Account));
                        if !held && !ended(&row.state) {
                            self.doubt(vid);
                        }
                        self.want_owed(vid);
                    }
                }
                _ => {}
            }
        }
        for (meta, event) in said.0 {
            sink.push(meta, event);
        }
        if let Some(number) = refused {
            let step = self.cycle.session_refused(number, fx);
            if let Some(why) = self.after(step) {
                self.close(why.into(), sink, fx);
            }
        }
    }
}

/// Keeps what an answer pushes, to be read before it is handed on.
struct Said(Vec<(VenueMeta, ExecEvent)>);

impl ExecSink for Said {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        self.0.push((meta, ev));
    }
}

impl Pages {
    /// Takes the page `body` is. With `since`, the history is read back to there: only a page that
    /// reaches a trade before it, or one with no row, is the last. Without, one with no row is.
    ///
    /// Monaco gives a `nextPageToken` with every page that has a row, the last included: only "a page
    /// returned zero rows" is "proof the walk is exhausted".
    fn take(
        &mut self,
        body: &Obj,
        since: Option<ExchNs>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
    ) -> Result<(), DecodeError> {
        // No list of open orders or positions, so nothing beside it refuses it (decision 0186).
        note_others(
            "the trades list",
            body,
            &["trades", "nextPageToken", "total", "totalCapped"],
        );
        let rows = optional(body, "trades", Value::as_array)?;
        let rows = rows.map_or(&[][..], Vec::as_slice);
        let (mut read, mut newest, mut reached) = (Vec::new(), self.newest, false);
        for row in rows {
            let row = row.as_object().ok_or(malformed("trades"))?;
            let (_, at) = account::trade_key(row)?;
            newest = newest.max(Some(at));
            if since.is_some_and(|since| at < since) {
                reached = true;
                continue;
            }
            if text(row, "tradingMode")? == "MARGIN"
                && let Some(spec) = account::market(specs, text(row, "tradingPairId")?)
            {
                read.push(account::trade(row, spec, scope)?);
            }
        }
        self.next = None;
        if !reached && !rows.is_empty() {
            self.next = Some(text(body, "nextPageToken")?.to_owned());
        }
        self.newest = newest;
        self.rows.append(&mut read);
        Ok(())
    }
}

/// What one read of ours costs.
const READ: RateCharge = RateCharge::one(OpKind::Rest, None);

/// The page of the trade history that `token` starts, of every order's trades or `vid`'s alone.
fn history_path(vid: Option<&str>, token: &str) -> String {
    let mut path = format!("/api/v1/accounts/trades?pageSize={PAGE}");
    if let Some(vid) = vid {
        path.push_str("&orderId=");
        path.push_str(vid);
    }
    path.push_str("&pageToken=");
    for b in token.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                path.push(char::from(b));
            }
            _ => path.push_str(&format!("%{b:02X}")),
        }
    }
    path
}

/// The rows of a list asked for at once: one that fills its page, or says that it has more than it
/// gives, is refused.
fn whole_page<'a>(
    place: &'static str,
    body: &'a Obj,
    key: &'static str,
) -> Result<Vec<&'a Obj>, DecodeError> {
    let read = [
        key,
        "nextPageToken",
        "total",
        "totalPages",
        "totalCapped",
        "page",
        "pageSize",
    ];
    whole_list(place, body, &read)?;
    let rows = optional(body, key, Value::as_array)?;
    let rows = rows.map_or(&[][..], Vec::as_slice);
    let total = optional(body, "total", Value::as_u64)?.unwrap_or(0);
    let capped = optional(body, "totalCapped", Value::as_bool)? == Some(true);
    if rows.len() >= PAGE || capped || total > rows.len() as u64 {
        return Err(malformed("a page of a longer list"));
    }
    let rows: Option<Vec<_>> = rows.iter().map(Value::as_object).collect();
    rows.ok_or(malformed(key))
}

/// The order a REST row is, with whose doing it was; none on a market the consumer does not hold.
fn listed(
    row: &Obj,
    book: &Book,
    scope: &DecodeScope<'_>,
    specs: &SpecTable,
) -> Result<Option<Listed>, DecodeError> {
    let pair = text(row, "tradingPairId")?;
    if text(row, "tradingMode")? != "MARGIN" {
        return Ok(None);
    }
    let Some(spec) = account::market(specs, pair) else {
        return Ok(None);
    };
    let origin = Origin::of(row)?.or_known(book.origin(text(row, "id")?));
    let (meta, order) = order::read(row, pair, spec, origin, scope)?;
    Ok(Some((meta, order, origin)))
}

/// The position a row states, with its id; none on a market the consumer does not hold.
fn position(
    row: &Obj,
    names: &Names,
    specs: &SpecTable,
) -> Result<Option<(String, Held)>, DecodeError> {
    let id = account::id(row, names.id)?;
    let Some(spec) = account::market(specs, text(row, names.pair)?) else {
        return Ok(None);
    };
    Ok(Some((id.to_owned(), account::position(row, names, spec)?)))
}

/// Each market's position: the sum of its risk buckets', at the entry price of the one that is
/// open, if it is one.
fn sums<'a>(
    held: impl Iterator<Item = &'a Held>,
) -> BTreeMap<InstrumentId, (SignedLots, Option<PxExact>)> {
    let mut sums = BTreeMap::new();
    for held in held.filter(|held| !held.ended) {
        sums.entry(held.inst)
            .and_modify(|(qty, entry): &mut (SignedLots, _)| {
                *qty = SignedLots(qty.0.saturating_add(held.qty.0));
                *entry = None;
            })
            .or_insert((held.qty, held.entry));
    }
    sums
}

fn balance(health: &Health, asset: AssetSym) -> ExecEvent {
    ExecEvent::Balance {
        equity: Money::new(health.equity, asset),
        available: Money::new(health.free, asset),
    }
}

fn ended(state: &VenueOrderState) -> bool {
    !matches!(state, VenueOrderState::Open)
}

fn stated(row: &VenueOrderSnapshot, origin: Origin) -> Stated {
    Stated {
        cid: row.cid,
        origin,
        filled: Some(row.cum_filled),
        ended: ended(&row.state),
    }
}

/// An order's row as the event it stands for.
fn update(row: VenueOrderSnapshot) -> fbc_core::OrderUpdate {
    fbc_core::OrderUpdate {
        cid: row.cid,
        vid: Some(row.vid),
        inst: row.inst,
        side: row.side,
        state: row.state,
        cum_filled: row.cum_filled,
        px: row.px,
        qty: Some(row.qty),
        post_only: row.post_only,
        reduce_only: row.reduce_only,
    }
}

fn push_fills(fills: Vec<(VenueMeta, fbc_core::FillEvent)>, sink: &mut dyn ExecSink) {
    for (meta, fill) in fills {
        sink.push(meta, ExecEvent::Fill(fill));
    }
}

/// Whether a frame names an order, a trade, a position, a request or an error, at any depth and in
/// any case: Monaco writes its names in snake case on the channels read here, and in camel case on
/// its `rfq` channel and over REST.
fn names_state(m: &Obj) -> bool {
    fn within(v: &Value) -> bool {
        match v {
            Value::Object(m) => names_state(m),
            Value::Array(items) => items.iter().any(within),
            _ => false,
        }
    }
    m.iter().any(|(name, v)| {
        let name = name.to_ascii_lowercase();
        [
            "order", "trade", "position", "fill", "request", "error", "reject",
        ]
        .iter()
        .any(|state| name.contains(state))
            || within(v)
    })
}
