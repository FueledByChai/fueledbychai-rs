//! The market-data codec for GRVT's public WebSocket (decisions 0002, 0014, 0023 and 0130): one
//! connection to `/ws/full` on the configured origin, carrying each subscribed market's
//! `v1.book.d`, `v1.mini.d`, `v1.trade` and `v1.ticker.d` streams.
//!
//! Sources, each read 2026-12-26: GRVT's overview, <https://api-docs.grvt.io/> ([API]); its
//! market-data streams, <https://api-docs.grvt.io/market_data_streams/> ([STREAMS]); its market
//! data API, <https://api-docs.grvt.io/market_data_api/> ([MD]); its trading API,
//! <https://api-docs.grvt.io/trading_api/> ([TRADE]); its rate limits,
//! <https://help.grvt.io/en/articles/9636566> ([RATE]). What the public WebSocket and [MD]'s
//! funding call sent when read that same day, with no account, is cited as seen.
//!
//! # Subscriptions
//!
//! The book is `v1.book.d` every 50 ms, the touch `v1.mini.d` at its raw rate, trades `v1.trade`,
//! and the mark, the index, the funding and the stats `v1.ticker.d` every 100 ms, each the fastest
//! [STREAMS] offers. Every market with any subscription also holds its ticker, which states its
//! trading status (decision 0130). A stream is asked for when the first subscription needing it is
//! added and ended when the last goes, one selector a request, each request charged one
//! subscription ([RATE] does not say whether ending one counts). Every subscription is checked
//! before anything is sent. [`plan`] keeps a connection within [RATE]'s 150 streams, each market
//! whole.
//!
//! A frame is read only on a stream whose subscription GRVT has answered. Until then it can only be
//! the last of an earlier one, and the answer gives the number the first change must have. GRVT was
//! seen (2026-12-26) to answer each subscription ahead of its frames, and requests for different
//! streams out of order, so a stream is asked for again only once its end is answered.
//!
//! # A lost frame
//!
//! A snapshot is numbered 0 and each change one more than the last, one repeated is to be ignored,
//! and any other step means data was lost [API]; each change also names the one before it, in
//! `prev_sequence_number` [STREAMS], and must do both to be taken. A change ahead of its stream's
//! snapshot is taken as a loss too, since the snapshot was missed. A loss gaps that stream's feeds
//! alone (`Health { h: Gap }`), and the codec ends the stream and asks for it again; nothing more
//! of it is read until the new snapshot, or for trades the new answer. GRVT was seen (2026-12-26)
//! to answer the end, and then to send the stream asked for again a new snapshot numbered 0, its
//! changes going on from the numbers before. The numbers count within one connection, so nothing is
//! carried to the next one.
//!
//! `grvt.resubscribe_wait` ([`crate::KEY_RESUBSCRIBE_WAIT`]) bounds, on a timer, how long every
//! stream asked for has to send its snapshot, the first time as well as after a loss. One answered
//! whose first snapshot has not come by then is gapped and asked for again, as after a loss. One
//! not answered, or asked for again and still without its snapshot, makes the codec ask the
//! runtime for a reconnect, once an epoch. A first loss is rebuilt at once; one found broken again
//! before its new snapshot is gapped and asked for nothing more until that wait ends, so a
//! snapshot that cannot be read brings no flood of requests. The reconnect it then ends in is the
//! connection's, so every other market on it is gapped and asked for again too. Nothing is timed
//! after the snapshot, so a quiet market is left alone. A known limit: a stream that breaks right
//! after each good snapshot is asked for again at once each time, bounded only by the runtime's
//! subscription limit, which it shares with the other markets. Another: when GRVT silently stops
//! sending a ticker after a good snapshot, nothing ends the status it last stated. Trades have no
//! snapshot: their answer says in `num_snapshots` how many past trades are to come. The first of
//! them ends the wait, or a live one, or the answer itself when it says none.
//!
//! # What is decoded
//!
//! - The book ([`book`]): a snapshot replaces it whole, whenever it comes, unless it is older than
//!   the last change taken, which is one sent twice. A change that would leave the book crossed is
//!   taken as a loss.
//! - The touch ([`mini`]): merged from the fields that changed. A [`MdEvent::Touch`] is pushed when
//!   a frame states one of its four, once each side is known to be empty or has both a price and a
//!   size. A half-known or crossed one pushes none, and one in force is gapped.
//! - Trades ([`trade`]): GRVT sends past trades first, all numbered 0, on every subscription, after
//!   a reconnect too. They are never pushed. A live one is numbered from 1, so it is pushed once: a
//!   repeat has the number held. A trade off the order book is passed over. None carries an id
//!   (`caps.rs` says why).
//! - The ticker ([`ticker`]): the mark, the index, and the stats (the 24-hour volume in the quote
//!   currency, bought plus sold, once both are known, and the open interest, rounded down to whole
//!   size steps, since GRVT states it finer than one), each pushed when a frame states it, and once
//!   to a subscription added since. A value never received is never pushed, and one that cannot be
//!   read is forgotten and counted.
//! - Funding ([`ticker`] settles its unit): the rate per interval, exactly, in units of 1e-12. A
//!   rate finer than that is left out and counted, never rounded. The interval and the next time
//!   are reported once received, and a next time not after the frame's own time is not: it is past.
//!   The sign is passed through as stated: no page says who pays when it is positive. A known
//!   limit: only a string is read as a rate, as [STREAMS]'s table lists it and as it was seen
//!   (2026-12-26). One sent as a JSON number, as that page's example shows, is counted unreadable
//!   and no funding is reported.
//! - The trading status: [`MdEvent::Status`] each time it changes, one GRVT does not list read as
//!   halted. The ticker frame that shows a loss has its own status reported when that is more
//!   restrictive than the one in force, and lifts none; otherwise the status stays until the
//!   snapshot that follows states it, as each was seen to (2026-12-26: `ACTIVE`, and `DELISTED` for
//!   a market no longer listed), or the wait for that snapshot ends. A market is reported halted,
//!   since its status cannot be read, when GRVT refuses or fails its ticker, when a ticker's wait
//!   ends without its snapshot, the first of a connection included, and when a ticker snapshot
//!   states no status; it stays so until a later ticker frame states one.
//!
//! A frame is read whole before anything is pushed or kept. One not as documented is refused
//! ([`DecodeError`]) and changes nothing, so the next change finds the loss. The ticker alone is
//! not left to its next change, which may be long in coming while the status is out of date: a
//! frame of one held that is not as documented is a loss itself, counted
//! ([`GrvtMdCounts::malformed_tickers`]) and no decode error, since a call that returns one may
//! push nothing (decision 0014). None of its values is taken, and its status only as one that
//! shows a loss is, unless it names another market. A malformed book, touch or trade frame stays a
//! decode error, since the next frame of its stream shows that loss. An event's time is its
//! `event_time`, "stamped by our core cluster" [API], which does not say at what step.
//!
//! # Refusals
//!
//! An `error` whose code condemns the request itself (`condemned` lists them, each with its page)
//! ends that one stream: `Health { h: Refused }` for each of its feeds subscribed, and nothing
//! asked again (decision 0042) until the consumer subscribes one anew.
//!
//! Any other `error`, its code one of the server's own (1002 "Internal Server Error" [STREAMS],
//! 1006 its rate limit [TRADE]), unlisted or unreadable, and an answer that does not list the
//! stream among those subscribed, is a failure that may pass, and no refusal: the stream's feeds
//! are gapped, and it is asked for again when its wait ends, never at once, just as one that sent
//! no snapshot is. If it fails again the codec asks for a reconnect when that wait ends, so a code
//! that never passes and is on no page has the connection reconnect again and again. A refused end,
//! and an error naming no request of the codec's, are decode errors.
//!
//! A member not read is passed over (decision 0186), one beside a frame's or an answer's own named
//! once. A frame of a kind the codec does not read, one of a stream it never subscribes among them,
//! is a decode error when anything in it, at any depth, may name an order, a fill, a position or a
//! request, and is counted and passed over otherwise. [API] shows a refusal with no `error` and no
//! id, `{"code":3001,"message":...,"status":400}`: it says a request failed and not which, so it is
//! such an error, and the wait of the stream it was for recovers it.
//!
//! [API] documents no keepalive, so the codec sends none. What it counts is on [`GrvtMd::counts`],
//! and its copy of each book on [`GrvtMd::book_copy`].

mod book;
pub(crate) mod json;
mod line;
mod mini;
mod ticker;
mod trade;

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use fbc_core::{
    ConfigError, DecodeError, DecodeScope, Effect, Effects, EndpointPlan, ExchNs, ExchTsKind, Feed,
    FeedHealth, HttpFailure, HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId,
    InstrumentSpec, Keepalive, Lvl, MdCodec, MdEvent, MdSink, MdTransport, MonoNs, OpKind,
    RateCharge, RawFrame, SpecTable, StreamId, Subscription, TimerTag, TradingStatus, TrafficClass,
    VenueConfig, VenueError, VenueMeta, WallNs, WireSlice, WireUrl,
};
use serde_json::Value;

use self::book::Book;
use self::json::{Obj, malformed};
use self::line::{Kind, Line, Step, Wire};
use self::mini::{Fault, Top};
use self::ticker::{Stated, Values};
use crate::caps::{MAX_STREAMS, MAX_SUBSCRIPTIONS};
use crate::config::Settings;
use crate::discover::money;
use crate::unread::note_others;
use crate::{BOOK_DELTA, TOUCH_MINI};

/// The path of the market-data connection on its configured origin, and of the trading one on its own:
/// the variant whose frames carry full field names [API].
pub(crate) const WS_PATH: &str = "/ws/full";

/// The members of a stream's frame [STREAMS].
const FRAME: [&str; 5] = [
    "stream",
    "selector",
    "sequence_number",
    "feed",
    "prev_sequence_number",
];

/// The endpoints `subs` take: each a connection carrying whole markets, in instrument order, until
/// the next market would take it past [`MAX_STREAMS`] streams or [`MAX_SUBSCRIPTIONS`]
/// subscriptions. Every subscription is checked first; an empty set plans nothing.
pub(crate) fn plan(
    settings: &Settings,
    specs: &SpecTable,
    subs: &BTreeSet<Subscription>,
) -> Result<Vec<EndpointPlan>, VenueError> {
    let mut markets: BTreeMap<InstrumentId, (BTreeSet<Kind>, Vec<Subscription>)> = BTreeMap::new();
    for &sub in subs {
        let (kind, _) = line::check(specs.get(sub.inst), sub)?;
        let (kinds, subs) = markets.entry(sub.inst).or_default();
        kinds.extend([kind, Kind::Ticker]);
        subs.push(sub);
    }
    let mut carried: Vec<Vec<Subscription>> = Vec::new();
    let mut streams = 0;
    for (kinds, subs) in markets.into_values() {
        match carried.last_mut() {
            Some(last)
                if streams + kinds.len() <= MAX_STREAMS
                    && last.len() + subs.len() <= MAX_SUBSCRIPTIONS =>
            {
                last.extend(subs);
                streams += kinds.len();
            }
            _ => {
                carried.push(subs);
                streams = kinds.len();
            }
        }
    }
    let url = format!("{}{WS_PATH}", settings.data_ws_origin);
    Ok(carried
        .into_iter()
        .enumerate()
        .map(|(i, subs)| EndpointPlan {
            stream: StreamId(u16::try_from(i).unwrap_or(u16::MAX)),
            transport: MdTransport::Socket {
                url: WireUrl::plain(url.clone()),
            },
            subs,
        })
        .collect())
}

/// What the codec counted: frames, or values of them, it passed over or found wrong, and what it
/// did on its own.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct GrvtMdCounts {
    /// Requests GRVT answered as asked.
    pub answers: u64,
    /// Streams GRVT refused for good, each feed subscribed on them reported `Refused`.
    pub refusals: u64,
    /// Subscriptions GRVT failed for a reason that may pass, each asked for again after its wait.
    pub failures: u64,
    /// Frames of a kind the codec does not read, passed over.
    pub unknown_frames: u64,
    /// Frames of a stream not subscribed, not yet answered or being ended, passed over.
    pub unheld_frames: u64,
    /// Snapshots older than what their stream already gave, passed over.
    pub old_snapshots: u64,
    /// Frames repeating the sequence held, passed over.
    pub repeats: u64,
    /// Losses found in the book's sequence, each gapping it.
    pub book_gaps: u64,
    /// Changes that would have left the book crossed, each taken as a loss.
    pub crossed_books: u64,
    /// Losses found in the touch's sequence, each gapping one in force.
    pub touch_gaps: u64,
    /// Losses found in the trades' sequence, each gapping them.
    pub trade_gaps: u64,
    /// Losses found in the ticker's sequence, each gapping the feeds it carries.
    pub ticker_gaps: u64,
    /// Frames of a ticker held that are not as documented, each taken as a loss: its feeds gapped
    /// and the ticker asked for again. They are not among the runtime's `decode_errors`: a call
    /// that returns an error may push nothing (decision 0014), and a gap is pushed, so none is
    /// returned.
    pub malformed_tickers: u64,
    /// Streams the codec ended and asked for again on its own.
    pub resubscribes: u64,
    /// Reconnects it asked for: a stream sent no answer, or once asked for again no snapshot or a
    /// failure, within `grvt.resubscribe_wait`.
    pub reconnects: u64,
    /// Touches with a side not known, or with a price or a size alone: not pushed.
    pub partial_touches: u64,
    /// Touches with the bid at or above the ask: not pushed.
    pub crossed_touches: u64,
    /// Past trades, passed over.
    pub past_trades: u64,
    /// Live trades off the order book, passed over.
    pub off_book_trades: u64,
    /// Values of the ticker, its status aside, that could not be read, each forgotten.
    pub unreadable_values: u64,
    /// Funding rates finer than 1e-12, or past what the unit holds: not pushed, never rounded.
    pub funding_too_fine: u64,
    /// Volumes finer than a nano of the quote currency, left out of the stats.
    pub volume_too_fine: u64,
    /// Trading statuses GRVT's page does not list, each read as halted.
    pub unknown_statuses: u64,
}

/// One market's state on the connection.
struct Market {
    /// GRVT's name for it.
    symbol: String,
    lines: BTreeMap<Kind, Line>,
    /// The streams GRVT refused, held back until a subscription needing one is added.
    refused: BTreeSet<Kind>,
    /// The book, while it holds one built from a snapshot and every change since.
    book: Option<Book>,
    /// The last book snapshot's epoch.
    epoch: u32,
    top: Top,
    values: Values,
    /// The ticker's feeds pushed since they were subscribed.
    told: BTreeSet<Feed>,
    /// The trading status in force: the last read, or halted since it could not be.
    status: Option<TradingStatus>,
}

impl Market {
    fn new(symbol: &str) -> Market {
        Market {
            symbol: symbol.to_owned(),
            lines: BTreeMap::new(),
            refused: BTreeSet::new(),
            book: None,
            epoch: 0,
            top: Top::EMPTY,
            values: Values::default(),
            told: BTreeSet::new(),
            status: None,
        }
    }

    /// Forgets what `kind` gave, as when it is found broken or let go. The status stays: it is in
    /// force until another is stated.
    fn forget(&mut self, kind: Kind) {
        match kind {
            Kind::Book => self.book = None,
            Kind::Mini => self.top = Top::EMPTY,
            Kind::Trade => {}
            Kind::Ticker => {
                self.values = Values::default();
                self.told.clear();
            }
        }
    }
}

/// Writes the codec's requests and arms its waits.
struct Asker {
    stream: StreamId,
    /// `grvt.resubscribe_wait`.
    wait: Duration,
    /// The last request id given.
    last_id: u32,
    /// The last timer tag given.
    last_tag: u64,
}

impl Asker {
    /// Asks GRVT for what `line` needs next, if anything: its start, or its end when it is no
    /// longer wanted or is to be renewed. A line wanted and not running has a wait, and one paused
    /// is asked for nothing until its wait ends.
    fn drive(
        &mut self,
        inst: InstrumentId,
        symbol: &str,
        kind: Kind,
        line: &mut Line,
        fx: &mut Effects,
    ) {
        if line.paused {
            return;
        }
        match line.wire {
            Wire::Idle if line.wanted => {
                line.renew = false;
                line.wire = Wire::Asked(self.send("subscribe", inst, symbol, kind, fx));
            }
            Wire::Open if line.renew || !line.wanted => {
                line.wire = Wire::Ending(self.send("unsubscribe", inst, symbol, kind, fx));
            }
            _ => {}
        }
        if line.wanted && line.wire != Wire::Open && line.wait.is_none() {
            self.last_tag += 1;
            let tag = TimerTag(self.last_tag);
            line.wait = Some(tag);
            let after = self.wait;
            fx.push(Effect::Timer { tag, after });
        }
    }

    /// Sends one request naming `symbol`'s `kind` stream: its id.
    fn send(
        &mut self,
        method: &str,
        inst: InstrumentId,
        symbol: &str,
        kind: Kind,
        fx: &mut Effects,
    ) -> u32 {
        // An id is a 32-bit number [STREAMS]: a connection's requests, limited a minute, never
        // reach it.
        self.last_id = self.last_id.wrapping_add(1);
        let (id, stream) = (self.last_id, kind.stream());
        let selector = Value::from(kind.selector(symbol));
        let frame = format!(
            r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"stream":"{stream}","selectors":[{selector}]}},"id":{id}}}"#
        );
        fx.push(Effect::Send {
            stream: self.stream,
            frame: WireSlice::plain(frame.into_bytes()),
            rpc: None,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Subscribe, Some(inst)),
        });
        id
    }
}

/// The codec for one connection epoch of the `/ws/full` endpoint.
pub struct GrvtMd {
    /// The configuration read: a codec under one the factory would refuse refuses every
    /// subscription with the same error.
    config: Result<(), ConfigError>,
    asker: Asker,
    /// Whether it asked the runtime for a reconnect: asked once an epoch.
    reconnecting: bool,
    /// The subscriptions taken on this connection.
    active: BTreeSet<Subscription>,
    markets: BTreeMap<InstrumentId, Market>,
    by_symbol: BTreeMap<String, InstrumentId>,
    /// The instruments whose Touch is in force: one pushed and not gapped since. Kept when the
    /// subscription is removed, since nothing is pushed then.
    touches: BTreeSet<InstrumentId>,
    /// The status last reported for each instrument, kept across its subscriptions.
    reported: BTreeMap<InstrumentId, TradingStatus>,
    counts: GrvtMdCounts,
}

fn health(inst: InstrumentId, feed: Feed, h: FeedHealth) -> MdEvent {
    MdEvent::Health { inst, feed, h }
}

/// The instrument `selector` names, when its other part is `kind`'s or is left out, as [STREAMS]'s
/// examples of a frame leave it.
fn instrument(selector: &str, kind: Kind) -> Option<&str> {
    match selector.split_once('@') {
        Some((symbol, rest)) => (rest == kind.secondary()).then_some(symbol),
        None => Some(selector),
    }
}

/// Reports `market`'s status when it is known and differs from the one last reported.
fn report(
    inst: InstrumentId,
    market: &Market,
    meta: VenueMeta,
    reported: &mut BTreeMap<InstrumentId, TradingStatus>,
    sink: &mut dyn MdSink,
) {
    if let Some(status) = market.status
        && reported.insert(inst, status) != Some(status)
    {
        sink.push(meta, MdEvent::Status { inst, status });
    }
}

/// A frame of a market's stream, judged and still to be taken.
struct Frame<'a> {
    inst: InstrumentId,
    spec: &'a InstrumentSpec,
    feed: &'a Obj,
    step: Step,
    meta: VenueMeta,
}

/// What every frame of a stream states.
struct Head<'a> {
    feed: &'a Obj,
    seq: u64,
    /// The sequence of the one before it, 0 for a snapshot, which follows nothing.
    prev: u64,
    at: ExchNs,
}

/// Reads what `frame`, one of the market GRVT names `symbol`, states of itself.
fn head<'a>(frame: &'a Obj, symbol: &str) -> Result<Head<'a>, DecodeError> {
    let feed = json::object(frame, "feed")?;
    if json::text(feed, "instrument")? != symbol {
        return Err(malformed("instrument"));
    }
    let seq = json::count(frame.get("sequence_number"), "sequence_number")?;
    let prev = match seq {
        0 => 0,
        _ => json::count(frame.get("prev_sequence_number"), "prev_sequence_number")?,
    };
    let at = json::event_time(feed)?;
    Ok(Head {
        feed,
        seq,
        prev,
        at,
    })
}

/// Whether `feed` says it is of a market other than `symbol`.
fn names_another(feed: &Obj, symbol: &str) -> bool {
    let named = feed.get("instrument").and_then(Value::as_str);
    named.is_some_and(|named| named != symbol)
}

/// Takes the status `feed`, of a ticker frame that shows a loss, states, when it is more
/// restrictive than the one in force: it may be the older of the two, so it lifts none. Whether it
/// was taken.
fn tighten(market: &mut Market, feed: &Obj, counts: &mut GrvtMdCounts) -> bool {
    let in_force = market.status.unwrap_or(TradingStatus::Trading);
    let stated = ticker::status(feed);
    let Some((status, listed)) = stated.filter(|(s, _)| ticker::stricter(*s, in_force)) else {
        return false;
    };
    counts.unknown_statuses += u64::from(!listed);
    market.status = Some(status);
    true
}

/// What a frame did to its stream.
enum Done {
    Taken,
    /// It shows a frame was lost.
    Broken,
}

impl GrvtMd {
    /// A codec writing to `stream` under `cfg`.
    pub fn new(stream: StreamId, cfg: &VenueConfig) -> GrvtMd {
        let settings = Settings::read(cfg);
        GrvtMd {
            asker: Asker {
                stream,
                // A codec under a configuration refused takes no subscription, so it never waits.
                wait: settings
                    .as_ref()
                    .map_or(Duration::ZERO, |s| s.resubscribe_wait),
                last_id: 0,
                last_tag: 0,
            },
            config: settings.map(|_| ()),
            reconnecting: false,
            active: BTreeSet::new(),
            markets: BTreeMap::new(),
            by_symbol: BTreeMap::new(),
            touches: BTreeSet::new(),
            reported: BTreeMap::new(),
            counts: GrvtMdCounts::default(),
        }
    }

    /// What it counted so far.
    pub fn counts(&self) -> GrvtMdCounts {
        self.counts
    }

    /// Its own copy of `inst`'s book, the bids and the asks each best first. A book built from the
    /// events it pushed holds the same levels. `None` while it holds no valid book: before a
    /// snapshot, from a gap until the next one, or with no book subscription of `inst`.
    pub fn book_copy(&self, inst: InstrumentId) -> Option<(Vec<Lvl>, Vec<Lvl>)> {
        let book = self.markets.get(&inst)?.book.as_ref()?;
        Some(book.best_first())
    }

    /// Drops `inst`'s market once GRVT holds no stream of it and none is wanted.
    fn settle(&mut self, inst: InstrumentId) {
        let Some(market) = self.markets.get_mut(&inst) else {
            return;
        };
        market.lines.retain(|_, l| l.wanted || l.wire != Wire::Idle);
        if market.lines.is_empty() && !self.active.iter().any(|s| s.inst == inst) {
            self.by_symbol.remove(&market.symbol);
            self.markets.remove(&inst);
        }
    }

    /// The answer to a request.
    fn on_answer(
        &mut self,
        frame: &Obj,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        const READ: [&str; 5] = ["jsonrpc", "id", "method", "result", "error"];
        const RESULT: [&str; 6] = [
            "stream",
            "subs",
            "unsubs",
            "num_snapshots",
            "first_sequence_number",
            "latest_sequence_number",
        ];
        let id = json::count(frame.get("id"), "id")?;
        let asked = self.markets.iter().find_map(|(inst, market)| {
            let of =
                |l: &Line| matches!(l.wire, Wire::Asked(i) | Wire::Ending(i) if u64::from(i) == id);
            let (kind, _) = market.lines.iter().find(|(_, l)| of(l))?;
            Some((*inst, *kind))
        });
        let (inst, kind) = asked.ok_or(malformed("an answer to no request waiting for one"))?;
        // Both were just found.
        let Some(market) = self.markets.get_mut(&inst) else {
            return Ok(());
        };
        let Some(line) = market.lines.get_mut(&kind) else {
            return Ok(());
        };
        let error = frame.get("error").filter(|e| !e.is_null());
        if let Wire::Ending(_) = line.wire {
            if error.is_some() {
                return Err(malformed("an unsubscribe refused"));
            }
            json::object(frame, "result")?;
            line.wire = Wire::Idle;
        } else if error.is_some_and(condemned) {
            self.counts.refusals += 1;
            note_others("an answer to a subscription", frame, &READ);
            self.refuse(inst, kind, sink, fx);
            return Ok(());
        } else if error.is_some() || !taken(json::object(frame, "result")?, &market.symbol, kind)? {
            self.counts.failures += 1;
            note_others("an answer to a subscription", frame, &READ);
            self.fail(inst, kind, sink);
            return Ok(());
        } else {
            let result = json::object(frame, "result")?;
            let first = json::array(result, "first_sequence_number")?.first();
            line.opened(json::count(first, "first_sequence_number")?);
            // Trades have no snapshot, and may have no past one to send: then the answer is all.
            let past = result.get("num_snapshots").and_then(|n| n.get(0));
            if kind == Kind::Trade && json::count(past, "num_snapshots").unwrap_or(0) == 0 {
                line.settled();
            }
        }
        self.counts.answers += 1;
        note_others("an answer to a subscription", frame, &READ);
        if let Ok(result) = json::object(frame, "result") {
            note_others("the result of a subscription", result, &RESULT);
        }
        self.asker.drive(inst, &market.symbol, kind, line, fx);
        self.settle(inst);
        Ok(())
    }

    /// GRVT refused `inst`'s `kind` stream (decision 0042).
    fn refuse(&mut self, inst: InstrumentId, kind: Kind, sink: &mut dyn MdSink, fx: &mut Effects) {
        let Some(market) = self.markets.get_mut(&inst) else {
            return;
        };
        let wanted = market.lines.remove(&kind).is_some_and(|l| l.wanted);
        if wanted {
            market.refused.insert(kind);
            market.forget(kind);
            if kind == Kind::Ticker {
                market.status = Some(TradingStatus::Halted);
            }
            for &feed in kind.feeds() {
                if self.active.remove(&Subscription { inst, feed }) {
                    sink.push(VenueMeta::NONE, health(inst, feed, FeedHealth::Refused));
                }
            }
            if self.active.iter().any(|s| s.inst == inst) {
                report(inst, market, VenueMeta::NONE, &mut self.reported, sink);
            } else if let Some(line) = market.lines.get_mut(&Kind::Ticker) {
                // Nothing of the market is subscribed any more, so its status is not either.
                *line = let_go(*line);
                self.asker
                    .drive(inst, &market.symbol, Kind::Ticker, line, fx);
            }
        }
        self.settle(inst);
    }

    /// GRVT failed the subscription of `inst`'s `kind` stream for a reason that may pass.
    fn fail(&mut self, inst: InstrumentId, kind: Kind, sink: &mut dyn MdSink) {
        let Some(market) = self.markets.get_mut(&inst) else {
            return;
        };
        if let Some(line) = market.lines.get_mut(&kind) {
            line.failed();
            if line.wanted {
                self.gap(inst, kind, VenueMeta::NONE, sink);
                self.unheard(inst, kind, sink);
            }
        }
        self.settle(inst);
    }

    /// Reports `inst` halted when `kind`, the stream that was to send its snapshot and did not, is
    /// the ticker: its status cannot be read until a ticker frame states one.
    fn unheard(&mut self, inst: InstrumentId, kind: Kind, sink: &mut dyn MdSink) {
        if kind == Kind::Ticker
            && let Some(market) = self.markets.get_mut(&inst)
        {
            market.status = Some(TradingStatus::Halted);
            report(inst, market, VenueMeta::NONE, &mut self.reported, sink);
        }
    }

    /// A frame of a kind not read here: refused where it may say of an order, a fill, a position or
    /// a request, and passed over otherwise (decision 0186 item 4).
    fn on_other(&mut self, frame: &Obj) -> Result<(), DecodeError> {
        if json::names_state(frame) {
            return Err(malformed("a frame of a kind not read"));
        }
        self.counts.unknown_frames += 1;
        note_others("a frame of a kind not read", frame, &FRAME);
        Ok(())
    }

    /// A frame of a stream.
    fn on_stream(
        &mut self,
        frame: &Obj,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let Some(kind) = Kind::named(json::text(frame, "stream")?) else {
            return self.on_other(frame);
        };
        let symbol = instrument(json::text(frame, "selector")?, kind);
        let inst = symbol.and_then(|s| self.by_symbol.get(s)).copied();
        let market = inst.and_then(|i| self.markets.get_mut(&i).map(|m| (i, m)));
        let Some((inst, market)) = market else {
            self.counts.unheld_frames += 1;
            return Ok(());
        };
        let Some(line) = market.lines.get(&kind).copied().filter(Line::reading) else {
            self.counts.unheld_frames += 1;
            return Ok(());
        };
        let spec = specs.get(inst).ok_or(DecodeError::UnknownInstrument)?;
        let Head {
            feed,
            seq,
            prev,
            at,
        } = match head(frame, &market.symbol) {
            Ok(head) => head,
            // It may have stated a status, and a quiet ticker sends no change that shows the loss.
            Err(_) if kind == Kind::Ticker => {
                self.counts.malformed_tickers += 1;
                let none = VenueMeta::NONE;
                if let Some(feed) = frame.get("feed").and_then(Value::as_object)
                    && !names_another(feed, &market.symbol)
                    && tighten(market, feed, &mut self.counts)
                {
                    report(inst, market, none, &mut self.reported, sink);
                }
                self.rebuild(inst, kind, none, sink, fx);
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let step = line.step(kind, seq, prev, at);
        let frame_of = Frame {
            inst,
            spec,
            feed,
            step,
            meta: VenueMeta {
                exch_ts: Some(at),
                exch_ts_kind: ExchTsKind::Unknown,
                // A snapshot's 0 places it nowhere among the changes.
                venue_seq: (seq != 0).then_some(seq),
            },
        };
        let counts = &mut self.counts;
        let done = match step {
            Step::Old => {
                counts.old_snapshots += 1;
                return Ok(());
            }
            Step::Repeat => {
                counts.repeats += 1;
                return Ok(());
            }
            Step::Snapshot if kind == Kind::Trade => {
                counts.past_trades += 1;
                if let Some(line) = market.lines.get_mut(&kind) {
                    line.settled();
                }
                return Ok(());
            }
            Step::Lost => {
                match kind {
                    Kind::Book => counts.book_gaps += 1,
                    Kind::Mini => counts.touch_gaps += 1,
                    Kind::Trade => counts.trade_gaps += 1,
                    Kind::Ticker => {
                        counts.ticker_gaps += 1;
                        if tighten(market, feed, counts) {
                            report(inst, market, frame_of.meta, &mut self.reported, sink);
                        }
                    }
                }
                Done::Broken
            }
            Step::Snapshot | Step::Next(_) => match kind {
                Kind::Book => on_book(market, &frame_of, counts, sink)?,
                Kind::Mini => on_mini(market, &frame_of, counts, &mut self.touches, sink)?,
                Kind::Trade => on_trade(&frame_of, counts, sink)?,
                Kind::Ticker => {
                    let wanted = |feed| self.active.contains(&Subscription { inst, feed });
                    on_ticker(market, &frame_of, &wanted, counts, sink);
                    report(inst, market, frame_of.meta, &mut self.reported, sink);
                    Done::Taken
                }
            },
        };
        note_others("a market-data frame", frame, &FRAME);
        match done {
            Done::Taken => {
                if let Some(line) = market.lines.get_mut(&kind) {
                    line.take(step, at);
                }
            }
            Done::Broken => {
                let meta = frame_of.meta;
                self.rebuild(inst, kind, meta, sink, fx);
            }
        }
        Ok(())
    }

    /// Has `inst`'s `kind` stream asked for again, once ended if it runs, and gaps its feeds.
    fn rebuild(
        &mut self,
        inst: InstrumentId,
        kind: Kind,
        meta: VenueMeta,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) {
        let Some(market) = self.markets.get_mut(&inst) else {
            return;
        };
        let Some(line) = market.lines.get_mut(&kind) else {
            return;
        };
        line.broken();
        self.counts.resubscribes += u64::from(!line.paused);
        self.asker.drive(inst, &market.symbol, kind, line, fx);
        self.gap(inst, kind, meta, sink);
    }

    /// Forgets what `inst`'s `kind` stream gave and gaps its feeds.
    fn gap(&mut self, inst: InstrumentId, kind: Kind, meta: VenueMeta, sink: &mut dyn MdSink) {
        if let Some(market) = self.markets.get_mut(&inst) {
            market.forget(kind);
        }
        for &feed in kind.feeds() {
            // A touch is gapped only while one is in force.
            let touched = kind != Kind::Mini || self.touches.remove(&inst);
            if touched && self.active.contains(&Subscription { inst, feed }) {
                sink.push(meta, health(inst, feed, FeedHealth::Gap));
            }
        }
    }
}

/// `line` with nothing needing it any more.
fn let_go(line: Line) -> Line {
    Line {
        wanted: false,
        renew: false,
        rebuilding: false,
        paused: false,
        wait: None,
        ..line
    }
}

/// Whether `error`'s code condemns the request itself, its selector, instrument or stream, so that
/// asking again cannot help: 1101 its format, 1102 and 1103 its selectors' number, 3000 its
/// instrument, 3030 its rate, 3011 and 3013 a trade stream's limit and 7725 a call "not supported
/// for stable funding", each in [STREAMS]'s error codes; and 3001 "Stream handler not found" [API].
fn condemned(error: &Value) -> bool {
    let code = error.get("code").and_then(Value::as_u64);
    code.is_some_and(|code| {
        matches!(
            code,
            1101 | 1102 | 1103 | 3000 | 3001 | 3011 | 3013 | 3030 | 7725
        )
    })
}

/// Whether a subscribe answer's `result` lists the stream asked for among those subscribed.
fn taken(result: &Obj, symbol: &str, kind: Kind) -> Result<bool, DecodeError> {
    let subs = json::array(result, "subs")?.iter();
    let mut named = subs.filter_map(|s| instrument(s.as_str()?, kind));
    Ok(named.any(|s| s == symbol))
}

/// A `v1.book.d` snapshot, or the change that follows the last.
fn on_book(
    market: &mut Market,
    f: &Frame<'_>,
    counts: &mut GrvtMdCounts,
    sink: &mut dyn MdSink,
) -> Result<Done, DecodeError> {
    let (inst, book) = (f.inst, BOOK_DELTA);
    let levels = book::read(f.feed, f.spec)?;
    let snapshot = f.step == Step::Snapshot;
    if snapshot {
        market.book = Some(Book::from_snapshot(&levels)?);
        market.epoch = market.epoch.saturating_add(1);
        let epoch = market.epoch;
        sink.push(f.meta, MdEvent::BookSnapshotBegin { inst, book, epoch });
    } else if let Some(held) = &mut market.book {
        held.apply(&levels);
        if held.crossed() {
            counts.crossed_books += 1;
            return Ok(Done::Broken);
        }
    }
    for (side, Lvl { px, qty }) in levels.iter() {
        let level = MdEvent::Level {
            inst,
            book,
            side,
            px,
            qty,
        };
        sink.push(f.meta, level);
    }
    if snapshot {
        sink.push(f.meta, MdEvent::BookSnapshotEnd { inst, book });
    }
    Ok(Done::Taken)
}

/// A `v1.mini.d` snapshot, or the change that follows the last.
fn on_mini(
    market: &mut Market,
    f: &Frame<'_>,
    counts: &mut GrvtMdCounts,
    touches: &mut BTreeSet<InstrumentId>,
    sink: &mut dyn MdSink,
) -> Result<Done, DecodeError> {
    let inst = f.inst;
    let snapshot = f.step == Step::Snapshot;
    let before = if snapshot { Top::EMPTY } else { market.top };
    let top = match before.merged(f.feed, f.spec)? {
        Some(top) => top,
        // Another field changed: the touch stands.
        None if !snapshot => return Ok(Done::Taken),
        None => Top::EMPTY,
    };
    market.top = top;
    match top.touch() {
        Ok((bid, ask)) => {
            touches.insert(inst);
            let source = TOUCH_MINI;
            let touch = MdEvent::Touch {
                inst,
                bid,
                ask,
                source,
            };
            sink.push(f.meta, touch);
        }
        Err(fault) => {
            match fault {
                Fault::Partial => counts.partial_touches += 1,
                Fault::Crossed => counts.crossed_touches += 1,
            }
            if touches.remove(&inst) {
                let feed = Feed::Touch(TOUCH_MINI);
                sink.push(f.meta, health(inst, feed, FeedHealth::Gap));
            }
        }
    }
    Ok(Done::Taken)
}

/// A live `v1.trade`.
fn on_trade(
    f: &Frame<'_>,
    counts: &mut GrvtMdCounts,
    sink: &mut dyn MdSink,
) -> Result<Done, DecodeError> {
    match trade::read(f.feed, f.spec)? {
        Some(t) => {
            let trade = MdEvent::Trade {
                inst: f.inst,
                id: None,
                aggressor: t.aggressor,
                px: t.px,
                qty: t.qty,
            };
            sink.push(f.meta, trade);
        }
        None => counts.off_book_trades += 1,
    }
    Ok(Done::Taken)
}

/// A `v1.ticker.d` snapshot, or the change that follows the last: the status read, and each value
/// of the feeds `wanted` pushed when stated here or not pushed since it was subscribed. A snapshot
/// that states no status leaves none known, so the market is halted.
fn on_ticker(
    market: &mut Market,
    f: &Frame<'_>,
    wanted: &dyn Fn(Feed) -> bool,
    counts: &mut GrvtMdCounts,
    sink: &mut dyn MdSink,
) {
    let (inst, feed) = (f.inst, f.feed);
    if let Some((status, listed)) = ticker::status(feed) {
        counts.unknown_statuses += u64::from(!listed);
        market.status = Some(status);
    } else if f.step == Step::Snapshot {
        market.status = Some(TradingStatus::Halted);
    }
    if f.step == Step::Snapshot {
        market.forget(Kind::Ticker);
    }
    let (values, told) = (&mut market.values, &mut market.told);
    let mark = ticker::price(feed, "mark_price");
    let index = ticker::price(feed, "index_price");
    let bought = ticker::number(feed, "buy_volume_24h_q");
    let sold = ticker::number(feed, "sell_volume_24h_q");
    let open_interest = ticker::open_interest(feed, f.spec.size_step.get());
    let rate = ticker::funding_rate(feed);
    let interval = ticker::funding_interval(feed);
    let next = ticker::next_funding(feed);
    let unreadable = [
        mark == Stated::Unreadable,
        index == Stated::Unreadable,
        bought == Stated::Unreadable,
        sold == Stated::Unreadable,
        open_interest == Stated::Unreadable,
        rate == Stated::Unreadable,
        interval == Stated::Unreadable,
        next == Stated::Unreadable,
    ];
    counts.unreadable_values += unreadable.into_iter().map(u64::from).sum::<u64>();
    let mark = mark.onto(&mut values.mark);
    let index = index.onto(&mut values.index);
    // Each is merged, whichever is stated.
    let stats = [
        bought.onto(&mut values.bought),
        sold.onto(&mut values.sold),
        open_interest.onto(&mut values.open_interest),
    ];
    let funding = [
        rate.onto(&mut values.funding_rate),
        interval.onto(&mut values.funding_interval),
        next.onto(&mut values.next_funding),
    ];
    let mut due = |feed, stated| wanted(feed) && (told.insert(feed) || stated);
    if let Some(px) = values.mark
        && due(Feed::Mark, mark)
    {
        sink.push(f.meta, MdEvent::Mark { inst, px });
    }
    if let Some(px) = values.index
        && due(Feed::Index, index)
    {
        sink.push(f.meta, MdEvent::Index { inst, px });
    }
    if let Some(percent) = values.funding_rate
        && due(Feed::Funding, funding.contains(&true))
    {
        match ticker::rate_e12(percent) {
            Some(rate_e12) => {
                let next = values.next_funding;
                let funding = MdEvent::Funding {
                    inst,
                    rate_e12,
                    interval: values.funding_interval,
                    // One not after this frame's own time has passed: it is no next one.
                    next: next.filter(|next| f.meta.exch_ts.is_some_and(|at| next.0 > at.0)),
                };
                sink.push(f.meta, funding);
            }
            None => counts.funding_too_fine += 1,
        }
    }
    let volume = values
        .bought
        .zip(values.sold)
        .and_then(|(bought, sold)| bought.checked_add(sold));
    if (volume.is_none() && values.open_interest.is_none())
        || !due(Feed::Stats, stats.contains(&true))
    {
        return;
    }
    let volume_24h_quote = volume.and_then(|v| money(v, f.spec.quote_ccy));
    let oi = values.open_interest;
    counts.volume_too_fine += u64::from(volume.is_some() && volume_24h_quote.is_none());
    if volume_24h_quote.is_some() || oi.is_some() {
        let stats = MdEvent::Stats {
            inst,
            volume_24h_quote,
            oi,
        };
        sink.push(f.meta, stats);
    }
}

impl MdCodec for GrvtMd {
    /// Nothing to send: the subscriptions follow, and public streams take no authentication.
    fn on_open(&mut self, _fx: &mut Effects) {}

    /// One request for each stream no longer needed and each newly needed, in instrument order.
    /// Every subscription is checked before anything is asked for, so a refusal sends nothing; one
    /// already taken, or one not taken removed, changes nothing. One added again after GRVT refused
    /// its stream asks for that stream again.
    fn subscribe(
        &mut self,
        add: &[Subscription],
        remove: &[Subscription],
        specs: &SpecTable,
        fx: &mut Effects,
    ) -> Result<(), VenueError> {
        self.config.map_err(VenueError::Config)?;
        for &sub in remove {
            line::check(specs.get(sub.inst), sub)?;
        }
        let adds = add
            .iter()
            .map(|&sub| line::check(specs.get(sub.inst), sub).map(|(k, s)| (sub, k, s)))
            .collect::<Result<Vec<_>, _>>()?;
        let mut touched = BTreeSet::new();
        for sub in remove {
            self.active.remove(sub);
            touched.insert(sub.inst);
            if let Some(market) = self.markets.get_mut(&sub.inst) {
                market.told.remove(&sub.feed);
            }
        }
        for (sub, kind, symbol) in adds {
            touched.insert(sub.inst);
            self.by_symbol.insert(symbol.to_owned(), sub.inst);
            let market = self
                .markets
                .entry(sub.inst)
                .or_insert_with(|| Market::new(symbol));
            if self.active.insert(sub) {
                market.refused.remove(&kind);
                market.refused.remove(&Kind::Ticker);
            }
        }
        for inst in touched {
            let Some(market) = self.markets.get_mut(&inst) else {
                continue;
            };
            let subs = self.active.iter().filter(|s| s.inst == inst);
            let mut desired: BTreeSet<Kind> = subs.filter_map(|s| Kind::of(s.feed)).collect();
            if !desired.is_empty() {
                desired.insert(Kind::Ticker);
            }
            desired.retain(|k| !market.refused.contains(k));
            for &kind in &desired {
                market.lines.entry(kind).or_insert_with(Line::new).wanted = true;
            }
            let kinds: Vec<Kind> = market.lines.keys().copied().collect();
            for kind in kinds {
                if !desired.contains(&kind) {
                    market.forget(kind);
                }
                if let Some(line) = market.lines.get_mut(&kind) {
                    if !desired.contains(&kind) {
                        *line = let_go(*line);
                    }
                    self.asker.drive(inst, &market.symbol, kind, line, fx);
                }
            }
            self.settle(inst);
        }
        Ok(())
    }

    /// One frame, read whole before anything is pushed.
    fn on_frame(
        &mut self,
        f: RawFrame<'_>,
        _scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let RawFrame::Text(text) = f else {
            return Err(malformed("a binary frame"));
        };
        let value: Value = serde_json::from_str(text).map_err(|_| malformed("not JSON"))?;
        let Value::Object(frame) = value else {
            return Err(malformed("not a JSON object"));
        };
        if frame.contains_key("stream") {
            self.on_stream(&frame, specs, sink, fx)
        } else if frame.contains_key("result") || frame.contains_key("error") {
            self.on_answer(&frame, sink, fx)
        } else {
            self.on_other(&frame)
        }
    }

    /// No market-data request is made over HTTP: every stream sends its own snapshot.
    fn on_http(
        &mut self,
        _tag: HttpTag,
        _resp: Result<HttpResponse<'_>, HttpFailure>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        _sink: &mut dyn MdSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        Err(malformed("no GRVT market-data request is made"))
    }

    /// A wait past its end. A stream answered whose first snapshot never came, or whose first
    /// request failed, is asked for again.
    /// One not answered, whose request the runtime's rate limiter may have dropped for want of
    /// room, or one already asked for again, has the runtime asked for a reconnect, once an epoch.
    /// Either way a market whose ticker it was is halted, its status not read in time.
    /// A wait whose stream sent its snapshot, or was let go, does nothing.
    fn on_timer(
        &mut self,
        tag: TimerTag,
        _now: MonoNs,
        _wall: WallNs,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) {
        let late = self.markets.iter().find_map(|(inst, market)| {
            let (kind, line) = market.lines.iter().find(|(_, l)| l.wait == Some(tag))?;
            Some((*inst, *kind, *line))
        });
        let Some((inst, kind, line)) = late else {
            return;
        };
        if matches!(line.wire, Wire::Open | Wire::Idle) && !line.rebuilding {
            self.rebuild(inst, kind, VenueMeta::NONE, sink, fx);
        } else if !self.reconnecting {
            self.reconnecting = true;
            self.counts.reconnects += 1;
            fx.push(Effect::Reconnect {
                stream: self.asker.stream,
                reason: "a GRVT stream sent no answer or snapshot within its wait",
            });
        }
        self.unheard(inst, kind, sink);
    }

    /// None: GRVT's pages document none.
    fn keepalive(&self) -> Option<Keepalive> {
        None
    }

    /// Public market data holds no credential.
    fn redact_inbound(&self, _input: Inbound<'_>) -> InboundSpans {
        InboundSpans::NONE
    }
}
