//! What the GRVT market-data tests share: a configuration, the spec table discovery reads from
//! `fixtures/grvt/rest/` (BTC, ETH and DOGE against USDT, the last reduce-only), the hand-built
//! frames of `fixtures/grvt/md/`, the answers GRVT gives requests, and a driver that hands a
//! [`GrvtMd`] frames and keeps an `fbc-book` book of what it pushes, as a consumer's `MdBooks`
//! would.

#![allow(dead_code)]

use std::path::PathBuf;
use std::time::Duration;

use fbc_book::{BookState, Books, L2Book};
use fbc_core::{
    AliasTable, BookSide, DecodeError, Effect, Effects, Feed, FeedHealth, HttpResponse,
    InstrumentId, InstrumentResolver, InstrumentSpecDraft, Listing, Lots, Lvl, MdCodec, MdEvent,
    MdSink, MonoNs, PlanStep, RawFrame, SpecTable, StreamId, Subscription, Ticks, TimerTag,
    UnderlyingId, VenueConfig, VenueFactory, VenueId, VenueMeta, WallNs, dispatch_market_data,
};
use fbc_venue_grvt::discover::INSTRUMENTS_TAG;
use fbc_venue_grvt::{
    BOOK_DELTA, Grvt, GrvtMd, GrvtMdCounts, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT,
    KEY_RESUBSCRIBE_WAIT, TOUCH_MINI,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};

pub const BTC: InstrumentId = InstrumentId::new(1);
pub const ETH: InstrumentId = InstrumentId::new(2);
pub const DOGE: InstrumentId = InstrumentId::new(3);

/// Each instrument's name.
pub const BTC_NAME: &str = "BTC_USDT_Perp";
pub const ETH_NAME: &str = "ETH_USDT_Perp";
pub const DOGE_NAME: &str = "DOGE_USDT_Perp";

/// The streams, each with the part of its selector after the instrument.
pub const BOOK: (&str, &str) = ("v1.book.d", "50");
pub const MINI: (&str, &str) = ("v1.mini.d", "0");
pub const TRADE: (&str, &str) = ("v1.trade", "50");
pub const TICKER: (&str, &str) = ("v1.ticker.d", "100");

/// The codec's stream.
pub const STREAM: StreamId = StreamId(0);

/// Every key, with the values the tests run under: GRVT's testnet origins.
pub const CONFIG: [(&str, &str); 4] = [
    (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io"),
    (KEY_REST_TIMEOUT, "5000ms"),
    (KEY_DATA_WS_URL, "wss://market-data.testnet.grvt.io"),
    (KEY_RESUBSCRIBE_WAIT, "2000ms"),
];

/// [`CONFIG`]'s wait for an answer or a snapshot.
pub const WAIT: Duration = Duration::from_millis(2_000);

pub fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in CONFIG {
        cfg.insert(key, value);
    }
    cfg
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/grvt")
}

/// The frame `fixtures/grvt/md/<name>.json`, without its line end.
pub fn frame(name: &str) -> String {
    let path = fixtures().join("md").join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    text.trim_end().to_owned()
}

/// The frame `name` as JSON, to be edited into a variant.
pub fn json(name: &str) -> Value {
    serde_json::from_str(&frame(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// The frame `name` with `edits` made to its `feed`, a `null` removing the member.
pub fn edited(name: &str, edits: &[(&str, Value)]) -> Value {
    let mut frame = json(name);
    let feed = frame["feed"].as_object_mut().unwrap();
    for (key, value) in edits {
        match value {
            Value::Null => feed.remove(*key),
            value => feed.insert((*key).to_owned(), value.clone()),
        };
    }
    frame
}

/// The frame `name` numbered `seq`, naming the one before it.
pub fn numbered(name: &str, seq: u64) -> Value {
    let mut frame = json(name);
    frame["sequence_number"] = json!(seq.to_string());
    frame["prev_sequence_number"] = json!(seq.saturating_sub(1).to_string());
    frame
}

/// Every perpetual discovery reads from the REST fixture.
fn drafts() -> Vec<InstrumentSpecDraft> {
    let cfg = config();
    let caps = Grvt.caps(&cfg).unwrap();
    let plan = Grvt.discover(&cfg).unwrap();
    let body = std::fs::read(fixtures().join("rest/all_instruments.json")).unwrap();
    let answer = HttpResponse {
        status: 200,
        headers: &[],
        body: &body,
    };
    let read = [(INSTRUMENTS_TAG, Ok(answer))];
    match dispatch_market_data(&caps, |scope| plan.parse(&read, scope)).unwrap() {
        PlanStep::Done(drafts) => drafts,
        PlanStep::Next(_) => panic!("discovery is one round"),
    }
}

/// BTC, ETH and DOGE as discovery reads them from the REST fixture.
pub fn specs() -> SpecTable {
    let drafts = drafts();
    let venue = VenueId::new(7);
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let mut table = SpecTable::new();
    for (id, symbol) in [(BTC, BTC_NAME), (ETH, ETH_NAME), (DOGE, DOGE_NAME)] {
        let draft = drafts
            .iter()
            .find(|d| d.venue_symbol.as_wire() == symbol)
            .unwrap_or_else(|| panic!("{symbol} in the fixture"))
            .clone();
        let listing = Listing {
            id,
            underlying: UnderlyingId::new(id.get()),
        };
        resolver.list(venue, draft.asset, listing).unwrap();
        table.insert(resolver.spec(venue, draft, 1, WallNs(0)).unwrap());
    }
    table
}

/// `n` perpetuals shaped as BTC's, each its own instrument and symbol (`S<i>_USDT_Perp`), numbered
/// from 1.
pub fn many_specs(n: u32) -> SpecTable {
    let btc = specs().get(BTC).unwrap().clone();
    let caps = Grvt.caps(&config()).unwrap();
    let mut table = SpecTable::new();
    for i in 1..=n {
        let mut spec = btc.clone();
        spec.id = InstrumentId::new(i);
        let symbol = format!("S{i}_USDT_Perp");
        spec.venue_symbol =
            dispatch_market_data(&caps, |scope| scope.venue_symbol(&symbol)).unwrap();
        table.insert(spec);
    }
    table
}

pub fn sub(inst: InstrumentId, feed: Feed) -> Subscription {
    Subscription { inst, feed }
}

pub fn book_sub(inst: InstrumentId) -> Subscription {
    sub(inst, Feed::Book(BOOK_DELTA))
}

pub fn touch_sub(inst: InstrumentId) -> Subscription {
    sub(inst, Feed::Touch(TOUCH_MINI))
}

/// Every feed the codec decodes on `inst`.
pub fn every_feed(inst: InstrumentId) -> Vec<Subscription> {
    vec![
        book_sub(inst),
        touch_sub(inst),
        sub(inst, Feed::Trades),
        sub(inst, Feed::Mark),
        sub(inst, Feed::Index),
        sub(inst, Feed::Funding),
        sub(inst, Feed::Stats),
    ]
}

/// The request frame the codec writes.
pub fn request(method: &str, stream: (&str, &str), name: &str, id: u32) -> String {
    let (stream, rate) = stream;
    format!(
        r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"stream":"{stream}","selectors":["{name}@{rate}"]}},"id":{id}}}"#
    )
}

pub fn subscribe(stream: (&str, &str), name: &str, id: u32) -> String {
    request("subscribe", stream, name, id)
}

pub fn unsubscribe(stream: (&str, &str), name: &str, id: u32) -> String {
    request("unsubscribe", stream, name, id)
}

/// GRVT's answer to `asked`, a request of the codec's: for a subscription, its first change to be
/// numbered `first`. The fixture `subscribed` or `unsubscribed`, made to answer it.
pub fn answer(asked: &str, first: u64) -> String {
    let asked: Value = serde_json::from_str(asked).unwrap();
    let (stream, selectors) = (&asked["params"]["stream"], &asked["params"]["selectors"]);
    let mut answer = match asked["method"].as_str().unwrap() {
        "subscribe" => {
            let mut answer = json("subscribed");
            answer["result"]["subs"] = selectors.clone();
            answer["result"]["first_sequence_number"] = json!([first.to_string()]);
            answer["result"]["latest_sequence_number"] = json!([(first - 1).to_string()]);
            answer
        }
        _ => {
            let mut answer = json("unsubscribed");
            answer["result"]["unsubs"] = selectors.clone();
            answer
        }
    };
    answer["result"]["stream"] = stream.clone();
    answer["id"] = asked["id"].clone();
    answer.to_string()
}

/// GRVT's refusal of `asked`: the fixture `refused`, made to answer it.
pub fn refusal(asked: &str) -> String {
    let asked: Value = serde_json::from_str(asked).unwrap();
    let mut refusal = json("refused");
    refusal["id"] = asked["id"].clone();
    refusal.to_string()
}

/// GRVT's failure of `asked` with `code`: the fixture `refused`, made to answer it so.
pub fn failure(asked: &str, code: Value) -> String {
    let mut failure: Value = serde_json::from_str(&refusal(asked)).unwrap();
    failure["error"]["code"] = code;
    failure.to_string()
}

/// The frame `name` made ETH's, with `edits` made to its `feed`.
pub fn eths(name: &str, edits: &[(&str, Value)]) -> Value {
    let mut frame = edited(name, edits);
    let selector = frame["selector"].as_str().unwrap().replace("BTC", "ETH");
    frame["selector"] = json!(selector);
    frame["feed"]["instrument"] = json!(ETH_NAME);
    frame
}

/// What the fixtures number a stream's first change: BTC's book from 101, ETH's from 51.
pub fn first_of(asked: &str) -> u64 {
    let asked: Value = serde_json::from_str(asked).unwrap();
    match asked["params"]["stream"].as_str().unwrap() {
        "v1.book.d" if asked["params"]["selectors"][0] == "ETH_USDT_Perp@50" => 51,
        "v1.book.d" => 101,
        "v1.mini.d" => 301,
        "v1.trade" => 501,
        "v1.ticker.d" => 701,
        other => panic!("{other}"),
    }
}

/// A sink that keeps what it is pushed.
#[derive(Default)]
pub struct Kept(pub Vec<(VenueMeta, MdEvent)>);

impl MdSink for Kept {
    fn push(&mut self, meta: VenueMeta, ev: MdEvent) {
        self.0.push((meta, ev));
    }
}

pub fn dec(text: &str) -> Decimal {
    Decimal::from_str_exact(text).unwrap_or_else(|e| panic!("{text}: {e}"))
}

/// A BTC price in ticks of 0.2.
pub fn btc_px(price: &str) -> Ticks {
    let ticks = dec(price) / dec("0.2");
    assert!(ticks.fract().is_zero(), "{price} is off BTC's tick");
    Ticks(ticks.to_i64().unwrap())
}

/// A BTC size in lots of 0.002.
pub fn btc_qty(qty: &str) -> Lots {
    let lots = dec(qty) / dec("0.002");
    assert!(lots.fract().is_zero(), "{qty} is off BTC's step");
    Lots::new(lots.to_i64().unwrap()).unwrap()
}

pub fn btc_lvl(price: &str, qty: &str) -> Lvl {
    Lvl {
        px: btc_px(price),
        qty: btc_qty(qty),
    }
}

/// A BTC level event of the book.
pub fn level(side: BookSide, price: &str, qty: &str) -> MdEvent {
    MdEvent::Level {
        inst: BTC,
        book: BOOK_DELTA,
        side,
        px: btc_px(price),
        qty: btc_qty(qty),
    }
}

/// The gap event of `inst`'s `feed`.
pub fn gap(inst: InstrumentId, feed: Feed) -> MdEvent {
    MdEvent::Health {
        inst,
        feed,
        h: FeedHealth::Gap,
    }
}

/// The gap event of `inst`'s book.
pub fn book_gap(inst: InstrumentId) -> MdEvent {
    gap(inst, Feed::Book(BOOK_DELTA))
}

/// A codec under [`config`], subscribed, with `fbc-book` books fed what it pushes.
pub struct Driver {
    pub codec: GrvtMd,
    pub specs: SpecTable,
    pub books: Books,
    /// The effects asked for and not yet taken.
    pub fx: Effects,
}

impl Driver {
    /// A codec subscribed to `subs`, its subscribe effects left in [`Driver::fx`].
    pub fn new(subs: &[Subscription]) -> Driver {
        let mut codec = GrvtMd::new(STREAM, &config());
        let specs = specs();
        let mut fx = Effects::new();
        codec.on_open(&mut fx);
        codec.subscribe(subs, &[], &specs, &mut fx).unwrap();
        Driver {
            codec,
            specs,
            books: Books::new(),
            fx,
        }
    }

    /// A codec subscribed to `subs`, each request answered as the fixtures are numbered.
    pub fn open(subs: &[Subscription]) -> Driver {
        let mut d = Driver::new(subs);
        d.answer_all();
        d
    }

    /// Answers every request asked for since the last take, as the fixtures are numbered, and
    /// those asked for meanwhile: the requests.
    pub fn answer_all(&mut self) -> Vec<String> {
        let mut answered = Vec::new();
        loop {
            let (asked, _) = self.sent_and_timers();
            if asked.is_empty() {
                return answered;
            }
            for asked in asked {
                assert_eq!(self.feed_text(&answer(&asked, first_of(&asked))), []);
                answered.push(asked);
            }
        }
    }

    /// Answers the end the codec asked for of a stream it found broken, and the request for it
    /// again with `first` as its first change's number: the tag of the wait it runs under.
    pub fn renewed(&mut self, first: u64) -> TimerTag {
        let (ended, timers) = self.sent_and_timers();
        assert_eq!((ended.len(), timers.len()), (1, 1));
        assert_eq!(timers[0].1, WAIT);
        assert_eq!(self.feed_text(&answer(&ended[0], 0)), []);
        let (asked, more) = self.sent_and_timers();
        assert_eq!((asked.len(), more.len()), (1, 0));
        assert_eq!(self.feed_text(&answer(&asked[0], first)), []);
        timers[0].0
    }

    /// Hands the codec `text`: what it pushed, each event applied to the books, or its refusal,
    /// which must have pushed nothing.
    pub fn try_text(&mut self, text: &str) -> Result<Vec<(VenueMeta, MdEvent)>, DecodeError> {
        let caps = Grvt.caps(&config()).unwrap();
        let mut sink = Kept::default();
        let codec = &mut self.codec;
        let (specs, fx) = (&self.specs, &mut self.fx);
        let before = fx.len();
        let result = dispatch_market_data(&caps, |scope| {
            codec.on_frame(RawFrame::Text(text), scope, specs, &mut sink, fx)
        });
        if result.is_err() {
            assert!(sink.0.is_empty(), "a refused frame pushed events");
            assert_eq!(fx.len(), before, "a refused frame asked for effects");
        }
        result?;
        for (_, ev) in &sink.0 {
            self.books.apply(ev).unwrap();
        }
        self.check_copies();
        Ok(sink.0)
    }

    /// Every book the codec holds a valid copy of is that copy, as the events it pushed built
    /// it.
    fn check_copies(&self) {
        for inst in [BTC, ETH, DOGE] {
            if let Some(copy) = self.codec.book_copy(inst) {
                let top = self.book(inst).top(usize::MAX).expect("a valid book");
                assert_eq!((top.bids, top.asks), copy, "{inst:?}");
            }
        }
    }

    /// Hands the codec frame `name`, which it must take: what it pushed.
    pub fn feed(&mut self, name: &str) -> Vec<MdEvent> {
        self.feed_text(&frame(name))
    }

    /// Hands the codec `text`, which it must take: what it pushed.
    pub fn feed_text(&mut self, text: &str) -> Vec<MdEvent> {
        let pushed = self
            .try_text(text)
            .unwrap_or_else(|e| panic!("{text}: {e}"));
        pushed.into_iter().map(|(_, ev)| ev).collect()
    }

    /// Hands the codec `value`, which it must take: what it pushed.
    pub fn feed_json(&mut self, value: &Value) -> Vec<MdEvent> {
        self.feed_text(&value.to_string())
    }

    /// The effects asked for since the last call.
    pub fn take_fx(&mut self) -> Vec<Effect> {
        self.fx.take()
    }

    /// Fires the codec's timer `tag`: what it pushed. The effects it asks for are left in
    /// [`Driver::fx`].
    pub fn fire(&mut self, tag: TimerTag) -> Vec<MdEvent> {
        let mut sink = Kept::default();
        self.codec
            .on_timer(tag, MonoNs(0), WallNs(0), &mut sink, &mut self.fx);
        sink.0.into_iter().map(|(_, ev)| ev).collect()
    }

    /// The frames asked to be sent since the last take, as text, and the timers asked for, as
    /// their tags and waits, and nothing else.
    pub fn sent_and_timers(&mut self) -> (Vec<String>, Vec<(TimerTag, Duration)>) {
        let (mut frames, mut timers) = (Vec::new(), Vec::new());
        for effect in self.take_fx() {
            match effect {
                Effect::Send { stream, frame, .. } => {
                    assert_eq!(stream, STREAM);
                    frames.push(String::from_utf8(frame.bytes().to_vec()).unwrap());
                }
                Effect::Timer { tag, after } => timers.push((tag, after)),
                other => panic!("neither a frame nor a timer: {other:?}"),
            }
        }
        (frames, timers)
    }

    /// The frames asked to be sent since the last take, as text, and nothing else.
    pub fn sent(&mut self) -> Vec<String> {
        self.take_fx()
            .into_iter()
            .map(|effect| match effect {
                Effect::Send { stream, frame, .. } => {
                    assert_eq!(stream, STREAM);
                    String::from_utf8(frame.bytes().to_vec()).unwrap()
                }
                other => panic!("not a frame: {other:?}"),
            })
            .collect()
    }

    /// `inst`'s book as the events built it.
    pub fn book(&self, inst: InstrumentId) -> &L2Book {
        self.books.get(inst, BOOK_DELTA).expect("a book")
    }

    pub fn state(&self, inst: InstrumentId) -> BookState {
        self.books
            .get(inst, BOOK_DELTA)
            .map_or(BookState::AwaitingSnapshot, L2Book::state)
    }

    /// Whether `inst`'s book is valid: a book never made valid, or gapped, is not.
    pub fn valid(&self, inst: InstrumentId) -> bool {
        matches!(self.state(inst), BookState::Valid { .. })
    }

    pub fn counts(&self) -> GrvtMdCounts {
        self.codec.counts()
    }

    /// Adds `add` and removes `remove` through the codec's subscribe.
    pub fn subscribe(&mut self, add: &[Subscription], remove: &[Subscription]) {
        self.codec
            .subscribe(add, remove, &self.specs, &mut self.fx)
            .unwrap();
    }
}
