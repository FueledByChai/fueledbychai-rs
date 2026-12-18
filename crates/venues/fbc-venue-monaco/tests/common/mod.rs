//! What the Monaco market-data tests share: a configuration, the spec table discovery reads from
//! the two pages of `fixtures/monaco/rest/` (BTC/USDC, ETH/USDC and the inactive DOGE/USDC
//! perpetuals), the hand-built frames of `fixtures/monaco/md/`, and a driver that hands a
//! [`MonacoMd`] frames and keeps an `fbc-book` book of what it pushes, as a consumer's `MdBooks`
//! would.

#![allow(dead_code)]

use std::path::PathBuf;

use fbc_book::{BookState, Books, L2Book};
use fbc_core::{
    AliasTable, BookSide, DecodeError, Effect, Effects, EncodeCtx, Feed, FeedHealth, HttpResponse,
    InstrumentId, InstrumentResolver, InstrumentSpecDraft, Listing, Lots, Lvl, MdCodec, MdEvent,
    MdSink, MonoNs, NonceBlock, PlanStep, RawFrame, SpecTable, StreamId, Subscription, Ticks,
    TimerTag, UnderlyingId, VenueConfig, VenueFactory, VenueId, VenueMeta, WallNs,
    dispatch_market_data,
};
use fbc_venue_monaco::discover::PAIRS_TAG;
use fbc_venue_monaco::{
    BOOK_DEPTH, KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL, Monaco, MonacoMd,
    MonacoMdCounts, TOUCH_BBO,
};
use rust_decimal::Decimal;
use serde_json::Value;

pub const BTC: InstrumentId = InstrumentId::new(1);
pub const ETH: InstrumentId = InstrumentId::new(2);
pub const DOGE: InstrumentId = InstrumentId::new(3);

/// Each instrument's pair UUID, as the REST fixture lists it.
pub const BTC_ID: &str = "5f0e0000-0000-4000-8000-000000000001";
pub const ETH_ID: &str = "5f0e0000-0000-4000-8000-000000000003";
pub const DOGE_ID: &str = "5f0e0000-0000-4000-8000-000000000007";

/// The codec's stream.
pub const STREAM: StreamId = StreamId(0);

/// Every key, with the values the tests run under: Monaco's testnet origins.
pub const CONFIG: [(&str, &str); 4] = [
    (KEY_REST_URL, "https://staging.apimonaco.xyz"),
    (KEY_REST_TIMEOUT, "5000ms"),
    (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz"),
    (KEY_RESUBSCRIBE_WAIT, "2000ms"),
];

/// [`CONFIG`]'s wait for a resubscribe's snapshot.
pub const RESUBSCRIBE_WAIT: std::time::Duration = std::time::Duration::from_millis(2_000);

pub fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in CONFIG {
        cfg.insert(key, value);
    }
    cfg
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/monaco")
}

/// The frame `fixtures/monaco/md/<name>.json`, without its line end.
pub fn frame(name: &str) -> String {
    let path = fixtures().join("md").join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    text.trim_end().to_owned()
}

/// The frame `name` as JSON, to be edited into a variant.
pub fn json(name: &str) -> Value {
    serde_json::from_str(&frame(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// Every perpetual discovery reads from the two REST fixture pages.
fn drafts() -> Vec<InstrumentSpecDraft> {
    let cfg = config();
    let caps = Monaco.caps(&cfg).unwrap();
    let mut plan = Monaco.discover(&cfg).unwrap();
    for page in ["pairs_page_1.json", "pairs_page_2.json"] {
        let body = std::fs::read(fixtures().join("rest").join(page)).unwrap();
        let answer = HttpResponse {
            status: 200,
            headers: &[],
            body: &body,
        };
        let step =
            dispatch_market_data(&caps, |scope| plan.parse(&[(PAIRS_TAG, Ok(answer))], scope))
                .unwrap();
        match step {
            PlanStep::Done(drafts) => return drafts,
            PlanStep::Next(next) => {
                let ctx = EncodeCtx {
                    wall: WallNs(0),
                    mono: MonoNs(0),
                    nonces: NonceBlock::EMPTY,
                };
                plan = next.build(&ctx).unwrap();
            }
        }
    }
    panic!("discovery asked for more than the fixture's two pages")
}

/// BTC/USDC, ETH/USDC and DOGE/USDC as discovery reads them from the REST fixture.
pub fn specs() -> SpecTable {
    let drafts = drafts();
    let venue = VenueId::new(7);
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let mut table = SpecTable::new();
    for (id, symbol) in [(BTC, "BTC/USDC"), (ETH, "ETH/USDC"), (DOGE, "DOGE/USDC")] {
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

pub fn sub(inst: InstrumentId, feed: Feed) -> Subscription {
    Subscription { inst, feed }
}

pub fn book_sub(inst: InstrumentId) -> Subscription {
    sub(inst, Feed::Book(BOOK_DEPTH))
}

pub fn touch_sub(inst: InstrumentId) -> Subscription {
    sub(inst, Feed::Touch(TOUCH_BBO))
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

/// A BTC price in ticks of 0.01.
pub fn btc_px(price: &str) -> Ticks {
    let ticks = dec(price) * Decimal::from(100);
    assert!(ticks.fract().is_zero(), "{price} is off BTC's tick");
    Ticks(i64::try_from(ticks.mantissa() / 10i128.pow(ticks.scale())).unwrap())
}

/// A BTC size in lots of 0.00001.
pub fn btc_qty(qty: &str) -> Lots {
    let lots = dec(qty) * Decimal::from(100_000);
    assert!(lots.fract().is_zero(), "{qty} is off BTC's step");
    Lots::new(i64::try_from(lots.mantissa() / 10i128.pow(lots.scale())).unwrap()).unwrap()
}

pub fn btc_lvl(price: &str, qty: &str) -> Lvl {
    Lvl {
        px: btc_px(price),
        qty: btc_qty(qty),
    }
}

/// A BTC level event of the depth book.
pub fn level(side: BookSide, price: &str, qty: &str) -> MdEvent {
    MdEvent::Level {
        inst: BTC,
        book: BOOK_DEPTH,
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

/// The gap event of `inst`'s depth book.
pub fn book_gap(inst: InstrumentId) -> MdEvent {
    gap(inst, Feed::Book(BOOK_DEPTH))
}

/// A codec under [`config`], subscribed, with `fbc-book` books fed what it pushes.
pub struct Driver {
    pub codec: MonacoMd,
    pub specs: SpecTable,
    pub books: Books,
    /// The effects asked for and not yet taken.
    pub fx: Effects,
}

impl Driver {
    /// A codec subscribed to `subs`, its subscribe effects left in [`Driver::fx`].
    pub fn new(subs: &[Subscription]) -> Driver {
        let mut codec = MonacoMd::new(STREAM, &config());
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

    /// Hands the codec `text`: what it pushed, each event applied to the books, or its refusal,
    /// which must have pushed nothing.
    pub fn try_text(&mut self, text: &str) -> Result<Vec<(VenueMeta, MdEvent)>, DecodeError> {
        let caps = Monaco.caps(&config()).unwrap();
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
    pub fn sent_and_timers(&mut self) -> (Vec<String>, Vec<(TimerTag, std::time::Duration)>) {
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

    /// `inst`'s depth book as the events built it.
    pub fn book(&self, inst: InstrumentId) -> &L2Book {
        self.books.get(inst, BOOK_DEPTH).expect("a book")
    }

    pub fn state(&self, inst: InstrumentId) -> BookState {
        self.books
            .get(inst, BOOK_DEPTH)
            .map_or(BookState::AwaitingSnapshot, L2Book::state)
    }

    /// Whether `inst`'s depth book is valid: a book never made valid, or gapped, is not.
    pub fn valid(&self, inst: InstrumentId) -> bool {
        matches!(self.state(inst), BookState::Valid { .. })
    }

    pub fn counts(&self) -> MonacoMdCounts {
        self.codec.counts()
    }

    /// Adds `add` and removes `remove` through the codec's subscribe.
    pub fn subscribe(&mut self, add: &[Subscription], remove: &[Subscription]) {
        self.codec
            .subscribe(add, remove, &self.specs, &mut self.fx)
            .unwrap();
    }
}

/// The frame `{"type":"<kind>","channels":[..]}` the codec writes, channels in order.
pub fn wire(kind: &str, channels: &[String]) -> String {
    let names: Vec<String> = channels.iter().map(|c| format!("\"{c}\"")).collect();
    format!(r#"{{"type":"{kind}","channels":[{}]}}"#, names.join(","))
}

/// The codec's own resubscribe of `channel`: its unsubscribe, then its subscribe.
pub fn again(channel: String) -> Vec<String> {
    vec![
        wire("Unsubscribe", std::slice::from_ref(&channel)),
        wire("Subscribe", &[channel]),
    ]
}

pub fn depth(uuid: &str) -> String {
    format!("depth:{uuid}:MARGIN")
}

pub fn bbo(uuid: &str) -> String {
    format!("bbo:{uuid}:MARGIN")
}

pub fn trades(uuid: &str) -> String {
    format!("trades:{uuid}")
}

pub fn stats(uuid: &str) -> String {
    format!("market_stats:{uuid}")
}

pub fn instrument(uuid: &str) -> String {
    format!("instrument:{uuid}")
}

/// `n` perpetuals shaped as BTC/USDC, each its own instrument, symbol (`S<i>/USDC`) and pair
/// UUID, numbered from 1 in the order of their UUIDs.
pub fn many_specs(n: u32) -> SpecTable {
    let btc = specs().get(BTC).unwrap().clone();
    let caps = Monaco.caps(&config()).unwrap();
    let mut table = SpecTable::new();
    for i in 1..=n {
        let mut spec = btc.clone();
        spec.id = InstrumentId::new(i);
        spec.venue_symbol =
            dispatch_market_data(&caps, |scope| scope.venue_symbol(&format!("S{i}/USDC"))).unwrap();
        spec.native_id = Some(fbc_core::VenueNativeId::Text(
            format!("5f0e0000-0000-4000-8000-{:012}", 10_000 + i).into(),
        ));
        table.insert(spec);
    }
    table
}
