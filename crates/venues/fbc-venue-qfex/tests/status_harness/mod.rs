//! What the status poll's tests share (FBC-64hq, decision 0178): the configurations, the spec
//! table discovery reads from `fixtures/qfex/rest/refdata.json` (`AAPL-USD` `ACTIVE`, `NVDA-USD`
//! `INACTIVE`), the one-symbol answers of `fixtures/qfex/rest/status/`, the poll endpoint
//! `plan_md` plans, and [`Sim`], which runs the poll's codec as the runtime does: each timer at
//! its due instant, or as late as the test says, each read held until the test answers it, on a
//! clock the test moves.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use fbc_core::{
    AliasTable, DecodeError, Effect, Effects, EndpointPlan, Feed, HttpFailure, HttpResponse,
    HttpTag, InstrumentId, InstrumentResolver, Listing, MdCodec, MdEvent, MdSink, MonoNs,
    SpecTable, Subscription, TimerTag, TradingStatus, UnderlyingId, VenueCaps, VenueConfig,
    VenueFactory, VenueId, VenueMeta, WallNs, dispatch_market_data,
};
use fbc_venue_qfex::discover::REFDATA_TAG;
use fbc_venue_qfex::{
    KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL, KEY_STATUS_INTERVAL, KEY_STATUS_MAX_AGE, Qfex,
    STATUS_STREAM,
};
use serde_json::Value;

pub const AAPL: InstrumentId = InstrumentId::new(1);
pub const NVDA: InstrumentId = InstrumentId::new(3);
pub const SYMBOLS: [(InstrumentId, &str); 2] = [(AAPL, "AAPL-USD"), (NVDA, "NVDA-USD")];

pub const TRADING: TradingStatus = TradingStatus::Trading;
pub const HALTED: TradingStatus = TradingStatus::Halted;
pub const DELISTED: TradingStatus = TradingStatus::Delisted;

/// [`polled`]'s interval, in seconds: longer than its 5 s REST timeout.
pub const INTERVAL: u64 = 10;
/// Its maximum age, in seconds: three intervals, the smallest admitted.
pub const MAX_AGE: u64 = 30;

/// Market data and discovery alone, with no status key.
pub fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_MDS_URL, "wss://mds.qfex.com");
    cfg.insert(KEY_REST_URL, "https://api.qfex.com/");
    cfg.insert(KEY_REST_TIMEOUT, "5s");
    cfg
}

/// `cfg` with the status keys given.
pub fn keyed(mut cfg: VenueConfig, interval: Option<&str>, max_age: Option<&str>) -> VenueConfig {
    for (key, value) in [
        (KEY_STATUS_INTERVAL, interval),
        (KEY_STATUS_MAX_AGE, max_age),
    ] {
        if let Some(value) = value {
            cfg.insert(key, value);
        }
    }
    cfg
}

/// [`config`] with both status keys: [`INTERVAL`] and [`MAX_AGE`].
pub fn polled() -> VenueConfig {
    keyed(config(), Some("10s"), Some("30s"))
}

/// The answer `fixtures/qfex/rest/status/<name>.json`.
pub fn answer(name: &str) -> Vec<u8> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/qfex/rest/status");
    let path = dir.join(format!("{name}.json"));
    std::fs::read(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// The same, as JSON to change.
pub fn answer_json(name: &str) -> Value {
    serde_json::from_slice(&answer(name)).unwrap()
}

/// `AAPL-USD` and `NVDA-USD` as discovery reads them from `fixtures/qfex/rest/refdata.json`.
pub fn specs() -> SpecTable {
    let body = include_bytes!("../../../../../fixtures/qfex/rest/refdata.json");
    specs_from(body, &SYMBOLS)
}

/// `markets` as discovery reads them from `body`.
pub fn specs_from(body: &[u8], markets: &[(InstrumentId, &str)]) -> SpecTable {
    let cfg = config();
    let plan = Qfex.discover(&cfg).unwrap();
    let caps = Qfex.caps(&cfg).unwrap();
    let response = HttpResponse {
        status: 200,
        headers: &[],
        body,
    };
    let drafts = dispatch_market_data(&caps, |scope| {
        plan.parse(&[(REFDATA_TAG, Ok(response))], scope)
    })
    .unwrap()
    .done()
    .unwrap();
    let venue = VenueId::new(4);
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let mut table = SpecTable::new();
    for &(id, symbol) in markets {
        let listed = drafts.iter().find(|d| d.venue_symbol.as_wire() == symbol);
        let draft = listed.unwrap().clone();
        let underlying = UnderlyingId::new(id.get());
        let listing = Listing { id, underlying };
        resolver.list(venue, draft.asset, listing).unwrap();
        table.insert(resolver.spec(venue, draft, 1, WallNs(0)).unwrap());
    }
    table
}

pub fn sub(inst: InstrumentId, feed: Feed) -> Subscription {
    Subscription { inst, feed }
}

/// `AAPL-USD`'s trades and mark and `NVDA-USD`'s mark: two markets, the first subscribed twice.
pub fn subs() -> BTreeSet<Subscription> {
    BTreeSet::from([
        sub(AAPL, Feed::Trades),
        sub(AAPL, Feed::Mark),
        sub(NVDA, Feed::Mark),
    ])
}

/// The status poll's endpoint as `plan_md` plans it for `subs` under `cfg`.
pub fn poll_plan(
    cfg: &VenueConfig,
    specs: &SpecTable,
    subs: &BTreeSet<Subscription>,
) -> EndpointPlan {
    let plans = Qfex.plan_md(cfg, specs, subs).unwrap();
    let poll = plans.into_iter().find(|p| p.stream == STATUS_STREAM);
    poll.expect("no status poll is planned")
}

/// What a codec reported, at the second it reported it.
pub type Seen = (f64, InstrumentId, TradingStatus);

struct Kept<'a>(f64, &'a mut Vec<Seen>);

impl MdSink for Kept<'_> {
    fn push(&mut self, meta: VenueMeta, ev: MdEvent) {
        assert_eq!(meta, VenueMeta::NONE);
        let MdEvent::Status { inst, status } = ev else {
            panic!("the status poll pushed {ev:?}")
        };
        self.1.push((self.0, inst, status));
    }
}

/// A read the codec asked for and the test has not answered.
#[derive(Clone, Debug)]
pub struct Read {
    pub tag: HttpTag,
    pub url: String,
    /// The second it was asked for.
    pub at: f64,
}

/// The poll's codec, its clock at 0 s.
pub struct Sim {
    pub codec: Box<dyn MdCodec>,
    pub specs: SpecTable,
    caps: VenueCaps,
    /// Nanoseconds since the start.
    now: u64,
    /// How late each timer asked for from now on fires, in nanoseconds.
    pub late: u64,
    timers: BTreeMap<(u64, u64), TimerTag>,
    seq: u64,
    /// The reads in flight, oldest first.
    pub reads: Vec<Read>,
    /// Every request asked for.
    pub asked: Vec<Effect>,
    pub reported: Vec<Seen>,
}

impl Sim {
    /// Under [`polled`], subscribed to [`subs`], the timers due at once fired.
    pub fn new() -> Sim {
        Sim::with(&polled(), specs(), &subs())
    }

    pub fn with(cfg: &VenueConfig, specs: SpecTable, subs: &BTreeSet<Subscription>) -> Sim {
        let plan = poll_plan(cfg, &specs, subs);
        let mut sim = Sim {
            codec: Qfex.md_codec(cfg, &plan),
            specs,
            caps: Qfex.caps(cfg).unwrap(),
            now: 0,
            late: 0,
            timers: BTreeMap::new(),
            seq: 0,
            reads: Vec::new(),
            asked: Vec::new(),
            reported: Vec::new(),
        };
        let mut fx = Effects::new();
        sim.codec.on_open(&mut fx);
        sim.take(fx);
        sim.subscribe(&plan.subs, &[]);
        sim
    }

    /// The second it stands at.
    pub fn at(&self) -> f64 {
        self.now as f64 / 1e9
    }

    /// Takes the subscription change, then fires every timer due at once.
    pub fn subscribe(&mut self, add: &[Subscription], remove: &[Subscription]) {
        let mut fx = Effects::new();
        let taken = self.codec.subscribe(add, remove, &self.specs, &mut fx);
        taken.unwrap();
        self.take(fx);
        self.to(self.at());
    }

    fn take(&mut self, mut fx: Effects) {
        for effect in fx.take() {
            match &effect {
                Effect::Timer { tag, after } => {
                    let after = u64::try_from(after.as_nanos()).unwrap();
                    self.seq += 1;
                    let due = self.now + after + self.late;
                    self.timers.insert((due, self.seq), *tag);
                }
                Effect::Http { tag, req, .. } => {
                    self.reads.push(Read {
                        tag: *tag,
                        url: req.url.as_str().to_owned(),
                        at: self.at(),
                    });
                    self.asked.push(effect);
                }
                other => panic!("the status poll asked for {other:?}"),
            }
        }
    }

    /// Moves the clock to `secs`, firing each timer due by then at its due instant.
    pub fn to(&mut self, secs: f64) {
        let target = u64::try_from(Duration::from_secs_f64(secs).as_nanos()).unwrap();
        assert!(target >= self.now, "the clock goes back");
        while let Some((&(due, seq), &tag)) = self.timers.iter().next() {
            if due > target {
                break;
            }
            self.timers.remove(&(due, seq));
            self.now = due;
            let mut fx = Effects::new();
            let mut sink = Kept(due as f64 / 1e9, &mut self.reported);
            // The wall clock it is handed means nothing here: the codec reads only the first.
            let wall = WallNs(-7);
            (self.codec).on_timer(tag, MonoNs(due), wall, &mut sink, &mut fx);
            self.take(fx);
        }
        self.now = target;
    }

    /// The timers waiting.
    pub fn timers(&self) -> usize {
        self.timers.len()
    }

    /// The market each read in flight asks for, with the second it was asked.
    pub fn in_flight(&self) -> Vec<(InstrumentId, f64)> {
        let markets = self.reads.iter().map(|r| {
            let of = |(_, symbol): &&(InstrumentId, &str)| r.url.ends_with(&format!("={symbol}"));
            (SYMBOLS.iter().find(of).unwrap().0, r.at)
        });
        markets.collect()
    }

    /// Takes the oldest read in flight for `inst`.
    pub fn read_of(&mut self, inst: InstrumentId) -> Read {
        let found = self.in_flight().iter().position(|(m, _)| *m == inst);
        let at = self.at();
        let found = found.unwrap_or_else(|| panic!("no read of {inst:?} in flight at {at}"));
        self.reads.remove(found)
    }

    /// Hands `read` its result now, then fires every timer due at once: what the codec's
    /// `on_http` returned.
    pub fn respond(
        &mut self,
        read: &Read,
        result: Result<HttpResponse<'_>, HttpFailure>,
    ) -> Result<(), DecodeError> {
        let mut fx = Effects::new();
        let mut sink = Kept(self.now as f64 / 1e9, &mut self.reported);
        let (codec, specs) = (&mut self.codec, &self.specs);
        let returned = dispatch_market_data(&self.caps, |scope| {
            codec.on_http(read.tag, result, scope, specs, &mut sink, &mut fx)
        });
        self.take(fx);
        self.to(self.at());
        returned
    }

    /// Answers `inst`'s oldest read in flight `status` with `body`.
    pub fn reply(
        &mut self,
        inst: InstrumentId,
        status: u16,
        body: &[u8],
    ) -> Result<(), DecodeError> {
        let read = self.read_of(inst);
        let response = HttpResponse {
            status,
            headers: &[],
            body,
        };
        self.respond(&read, Ok(response))
    }

    /// Answers `inst`'s oldest read in flight 200 with fixture `name`, which must be taken.
    pub fn show(&mut self, inst: InstrumentId, name: &str) {
        let taken = self.reply(inst, 200, &answer(name));
        taken.unwrap_or_else(|e| panic!("{name}: {e}"));
    }

    /// Gives `inst`'s oldest read in flight no response.
    pub fn lose(&mut self, inst: InstrumentId) {
        let read = self.read_of(inst);
        self.respond(&read, Err(HttpFailure::TimedOut)).unwrap();
    }
}
