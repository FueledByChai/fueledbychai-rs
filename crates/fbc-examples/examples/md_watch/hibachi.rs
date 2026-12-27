//! md_watch's Hibachi pieces (FBC-9o7e): its configuration, the contract read from
//! `GET /market/exchange-info` before anything subscribes, the market's open or closed state,
//! and the codec's counts made visible.
//!
//! Hibachi's orderbook is subscribed at the contract's own granularity,
//! `quote_grid.unwrap_or(tick)` (decision 0129), and its levels are refused off its tick, so
//! md_watch reads the contract the way a consumer does, through `fbc-venue-hibachi`'s discovery
//! and `fbc-core`'s resolver, rather than decoding it on the finest grid it takes for Paradex and
//! Binance by default: a granularity Hibachi does not list would gap the book on every frame, the
//! very sign the owner's first run reads as the venue ignoring the subscription's fields.
//!
//! What the codec counts (a frame whose `granularity` or `depth` is not the subscription's, an
//! `ask_bid_price` frame with no sizes) md_watch prints through [`Counting`] (`counting.rs`).
//! Hibachi's plan also has a status poll (decision 0130), whose codec md_watch takes as `Hibachi`
//! builds it: its trading statuses reach md_watch as `MdEvent::Status`.

use std::time::Duration;

use fbc_core::{
    AliasTable, ConnKey, Effect, HttpAnswer, HttpMethod, HttpPlan, HttpResponse, HttpTag,
    InstrumentId, InstrumentResolver, InstrumentSpec, InstrumentSpecDraft, Listing,
    SessionCalendar, StreamId, TradingStatus, UnderlyingId, VenueCaps, VenueConfig, VenueFactory,
    VenueId, WallNs, dispatch_market_data,
};
use fbc_runtime::http::{Bytes, Method, Request};
use fbc_runtime::{Connector, RateLimiter};
use fbc_venue_hibachi::{
    Hibachi, HibachiMd, HibachiMdCounts, KEY_AUCTION_HALT, KEY_DATA_REST_URL, KEY_DATA_WS_URL,
    KEY_ORDERBOOK_DEPTH, KEY_ORDERBOOK_RESUBSCRIBE, KEY_REST_TIMEOUT, KEY_STATUS_INTERVAL,
};
use rust_decimal::Decimal;

use crate::args::HibachiOpts;
use crate::counting::Counts;
use crate::watch::now;

/// The Hibachi configuration from the command line: its two origins, the REST read's timeout,
/// the orderbook depth, the resubscribe interval, the status poll's interval and the window after
/// a reopening, every key `fbc-venue-hibachi` requires.
pub fn config(opts: &HibachiOpts) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in [
        (KEY_DATA_REST_URL, opts.rest.clone()),
        (KEY_REST_TIMEOUT, format!("{}ms", opts.timeout_ms)),
        (KEY_ORDERBOOK_DEPTH, opts.depth.to_string()),
        (KEY_DATA_WS_URL, opts.ws.clone()),
        (KEY_ORDERBOOK_RESUBSCRIBE, format!("{}ms", opts.retry_ms)),
        (KEY_STATUS_INTERVAL, format!("{}s", opts.status_s)),
        (KEY_AUCTION_HALT, format!("{}s", opts.auction_halt_s)),
    ] {
        cfg.insert(key, &value);
    }
    cfg
}

/// `Hibachi`, its socket codec's counts kept in a tally: the status poll's codec (decision 0130)
/// is taken as `Hibachi` builds it.
pub type Counting = crate::counting::Counting<HibachiMd>;

impl Counts for HibachiMd {
    const VENUE: &'static dyn VenueFactory = &Hibachi;

    fn build(stream: StreamId, cfg: &VenueConfig) -> HibachiMd {
        HibachiMd::new(stream, cfg)
    }

    fn counters(&self) -> Vec<(&'static str, u64)> {
        named(self.counts())
    }
}

/// Every counter of `counts` under its own name, in the codec's order.
pub fn named(counts: HibachiMdCounts) -> Vec<(&'static str, u64)> {
    // Every field named, so a counter the codec adds fails to compile here until it is printed.
    let HibachiMdCounts {
        null_sides,
        malformed_books,
        param_mismatches,
        off_granularity,
        empty_snapshots,
        bounds_failures,
        thin_sides,
        locked_books,
        updates_without_book,
        resubscribes,
        reconnects,
        unsized_touches,
        crossed_touches,
        malformed_touches,
        acks,
        unsubscribed_frames,
    } = counts;
    vec![
        ("null_sides", null_sides),
        ("malformed_books", malformed_books),
        ("param_mismatches", param_mismatches),
        ("off_granularity", off_granularity),
        ("empty_snapshots", empty_snapshots),
        ("bounds_failures", bounds_failures),
        ("thin_sides", thin_sides),
        ("locked_books", locked_books),
        ("updates_without_book", updates_without_book),
        ("resubscribes", resubscribes),
        ("reconnects", reconnects),
        ("unsized_touches", unsized_touches),
        ("crossed_touches", crossed_touches),
        ("malformed_touches", malformed_touches),
        ("acks", acks),
        ("unsubscribed_frames", unsubscribed_frames),
    ]
}

/// What the contract's read said of its state: its trading status, and the session calendar
/// that closes it (none for a contract that trades around the clock).
#[derive(Clone, Debug)]
pub struct Listed {
    pub status: TradingStatus,
    pub sessions: Option<SessionCalendar>,
}

impl Listed {
    /// `open`, or `closed` and why, at `at`: a contract Hibachi listed as anything but trading
    /// (`PAUSED` for an FX weekend, an exchange in maintenance) is closed by its status, and one
    /// it listed trading is closed while its session calendar says so (an FX pair from Friday
    /// 17:00 to Sunday 17:00 New York time). The status is the start read's, and holds both ways
    /// here: a contract listed closed then reads closed all run, even once Hibachi reopens it,
    /// and a halt Hibachi lists later does not close it. Each change the status poll reads after
    /// it (FBC-1632, decision 0130) is a `STATUS` line of its own.
    pub fn state(&self, at: WallNs) -> String {
        match self.status {
            TradingStatus::Trading => match &self.sessions {
                Some(calendar) if !calendar.is_open(at) => {
                    "closed by its session calendar".to_owned()
                }
                _ => "open".to_owned(),
            },
            other => format!("closed: listed {other:?}"),
        }
    }
}

/// The venue id md_watch's Hibachi spec table is under.
pub const VENUE: VenueId = VenueId::new(3);

/// The connection key discovery's request is charged under: Hibachi declares no
/// per-connection limit, and an HTTP request is on no connection.
const NO_CONN: ConnKey = ConnKey {
    conn: u16::MAX,
    epoch: 0,
};

/// A contract's read answer can list every contract Hibachi has: 1 MiB is far above it.
const MAX_BODY: usize = 1 << 20;

/// What a request of the contract's read was answered with: its tag, the status and the body.
pub type Answer = (HttpTag, u16, Bytes);

/// What every refusal of the contract's read starts with.
const WHAT: &str = "GET /market/exchange-info";

/// The contract `opts.symbol` names, read as a consumer reads it: `fbc-venue-hibachi`'s
/// discovery plan (one public `GET /market/exchange-info`, no header, no credential) made by
/// [`fetch`], and its answer resolved by [`contract`] into `inst`'s spec. With
/// `opts.granularity`, the orderbook is subscribed at that granularity in place of the
/// contract's own. Refused, saying why, when the request fails, the answer is refused, or the
/// contract is not listed.
pub async fn read_contract(
    factory: &dyn VenueFactory,
    cfg: &VenueConfig,
    opts: &HibachiOpts,
    inst: InstrumentId,
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<(InstrumentSpec, Listed), String> {
    let plan = factory.discover(cfg).map_err(|e| format!("{WHAT}: {e}"))?;
    let caps = factory.caps(cfg).map_err(|e| format!("{WHAT}: {e}"))?;
    let answers = fetch(plan.requests(), connector, limiter).await?;
    contract(plan, &caps, &answers, opts, inst)
}

/// Makes a discovery plan's `requests`, in order, each charged to `limiter` and then sent
/// through `connector` within its timeout. md_watch makes only a bare public GET: a request with
/// a header, a body or another method is refused, as is one `limiter` has no room for, before
/// it is charged or sent.
pub async fn fetch(
    requests: &[Effect],
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<Vec<Answer>, String> {
    let mut answers = Vec::new();
    for effect in requests {
        let Effect::Http {
            tag, req, timeout, ..
        } = effect
        else {
            return Err(format!("{WHAT}: the plan asks for something not HTTP"));
        };
        // A public read: md_watch never sends a header, a body or anything but a GET.
        let public = req.method == HttpMethod::Get && req.headers.is_empty();
        if !public || !req.body.bytes().is_empty() {
            return Err(format!(
                "{WHAT}: the plan asks for a request md_watch does not make"
            ));
        }
        let charge = fbc_runtime::Request::of(effect).expect("an HTTP request is charged");
        limiter
            .charge(tokio::time::Instant::now(), NO_CONN, &[charge])
            .map_err(|_| format!("{WHAT}: refused by Hibachi's declared rate limit"))?;
        let request = Request::builder()
            .method(Method::GET)
            .uri(req.url.as_str())
            .body(Bytes::new())
            .map_err(|e| format!("{WHAT}: {e}"))?;
        let response = tokio::time::timeout(*timeout, connector.http(request, MAX_BODY))
            .await
            .map_err(|_| format!("{WHAT}: no answer within {} ms", timeout.as_millis()))?
            .map_err(|e| format!("{WHAT}: {e}"))?;
        answers.push((*tag, response.status().as_u16(), response.into_body()));
    }
    Ok(answers)
}

/// The contract `opts.symbol` names in `plan`'s `answers`: parsed in a decode scope, and the
/// draft resolved into `inst`'s spec, its orderbook granularity `opts.granularity` when given.
/// Refused, saying why, when an answer is refused, the contract is not listed, or the
/// granularity given is not a whole number of the contract's ticks.
pub fn contract(
    plan: HttpPlan<Vec<InstrumentSpecDraft>>,
    caps: &VenueCaps,
    answers: &[Answer],
    opts: &HibachiOpts,
    inst: InstrumentId,
) -> Result<(InstrumentSpec, Listed), String> {
    let answers: Vec<HttpAnswer<'_>> = answers
        .iter()
        .map(|(tag, status, body)| {
            let response = HttpResponse {
                status: *status,
                headers: &[],
                body,
            };
            (*tag, Ok(response))
        })
        .collect();
    let drafts = dispatch_market_data(caps, |scope| plan.parse(&answers, scope))
        .map_err(|e| format!("{WHAT}: {e}"))?
        .done()
        .ok_or_else(|| format!("{WHAT}: the answer asked for another round"))?;
    let symbol = &opts.symbol;
    let mut draft = drafts
        .into_iter()
        .find(|d| d.venue_symbol.as_wire() == symbol)
        .ok_or_else(|| format!("{symbol}: not a contract Hibachi lists"))?;
    if let Some(granularity) = opts.granularity {
        // A level is refused off the tick as well as off the granularity, so a granularity that
        // is not a whole number of ticks would gap every frame for a reason of md_watch's own.
        // The remainder is the codec's own check, and exact: no granularity overflows it.
        let tick = draft.price_grid.finest();
        if granularity.checked_rem(tick) != Some(Decimal::ZERO) {
            return Err(format!(
                "--hibachi-granularity {granularity}: not a whole number of {symbol}'s tick, \
                 {tick}"
            ));
        }
        // Asked for in its shortest spelling (0.10 as 0.1), and as no quote grid at the tick
        // itself, as `fbc-core` defines `quote_grid` (the book on the acceptance grid).
        draft.quote_grid = (granularity != tick).then(|| granularity.normalize());
    }
    let listed = Listed {
        status: draft.status,
        sessions: draft.sessions.clone(),
    };
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let listing = Listing {
        id: inst,
        underlying: UnderlyingId::new(inst.get()),
    };
    resolver
        .list(VENUE, draft.asset, listing)
        .map_err(|e| format!("{symbol}: {e:?}"))?;
    let spec = resolver
        .spec(VENUE, draft, 1, now())
        .map_err(|e| format!("{symbol}: {e:?}"))?;
    Ok((spec, listed))
}

/// A stream that hears nothing for longer than this is reported stale and reconnected. Hibachi
/// documents no ping for `/ws/market`, while its orderbook is sent on a steady venue tick even
/// when nothing changed (FBC-2kmp's notes, from a live contract), so half a minute of silence on
/// a subscribed book is a dead stream. Whether a closed contract's feed (an FX pair over its
/// weekend, an exchange in maintenance) stays as live is not known: should it fall silent, this
/// reports it stale and reconnects it while its `MARKET` line says closed, which the owner's
/// first run over a closure tells (the crate's README).
pub const SILENCE: Duration = Duration::from_secs(30);
