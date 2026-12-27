//! md_watch's GRVT pieces (FBC-127k): its configuration, the market read from
//! `POST /full/v1/all_instruments` before anything subscribes, and its codec's counts.
//!
//! GRVT's prices and sizes are refused off the market's tick and step, so md_watch reads the
//! market the way a consumer does, through `fbc-venue-grvt`'s discovery and `fbc-core`'s
//! resolver, rather than on a grid of its own. Its trading status comes on the feed itself, from
//! the ticker the codec subscribes beside any subscription (decision 0130). Until that says
//! something, a market discovery lists as anything but trading is shown by its listed status: GRVT
//! may send such a market nothing else.

use std::time::Duration;

use fbc_core::{
    Effect, HttpMethod, HttpRequest, InstrumentId, InstrumentSpec, PlanStep, StreamId, VenueCaps,
    VenueConfig, VenueFactory, VenueId,
};
use fbc_runtime::{Connector, RateLimiter};
use fbc_venue_grvt::discover::INSTRUMENTS_BODY;
use fbc_venue_grvt::{
    Grvt, GrvtMd, GrvtMdCounts, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT,
    KEY_RESUBSCRIBE_WAIT,
};

use crate::args::{GRVT_RESUBSCRIBE_WAIT_MS, GrvtOpts};
use crate::counting::Counts;
use crate::read::{self, Answer};

/// The GRVT configuration from the command line: its two market-data origins and the REST read's
/// timeout, and md_watch's own wait for a stream's snapshot, every key `fbc-venue-grvt` requires.
pub fn config(opts: &GrvtOpts) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in [
        (KEY_DATA_REST_URL, opts.rest.clone()),
        (KEY_REST_TIMEOUT, format!("{}ms", opts.timeout_ms)),
        (KEY_DATA_WS_URL, opts.ws.clone()),
        (
            KEY_RESUBSCRIBE_WAIT,
            format!("{GRVT_RESUBSCRIBE_WAIT_MS}ms"),
        ),
    ] {
        cfg.insert(key, &value);
    }
    cfg
}

/// `Grvt`, its codec's counts kept in a tally.
pub type Counting = crate::counting::Counting<GrvtMd>;

impl Counts for GrvtMd {
    const VENUE: &'static dyn VenueFactory = &Grvt;

    fn build(stream: StreamId, cfg: &VenueConfig) -> GrvtMd {
        GrvtMd::new(stream, cfg)
    }

    fn counters(&self) -> Vec<(&'static str, u64)> {
        named(self.counts())
    }
}

/// Every counter of `counts` under its own name, in the codec's order.
pub fn named(counts: GrvtMdCounts) -> Vec<(&'static str, u64)> {
    // Every field named, so a counter the codec adds fails to compile here until it is printed.
    let GrvtMdCounts {
        answers,
        refusals,
        failures,
        unknown_frames,
        unheld_frames,
        old_snapshots,
        repeats,
        book_gaps,
        crossed_books,
        touch_gaps,
        trade_gaps,
        ticker_gaps,
        malformed_tickers,
        resubscribes,
        reconnects,
        partial_touches,
        crossed_touches,
        past_trades,
        off_book_trades,
        unreadable_values,
        funding_too_fine,
        volume_too_fine,
        unknown_statuses,
    } = counts;
    vec![
        ("answers", answers),
        ("refusals", refusals),
        ("failures", failures),
        ("unknown_frames", unknown_frames),
        ("unheld_frames", unheld_frames),
        ("old_snapshots", old_snapshots),
        ("repeats", repeats),
        ("book_gaps", book_gaps),
        ("crossed_books", crossed_books),
        ("touch_gaps", touch_gaps),
        ("trade_gaps", trade_gaps),
        ("ticker_gaps", ticker_gaps),
        ("malformed_tickers", malformed_tickers),
        ("resubscribes", resubscribes),
        ("reconnects", reconnects),
        ("partial_touches", partial_touches),
        ("crossed_touches", crossed_touches),
        ("past_trades", past_trades),
        ("off_book_trades", off_book_trades),
        ("unreadable_values", unreadable_values),
        ("funding_too_fine", funding_too_fine),
        ("volume_too_fine", volume_too_fine),
        ("unknown_statuses", unknown_statuses),
    ]
}

/// The venue id md_watch's GRVT spec table is under.
pub const VENUE: VenueId = VenueId::new(5);

/// What every refusal of the market read starts with.
const WHAT: &str = "POST /full/v1/all_instruments";

/// The perpetual `opts.symbol` names, read as a consumer reads it: `fbc-venue-grvt`'s discovery
/// plan made by [`fetch`], and the draft listed under the symbol resolved into `inst`'s spec.
/// Refused, saying why, when the request fails, the answer is refused, or no perpetual is listed
/// under the symbol (discovery keeps none that is delisted or is not on the order book).
pub async fn read_market(
    (factory, cfg, caps): (&dyn VenueFactory, &VenueConfig, &VenueCaps),
    opts: &GrvtOpts,
    inst: InstrumentId,
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<InstrumentSpec, String> {
    let plan = factory.discover(cfg).map_err(|e| format!("{WHAT}: {e}"))?;
    let answers = fetch(plan.requests(), connector, limiter).await?;
    let PlanStep::Done(drafts) = read::parse(WHAT, plan, caps, &answers)? else {
        return Err(format!("{WHAT}: the answer asked for another round"));
    };
    let symbol = &opts.symbol;
    read::spec(drafts, symbol, (VENUE, inst))?
        .ok_or_else(|| format!("{symbol}: not a perpetual GRVT lists on its order book"))
}

/// Makes the market read's `requests` ([`read::fetch`]). GRVT's read is a POST; md_watch makes
/// only that one, its body discovery's own and every header stated in clear: any other request is
/// refused.
pub async fn fetch(
    requests: &[Effect],
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<Vec<Answer>, String> {
    let public = |req: &HttpRequest| {
        let clear = !req.headers.iter().any(|h| h.redact);
        req.method == HttpMethod::Post && clear && req.body.bytes() == INSTRUMENTS_BODY.as_bytes()
    };
    read::fetch(WHAT, public, requests, connector, limiter).await
}

/// A connection that hears nothing for longer than this is reported stale and reconnected. GRVT
/// documents no keepalive and no ping of its own, so this is md_watch's choice: a live market's
/// ticker changes several times a second.
///
/// It decides only once every stream's snapshot has come. A market GRVT answers for and then sends
/// nothing of never gets that far: the codec waits `grvt.resubscribe_wait` (2 s here) for the
/// snapshots, asks for the streams again, waits as long once more and asks for a reconnect, so the
/// connection is replaced about every 4 s, but at most ten times a minute (`watch::ATTEMPTS`):
/// after ten there is a pause of about 18 s.
pub const SILENCE: Duration = Duration::from_secs(60);
