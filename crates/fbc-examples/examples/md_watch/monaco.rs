//! md_watch's Monaco pieces (FBC-e25h): its configuration, and the pair read from
//! `GET /api/v1/market/pairs` before anything subscribes.
//!
//! Monaco names a market on its WebSocket by its pair id, a UUID, never by its symbol, and its
//! frames' prices and sizes are refused off the pair's tick and step, so md_watch reads the pair
//! the way a consumer does, through `fbc-venue-monaco`'s discovery (every page of the pair list,
//! each a round the one before names, decision 0048) and `fbc-core`'s resolver, rather than on a
//! grid of its own. Its trading status comes on the feed itself (the `market_stats` and
//! `instrument` channels the codec subscribes beside any subscription, decision 0130), so
//! md_watch prints it as the codec reports it, in `STATUS` lines.

use std::time::Duration;

use fbc_core::{
    Effect, EncodeCtx, HttpMethod, HttpPlan, HttpRequest, InstrumentId, InstrumentSpec,
    InstrumentSpecDraft, MonoNs, NextRound, NonceBlock, PlanStep, VenueCaps, VenueConfig,
    VenueFactory, VenueId,
};
use fbc_runtime::{Connector, RateLimiter};
use fbc_venue_monaco::{KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL};

use crate::args::{MONACO_RESUBSCRIBE_WAIT_MS, MonacoOpts};
use crate::read::{self, Answer};
use crate::watch::now;

/// The Monaco configuration from the command line: its two origins and the REST read's timeout,
/// and md_watch's own wait for a resubscribe's snapshot, every key `fbc-venue-monaco` requires.
pub fn config(opts: &MonacoOpts) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in [
        (KEY_REST_URL, opts.rest.clone()),
        (KEY_REST_TIMEOUT, format!("{}ms", opts.timeout_ms)),
        (KEY_WS_URL, opts.ws.clone()),
        (
            KEY_RESUBSCRIBE_WAIT,
            format!("{MONACO_RESUBSCRIBE_WAIT_MS}ms"),
        ),
    ] {
        cfg.insert(key, &value);
    }
    cfg
}

/// The venue id md_watch's Monaco spec table is under.
pub const VENUE: VenueId = VenueId::new(4);

/// What every refusal of the pair read starts with.
const WHAT: &str = "GET /api/v1/market/pairs";

/// The perpetual `opts.symbol` names, read as a consumer reads it: `fbc-venue-monaco`'s
/// discovery plan, each page a public GET carrying only its fixed `User-Agent`, made by
/// [`fetch`] round by round, and the drafts resolved by [`pair`] into `inst`'s spec. Refused,
/// saying why, when a request fails, an answer is refused, or no perpetual is listed under the
/// symbol.
pub async fn read_pair(
    (factory, cfg, caps): (&dyn VenueFactory, &VenueConfig, &VenueCaps),
    opts: &MonacoOpts,
    inst: InstrumentId,
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<InstrumentSpec, String> {
    let mut plan = factory.discover(cfg).map_err(|e| format!("{WHAT}: {e}"))?;
    loop {
        let answers = fetch(plan.requests(), connector, limiter).await?;
        plan = match read::parse(WHAT, plan, caps, &answers)? {
            PlanStep::Done(drafts) => return pair(drafts, opts, inst),
            PlanStep::Next(next) => round(next)?,
        };
    }
}

/// The next page's round, built as its page is asked for. Monaco's take no nonce and read no
/// time, so md_watch reserves none: a round asking for any is refused, as is one its builder
/// refuses.
pub fn round<T>(next: NextRound<T>) -> Result<HttpPlan<T>, String> {
    if next.nonces() != 0 {
        return Err(format!("{WHAT}: a round asks for nonces"));
    }
    let ctx = EncodeCtx {
        wall: now(),
        mono: MonoNs(0),
        nonces: NonceBlock::EMPTY,
    };
    next.build(&ctx).map_err(|e| format!("{WHAT}: {e}"))
}

/// Makes a round's `requests` ([`read::fetch`]; Monaco declares no budget for this read, so its
/// own limits never refuse one). md_watch makes only a public GET with no body and no header but
/// those the plan states in clear (Monaco's `User-Agent`): any other request is refused.
pub async fn fetch(
    requests: &[Effect],
    connector: &Connector,
    limiter: &RateLimiter,
) -> Result<Vec<Answer>, String> {
    let public = |req: &HttpRequest| {
        let clear = !req.headers.iter().any(|h| h.redact);
        req.method == HttpMethod::Get && clear && req.body.bytes().is_empty()
    };
    read::fetch(WHAT, public, requests, connector, limiter).await
}

/// The perpetual `opts.symbol` names among `drafts`, resolved into `inst`'s spec; refused when
/// there is none (of perpetuals sharing a symbol, discovery keeps the live one, and none when
/// none is live).
pub fn pair(
    drafts: Vec<InstrumentSpecDraft>,
    opts: &MonacoOpts,
    inst: InstrumentId,
) -> Result<InstrumentSpec, String> {
    read::spec(drafts, &opts.symbol, (VENUE, inst))?
        .ok_or_else(|| format!("{}: not a perpetual Monaco lists", opts.symbol))
}

/// A stream that hears nothing for longer than this is reported stale and reconnected. The
/// codec pings every 10 s and Monaco answers each with a `Pong`, beside its own protocol ping
/// about every 25 s, so 30 s of silence is three pings unanswered: the point at which Monaco's
/// own client gives a connection up.
pub const SILENCE: Duration = Duration::from_secs(30);
