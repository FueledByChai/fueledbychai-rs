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
    AliasTable, ConnKey, Effect, EncodeCtx, HttpAnswer, HttpPlan, HttpResponse, HttpTag,
    InstrumentId, InstrumentResolver, InstrumentSpec, InstrumentSpecDraft, Listing, MonoNs,
    NextRound, NonceBlock, PlanStep, UnderlyingId, VenueCaps, VenueConfig, VenueFactory, VenueId,
    dispatch_market_data,
};
use fbc_runtime::http::{Bytes, Method, Request};
use fbc_runtime::{Connector, RateLimiter};
use fbc_venue_monaco::{KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL};

use crate::args::{MONACO_RESUBSCRIBE_WAIT_MS, MonacoOpts};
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

/// The connection key the pair read is charged under: an HTTP request is on no connection.
const NO_CONN: ConnKey = ConnKey {
    conn: u16::MAX,
    epoch: 0,
};

/// A page of 100 pairs is far below this.
const MAX_BODY: usize = 1 << 20;

/// What every refusal of the pair read starts with.
const WHAT: &str = "GET /api/v1/market/pairs";

/// What a request of the pair read was answered with: its tag, the status and the body.
pub type Answer = (HttpTag, u16, Bytes);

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
        plan = match parse(plan, caps, &answers)? {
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

/// `plan`'s round read from `answers` in a decode scope.
fn parse(
    plan: HttpPlan<Vec<InstrumentSpecDraft>>,
    caps: &VenueCaps,
    answers: &[Answer],
) -> Result<PlanStep<Vec<InstrumentSpecDraft>>, String> {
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
    dispatch_market_data(caps, |scope| plan.parse(&answers, scope))
        .map_err(|e| format!("{WHAT}: {e}"))
}

/// Makes a round's `requests`, in order, each charged to `limiter` (Monaco declares no budget
/// for this read, so its own limits never refuse one) and then sent through `connector` within
/// its timeout. md_watch makes only a public GET with no body and no header
/// but those the plan states in clear (Monaco's `User-Agent`): any other request is refused, as
/// is one `limiter` has no room for, before it is charged or sent.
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
        // A public read: no credential, no body, nothing but a GET.
        let public =
            req.method == fbc_core::HttpMethod::Get && !req.headers.iter().any(|h| h.redact);
        if !public || !req.body.bytes().is_empty() {
            return Err(format!(
                "{WHAT}: the plan asks for a request md_watch does not make"
            ));
        }
        let charge = fbc_runtime::Request::of(effect).expect("an HTTP request is charged");
        limiter
            .charge(tokio::time::Instant::now(), NO_CONN, &[charge])
            .map_err(|_| format!("{WHAT}: refused by the run's rate limiter"))?;
        let mut request = Request::builder().method(Method::GET).uri(req.url.as_str());
        for header in &req.headers {
            request = request.header(header.name, header.value.as_str());
        }
        let request = request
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

/// The perpetual `opts.symbol` names among `drafts`, resolved into `inst`'s spec; refused when
/// there is none (of perpetuals sharing a symbol, discovery keeps the live one, and none when
/// none is live).
pub fn pair(
    drafts: Vec<InstrumentSpecDraft>,
    opts: &MonacoOpts,
    inst: InstrumentId,
) -> Result<InstrumentSpec, String> {
    let symbol = &opts.symbol;
    let draft = drafts
        .into_iter()
        .find(|d| d.venue_symbol.as_wire() == symbol)
        .ok_or_else(|| format!("{symbol}: not a perpetual Monaco lists"))?;
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let listing = Listing {
        id: inst,
        underlying: UnderlyingId::new(inst.get()),
    };
    resolver
        .list(VENUE, draft.asset, listing)
        .map_err(|e| format!("{symbol}: {e:?}"))?;
    resolver
        .spec(VENUE, draft, 1, now())
        .map_err(|e| format!("{symbol}: {e:?}"))
}

/// A stream that hears nothing for longer than this is reported stale and reconnected. The
/// codec pings every 10 s and Monaco answers each with a `Pong`, beside its own protocol ping
/// about every 25 s, so 30 s of silence is three pings unanswered: the point at which Monaco's
/// own client gives a connection up.
pub const SILENCE: Duration = Duration::from_secs(30);
