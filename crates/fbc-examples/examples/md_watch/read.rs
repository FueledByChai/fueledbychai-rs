//! The read of a venue's instruments md_watch makes before anything subscribes, for the venues
//! whose market it looks up by the venue's own symbol (Monaco, GRVT): a discovery plan's requests
//! made through the run's connector, their answers parsed, and the market's draft resolved, as a
//! consumer does it.

use fbc_core::{
    AliasTable, ConnKey, Effect, HttpAnswer, HttpMethod, HttpPlan, HttpRequest, HttpResponse,
    HttpTag, InstrumentId, InstrumentResolver, InstrumentSpec, InstrumentSpecDraft, Listing,
    PlanStep, UnderlyingId, VenueCaps, VenueId, dispatch_market_data,
};
use fbc_runtime::http::{Bytes, Method, Request};
use fbc_runtime::{Connector, RateLimiter};

use crate::watch::now;

/// The connection key the read is charged under: an HTTP request is on no connection.
const NO_CONN: ConnKey = ConnKey {
    conn: u16::MAX,
    epoch: 0,
};

/// A page of Monaco's 100 pairs, and GRVT's one answer of every perpetual, are far below this.
const MAX_BODY: usize = 1 << 20;

/// What a request of the read was answered with: its tag, the status and the body.
pub type Answer = (HttpTag, u16, Bytes);

/// Makes a round's `requests`, in order, each charged to `limiter` and then sent through
/// `connector` within its timeout. A request `public` does not hold of is refused, as is one
/// `limiter` has no room for, before it is charged or sent. Every refusal starts with `what`.
pub async fn fetch(
    what: &str,
    public: impl Fn(&HttpRequest) -> bool,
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
            return Err(format!("{what}: the plan asks for something not HTTP"));
        };
        if !public(req) {
            return Err(format!(
                "{what}: the plan asks for a request md_watch does not make"
            ));
        }
        let charge = fbc_runtime::Request::of(effect).expect("an HTTP request is charged");
        limiter
            .charge(tokio::time::Instant::now(), NO_CONN, &[charge])
            .map_err(|_| format!("{what}: refused by the run's rate limiter"))?;
        let method = match req.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
            HttpMethod::Put => Method::PUT,
            HttpMethod::Delete => Method::DELETE,
        };
        let mut request = Request::builder().method(method).uri(req.url.as_str());
        for header in &req.headers {
            request = request.header(header.name, header.value.as_str());
        }
        let request = request
            .body(Bytes::copy_from_slice(req.body.bytes()))
            .map_err(|e| format!("{what}: {e}"))?;
        let response = tokio::time::timeout(*timeout, connector.http(request, MAX_BODY))
            .await
            .map_err(|_| format!("{what}: no answer within {} ms", timeout.as_millis()))?
            .map_err(|e| format!("{what}: {e}"))?;
        answers.push((*tag, response.status().as_u16(), response.into_body()));
    }
    Ok(answers)
}

/// `plan`'s round read from `answers` in a decode scope.
pub fn parse(
    what: &str,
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
        .map_err(|e| format!("{what}: {e}"))
}

/// The draft listed under `symbol`, resolved into `inst`'s spec under `venue`; `None` when there
/// is none.
pub fn spec(
    drafts: Vec<InstrumentSpecDraft>,
    symbol: &str,
    (venue, inst): (VenueId, InstrumentId),
) -> Result<Option<InstrumentSpec>, String> {
    let named = |d: &InstrumentSpecDraft| d.venue_symbol.as_wire() == symbol;
    let Some(draft) = drafts.into_iter().find(named) else {
        return Ok(None);
    };
    let mut resolver = InstrumentResolver::new(AliasTable::seeded());
    let listing = Listing {
        id: inst,
        underlying: UnderlyingId::new(inst.get()),
    };
    resolver
        .list(venue, draft.asset, listing)
        .map_err(|e| format!("{symbol}: {e:?}"))?;
    resolver
        .spec(venue, draft, 1, now())
        .map(Some)
        .map_err(|e| format!("{symbol}: {e:?}"))
}
