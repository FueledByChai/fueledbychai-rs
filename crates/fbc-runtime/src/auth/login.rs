//! A login before each opening (decision 0195): where an order-entry endpoint's credential
//! headers come from ([`Opening`]), and the one place a login is sent and its answer's values are
//! held, on the `crates/*/src/auth` review path (0009).
//!
//! For each connection attempt the codec plans a login ([`Opening::plan`]). [`Opening::open`] then
//! runs its rounds and opens the WebSocket with the values it gave, within the attempt's deadline.
//! The values live in that call alone: its end, or its drop, zeroes them. No round goes in the
//! clear, asks for a nonce or follows a redirect, and none is journaled. A login that fails opens
//! nothing and is told as a [`LoginFailure`], which holds no text of the venue's.
//!
//! Each request is charged to the rate limits as what the codec names and, since it opens a
//! connection of its own, as one connection more, beside the opening's. A round they have no room
//! for spends its attempt under the pacing, as any failed login does; the next is charged that
//! login's rounds with its opening, each given back as the round is charged as it is sent
//! ([`Prepaid`](crate::ratelimit::Prepaid)).

use core::fmt;
use std::borrow::Cow;

use fbc_core::scope::dispatch;
use fbc_core::{
    Effect, EncodeCtx, ExecCodec, ExecEndpoint, Handshake, HttpAnswer, HttpFailure, HttpResponse,
    LoginPlan, LoginRefusal, Namespace, NonceBlock, PlanError, PlanStep, Secret, Secrets, StreamId,
    VenueCaps,
};
use hyper::Response;
use hyper::header::{HeaderName, HeaderValue};
use tokio::time::Instant;

use super::{HandshakeHeaders, checked_name, private_wire, sendable};
use crate::connector::{Connector, ProxyConfig};
use crate::exec_session::ExecSessionError;
use crate::http::{self, Bytes, Over};
use crate::ratelimit::{RateLimiter, Request};
use crate::session_core::{Attempt, IngestClock, http_of};
use crate::ws::WebSocket;

/// Where a login that failed stopped.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum LoginStep {
    /// The codec planned no login, or a round the runtime cannot send: one that needs a nonce, or
    /// a request that is not a plain HTTP one it can make. Nothing of the round was sent.
    Plan,
    /// A request's URL was not `https://`, nor `http://` straight to this machine's loopback.
    /// Nothing of the round was sent.
    Cleartext,
    /// The rate limits had no room for a round's requests, each charged with the connection it
    /// opens, so none of it was sent. The attempt is spent all the same, and the next waits until
    /// the limits admit its opening and every round up to that one together, which it is then
    /// charged at once, so no other attempt takes a later round's room. When they never will,
    /// the session ends ([`ExecSessionError::LoginNeverFits`]).
    RateBudget,
    /// A request got no whole response, for this reason. The attempt's deadline passing during it
    /// is one ([`HttpFailure::TimedOut`], or [`HttpFailure::NotSent`] before it connected).
    Request(HttpFailure),
    /// The answer was a refusal or could not be read: a refusal has its
    /// [`class`](LoginFailure::class), and one that could not be read [`LoginRefusal::Other`].
    Answer,
    /// The login succeeded, but did not give exactly one value a header can carry for each header
    /// its endpoint names.
    Values,
}

/// Why a login before an opening failed ([`ExecHandler::on_login_failed`]), and with it the
/// connection attempt. It holds no text of the venue's, no URL and no credential.
///
/// [`ExecHandler::on_login_failed`]: crate::ExecHandler::on_login_failed
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct LoginFailure {
    /// Where it stopped.
    pub step: LoginStep,
    /// The first status heard that was no success, otherwise the last one heard; `None` before
    /// any.
    pub status: Option<u16>,
    /// The class the codec read in a refusal, and [`LoginRefusal::Other`] for every failure the
    /// venue did not state.
    pub class: LoginRefusal,
}

impl fmt::Display for LoginFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the login before an opening failed: ")?;
        match self.step {
            LoginStep::Plan => f.write_str("the codec planned none the runtime can send")?,
            LoginStep::Cleartext => f.write_str("its URL would send a credential in the clear")?,
            LoginStep::RateBudget => f.write_str("the rate limits had no room for it")?,
            LoginStep::Request(why) => write!(f, "no response ({why:?})")?,
            LoginStep::Answer => write!(
                f,
                "the answer was a refusal or could not be read ({})",
                self.class
            )?,
            LoginStep::Values => f.write_str("it gave no usable value for a header named")?,
        }
        match self.status {
            Some(status) => write!(f, ", status {status}"),
            None => Ok(()),
        }
    }
}

/// A failed login as a session's core takes it: what is told, and, when the rate limits refused a
/// round, what every round so far asks of them, that one last.
pub(crate) struct LoginFailed {
    pub(crate) failure: LoginFailure,
    pub(crate) no_room: Option<Vec<Vec<Request>>>,
}

/// The login the codec planned for one attempt: `None` for an endpoint that names none.
pub(crate) type Planned = Option<Result<LoginPlan, PlanError>>;

/// Where one endpoint's credential headers come from (decision 0195 item 1).
pub(crate) enum Opening {
    /// The session's own, the same for every attempt (decision 0116).
    Fixed(HandshakeHeaders),
    /// A login before each attempt.
    Login(Box<Login>),
}

/// An endpoint that logs in: the headers it names, and what its login runs with.
pub(crate) struct Login {
    stream: StreamId,
    names: Vec<(&'static str, HeaderName)>,
    with: LoginWith,
}

/// What a session's logins run with, whatever the endpoint.
#[derive(Clone)]
pub(crate) struct LoginWith {
    pub(crate) caps: VenueCaps,
    pub(crate) ns: Namespace,
    pub(crate) clock: IngestClock,
    pub(crate) rates: RateLimiter,
    pub(crate) max_body: usize,
}

impl Opening {
    /// Where `ep`'s headers come from: read from `creds` now ([`HandshakeHeaders::fixed`]), or
    /// given by a login `with` runs before each attempt. The names and the cleartext rule are the
    /// same for both (decisions 0116, 0195 item 4).
    pub(crate) fn for_endpoint(
        ep: &ExecEndpoint,
        creds: &Secrets,
        proxy: &ProxyConfig,
        with: &LoginWith,
    ) -> Result<Opening, ExecSessionError> {
        let named = match &ep.handshake {
            Handshake::Fixed(named) => {
                return HandshakeHeaders::fixed(ep, named, creds, proxy).map(Opening::Fixed);
            }
            Handshake::Login(named) => named,
        };
        if !private_wire(ep.url.as_str(), proxy, "ws", "wss") {
            return Err(ExecSessionError::CleartextHandshake { stream: ep.stream });
        }
        let mut names: Vec<(&'static str, HeaderName)> = Vec::with_capacity(named.len());
        for &name in named {
            let parsed = checked_name(ep.stream, name, names.iter().map(|(_, n)| n))?;
            names.push((name, parsed));
        }
        Ok(Opening::Login(Box::new(Login {
            stream: ep.stream,
            names,
            with: with.clone(),
        })))
    }

    /// The login `codec` plans for the attempt starting now, from the time and no nonce. The
    /// context is not journaled (decision 0195 item 6).
    pub(crate) fn plan(&self, codec: &dyn ExecCodec) -> Planned {
        match self {
            Opening::Fixed(_) => None,
            Opening::Login(login) => Some(codec.login(login.stream, &login.context())),
        }
    }

    /// One attempt: its login, if the endpoint names one, then the WebSocket at `url` with the
    /// headers it gave. `Err` holds why when it was the login that failed.
    pub(crate) async fn open(
        &self,
        connector: &Connector,
        url: &str,
        attempt: Attempt,
    ) -> Result<WebSocket, Option<LoginFailed>> {
        let given;
        let headers = match self {
            Opening::Fixed(headers) => headers,
            Opening::Login(login) => {
                given = login.run(connector, attempt).await?;
                &given
            }
        };
        let opened = connector.websocket_with(url, headers).await;
        opened.map_err(|_| None)
    }
}

/// What a round of a login ended in: its values, a refusal's class, the next round, or answers the
/// codec could not read.
type Read = Result<PlanStep<Result<Vec<(&'static str, Secret)>, LoginRefusal>>, PlanError>;

/// A failure at `step` that the venue did not state.
fn failed(step: LoginStep, status: Option<u16>) -> LoginFailed {
    let class = LoginRefusal::Other;
    LoginFailed {
        failure: LoginFailure {
            step,
            status,
            class,
        },
        no_room: None,
    }
}

impl Login {
    fn context(&self) -> EncodeCtx {
        let (mono, wall) = self.with.clock.now();
        let nonces = NonceBlock::EMPTY;
        EncodeCtx { wall, mono, nonces }
    }

    /// Runs the attempt's login to its values: each round's requests sent one after the other,
    /// its answers read by the codec's plan inside the venue's decode scope, whatever their
    /// status, until the plan ends.
    async fn run(
        &self,
        connector: &Connector,
        mut attempt: Attempt,
    ) -> Result<HandshakeHeaders, LoginFailed> {
        let (mut status, mut asked) = (None, Vec::new());
        let planned = attempt.login.take().unwrap_or(Err(PlanError::NoLogin));
        let mut plan = planned.map_err(|_| failed(LoginStep::Plan, None))?;
        loop {
            let responses = self
                .round(connector, &plan, &mut attempt, &mut status, &mut asked)
                .await?;
            let next = match self.read(plan, &responses) {
                Ok(PlanStep::Done(Ok(values))) => {
                    let headers = self.headers(values);
                    return headers.ok_or_else(|| failed(LoginStep::Values, status));
                }
                Ok(PlanStep::Done(Err(class))) => {
                    let mut refused = failed(LoginStep::Answer, status);
                    refused.failure.class = class;
                    return Err(refused);
                }
                Err(_) => return Err(failed(LoginStep::Answer, status)),
                Ok(PlanStep::Next(next)) => next,
            };
            // A login reserves no nonce (decision 0195 item 2).
            let next = (next.nonces() == 0).then(|| next.build(&self.context()));
            plan = match next {
                Some(Ok(plan)) => plan,
                _ => return Err(failed(LoginStep::Plan, status)),
            };
        }
    }

    /// What `plan` reads in `responses`, one for each of its requests in order. A header value that
    /// is not UTF-8 is read lossily, as in a codec's other responses.
    fn read(&self, plan: LoginPlan, responses: &[Response<Bytes>]) -> Read {
        let mut values: Vec<Vec<Cow<'_, str>>> = Vec::with_capacity(responses.len());
        for response in responses {
            let bytes = response.headers().values().map(HeaderValue::as_bytes);
            values.push(bytes.map(String::from_utf8_lossy).collect());
        }
        let mut headers: Vec<Vec<(&str, &str)>> = Vec::with_capacity(responses.len());
        for (response, values) in responses.iter().zip(&values) {
            let names = response.headers().iter().map(|(name, _)| name.as_str());
            headers.push(names.zip(values.iter().map(Cow::as_ref)).collect());
        }
        let mut answers: Vec<HttpAnswer<'_>> = Vec::with_capacity(responses.len());
        for (effect, (response, headers)) in
            plan.requests().iter().zip(responses.iter().zip(&headers))
        {
            if let Effect::Http { tag, .. } = effect {
                let status = response.status().as_u16();
                let body = response.body();
                answers.push((
                    *tag,
                    Ok(HttpResponse {
                        status,
                        headers,
                        body,
                    }),
                ));
            }
        }
        dispatch(&self.with.caps, self.with.ns, |scope| {
            plan.parse_any_status(&answers, scope)
        })
    }

    /// Sends one round's requests in order and gives their responses, `status` as
    /// [`LoginFailure::status`] says. Every request is checked, then all are charged together,
    /// each with the connection it opens (decision 0030), before the first is sent. Each has its
    /// own timeout, within the attempt's deadline. A redirect is a response like any other:
    /// nothing follows it.
    async fn round(
        &self,
        connector: &Connector,
        plan: &LoginPlan,
        attempt: &mut Attempt,
        status: &mut Option<u16>,
        asked: &mut Vec<Vec<Request>>,
    ) -> Result<Vec<Response<Bytes>>, LoginFailed> {
        let mut requests = Vec::with_capacity(plan.requests().len());
        let mut charge = Vec::with_capacity(2 * plan.requests().len());
        for effect in plan.requests() {
            let Effect::Http {
                req, timeout, rpc, ..
            } = effect
            else {
                return Err(failed(LoginStep::Plan, *status));
            };
            if !private_wire(req.url.as_str(), connector.proxy(), "http", "https") {
                return Err(failed(LoginStep::Cleartext, *status));
            }
            // One naming an order-entry request is no login's.
            let charged = http_of(effect).filter(|_| rpc.is_none());
            let Some((ready, charged)) = http::ready(req).zip(charged) else {
                return Err(failed(LoginStep::Plan, *status));
            };
            charge.extend(charged);
            requests.push((ready, *timeout, charged[0]));
        }
        let rates = &self.with.rates;
        let now = Instant::now();
        let charged = attempt.prepaid.charge(now, attempt.key, &charge);
        asked.push(charge);
        if charged.is_err() {
            let mut why = failed(LoginStep::RateBudget, *status);
            why.no_room = Some(std::mem::take(asked));
            return Err(why);
        }
        let mut responses = Vec::with_capacity(requests.len());
        for (ready, timeout, request) in requests {
            let until = Instant::now().checked_add(timeout);
            let until = [until, attempt.deadline].into_iter().flatten().min();
            // Only a timeout and an attempt deadline both past the end of the clock give none.
            let Some(until) = until else {
                return Err(failed(LoginStep::Plan, *status));
            };
            let mut on_status = |heard: hyper::StatusCode| {
                if status.is_none_or(|s| (200..300).contains(&s)) {
                    *status = Some(heard.as_u16());
                }
                if let 429 | 418 = heard.as_u16() {
                    rates.rejected(rates.scopes(attempt.key, &request));
                }
            };
            // A connection of its own, never kept: the value it carries is this attempt's.
            let over = Over {
                kept: None,
                back: None,
                admit: &|| false,
            };
            let max_body = self.with.max_body;
            let sent = connector.http_by(ready, until, max_body, &mut on_status, None, over);
            let response = sent.await;
            responses.push(response.map_err(|why| failed(LoginStep::Request(why), *status))?);
        }
        Ok(responses)
    }

    /// `values` as the attempt's headers, each moved, never copied: `None` unless there is exactly
    /// one for each header the endpoint names, and each is one a header can carry.
    fn headers(&self, mut values: Vec<(&'static str, Secret)>) -> Option<HandshakeHeaders> {
        if values.len() != self.names.len() {
            return None;
        }
        let mut headers = Vec::with_capacity(self.names.len());
        for (name, parsed) in &self.names {
            let at = values
                .iter()
                .position(|(n, _)| n.eq_ignore_ascii_case(name));
            let (_, value) = values.swap_remove(at?);
            if !sendable(&value) {
                return None;
            }
            headers.push((parsed.clone(), value));
        }
        Some(HandshakeHeaders { headers })
    }
}
