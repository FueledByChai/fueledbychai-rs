//! grvt_production's credentials, its login and what it writes on its reading socket (decision 0009: a
//! review path; the owner reviews every change here). Included by path by the sample and its test.
//!
//! Everything in the sample that touches a key, a cookie or the account's id is here:
//!
//! - **The environment** ([`secrets`]). Three variables, each moved straight into fbc-core's [`Secret`]. A
//!   missing one is refused by its name.
//! - **[`Door`]**, which opens the reading socket: the login the adapter plans
//!   ([`Credentials::login`]), made once for each opening, and the trading WebSocket opened with what it
//!   gave. The signing key is read, since the adapter reads the set whole, and dropped at once: nothing
//!   here can sign, so nothing it writes can place, change or cancel an order.
//! - **What is asked** ([`Door::frame`]). A read or a subscription names the sub-account, so its frame is
//!   built here, from the closed list of [`Ask`]: no other method can be written on this socket.
//!
//! No failure shows a value: it names the step, a status or a class.

use std::time::Duration;

use fbc_core::{
    Effect, HttpAnswer, HttpFailure, HttpMethod, HttpRequest, HttpResponse, LoginRefusal,
    Namespace, OpKind, PlanStep, RateCharge, Secret, Secrets, StreamId, TrafficClass, VenueCaps,
    VenueConfig, WireSlice, dispatch,
};
use fbc_runtime::http::{Bytes, Method, Request, Response};
use fbc_runtime::ws::WebSocket;
use fbc_runtime::{Cause, Connector, RateLimiter, Step};
use fbc_venue_grvt::KEY_TRADE_WS_URL;
use fbc_venue_grvt::auth::{API_KEY, Credentials, Login, SIGNING_KEY, SUB_ACCOUNT_ID};
use fbc_venue_grvt::sign::PRODUCTION_CHAIN_ID;
use serde_json::{Value, json};

use crate::reads::READER;

/// The API key.
pub const KEY_VAR: &str = "GRVT_API_KEY";
/// The key's signing key: `0x` and 64 hex digits.
pub const SIGNING_VAR: &str = "GRVT_SIGNING_KEY";
/// The sub-account's id: not secret, but it names an account.
pub const SUB_VAR: &str = "GRVT_SUB_ACCOUNT_ID";

/// The most bytes of a login's answer read.
const MAX_BODY: usize = 1 << 16;

/// A connection's failure by its step and cause. A protocol library's own words are left out, since they may
/// quote what a server sent.
pub fn failed(step: Step, cause: &Cause) -> String {
    match cause {
        Cause::Detail(_) => format!("{step} failed"),
        cause => format!("{step} failed: {cause}"),
    }
}

/// The three credentials from `lookup` (the process environment when run). A set is never copied: each
/// session and the reading socket reads its own.
pub fn secrets(lookup: impl Fn(&str) -> Option<String>) -> Result<Secrets, String> {
    let mut secrets = Secrets::new();
    for (var, key) in [
        (KEY_VAR, API_KEY),
        (SIGNING_VAR, SIGNING_KEY),
        (SUB_VAR, SUB_ACCOUNT_ID),
    ] {
        let value = lookup(var).filter(|v| !v.is_empty());
        let value = value
            .ok_or_else(|| format!("{var} is not set: export it before running the sample"))?;
        secrets.insert(key, Secret::new(value));
    }
    Ok(secrets)
}

/// What the reading socket asks for: reads and streams, and nothing else.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ask {
    /// A stream, for the whole sub-account.
    Follow(&'static str),
    OpenOrders,
    Positions,
    /// The order history from an instant in nanoseconds, the page that starts at a cursor.
    Orders(i64, String),
    /// The fill history, the same.
    Fills(i64, String),
    /// One order by GRVT's id.
    ById(String),
    /// One order by ours.
    ByOurId(String),
}

impl Ask {
    /// The budget it spends, as the adapter's own reads spend it.
    fn op(&self) -> OpKind {
        match self {
            Ask::Follow(_) => OpKind::Subscribe,
            Ask::ById(_) | Ask::ByOurId(_) => OpKind::Query,
            _ => OpKind::Rest,
        }
    }

    /// Whether it is a list, whose budget is the smallest.
    pub fn is_list(&self) -> bool {
        self.op() == OpKind::Rest
    }
}

/// The run's own limits hold it back: GRVT was not asked, so it refused nothing.
const NO_ROOM: &str = "the run's own limits have no room for it now";

/// Why the reading socket did not open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// GRVT serves no one where this runs: a 451, or a login's 403 that says so (decision 0201 item 6).
    Region,
    /// GRVT refused the login for its rate (429).
    Rate,
    /// Anything else, in words.
    Other(String),
}

/// What opens the reading socket and writes its frames.
pub struct Door {
    login: Login,
    sub_account: Secret,
    caps: VenueCaps,
    connector: Connector,
    limiter: RateLimiter,
    url: String,
}

impl Door {
    /// For the account `creds` names. Its login and its frames are charged to `limiter`, the order-entry
    /// session's.
    pub fn new(
        cfg: &VenueConfig,
        creds: Secrets,
        caps: VenueCaps,
        connector: Connector,
        limiter: RateLimiter,
    ) -> Result<Door, String> {
        let url = cfg.get(KEY_TRADE_WS_URL).ok_or("no trading origin")?;
        let url = format!("{url}/ws/full");
        let read = Credentials::read(cfg, creds, PRODUCTION_CHAIN_ID).map_err(|e| e.to_string())?;
        Ok(Door {
            login: read.login,
            sub_account: Secret::new(read.sub_account.get().to_string()),
            caps,
            connector,
            limiter,
            url,
        })
    }

    /// Logs in and opens the trading WebSocket with what the login gave.
    pub async fn open(&self) -> Result<WebSocket, Refused> {
        let other = |what: &str| Refused::Other(what.to_owned());
        let plan = self.login.plan().map_err(|_| other("no login"))?;
        let [
            asked @ Effect::Http {
                tag, req, timeout, ..
            },
        ] = plan.requests()
        else {
            return Err(other("the login is not one request"));
        };
        let tag = *tag;
        self.charge(asked)?;
        let sent = self.post(req, *timeout).await;
        let answer = sent.map_err(|e| Refused::Other(format!("the login got no answer: {e:?}")))?;
        let status = answer.status().as_u16();
        let headers: Vec<(&str, &str)> = answer
            .headers()
            .iter()
            .filter_map(|(name, value)| Some((name.as_str(), value.to_str().ok()?)))
            .collect();
        let response = HttpResponse {
            status,
            headers: &headers,
            body: answer.body(),
        };
        let answers: [HttpAnswer<'_>; 1] = [(tag, Ok(response))];
        let given = dispatch(&self.caps, Namespace::new(1), |scope| {
            plan.parse_any_status(&answers, scope)
        });
        let values = match given {
            Ok(PlanStep::Done(Ok(values))) => values,
            Ok(PlanStep::Done(Err(LoginRefusal::Region))) => return Err(Refused::Region),
            Ok(PlanStep::Done(Err(_))) if status == 429 => return Err(Refused::Rate),
            Ok(PlanStep::Done(Err(class))) => {
                return Err(Refused::Other(format!(
                    "the login was refused: {class} ({status})"
                )));
            }
            _ => return Err(other("the login's answer could not be read")),
        };
        self.limiter
            .connect(tokio::time::Instant::now())
            .map_err(|_| other(NO_ROOM))?;
        let opened = self.connector.websocket_logged_in(&self.url, values);
        match tokio::time::timeout(Duration::from_secs(10), opened).await {
            Ok(Ok(ws)) => Ok(ws),
            Ok(Err(e)) if *e.cause() == Cause::Status(451) => Err(Refused::Region),
            Ok(Err(e)) if *e.cause() == Cause::Status(429) => Err(Refused::Rate),
            Ok(Err(e)) => Err(Refused::Other(format!(
                "the socket did not open: {}",
                failed(e.step(), e.cause())
            ))),
            Err(_) => Err(other("the socket did not open in time")),
        }
    }

    /// The frame that asks `ask` as request `id`, charged to the run's limits: none, and nothing charged,
    /// when they have no room.
    pub fn frame(&self, id: u64, ask: &Ask) -> Option<String> {
        let sub = self.sub_account.expose();
        let account = |more: Value| {
            let mut params = json!({"sub_account_id": sub});
            let members = params.as_object_mut().expect("an object");
            members.extend(more.as_object().expect("an object").clone());
            params
        };
        let page = |from: &i64, cursor: &str| json!({"start_time": from.max(&0).to_string(), "limit": 1000, "cursor": cursor});
        let (method, params) = match ask {
            Ask::Follow(stream) => ("subscribe", json!({"stream": stream, "selectors": [sub]})),
            Ask::OpenOrders => ("v1/open_orders", account(json!({}))),
            Ask::Positions => ("v1/positions", account(json!({}))),
            Ask::Orders(from, cursor) => ("v1/order_history", account(page(from, cursor))),
            Ask::Fills(from, cursor) => ("v1/fill_history", account(page(from, cursor))),
            Ask::ById(vid) => ("v1/order", account(json!({"order_id": vid}))),
            Ask::ByOurId(cid) => ("v1/order", account(json!({"client_order_id": cid}))),
        };
        let frame = json!({"jsonrpc": "2.0", "method": method, "params": params, "id": id});
        let frame = frame.to_string();
        let asked = Effect::Send {
            stream: StreamId(0),
            frame: WireSlice::plain(frame.clone().into_bytes()),
            rpc: None,
            class: TrafficClass::Normal,
            charge: RateCharge::one(ask.op(), None),
        };
        self.charge(&asked).ok().map(|()| frame)
    }

    fn charge(&self, asked: &Effect) -> Result<(), Refused> {
        let request =
            fbc_runtime::Request::of(asked).ok_or_else(|| Refused::Other(NO_ROOM.to_owned()))?;
        let now = tokio::time::Instant::now();
        let charged = self.limiter.charge(now, READER, &[request]);
        charged
            .map(|_| ())
            .map_err(|_| Refused::Other(NO_ROOM.to_owned()))
    }

    /// Makes the login's request once.
    async fn post(
        &self,
        req: &HttpRequest,
        timeout: Duration,
    ) -> Result<Response<Bytes>, HttpFailure> {
        if req.method != HttpMethod::Post {
            return Err(HttpFailure::NotSent);
        }
        let mut request = Request::builder()
            .method(Method::POST)
            .uri(req.url.as_str());
        for header in &req.headers {
            request = request.header(header.name, header.value.as_str());
        }
        let body = Bytes::copy_from_slice(req.body.bytes());
        let request = request.body(body).map_err(|_| HttpFailure::NotSent)?;
        match tokio::time::timeout(timeout, self.connector.http(request, MAX_BODY)).await {
            Err(_) => Err(HttpFailure::TimedOut),
            Ok(Err(_)) => Err(HttpFailure::Lost),
            Ok(Ok(response)) => Ok(response),
        }
    }
}
