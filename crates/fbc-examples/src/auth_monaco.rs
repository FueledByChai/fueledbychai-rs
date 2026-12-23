//! monaco_testnet's credentials and its own signed reads (decision 0009: a review path; the
//! owner reviews every change here). Included by path by the sample and its test.
//!
//! **Credentials.** Four environment variables. The two secrets ([`WALLET_VAR`], [`SEED_VAR`])
//! move straight into fbc-core's [`Secret`]; the two ids ([`OWNER_VAR`], [`CLIENT_VAR`]) are not
//! secret, but they name an account, so they are read here too and no line shows one. A missing
//! variable is refused by its name.
//!
//! **[`Reader`]** signs in beside the order-entry session, through the adapter's own
//! [`SignInCycle`], and makes signed GETs with the session it gets. It sends nothing else: no
//! order, no cancel, no timer. It builds no signature itself and keeps no key. Besides, it
//! answers three questions the ticket asks of Monaco:
//!
//! - whether the text the agent's wallet signs is as `src/auth/answer.rs` requires. The text is
//!   looked at in memory and dropped; what is kept is [`ChallengeText`]: how our key stands in it,
//!   its length and the names of its lines;
//! - whether a session's refresh is accepted ([`Reader::refresh`]);
//! - whether a session key can be registered twice ([`Reader::register_again`]): the keys are
//!   derived from the seed and the sign-in's instant, so a sign-in at the same instant asks for the
//!   same ones.

use std::time::Duration;

use fbc_core::{
    Effect, Effects, EncodeCtx, HttpFailure, HttpMethod, HttpRequest, HttpResponse, HttpTag,
    MonoNs, NonceBlock, OpKind, RateCharge, Secret, Secrets, TrafficClass, VenueConfig, WallNs,
    WireSlice,
};
use fbc_runtime::http::{Bytes, Method, Request};
use fbc_runtime::{Connector, RateLimiter};
use fbc_venue_monaco::auth::{
    AGENT_WALLET_KEY, CLIENT_ID, OWNER_ID, SESSION_SEED, SignInCycle, Step, Then,
};
use serde_json::Value;

/// The agent wallet's private key: `0x` and 64 hex digits.
pub const WALLET_VAR: &str = "MONACO_AGENT_WALLET_KEY";
/// The seed the session keys are derived from: 64 hex digits, a secret of its own.
pub const SEED_VAR: &str = "MONACO_SESSION_SEED";
/// The user id of the account that delegated to the agent: a lowercase UUID.
pub const OWNER_VAR: &str = "MONACO_OWNER_ID";
/// The client id Monaco issued the application.
pub const CLIENT_VAR: &str = "MONACO_CLIENT_ID";

/// The value of `var`, refused by its name when it is missing or empty.
fn value(lookup: &impl Fn(&str) -> Option<String>, var: &str) -> Result<String, String> {
    lookup(var)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("{var} is not set: export it before running the sample"))
}

/// The two secrets from `lookup` (the process environment when run). A set is never copied: each
/// sign-in reads its own.
pub fn secrets(lookup: impl Fn(&str) -> Option<String>) -> Result<Secrets, String> {
    let mut secrets = Secrets::new();
    for (var, key) in [(WALLET_VAR, AGENT_WALLET_KEY), (SEED_VAR, SESSION_SEED)] {
        secrets.insert(key, Secret::new(value(&lookup, var)?));
    }
    Ok(secrets)
}

/// Puts the two ids from `lookup` into `cfg`.
pub fn account(
    lookup: impl Fn(&str) -> Option<String>,
    cfg: &mut VenueConfig,
) -> Result<(), String> {
    for (var, key) in [(OWNER_VAR, OWNER_ID), (CLIENT_VAR, CLIENT_ID)] {
        cfg.insert(key, &value(&lookup, var)?);
    }
    Ok(())
}

/// What the text the agent's wallet signs is like, and nothing of what it says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChallengeText {
    /// How the session key we asked for stands in it.
    pub key: KeyIn,
    /// Its length in bytes. The adapter counts them as the answer writes them, an escape counting
    /// more, so for a text near the limit the sign-in itself says whether it was signed.
    pub length: usize,
    /// What each line has before its colon, when that is a few plain words; `None` otherwise.
    pub lines: Vec<Option<String>>,
}

/// How our session's public key stands in a text.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum KeyIn {
    /// As we wrote it, no hex digit beside it: what the adapter requires.
    Alone,
    /// As we wrote it, inside a longer run of hex digits.
    BesideHex,
    /// In capitals, whole or in part.
    OtherCase,
    Absent,
}

/// The longest text the adapter's wallet signs.
pub const LONGEST_TEXT: usize = 4_096;

impl ChallengeText {
    /// Whether the adapter signs it.
    pub fn fits(&self) -> bool {
        self.key == KeyIn::Alone && self.length <= LONGEST_TEXT
    }

    /// Reads `text`, which should name `key`.
    pub fn read(text: &str, key: &str) -> ChallengeText {
        let alone = |(at, _): (usize, &str)| {
            let hex = |c: Option<char>| c.is_some_and(|c| c.is_ascii_hexdigit());
            !hex(text[..at].chars().next_back()) && !hex(text[at + key.len()..].chars().next())
        };
        let found = if text.match_indices(key).any(alone) {
            KeyIn::Alone
        } else if text.contains(key) {
            KeyIn::BesideHex
        } else if text.to_ascii_lowercase().contains(key) {
            KeyIn::OtherCase
        } else {
            KeyIn::Absent
        };
        ChallengeText {
            key: found,
            length: text.len(),
            lines: text.lines().map(name).collect(),
        }
    }
}

/// What a line has before its colon, when that is at most four words of at most 12 letters: never
/// an address, a nonce or a sentence.
fn name(line: &str) -> Option<String> {
    let (name, _) = line.split_once(':')?;
    let words: Vec<&str> = name.split(' ').collect();
    let plain =
        |w: &&str| (1..=12).contains(&w.len()) && w.bytes().all(|b| b.is_ascii_alphabetic());
    (words.len() <= 4 && words.iter().all(plain)).then(|| name.to_owned())
}

/// An answer to a signed read.
pub struct Answer {
    pub status: u16,
    pub body: Bytes,
}

/// The connection its reads are charged under: an HTTP request is on none.
const NO_CONN: fbc_core::ConnKey = fbc_core::ConnKey {
    conn: u16::MAX,
    epoch: 0,
};

/// The largest answer read: a page of 1,000 rows is below it.
const MAX_BODY: usize = 4 << 20;

/// How many times a sign-in that may pass is started before it is given up.
const SIGN_INS: u32 = 3;

/// The sample's own signed reads.
pub struct Reader {
    cfg: VenueConfig,
    cycle: SignInCycle,
    connector: Connector,
    limiter: RateLimiter,
    rest: String,
    timeout: Duration,
    /// What the cycle asked for and has not had.
    asked: Option<Effect>,
    /// The instant the keys of its latest sign-in are derived from.
    started: WallNs,
    /// The key its last challenge was asked with, public.
    key: Option<String>,
    text: Option<ChallengeText>,
}

impl Reader {
    /// A reader for the account `cfg` and `creds` name, not signed in. Its reads are charged to
    /// `limiter`, the order-entry session's; `rest` is the REST origin.
    pub fn new(
        cfg: &VenueConfig,
        creds: Secrets,
        connector: Connector,
        limiter: RateLimiter,
        rest: &str,
        timeout: Duration,
    ) -> Result<Reader, String> {
        Ok(Reader {
            cfg: cfg.clone(),
            cycle: SignInCycle::new(cfg, creds).map_err(|e| e.to_string())?,
            connector,
            limiter,
            rest: rest.to_owned(),
            timeout,
            asked: None,
            started: WallNs(0),
            key: None,
            text: None,
        })
    }

    /// Signs in.
    pub async fn sign_in(&mut self) -> Result<(), String> {
        self.sign_in_at(ctx(), SIGN_INS).await
    }

    /// Signs in at `at`, started at most `tries` times: each start after the first derives keys
    /// of its own.
    async fn sign_in_at(&mut self, at: EncodeCtx, tries: u32) -> Result<(), String> {
        self.started = at.wall;
        let mut fx = Effects::new();
        let mut step = self.cycle.on_open(&at, &mut fx);
        self.take(fx);
        let mut failed = 0;
        loop {
            match step {
                Step::SignedIn(_) | Step::Kept(_) => return Ok(()),
                Step::Failed(failure) => {
                    failed += 1;
                    if failure.then == Then::Stopped || failed == tries {
                        return Err(format!("the sample's own sign-in failed: {failure}"));
                    }
                }
                _ => {}
            }
            step = self.next().await?;
        }
    }

    /// Refreshes the session once, the cycle's next timer being its refresh: how long it lives
    /// from now.
    pub async fn refresh(&mut self) -> Result<Duration, String> {
        loop {
            match self.next().await? {
                Step::Refreshed(_) => break,
                Step::Failed(failure) => return Err(failure.to_string()),
                _ => {}
            }
        }
        let now = ctx().wall;
        let session = self.cycle.session(now);
        session
            .and_then(|s| u64::try_from(s.expires().0 - now.0).ok())
            .map(Duration::from_nanos)
            .ok_or_else(|| "refreshed, and already past its expiry".to_owned())
    }

    /// Refreshes the session when it has less than `least` left.
    pub async fn renew(&mut self, least: Duration) -> Result<(), String> {
        let by = WallNs(ctx().wall.0.saturating_add(least.as_nanos() as i64));
        if self.cycle.session(by).is_some() {
            return Ok(());
        }
        self.refresh().await.map(|_| ())
    }

    /// Signs in again at the instant of the last sign-in, on `creds`, so with the same session
    /// keys: whether Monaco registers them twice. The session it had is not used after.
    pub async fn register_again(&mut self, creds: Secrets) -> Result<(), String> {
        self.cycle = SignInCycle::new(&self.cfg, creds).map_err(|e| e.to_string())?;
        self.asked = None;
        let at = EncodeCtx {
            wall: self.started,
            ..ctx()
        };
        self.sign_in_at(at, 1).await
    }

    /// What the last text its wallet was asked to sign is like.
    pub fn text(&self) -> Option<&ChallengeText> {
        self.text.as_ref()
    }

    /// `GET path`, signed.
    pub async fn get(&self, path: &str) -> Result<Answer, String> {
        let at = ctx();
        let session = self.cycle.session(at.wall);
        let session = session.ok_or("the sample's own session has ended")?;
        let body = WireSlice::plain(Vec::new());
        let req = session.request(&at, HttpMethod::Get, path, body);
        let asked = Effect::Http {
            tag: HttpTag(0),
            req,
            rpc: None,
            timeout: self.timeout,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Rest, None),
        };
        let charge = fbc_runtime::Request::of(&asked).expect("an HTTP request is charged");
        self.limiter
            .charge(tokio::time::Instant::now(), NO_CONN, &[charge])
            .map_err(|_| "no room for the read in the run's rate limits")?;
        let Effect::Http { req, .. } = &asked else {
            unreachable!("built above")
        };
        self.send(req, self.timeout)
            .await
            .map_err(|failure| format!("no answer ({failure:?})"))
    }

    /// The frame that authenticates a WebSocket with the session.
    pub fn authenticate(&self) -> Result<String, String> {
        let at = ctx();
        let session = self.cycle.session(at.wall);
        let session = session.ok_or("the sample's own session has ended")?;
        let frame = session.authenticate(&at).bytes().to_vec();
        String::from_utf8(frame).map_err(|_| "the frame is not text".to_owned())
    }

    /// Keeps the one thing the cycle asked for, if it asked for anything.
    fn take(&mut self, mut fx: Effects) {
        if let Some(asked) = fx.take().into_iter().next() {
            self.asked = Some(asked);
        }
    }

    /// Does what the cycle asked for and hands it the outcome.
    async fn next(&mut self) -> Result<Step, String> {
        let mut fx = Effects::new();
        let step = match self.asked.take().ok_or("the sign-in asks for nothing")? {
            Effect::Timer { tag, after } => {
                tokio::time::sleep(after).await;
                let at = ctx();
                let step = self.cycle.on_timer(tag, &at, &mut fx);
                let effects = fx.take();
                // A sign-in started again has keys of its own, from this instant.
                if effects.iter().any(|effect| self.challenges(effect)) {
                    self.started = at.wall;
                }
                self.asked = effects.into_iter().next();
                step
            }
            Effect::Http {
                tag, req, timeout, ..
            } => {
                let challenge = req.url.as_str() == format!("{}{CHALLENGE}", self.rest);
                if challenge {
                    self.key = field(req.body.bytes(), "sessionPublicKey");
                }
                let answer = self.send(&req, timeout).await;
                if let (true, Ok(answer)) = (challenge, &answer) {
                    let text = field(&answer.body, "message");
                    self.text = text
                        .zip(self.key.as_deref())
                        .map(|(text, key)| ChallengeText::read(&text, key));
                }
                let answer = answer.as_ref().map_err(|failure| *failure);
                let response = answer.map(|answer| HttpResponse {
                    status: answer.status,
                    headers: &[],
                    body: &answer.body,
                });
                self.cycle.on_answer(tag, response, &mut fx)
            }
            _ => return Err("the sign-in asks for something else".to_owned()),
        };
        self.take(fx);
        Ok(step)
    }

    /// Whether `effect` is a sign-in's first round.
    fn challenges(&self, effect: &Effect) -> bool {
        let first = format!("{}{CHALLENGE}", self.rest);
        matches!(effect, Effect::Http { req, .. } if req.url.as_str() == first)
    }

    /// Makes `req` once. A failure says nothing of what it was.
    async fn send(&self, req: &HttpRequest, timeout: Duration) -> Result<Answer, HttpFailure> {
        let method = match req.method {
            HttpMethod::Get => Method::GET,
            _ => Method::POST,
        };
        let mut request = Request::builder().method(method).uri(req.url.as_str());
        for header in &req.headers {
            request = request.header(header.name, header.value.as_str());
        }
        let body = Bytes::copy_from_slice(req.body.bytes());
        let request = request.body(body).map_err(|_| HttpFailure::NotSent)?;
        match tokio::time::timeout(timeout, self.connector.http(request, MAX_BODY)).await {
            Err(_) => Err(HttpFailure::TimedOut),
            Ok(Err(_)) => Err(HttpFailure::Lost),
            Ok(Ok(response)) => Ok(Answer {
                status: response.status().as_u16(),
                body: response.into_body(),
            }),
        }
    }
}

/// The sign-in's first round.
const CHALLENGE: &str = "/api/v1/auth/challenge";

/// The string `name` of a JSON object.
fn field(body: &[u8], name: &str) -> Option<String> {
    let value: Value = serde_json::from_slice(body).ok()?;
    value.get(name)?.as_str().map(str::to_owned)
}

/// Now, on both clocks. The cycle measures spans on the mono clock, whose origin is this
/// program's.
fn ctx() -> EncodeCtx {
    use std::sync::OnceLock;
    static ORIGIN: OnceLock<tokio::time::Instant> = OnceLock::new();
    let mono = ORIGIN.get_or_init(tokio::time::Instant::now).elapsed();
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    EncodeCtx {
        wall: WallNs(i64::try_from(wall).unwrap_or(i64::MAX)),
        mono: MonoNs(u64::try_from(mono.as_nanos()).unwrap_or(u64::MAX)),
        nonces: NonceBlock::EMPTY,
    }
}
