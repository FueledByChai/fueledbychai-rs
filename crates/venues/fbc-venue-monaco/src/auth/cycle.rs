//! The sign-in and its refreshes as effects, for an order-entry codec to drive, and the session
//! they give.

use core::fmt;
use core::time::Duration;

use fbc_core::{
    ConfigError, Effect, Effects, EncodeCtx, HttpFailure, HttpMethod, HttpRequest, HttpResponse,
    HttpTag, InboundSpans, MonoNs, OpKind, RateCharge, Secrets, TimerTag, TrafficClass,
    VenueConfig, WallNs, WireSlice,
};

use super::Settings;
use super::answer::{self, Challenge};
use super::request::{Fields, Rest, authenticate};
use super::step::{Failure, Round, Step, Then, Why};
use crate::sign::{SessionKey, SessionRole};

const CHALLENGE_PATH: &str = "/api/v1/auth/challenge";
const VERIFY_PATH: &str = "/api/v1/auth/verify";
const OWNERS_PATH: &str = "/api/v1/delegated-agents/owners";
const SESSIONS_PATH: &str = "/api/v1/delegated-agents/sessions";
const REFRESH_PATH: &str = "/api/v1/auth/refresh";

/// The bit every tag of the cycle has, and no tag of the codec's own may have.
const OURS: u64 = 1 << 63;

/// Which session of a cycle's: each one it opens has the next number.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub struct SessionNumber(u64);

/// A live session that acts for the owner: what the codec signs its requests and its socket's
/// `Authenticate` with. Its `Debug` shows its number and expiry, never its key.
pub struct Session {
    number: SessionNumber,
    key: SessionKey,
    expires: WallNs,
    rest: Rest,
}

impl Session {
    /// Which session this is, for [`SignInCycle::session_refused`].
    pub fn number(&self) -> SessionNumber {
        self.number
    }

    /// When Monaco ends it, unless a refresh extends it first.
    pub fn expires(&self) -> WallNs {
        self.expires
    }

    /// The request `method path` with `body`, whole, signed at `ctx.wall`: the body's bytes are
    /// the ones hashed, and its redaction spans are kept. `path` starts with `/api/v1/` and has
    /// its query, if any, as it is to be sent. The key and signature headers are redacted.
    pub fn request(
        &self,
        ctx: &EncodeCtx,
        method: HttpMethod,
        path: &str,
        body: WireSlice,
    ) -> HttpRequest {
        self.rest.signed(&self.key, ctx, method, path, body)
    }

    /// The WebSocket's `Authenticate` frame, signed at `ctx.wall`, its public key and signature
    /// redacted. Monaco takes it again on a connection already authenticated.
    pub fn authenticate(&self, ctx: &EncodeCtx) -> WireSlice {
        authenticate(&self.key, ctx)
    }
}

impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("number", &self.number)
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

/// Both session keys of one sign-in, derived as it started and wiped when it ends.
struct Keys {
    /// The agent's own session.
    agent: SessionKey,
    /// The session that acts for the owner.
    owner: SessionKey,
}

/// What an answer the cycle waits for is to.
enum Asked {
    Challenge(Keys),
    Verify(Keys),
    Owners(Keys),
    Open(Keys),
    Refresh,
}

impl Asked {
    fn round(&self) -> Round {
        match self {
            Asked::Challenge(_) => Round::Challenge,
            Asked::Verify(_) => Round::Verify,
            Asked::Owners(_) => Round::Owners,
            Asked::Open(_) => Round::Open,
            Asked::Refresh => Round::Refresh,
        }
    }
}

/// What is done when a timer the cycle waits for fires. An answer is read when it comes, but the
/// time it is judged at, and the request after it is signed at, come with the timer.
enum Due {
    SignIn,
    Refresh,
    /// A refresh failed: how long the session has left says when the next one is asked for.
    Retry,
    /// The challenge was answered.
    Verify(Keys, Challenge),
    /// The agent's session is open until then.
    Owners(Keys, WallNs),
    /// The owner's delegation is active, until then if it has an end.
    Open(Keys, Option<WallNs>),
    /// The session that acts for the owner is open until then.
    Opened(Keys, WallNs),
    /// The session's new expiry.
    Refreshed(WallNs),
}

/// The one thing the cycle waits for.
enum Waiting {
    Nothing,
    Answer(HttpTag, Asked),
    Timer(TimerTag, Due),
}

/// The delegated agent's sign-in, its refreshes, and the session they keep, for an
/// [`ExecCodec`](fbc_core::ExecCodec) to drive:
///
/// - [`on_open`](SignInCycle::on_open) when the codec's connection epoch opens. With no live
///   session it starts a sign-in; with one it sets the refresh timer again, since the timers and
///   answers of the last epoch died with it. What was in flight is started over.
/// - [`on_answer`](SignInCycle::on_answer) for each response to a request of the cycle's
///   ([`owns_request`](SignInCycle::owns_request)), or the reason none came, and
///   [`on_timer`](SignInCycle::on_timer) for each of its timers
///   ([`owns_timer`](SignInCycle::owns_timer)).
/// - [`session_refused`](SignInCycle::session_refused) when Monaco refuses the session elsewhere.
/// - [`redact_inbound`](SignInCycle::redact_inbound) for each response, before it is journaled.
///
/// Each returns the [`Step`] it took, safe to log. An answer is given with no time, so the round
/// after it is built when a timer of no length fires (decision 0048: a round is built from a
/// context only when it is about to be sent).
///
/// **One thing at a time.** The cycle waits for one answer or one timer, each with a tag of its
/// own, so a late answer, a stale timer and a refresh beside a sign-in cannot act.
///
/// **A failure** that may pass is followed by a whole new sign-in after the configured wait, a 429
/// too, whose own hint is not read; one that will not pass stops the cycle until the next opening
/// ([`Then`], [`Why`]). The codec must act on that: with no session, no order can be cancelled.
///
/// **A sign-in** starts at once at the first opening, and every other one, whatever asks for it,
/// no sooner than the wait after the last one started. Its keys come from the instant it starts at
/// (decision 0184). One cycle never starts two in a row at the same instant, but it knows of no
/// other: a wall clock stepped back to an earlier start, or another process with the same seed at
/// the same instant, derives the same keys. Monaco then refuses the second key, and the next
/// sign-in derives another.
///
/// **A refresh** is asked for the configured lead before the session's expiry, and never sooner
/// than the wait after the last request, so an expiry that does not advance (it is capped by the
/// delegation's) makes no storm. With a lead as long as a session lives, that is a refresh at every
/// wait. One that fails leaves the session as it was and is tried again after the wait, unless it
/// says the session is over. No refresh waits past the session's expiry, for its timer or for its
/// answer: a sign-in starts there.
///
/// **There may be no session** at any call, and the codec must expect that: while a sign-in runs,
/// waits or has stopped, and from the instant `now` reaches the expiry. A wall clock that jumps
/// past the expiry empties [`session`](SignInCycle::session) at once, but the next sign-in starts
/// only when the cycle's timer fires, the codec reports a refusal or the epoch opens again.
///
/// Each request is safety traffic, charged as one REST request: without a session no order can be
/// cancelled.
pub struct SignInCycle {
    with: Settings,
    session: Option<Session>,
    waiting: Waiting,
    /// How many tags were given out; the next is this one's.
    tags: u64,
    /// How many sessions were opened.
    sessions: u64,
    /// When the last sign-in started.
    started: Option<(WallNs, MonoNs)>,
    /// When the last request was built, or the last refresh failed.
    tried: MonoNs,
}

impl fmt::Debug for SignInCycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignInCycle")
            .field("rest", &self.with.rest)
            .field("lead", &self.with.lead)
            .field("wait", &self.with.wait)
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

impl SignInCycle {
    /// The sign-in `cfg` and `creds` describe ([`FIELDS`](super::FIELDS), and the REST origin and
    /// timeout). Both credentials are moved out of `creds`, the rest of it and their text dropped
    /// here and so zeroed. Refused naming the key that is missing or cannot work, never a value.
    pub fn new(cfg: &VenueConfig, creds: Secrets) -> Result<SignInCycle, ConfigError> {
        Ok(SignInCycle {
            with: Settings::read(cfg, creds)?,
            session: None,
            waiting: Waiting::Nothing,
            tags: 0,
            sessions: 0,
            started: None,
            tried: MonoNs(0),
        })
    }

    /// Whether `tag` is a request of the cycle's. Its tags have the top bit set; the codec gives
    /// its own requests tags without it.
    pub const fn owns_request(tag: HttpTag) -> bool {
        tag.0 & OURS != 0
    }

    /// Whether `tag` is a timer of the cycle's, told as its requests are.
    pub const fn owns_timer(tag: TimerTag) -> bool {
        tag.0 & OURS != 0
    }

    /// The session, while it has not expired at `now`.
    pub fn session(&self, now: WallNs) -> Option<&Session> {
        self.session
            .as_ref()
            .filter(|session| now < session.expires)
    }

    /// How many messages the agent's wallet has signed: one for each challenge that passed its
    /// checks.
    pub fn wallet_signatures(&self) -> u64 {
        self.with.wallet.signatures()
    }

    /// The codec's connection epoch opened.
    pub fn on_open(&mut self, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        match self.session(ctx.wall).map(Session::expires) {
            Some(expires) => Step::Kept(self.refresh_later(expires, ctx, fx)),
            None => self.sign_in(ctx, fx),
        }
    }

    /// The response to the request tagged `tag`, or why none came.
    pub fn on_answer(
        &mut self,
        tag: HttpTag,
        answer: Result<HttpResponse<'_>, HttpFailure>,
        fx: &mut Effects,
    ) -> Step {
        let asked = match core::mem::replace(&mut self.waiting, Waiting::Nothing) {
            Waiting::Answer(waited, asked) if waited == tag => asked,
            other => {
                self.waiting = other;
                return Step::Ignored;
            }
        };
        let round = asked.round();
        match self.read(asked, answer) {
            Ok(due) => {
                self.set_timer(Duration::ZERO, due, fx);
                Step::Answered(round)
            }
            Err(why) => self.failed(round, why, fx),
        }
    }

    /// The timer tagged `tag` fired, at `ctx`'s time.
    pub fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        let due = match core::mem::replace(&mut self.waiting, Waiting::Nothing) {
            Waiting::Timer(waited, due) if waited == tag => due,
            other => {
                self.waiting = other;
                return Step::Ignored;
            }
        };
        let (answered, next) = match due {
            Due::SignIn => return self.sign_in(ctx, fx),
            Due::Refresh => return self.refresh(ctx, fx),
            Due::Retry => {
                // The wait runs from the failure, not from the request that failed.
                self.tried = ctx.mono;
                return self.on_open(ctx, fx);
            }
            Due::Opened(keys, expires) => return self.opened(keys, expires, ctx, fx),
            Due::Refreshed(expires) => return self.refreshed(expires, ctx, fx),
            Due::Verify(keys, challenge) => {
                let req = self.verify(&keys, &challenge, ctx);
                (Round::Challenge, req.map(|r| (r, Asked::Verify(keys))))
            }
            Due::Owners(keys, expires) => {
                let req = self.owners(&keys, expires, ctx);
                (Round::Verify, req.map(|r| (r, Asked::Owners(keys))))
            }
            Due::Open(keys, until) => {
                let req = self.open(&keys, until, ctx);
                (Round::Owners, req.map(|r| (r, Asked::Open(keys))))
            }
        };
        match next {
            Ok((req, asked)) => self.ask(req, asked, ctx, fx),
            Err(why) => self.failed(answered, why, fx),
        }
    }

    /// Monaco refused the session `number` elsewhere (a 401 on an order, `SESSION_INVALID` on the
    /// socket): it is dropped, and a sign-in starts at once, but no sooner than the wait after the
    /// last one started. A session the cycle no longer has changes nothing. What was in flight for
    /// the session, a refresh or its answer, is dropped with it.
    pub fn session_refused(&mut self, number: SessionNumber, fx: &mut Effects) -> Step {
        if self.session.as_ref().is_none_or(|s| s.number != number) {
            return Step::Ignored;
        }
        self.session = None;
        self.set_timer(Duration::ZERO, Due::SignIn, fx);
        Step::SignInDue(Duration::ZERO)
    }

    /// What of a response to one of the cycle's requests the journal keeps only as keyed hashes
    /// (decisions 0028 and 0184 item 5): every value but those the cycle decides by. A body that
    /// is not the JSON expected is named whole.
    pub fn redact_inbound(&self, resp: HttpResponse<'_>) -> InboundSpans {
        let key = match &self.waiting {
            Waiting::Answer(_, Asked::Challenge(keys)) => Some(keys.agent.public_hex()),
            _ => None,
        };
        let body = answer::spans(resp.body, &self.with.owner, key);
        InboundSpans::response(Vec::new(), body)
    }

    /// What `answer`, to `asked`, gives to act on once its timer fires, or why nothing.
    fn read(
        &self,
        asked: Asked,
        answer: Result<HttpResponse<'_>, HttpFailure>,
    ) -> Result<Due, Why> {
        let resp = answer.map_err(Why::NoAnswer)?;
        let (status, body, owner) = (resp.status, resp.body, &self.with.owner);
        if status != 200 {
            let code = answer::code(body);
            return Err(Why::Status { status, code });
        }
        Ok(match asked {
            Asked::Challenge(keys) => {
                let challenge = answer::challenge(body, keys.agent.public_hex())?;
                Due::Verify(keys, challenge)
            }
            Asked::Verify(keys) => Due::Owners(keys, answer::expiry(body)?),
            Asked::Owners(keys) => Due::Open(keys, answer::delegation(body, owner)?),
            Asked::Open(keys) => Due::Opened(keys, answer::opened(body, owner)?),
            Asked::Refresh => Due::Refreshed(answer::expiry(body)?),
        })
    }

    /// Reports that `round` failed, and sets the timer for what follows.
    fn failed(&mut self, round: Round, why: Why, fx: &mut Effects) -> Step {
        let wait = self.with.wait;
        let then = match round {
            Round::Refresh if why.ends_session() => Then::SignIn(Duration::ZERO),
            Round::Refresh => Then::Refresh,
            _ if why.may_pass(round) => Then::SignIn(wait),
            _ => Then::Stopped,
        };
        match then {
            Then::SignIn(after) => {
                self.session = None;
                self.set_timer(after, Due::SignIn, fx);
            }
            Then::Refresh => self.set_timer(Duration::ZERO, Due::Retry, fx),
            Then::Stopped => {}
        }
        Step::Failed(Failure { round, why, then })
    }

    /// Starts a sign-in at `ctx.wall`, with keys of its own, or waits the rest of the wait since
    /// the last one started: the whole of it at the very instant that one started at, since the
    /// keys would be the same.
    fn sign_in(&mut self, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        self.session = None;
        let wait = self.with.wait;
        let rest = match self.started {
            None => Duration::ZERO,
            Some((wall, _)) if wall == ctx.wall => wait,
            Some((_, mono)) => wait.saturating_sub(since(mono, ctx.mono)),
        };
        if !rest.is_zero() {
            self.set_timer(rest, Due::SignIn, fx);
            return Step::SignInDue(rest);
        }
        self.started = Some((ctx.wall, ctx.mono));
        let with = &self.with;
        let keys = Keys {
            agent: with.seed.derive(SessionRole::Agent, ctx.wall),
            owner: with.seed.derive(SessionRole::Owner, ctx.wall),
        };
        let body = Fields::new()
            .hidden("address", with.wallet.address().as_str())
            .shown("clientId", &with.client)
            .hidden("sessionPublicKey", keys.agent.public_hex())
            .finish();
        let req = with.rest.plain(HttpMethod::Post, CHALLENGE_PATH, body);
        self.ask(req, Asked::Challenge(keys), ctx, fx)
    }

    /// Hands over the wallet's signature of the challenge's message, which the wallet makes only
    /// while the challenge stands.
    fn verify(
        &mut self,
        keys: &Keys,
        challenge: &Challenge,
        ctx: &EncodeCtx,
    ) -> Result<HttpRequest, Why> {
        if challenge.expires <= ctx.wall {
            return Err(Why::ChallengeExpired);
        }
        let with = &mut self.with;
        let signature = with.wallet.personal_sign(challenge.message.as_bytes());
        let body = Fields::new()
            .hidden("address", with.wallet.address().as_str())
            .hidden("signature", &signature.map_err(Why::Unsigned)?.to_hex())
            .hidden("nonce", &challenge.nonce)
            .shown("clientId", &with.client)
            .hidden("sessionPublicKey", keys.agent.public_hex())
            .finish();
        Ok(with.rest.plain(HttpMethod::Post, VERIFY_PATH, body))
    }

    /// Asks who delegated to the agent, as the agent's own session.
    fn owners(&self, keys: &Keys, expires: WallNs, ctx: &EncodeCtx) -> Result<HttpRequest, Why> {
        if expires <= ctx.wall {
            return Err(Why::SessionExpired);
        }
        let (key, none) = (&keys.agent, WireSlice::plain(Vec::new()));
        let rest = &self.with.rest;
        Ok(rest.signed(key, ctx, HttpMethod::Get, OWNERS_PATH, none))
    }

    /// Opens the session that acts for the owner, as the agent's own, while the delegation stands.
    fn open(
        &self,
        keys: &Keys,
        until: Option<WallNs>,
        ctx: &EncodeCtx,
    ) -> Result<HttpRequest, Why> {
        if until.is_some_and(|until| until <= ctx.wall) {
            return Err(Why::NoDelegation);
        }
        let body = Fields::new()
            .shown("ownerUserId", &self.with.owner)
            .hidden("sessionPublicKey", keys.owner.public_hex())
            .finish();
        let rest = &self.with.rest;
        Ok(rest.signed(&keys.agent, ctx, HttpMethod::Post, SESSIONS_PATH, body))
    }

    /// The session that acts for the owner is open until `expires`. The agent's own key has done
    /// its work, and is wiped here.
    fn opened(&mut self, keys: Keys, expires: WallNs, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        if expires <= ctx.wall {
            return self.failed(Round::Open, Why::SessionExpired, fx);
        }
        self.sessions += 1;
        self.session = Some(Session {
            number: SessionNumber(self.sessions),
            key: keys.owner,
            expires,
            rest: self.with.rest.clone(),
        });
        Step::SignedIn(self.refresh_later(expires, ctx, fx))
    }

    /// Asks for a refresh, or for a new sign-in when the session has expired meanwhile. A timer cut
    /// short at the expiry can fire while the wall clock is still behind it: what is left is waited
    /// for again, so no refresh is asked for sooner than the wait after the last try.
    fn refresh(&mut self, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        let Some(session) = self.session(ctx.wall) else {
            return self.sign_in(ctx, fx);
        };
        if since(self.tried, ctx.mono) < self.with.wait {
            let expires = session.expires;
            return Step::Kept(self.refresh_later(expires, ctx, fx));
        }
        let none = WireSlice::plain(Vec::new());
        let req = session.request(ctx, HttpMethod::Post, REFRESH_PATH, none);
        self.ask(req, Asked::Refresh, ctx, fx)
    }

    /// The session now lasts until `expires`, which may be no later than before.
    fn refreshed(&mut self, expires: WallNs, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        match &mut self.session {
            Some(session) if expires > ctx.wall => session.expires = expires,
            _ => return self.failed(Round::Refresh, Why::SessionExpired, fx),
        }
        Step::Refreshed(self.refresh_later(expires, ctx, fx))
    }

    /// Sets the timer of the next refresh of the session that lives until `expires`, and says how
    /// long it is: to the lead before the expiry, no sooner than the wait after the last try, and
    /// never past the expiry, where the timer finds no session and signs in.
    fn refresh_later(&mut self, expires: WallNs, ctx: &EncodeCtx, fx: &mut Effects) -> Duration {
        let left = left(expires, ctx);
        let pace = self.with.wait.saturating_sub(since(self.tried, ctx.mono));
        let after = left.saturating_sub(self.with.lead).max(pace).min(left);
        self.set_timer(after, Due::Refresh, fx);
        after
    }

    /// Asks for `req`, whose answer is all the cycle then waits for: the configured timeout, and no
    /// longer than the session lives, if there is one, which only a refresh is asked for with.
    fn ask(&mut self, req: HttpRequest, asked: Asked, ctx: &EncodeCtx, fx: &mut Effects) -> Step {
        self.tried = ctx.mono;
        let timeout = self.with.rest.timeout;
        let timeout = self
            .session(ctx.wall)
            .map_or(timeout, |session| timeout.min(left(session.expires, ctx)));
        let (tag, round) = (HttpTag(self.tag()), asked.round());
        fx.push(Effect::Http {
            tag,
            req,
            rpc: None,
            timeout,
            class: TrafficClass::Safety,
            charge: RateCharge::one(OpKind::Rest, None),
        });
        self.waiting = Waiting::Answer(tag, asked);
        Step::Asked(round)
    }

    /// Sets a timer, whose firing is all the cycle then waits for.
    fn set_timer(&mut self, after: Duration, due: Due, fx: &mut Effects) {
        let tag = TimerTag(self.tag());
        fx.push(Effect::Timer { tag, after });
        self.waiting = Waiting::Timer(tag, due);
    }

    /// A tag never given out before.
    fn tag(&mut self) -> u64 {
        self.tags += 1;
        OURS | self.tags
    }
}

/// How long it is from `ctx.wall` to `expires`, which is later.
fn left(expires: WallNs, ctx: &EncodeCtx) -> Duration {
    Duration::from_nanos(expires.0.abs_diff(ctx.wall.0))
}

/// How long it is from `then` to `now`.
fn since(then: MonoNs, now: MonoNs) -> Duration {
    Duration::from_nanos(now.0.saturating_sub(then.0))
}
