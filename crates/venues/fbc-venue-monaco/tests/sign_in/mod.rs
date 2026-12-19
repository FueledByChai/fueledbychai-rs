//! Driving a [`SignInCycle`] as an order-entry codec's session would: one clock, one request in
//! flight, its answers from `fixtures/monaco/auth/` and the timers it sets. Shared by
//! `tests/auth.rs` and `tests/no_leak.rs`.

#![allow(dead_code)]

use std::path::PathBuf;
use std::time::Duration;

use fbc_core::{
    Effect, Effects, EncodeCtx, HttpFailure, HttpRequest, HttpResponse, HttpTag, MonoNs,
    NonceBlock, OpKind, RateCharge, Secret, Secrets, TimerTag, TrafficClass, VenueConfig, WallNs,
};
use fbc_venue_monaco::auth::{
    AGENT_WALLET_KEY, CLIENT_ID, OWNER_ID, REFRESH_LEAD, Round, SESSION_SEED, SIGN_IN_WAIT,
    SessionNumber, SignInCycle, Step, Then,
};
use fbc_venue_monaco::{KEY_REST_TIMEOUT, KEY_REST_URL};
use serde_json::Value;

use crate::signing_vectors::Derived;

/// When the tests' first sign-in starts: an instant `oracle.py` derived keys for, as it did for 5
/// and 10 seconds later.
pub const START: i64 = 1_790_000_000_123_456_789;
/// The mono clock then.
const MONO: u64 = 77_000_000_000;
pub const SECOND: i64 = 1_000_000_000;

pub const REST: &str = "https://staging.apimonaco.xyz";
/// The configured owner, as `owners.json` and `session.json` name it.
pub const OWNER: &str = "0e0e0000-0000-4000-8000-000000000001";
pub const CLIENT: &str = "made-up-client";
pub const TIMEOUT: Duration = Duration::from_secs(5);
pub const WAIT: Duration = Duration::from_secs(5);
pub const LEAD: Duration = Duration::from_secs(600);

/// The session's expiry in `session.json`, and the one `refresh.json` gives it.
pub const EXPIRES: WallNs = WallNs(1_790_083_600 * SECOND);
pub const REFRESHED: WallNs = WallNs(1_790_126_800 * SECOND);

/// Everything the sign-in is configured with.
pub const CONFIG: [(&str, &str); 6] = [
    (KEY_REST_URL, REST),
    (KEY_REST_TIMEOUT, "5000ms"),
    (OWNER_ID, OWNER),
    (CLIENT_ID, CLIENT),
    (REFRESH_LEAD, "600000ms"),
    (SIGN_IN_WAIT, "5000ms"),
];

pub fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in CONFIG {
        cfg.insert(key, value);
    }
    cfg
}

pub fn secrets(derived: &Derived) -> Secrets {
    let mut creds = Secrets::new();
    creds.insert(
        AGENT_WALLET_KEY,
        Secret::new(derived.wallet_key().to_owned()),
    );
    creds.insert(SESSION_SEED, Secret::new(derived.seed().to_owned()));
    creds
}

/// `fixtures/monaco/auth/<name>.json`.
pub fn answer(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/monaco/auth")
        .join(format!("{name}.json"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// An answer with some of its values changed.
pub fn changed(name: &str, change: impl FnOnce(&mut Value)) -> String {
    let mut value = serde_json::from_str(&answer(name)).unwrap();
    change(&mut value);
    value.to_string()
}

/// `challenge.json` for the sign-in started at `started`: the message names its key.
pub fn challenge(derived: &Derived, started: i64) -> String {
    let key = |at| derived.row("agent", at)["public_key"].as_str();
    answer("challenge").replace(key(START), key(started))
}

/// The answer that `round` expects, in the sign-in started at `started`.
pub fn expected(derived: &Derived, round: Round, started: i64) -> String {
    match round {
        Round::Challenge => challenge(derived, started),
        Round::Verify => answer("verify"),
        Round::Owners => answer("owners"),
        Round::Open => answer("session"),
        Round::Refresh => answer("refresh"),
    }
}

/// A request the cycle asked for, and what it is.
#[derive(Clone, Debug)]
pub struct Sent {
    pub tag: HttpTag,
    pub req: HttpRequest,
}

/// The cycle, its clock, and the one thing it waits for.
pub struct Rig {
    pub derived: Derived,
    pub cycle: SignInCycle,
    pub wall: i64,
    pub mono: u64,
    /// When the last sign-in started.
    pub started: i64,
    /// The request in flight.
    pub sent: Option<Sent>,
    /// The timer set last, and how long it was set for.
    pub timer: Option<(TimerTag, Duration)>,
    /// Every request asked for, in order.
    pub requests: Vec<HttpRequest>,
    /// Hands the cycle each answer as the journal gives it back: blanked by the cycle's own spans.
    pub replayed: bool,
    /// Every step taken, in order.
    pub steps: Vec<Step>,
}

impl Rig {
    pub fn new() -> Rig {
        let derived = Derived::read();
        let cycle = SignInCycle::new(&config(), secrets(&derived)).unwrap();
        Rig {
            derived,
            cycle,
            wall: START,
            mono: MONO,
            started: START,
            sent: None,
            timer: None,
            requests: Vec::new(),
            replayed: false,
            steps: Vec::new(),
        }
    }

    pub fn ctx(&self) -> EncodeCtx {
        EncodeCtx {
            wall: WallNs(self.wall),
            mono: MonoNs(self.mono),
            nonces: NonceBlock::EMPTY,
        }
    }

    /// Both clocks move on.
    pub fn advance(&mut self, by: Duration) {
        self.wall += i64::try_from(by.as_nanos()).unwrap();
        self.mono += u64::try_from(by.as_nanos()).unwrap();
    }

    /// Takes in what a call asked for: at most one request or one timer, every time.
    fn take(&mut self, step: Step, mut fx: Effects) -> Step {
        assert!(fx.len() <= 1, "one thing at a time: {step}");
        assert_eq!(
            fx.is_empty(),
            matches!(step, Step::Ignored)
                || matches!(step, Step::Failed(failure) if failure.then == Then::Stopped),
            "{step}"
        );
        if step != Step::Ignored {
            (self.sent, self.timer) = (None, None);
        }
        for effect in fx.take() {
            match effect {
                Effect::Http {
                    tag,
                    req,
                    rpc,
                    timeout,
                    class,
                    charge,
                } => {
                    assert!(SignInCycle::owns_request(tag));
                    // A refresh waits for its answer no longer than the session lives.
                    let left = self.left().filter(|_| step == Step::Asked(Round::Refresh));
                    let waits = left.map_or(TIMEOUT, |left| left.min(TIMEOUT));
                    assert_eq!((rpc, timeout), (None, waits));
                    assert_eq!(class, TrafficClass::Safety);
                    assert_eq!(charge, RateCharge::one(OpKind::Rest, None));
                    if step == Step::Asked(Round::Challenge) {
                        self.started = self.wall;
                    }
                    self.requests.push(req.clone());
                    self.sent = Some(Sent { tag, req });
                }
                Effect::Timer { tag, after } => {
                    assert!(SignInCycle::owns_timer(tag));
                    self.timer = Some((tag, after));
                }
                other => panic!("neither a request nor a timer: {other:?}"),
            }
        }
        self.steps.push(step);
        step
    }

    /// The epoch opens.
    pub fn open(&mut self) -> Step {
        let mut fx = Effects::new();
        let step = self.cycle.on_open(&self.ctx(), &mut fx);
        self.take(step, fx)
    }

    /// The answer to the request tagged `tag`.
    pub fn answer_to(&mut self, tag: HttpTag, status: u16, body: impl AsRef<[u8]>) -> Step {
        let live = HttpResponse {
            status,
            headers: &[],
            body: body.as_ref(),
        };
        let mut body = live.body.to_vec();
        if self.replayed {
            let spans = self.cycle.redact_inbound(live);
            spans
                .check(fbc_core::Inbound::Http(tag, live))
                .expect("spans the journal takes");
            assert!(spans.headers().is_empty());
            for span in spans.body() {
                body[span.start as usize..span.end as usize].fill(b'2');
            }
        }
        let resp = HttpResponse {
            body: &body,
            ..live
        };
        let mut fx = Effects::new();
        let step = self.cycle.on_answer(tag, Ok(resp), &mut fx);
        self.take(step, fx)
    }

    /// The answer to the request in flight.
    pub fn answer(&mut self, status: u16, body: impl AsRef<[u8]>) -> Step {
        let tag = self.sent.as_ref().expect("a request in flight").tag;
        self.answer_to(tag, status, body)
    }

    /// No answer to the request in flight.
    pub fn no_answer(&mut self, failure: HttpFailure) -> Step {
        let tag = self.sent.as_ref().expect("a request in flight").tag;
        let mut fx = Effects::new();
        let step = self.cycle.on_answer(tag, Err(failure), &mut fx);
        self.take(step, fx)
    }

    /// The timer tagged `tag` fires now.
    pub fn fire_tag(&mut self, tag: TimerTag) -> Step {
        let mut fx = Effects::new();
        let step = self.cycle.on_timer(tag, &self.ctx(), &mut fx);
        self.take(step, fx)
    }

    /// The timer set last fires, its time having passed.
    pub fn fire(&mut self) -> Step {
        let (tag, after) = self.timer.expect("a timer set");
        self.advance(after);
        self.fire_tag(tag)
    }

    /// The codec says Monaco refused the live session.
    pub fn refuse(&mut self, number: SessionNumber) -> Step {
        let mut fx = Effects::new();
        let step = self.cycle.session_refused(number, &mut fx);
        self.take(step, fx)
    }

    /// Answers `round`, in flight, with `body`; what follows is built at once.
    pub fn answered(&mut self, round: Round, body: &str) -> Step {
        assert_eq!(self.answer(200, body), Step::Answered(round));
        let (_, after) = self.timer.expect("a timer set");
        assert_eq!(after, Duration::ZERO);
        self.fire()
    }

    /// Answers `round`, in flight, as expected.
    pub fn pass(&mut self, round: Round) -> Step {
        let body = expected(&self.derived, round, self.started);
        self.answered(round, &body)
    }

    /// Passes each round of a sign-in just started before `round`, which is then in flight.
    pub fn reach(&mut self, round: Round) {
        self.reach_from(Round::Challenge, round);
    }

    /// Passes the rounds from `first`, in flight, to the one before `round`.
    pub fn reach_from(&mut self, first: Round, round: Round) {
        const ROUNDS: [Round; 4] = [Round::Challenge, Round::Verify, Round::Owners, Round::Open];
        let pairs = ROUNDS.windows(2).skip_while(|pair| pair[0] != first);
        for pair in pairs.take_while(|pair| pair[0] != round) {
            assert_eq!(self.pass(pair[0]), Step::Asked(pair[1]));
        }
    }

    /// A rig whose sign-in has asked for `round`.
    pub fn at(round: Round) -> Rig {
        let mut rig = Rig::new();
        assert_eq!(rig.open(), Step::Asked(Round::Challenge));
        rig.reach(round);
        rig
    }

    /// A rig with a session, its sign-in taking no time.
    pub fn live() -> Rig {
        let mut rig = Rig::at(Round::Open);
        assert!(matches!(rig.pass(Round::Open), Step::SignedIn(_)));
        rig
    }

    /// A rig whose session is being refreshed.
    pub fn refreshing() -> Rig {
        let mut rig = Rig::live();
        assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
        rig
    }

    /// The live session's expiry, or `None` with no session.
    pub fn expires(&self) -> Option<WallNs> {
        self.cycle.session(WallNs(self.wall)).map(|s| s.expires())
    }

    /// How long the live session has, or `None` with no session.
    pub fn left(&self) -> Option<Duration> {
        let expires = self.expires()?;
        Some(Duration::from_nanos(expires.0.abs_diff(self.wall)))
    }

    /// The live session's number.
    pub fn number(&self) -> SessionNumber {
        let session = self.cycle.session(WallNs(self.wall));
        session.expect("a live session").number()
    }
}

/// The value of a header.
pub fn header<'a>(req: &'a HttpRequest, name: &str) -> &'a str {
    let found = req.headers.iter().find(|h| h.name == name);
    &found.unwrap_or_else(|| panic!("no {name}")).value
}

/// A request's body.
pub fn body(req: &HttpRequest) -> &str {
    std::str::from_utf8(req.body.bytes()).unwrap()
}

/// A field of a request's JSON body.
pub fn field(req: &HttpRequest, name: &str) -> String {
    let value: Value = serde_json::from_str(body(req)).unwrap();
    value[name].as_str().unwrap().to_owned()
}
