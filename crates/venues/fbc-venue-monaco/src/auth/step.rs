//! What happened at each call of the sign-in cycle, for the codec to log and act on. Every value
//! here is this crate's own words, numbers, or a code from a fixed list: never Monaco's text, a
//! key, a signature, an address or an id.

use core::fmt;
use core::time::Duration;

use fbc_core::{HttpFailure, SignError};

/// A request of the sign-in or of its refresh.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Round {
    /// `POST /api/v1/auth/challenge`: asks for the message the agent's wallet signs.
    Challenge,
    /// `POST /api/v1/auth/verify`: hands over the wallet's signature, which registers the agent's
    /// own session key.
    Verify,
    /// `GET /api/v1/delegated-agents/owners`: who has delegated to the agent.
    Owners,
    /// `POST /api/v1/delegated-agents/sessions`: registers the key that acts for the owner.
    Open,
    /// `POST /api/v1/auth/refresh`: extends the session that acts for the owner.
    Refresh,
}

impl fmt::Display for Round {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Round::Challenge => "challenge",
            Round::Verify => "verify",
            Round::Owners => "owners",
            Round::Open => "delegated session",
            Round::Refresh => "refresh",
        })
    }
}

/// Why a round failed.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Why {
    /// No response came.
    NoAnswer(HttpFailure),
    /// Monaco answered with a status other than 200, and with this documented code if it gave one.
    Status {
        status: u16,
        code: Option<&'static str>,
    },
    /// The answer is not the JSON object expected (`body`), or this field is missing, stated twice
    /// or malformed.
    Malformed(&'static str),
    /// The message to sign does not name the session key we asked for.
    NotOurKey,
    /// The challenge expired before the wallet could sign it.
    ChallengeExpired,
    /// The session the answer gives is already past its expiry.
    SessionExpired,
    /// No owner's row for the configured owner is active and unexpired.
    NoDelegation,
    /// The session acts for another owner.
    NotOurOwner,
    /// The wallet's signature could not be made.
    Unsigned(SignError),
}

impl Why {
    /// Whether a new sign-in may do better without anything else changing.
    pub(super) fn may_pass(self, round: Round) -> bool {
        match self {
            Why::NoAnswer(_) | Why::ChallengeExpired | Why::SessionExpired | Why::Unsigned(_) => {
                true
            }
            // A nonce used, expired or unknown: the client id a 404 may mean instead is the one the
            // challenge has just taken.
            Why::Status {
                status: 400 | 404, ..
            } => round == Round::Verify,
            // A session registered a moment ago, or a clock apart.
            Why::Status { status: 401, .. } => matches!(round, Round::Owners | Round::Open),
            Why::Status { status, .. } => matches!(status, 408 | 409 | 425 | 429 | 500..=599),
            Why::Malformed(_) | Why::NotOurKey | Why::NoDelegation | Why::NotOurOwner => false,
        }
    }

    /// Whether a refresh that failed so says the session is over: it is not one Monaco knows or
    /// admits (401, 403, or the 404 its refresh documents as "Session not found"), or its expiry
    /// is past.
    pub(super) fn ends_session(self) -> bool {
        match self {
            Why::Status { status, .. } => matches!(status, 401 | 403 | 404),
            why => why == Why::SessionExpired,
        }
    }
}

impl fmt::Display for Why {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Why::NoAnswer(failure) => write!(f, "no answer ({failure:?})"),
            Why::Status { status, code } => {
                write!(f, "refused with status {status}")?;
                code.map_or(Ok(()), |code| write!(f, " ({code})"))
            }
            Why::Malformed(part) => write!(f, "malformed answer: {part}"),
            Why::NotOurKey => f.write_str("the message to sign does not name our session key"),
            Why::ChallengeExpired => f.write_str("the challenge has expired"),
            Why::SessionExpired => f.write_str("the session is already past its expiry"),
            Why::NoDelegation => f.write_str("no active delegation from the configured owner"),
            Why::NotOurOwner => f.write_str("the session acts for another owner"),
            Why::Unsigned(err) => write!(f, "the wallet could not sign: {err}"),
        }
    }
}

/// What follows a failure.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Then {
    /// A new sign-in starts after this long, and no sooner than the configured wait after the
    /// last one started. There is no session until then.
    SignIn(Duration),
    /// The session stands, and its refresh is tried again: the timer set with this fires at once,
    /// and what it returns says when.
    Refresh,
    /// Nothing, until the next opening call: the failure will not pass by itself.
    Stopped,
}

impl fmt::Display for Then {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Then::SignIn(after) => write!(f, "a new sign-in in {after:?}"),
            Then::Refresh => f.write_str("the session stands, to be refreshed again"),
            Then::Stopped => f.write_str("stopped until the next opening"),
        }
    }
}

/// A round that failed, why, and what follows.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct Failure {
    /// The round.
    pub round: Round,
    /// Why it failed.
    pub why: Why,
    /// What follows.
    pub then: Then,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}; {}", self.round, self.why, self.then)
    }
}

impl std::error::Error for Failure {}

/// What a call of the cycle did.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
#[must_use = "a failure is reported here alone"]
pub enum Step {
    /// Nothing: the answer, timer or refused session is not the one the cycle has now.
    Ignored,
    /// This round was asked for.
    Asked(Round),
    /// This round was answered as expected. What follows is built when the timer set with it
    /// fires, which is at once.
    Answered(Round),
    /// A sign-in starts after this long.
    SignInDue(Duration),
    /// The session is live, and is refreshed after this long.
    SignedIn(Duration),
    /// The session from before the opening, or before a refresh that failed, stands, and is
    /// refreshed after this long. So does one whose refresh timer fired before the wait was over.
    Kept(Duration),
    /// The session has its new expiry, and is refreshed again after this long.
    Refreshed(Duration),
    /// A round failed.
    Failed(Failure),
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Step::Ignored => f.write_str("ignored: not what the sign-in waits for"),
            Step::Asked(round) => write!(f, "asked: {round}"),
            Step::Answered(round) => write!(f, "answered: {round}"),
            Step::SignInDue(after) => write!(f, "a sign-in in {after:?}"),
            Step::SignedIn(after) => write!(f, "signed in, refreshed in {after:?}"),
            Step::Kept(after) => write!(f, "session kept, refreshed in {after:?}"),
            Step::Refreshed(after) => write!(f, "session refreshed, again in {after:?}"),
            Step::Failed(failure) => write!(f, "failed: {failure}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUNDS: [Round; 5] = [
        Round::Challenge,
        Round::Verify,
        Round::Owners,
        Round::Open,
        Round::Refresh,
    ];

    /// What each status does, as Monaco's error pages and the four endpoints' own lists put it.
    #[test]
    fn a_status_is_tried_again_or_not_by_round() {
        for round in ROUNDS {
            for status in 0..=u16::MAX {
                let expected = match status {
                    400 | 404 => round == Round::Verify,
                    401 => round == Round::Owners || round == Round::Open,
                    408 | 409 | 425 | 429 => true,
                    _ => (500..600).contains(&status),
                };
                let why = Why::Status { status, code: None };
                assert_eq!(why.may_pass(round), expected, "{round} {status}");
                assert_eq!(why.ends_session(), [401, 403, 404].contains(&status));
            }
        }
    }

    #[test]
    fn every_other_reason_passes_or_not_and_only_a_past_expiry_ends_a_session() {
        for (why, passes) in [
            (Why::NoAnswer(HttpFailure::TimedOut), true),
            (Why::ChallengeExpired, true),
            (Why::SessionExpired, true),
            (
                Why::Unsigned(SignError::Backend("recovery id past 1")),
                true,
            ),
            (Why::Malformed("nonce"), false),
            (Why::NotOurKey, false),
            (Why::NoDelegation, false),
            (Why::NotOurOwner, false),
        ] {
            for round in ROUNDS {
                assert_eq!(why.may_pass(round), passes, "{why}");
            }
            assert_eq!(why.ends_session(), why == Why::SessionExpired, "{why}");
        }
    }

    #[test]
    fn each_step_says_what_happened() {
        let secs = Duration::from_secs;
        let failed = |round, why, then| Step::Failed(Failure { round, why, then });
        let status = |status, code| Why::Status { status, code };
        for (step, text) in [
            (Step::Ignored, "ignored: not what the sign-in waits for"),
            (Step::Asked(Round::Challenge), "asked: challenge"),
            (Step::Answered(Round::Verify), "answered: verify"),
            (Step::SignInDue(secs(5)), "a sign-in in 5s"),
            (Step::SignedIn(secs(60)), "signed in, refreshed in 60s"),
            (Step::Kept(secs(60)), "session kept, refreshed in 60s"),
            (Step::Refreshed(secs(60)), "session refreshed, again in 60s"),
            (
                failed(
                    Round::Owners,
                    Why::NoAnswer(HttpFailure::TimedOut),
                    Then::SignIn(secs(5)),
                ),
                "failed: owners: no answer (TimedOut); a new sign-in in 5s",
            ),
            (
                failed(
                    Round::Verify,
                    status(403, Some("INVITE_CODE_REQUIRED")),
                    Then::Stopped,
                ),
                "failed: verify: refused with status 403 (INVITE_CODE_REQUIRED); stopped until \
                 the next opening",
            ),
            (
                failed(Round::Refresh, status(503, None), Then::Refresh),
                "failed: refresh: refused with status 503; the session stands, to be refreshed \
                 again",
            ),
            (
                failed(Round::Open, Why::Malformed("expiresAt"), Then::Stopped),
                "failed: delegated session: malformed answer: expiresAt; stopped until the next \
                 opening",
            ),
        ] {
            assert_eq!(step.to_string(), text);
        }
        for (why, text) in [
            (
                Why::NotOurKey,
                "the message to sign does not name our session key",
            ),
            (Why::ChallengeExpired, "the challenge has expired"),
            (
                Why::SessionExpired,
                "the session is already past its expiry",
            ),
            (
                Why::NoDelegation,
                "no active delegation from the configured owner",
            ),
            (Why::NotOurOwner, "the session acts for another owner"),
        ] {
            assert_eq!(why.to_string(), text);
        }
        let unsigned = Why::Unsigned(SignError::Backend("recovery id past 1"));
        assert!(unsigned.to_string().ends_with("recovery id past 1"));
    }
}
