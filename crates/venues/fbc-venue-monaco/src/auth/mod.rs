//! Monaco authentication (decision 0009: a review path; the owner reviews every change here):
//! everything in this crate that reads a credential, builds a request carrying one, or reads the
//! answer to one. Nothing uses it yet: the order-entry codec will (FBC-7pvr, FBC-rpu3).
//!
//! A Monaco session is an ed25519 public key that a sign-in registered. Its private half then
//! signs every request, so there is no token to keep. We trade as a delegated agent (decision
//! 0180 item 3): the agent's wallet signs in, then opens a second session that acts for the owner.
//! That takes four rounds, and extending the session one more
//! (<https://docs.0xmonaco.com/developers/accounts/wallets.md>,
//! <https://docs.0xmonaco.com/developers/delegated-agents.md>, and the OpenAPI document,
//! <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>):
//!
//! | Round | Request | Signed by | Its answer gives |
//! | - | - | - | - |
//! | [`Challenge`](Round::Challenge) | `POST /api/v1/auth/challenge` | nothing | the message for the wallet |
//! | [`Verify`](Round::Verify) | `POST /api/v1/auth/verify` | the wallet, in the body | the agent's own session |
//! | [`Owners`](Round::Owners) | `GET /api/v1/delegated-agents/owners` | the agent's session | who delegated to the agent |
//! | [`Open`](Round::Open) | `POST /api/v1/delegated-agents/sessions` | the agent's session | the session acting for the owner |
//! | [`Refresh`](Round::Refresh) | `POST /api/v1/auth/refresh` | the session it extends | its new expiry |
//!
//! - [`SignInCycle`] makes them as effects and keeps the [`Session`] they give, refreshed before
//!   it expires. Both keys of a sign-in are derived from the seed (decision 0184).
//! - [`Session`] signs what the codec sends as the owner: a request ([`Session::request`]) and the
//!   WebSocket's `Authenticate` ([`Session::authenticate`]).
//! - [`SignInCycle::redact_inbound`] names what the journal must not keep of the answers (0028),
//!   and [`redact_handshake`] what it must not keep of the socket's answer to `Authenticate`.
//!
//! The credentials come from the consumer's [`Secrets`] (0043): the agent wallet's key
//! ([`AGENT_WALLET_KEY`]) and the session seed ([`SESSION_SEED`]). The configuration is the
//! owner's id, the client id and two waits, each required with no default, beside the REST
//! origin and timeout the rest of the crate reads. The factory's
//! [`config_schema`](fbc_core::VenueFactory::config_schema) does not list these six
//! ([`FIELDS`]), and neither the capabilities, discovery nor market data reads them: order entry
//! will list them when it is there to read them (FBC-rpu3).
//!
//! A wallet that Monaco has not admitted is refused with `INVITE_CODE_REQUIRED`. Redeeming a code
//! is the owner's step, done once in Monaco's app.

mod answer;
mod cycle;
mod request;
mod step;

use core::time::Duration;

use fbc_core::{ConfigError, ConfigScope, FieldSpec, FieldUnit, Secrets, VenueConfig};

use crate::config::{KEY_REST_TIMEOUT, millis, rest_origin};
use crate::md::canonical_uuid;
use crate::sign::{SessionSeed, WalletKey};

use request::Rest;

pub use answer::redact_handshake;
pub use cycle::{Session, SessionNumber, SignInCycle};
pub use step::{Failure, Round, Step, Then, Why};

/// The credential key of the agent wallet's private key: `0x` and 64 hex digits, as a wallet
/// exports it. It signs one message a sign-in, and nothing else here. Monaco writes most of that
/// message unchecked, so the wallet is to be used for nothing else (decision 0184 item 6).
pub const AGENT_WALLET_KEY: &str = "monaco.agent_wallet_key";
/// The credential key of the session seed: 32 random bytes as 64 hex digits, with no `0x`. Every
/// session key is derived from it (decision 0184), so it ranks with the wallet's key, and must
/// not be that key.
pub const SESSION_SEED: &str = "monaco.session_seed";
/// The configuration key of the owner's Monaco id, a lowercase UUID: the account that delegated to
/// the agent, which the session acts for.
pub const OWNER_ID: &str = "monaco.owner_id";
/// The configuration key of the application's client id, which Monaco issues per network and which
/// is public.
pub const CLIENT_ID: &str = "monaco.client_id";
/// The configuration key of how long before a session's expiry it is refreshed, in whole
/// milliseconds (`600000ms`). It must be longer than [`KEY_REST_TIMEOUT`] and [`SIGN_IN_WAIT`]
/// together: a refresh asked for that long before the expiry and never answered then leaves time
/// for a second try.
pub const REFRESH_LEAD: &str = "monaco.session_refresh_lead";
/// The configuration key of how long to wait before a failed sign-in or refresh is tried again, in
/// whole milliseconds (`5000ms`).
pub const SIGN_IN_WAIT: &str = "monaco.sign_in_wait";

/// The schema entries of the two credentials and the four settings, for order entry to list
/// (FBC-rpu3); the factory does not list them while nothing reads them.
pub const FIELDS: &[FieldSpec] = &[
    FieldSpec {
        key: AGENT_WALLET_KEY,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "credential: the agent wallet's private key (0x and 64 hex digits), handed over in \
              Secrets",
    },
    FieldSpec {
        key: SESSION_SEED,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "credential: the secret every session key is derived from (32 random bytes as 64 hex \
              digits, not zeros and never the wallet's key), handed over in Secrets",
    },
    FieldSpec {
        key: OWNER_ID,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "the owner's Monaco id (a lowercase UUID): the account that delegated to the agent",
    },
    FieldSpec {
        key: CLIENT_ID,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "the application's client id, which Monaco issues for each network",
    },
    FieldSpec {
        key: REFRESH_LEAD,
        scope: ConfigScope::Account,
        unit: FieldUnit::Duration,
        doc: "how long before its expiry a session is refreshed, in whole milliseconds (e.g. \
              600000ms); longer than monaco.rest_timeout and monaco.sign_in_wait together, or \
              refused",
    },
    FieldSpec {
        key: SIGN_IN_WAIT,
        scope: ConfigScope::Account,
        unit: FieldUnit::Duration,
        doc: "how long to wait before a failed sign-in or refresh is tried again, in whole \
              milliseconds (e.g. 5000ms; zero refused)",
    },
];

/// What a sign-in is made with, read and checked.
struct Settings {
    wallet: WalletKey,
    seed: SessionSeed,
    /// The owner's id, a lowercase UUID.
    owner: String,
    /// The client id, which a JSON string carries as it is.
    client: String,
    rest: Rest,
    lead: Duration,
    wait: Duration,
}

impl Settings {
    /// Every setting of `cfg` and both credentials of `creds`, which are moved out of it. The rest
    /// of `creds`, and each credential's text once it is read, are dropped here, and so zeroed.
    /// Refused naming a missing or invalid key, never a value.
    fn read(cfg: &VenueConfig, mut creds: Secrets) -> Result<Settings, ConfigError> {
        let invalid = |key, reason| ConfigError::Invalid { key, reason };
        let get = |key| cfg.get(key).ok_or(ConfigError::Missing(key));
        let rest = Rest {
            origin: rest_origin(cfg)?.to_owned(),
            timeout: millis(cfg, KEY_REST_TIMEOUT)?,
        };
        let owner = get(OWNER_ID)?;
        if canonical_uuid(owner).as_deref() != Some(owner) {
            return Err(invalid(OWNER_ID, "not a lowercase UUID"));
        }
        let client = get(CLIENT_ID)?;
        let plain = |b: u8| b.is_ascii_graphic() && b != b'"' && b != b'\\';
        if client.is_empty() || !client.bytes().all(plain) {
            let reason = "not one or more visible ASCII characters, without a quote or a backslash";
            return Err(invalid(CLIENT_ID, reason));
        }
        let (lead, wait) = (millis(cfg, REFRESH_LEAD)?, millis(cfg, SIGN_IN_WAIT)?);
        if lead <= rest.timeout.saturating_add(wait) {
            let reason = "not longer than monaco.rest_timeout and monaco.sign_in_wait together";
            return Err(invalid(REFRESH_LEAD, reason));
        }

        let mut take = |key| creds.take(key).ok_or(ConfigError::Missing(key));
        let wallet = WalletKey::from_hex(take(AGENT_WALLET_KEY)?.expose())
            .map_err(|err| invalid(AGENT_WALLET_KEY, err.reason()))?;
        let seed = SessionSeed::from_hex(take(SESSION_SEED)?.expose())
            .map_err(|err| invalid(SESSION_SEED, err.reason()))?;
        if wallet.is_seed(&seed) {
            let reason = "the agent wallet's key, where a secret of its own is needed";
            return Err(invalid(SESSION_SEED, reason));
        }
        Ok(Settings {
            wallet,
            seed,
            owner: owner.to_owned(),
            client: client.to_owned(),
            rest,
            lead,
            wait,
        })
    }
}
