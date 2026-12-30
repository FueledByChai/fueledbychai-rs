//! GRVT credentials (decision 0009: a review path; the owner reviews every change here).
//!
//! [`Credentials::read`] takes the consumer's [`Secrets`] (decision 0043) and gives the two things
//! order entry needs of them: the login before each opening of the trading WebSocket ([`Login`],
//! decision 0195), and the signer of its orders, with the sub-account they are for.
//!
//! The sub-account id is no secret to GRVT, but it names an account, so it comes with the
//! credentials and not as a configuration field, whose value a `VenueConfig` prints: no error, log
//! line or `Debug` here shows it. Monaco's owner id is a field because its journal must show it
//! (decision 0184 item 5); nothing asks that of this one.
//!
//! What the factory refuses, order entry anywhere but on GRVT's production or a loopback host above all
//! (decision 0201 item 1), is not decided here: this module checks each value's form alone, and the
//! chain id is the caller's.
//!
//! The API key's `Secret` wipes itself. The bytes of the login's request, which hold a copy of it,
//! and of its answer are not wiped (decision 0195 item 5). Nothing here logs in with a wallet or
//! creates or changes a key.

use core::time::Duration;

use fbc_core::{
    ConfigError, ConfigScope, DecodeError, Effect, Effects, FieldSpec, FieldUnit, Header,
    HttpMethod, HttpPlan, HttpRequest, HttpResponse, HttpTag, LoginPlan, LoginRefusal, OpKind,
    PlanError, RateCharge, Secret, Secrets, TrafficClass, VenueConfig, WireSlice, WireUrl,
};
use serde_json::Value;

use crate::config::{HTTP, KEY_REST_TIMEOUT, millis, origin};
use crate::sign::{GrvtSigner, SubAccountId};
use crate::unread::note_others;

/// The configuration key of the origin that logs in: scheme, host and optional port, nothing more.
/// HTTPS, or plain HTTP to a loopback host for a test stub. GRVT logs in on a host of its own
/// (<https://api-docs.grvt.io/api_setup/>).
pub const EDGE_URL: &str = "grvt.edge_url";
/// The credential key of the API key a login posts.
pub const API_KEY: &str = "grvt.api_key";
/// The credential key of the secp256k1 key that signs orders, 64 hex digits with or without `0x`.
pub const SIGNING_KEY: &str = "grvt.signing_key";
/// The credential key of the sub-account orders are for, in digits.
pub const SUB_ACCOUNT_ID: &str = "grvt.sub_account_id";

/// The schema entries of order entry's own keys. The factory lists all of them, and reads them only
/// where `grvt.exec.mode` turns order entry on, so a consumer of market data alone states nothing new.
/// The login waits for its answer as long as every REST request does ([`KEY_REST_TIMEOUT`]).
pub const FIELDS: &[FieldSpec] = &[
    FieldSpec {
        key: EDGE_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "login origin (https://host[:port], or http:// to a loopback host for a test stub); \
              the login is POST /auth/api_key/login on it",
    },
    FieldSpec {
        key: API_KEY,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "credential: the API key, made with the trade permission alone, handed over in \
              Secrets; it is posted before each opening of the trading WebSocket",
    },
    FieldSpec {
        key: SIGNING_KEY,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "credential: the API key's secp256k1 private key (64 hex digits, with or without \
              0x), handed over in Secrets; it signs every order",
    },
    FieldSpec {
        key: SUB_ACCOUNT_ID,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "the trading sub-account's id, in digits, handed over in Secrets so that nothing \
              prints it; every order names it",
    },
];

/// The headers of the trading WebSocket's handshake whose values a login gives
/// (<https://api-docs.grvt.io/api_setup/>).
pub const LOGIN_HEADERS: [&str; 2] = [COOKIE, ACCOUNT_ID];
const COOKIE: &str = "Cookie";
const ACCOUNT_ID: &str = "X-Grvt-Account-Id";

/// The tag of the login's one request.
pub const LOGIN_TAG: HttpTag = HttpTag(0);

/// What an account's credentials give order entry. Its `Debug` shows nothing of any of them.
#[derive(Debug)]
pub struct Credentials {
    pub login: Login,
    pub signer: GrvtSigner,
    pub sub_account: SubAccountId,
}

impl Credentials {
    /// Reads `creds`, which are dropped, and so wiped, whatever comes of it. The signer signs for
    /// `chain_id`. A missing or malformed value is refused by its key's name, never the value.
    pub fn read(
        cfg: &VenueConfig,
        mut creds: Secrets,
        chain_id: u64,
    ) -> Result<Credentials, ConfigError> {
        let url = format!("{}/auth/api_key/login", origin(cfg, EDGE_URL, &HTTP)?);
        let timeout = millis(cfg, KEY_REST_TIMEOUT)?;
        let mut take = |key| creds.take(key).ok_or(ConfigError::Missing(key));

        let api_key = take(API_KEY)?;
        // The login's body holds it between quotes as it is.
        let plain = |b: u8| b.is_ascii_graphic() && b != b'"' && b != b'\\';
        if api_key.expose().is_empty() || !api_key.expose().bytes().all(plain) {
            return Err(ConfigError::Invalid {
                key: API_KEY,
                reason: "empty, or not visible ASCII without quotes or backslashes",
            });
        }
        let signer =
            GrvtSigner::from_hex(take(SIGNING_KEY)?.expose(), chain_id).map_err(|err| {
                ConfigError::Invalid {
                    key: SIGNING_KEY,
                    reason: err.reason(),
                }
            })?;
        let sub_account =
            SubAccountId::parse(take(SUB_ACCOUNT_ID)?.expose()).ok_or(ConfigError::Invalid {
                key: SUB_ACCOUNT_ID,
                reason: "not a 64-bit number above zero, in digits alone",
            })?;
        Ok(Credentials {
            login: Login {
                url,
                timeout,
                api_key,
            },
            signer,
            sub_account,
        })
    }
}

/// The login the runtime runs before each opening of the trading WebSocket (decision 0195).
#[derive(Debug)]
pub struct Login {
    url: String,
    timeout: Duration,
    api_key: Secret,
}

impl Login {
    /// One `POST` of the API key, whose answer gives a value for each of [`LOGIN_HEADERS`], or
    /// the class of the refusal. The key is redacted in the body. The `rm=true` cookie, which
    /// GRVT's page sends with a login, is the same for everyone and is not.
    pub fn plan(&self) -> Result<LoginPlan, PlanError> {
        let key = self.api_key.expose();
        let open = "{\"api_key\":\"";
        let body = [open, key, "\"}"].concat().into_bytes();
        // A body this small is addressed by a u32.
        let span = open.len() as u32..(open.len() + key.len()) as u32;
        let header = |name, value: &str| Header {
            name,
            value: value.to_owned(),
            redact: false,
        };
        let mut requests = Effects::new();
        requests.push(Effect::Http {
            tag: LOGIN_TAG,
            req: HttpRequest {
                method: HttpMethod::Post,
                url: WireUrl::plain(self.url.as_str()),
                headers: vec![
                    header("Content-Type", "application/json"),
                    header(COOKIE, "rm=true;"),
                ],
                body: WireSlice::redacted(body, vec![span]).expect("the key is not empty"),
            },
            rpc: None,
            timeout: self.timeout,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Rest, None),
        });
        HttpPlan::new(requests, |answers, _| read_answer(&answers[0]))
    }
}

/// One value for each header, by its name.
type Values = Vec<(&'static str, Secret)>;

/// The `error` of the 403 with which GRVT refuses a login for where it came from, as decision 0201
/// (item 6) has it. No page of GRVT's gives it.
const LOCATION_REFUSED: &str = "Access from this location is not allowed.";

/// The members GRVT's page gives a login's answer.
const DOCUMENTED: [&str; 4] = [
    "status",
    "location",
    "funding_account_address",
    "sub_account_id",
];

/// Reads a login's answer. The status says whether it was refused by region (451) or for the
/// credential (401, 403), but a 403 whose body gives exactly [`LOCATION_REFUSED`] is by region too
/// (decision 0201 item 6); one with another error, or none, is for the credential. A 200 whose body
/// states another status than `success` is refused too, and one that lacks something, or holds it
/// malformed, is an error and no login. No text of an answer is kept or shown. The body also names
/// the account's address and sub-account: nothing reads them.
fn read_answer(answer: &HttpResponse<'_>) -> Result<Result<Values, LoginRefusal>, PlanError> {
    match answer.status {
        200 => {}
        451 => return Ok(Err(LoginRefusal::Region)),
        401 => return Ok(Err(LoginRefusal::Credential)),
        403 => return Ok(Err(forbidden(answer.body))),
        _ => return Ok(Err(LoginRefusal::Other)),
    }
    let malformed = |what| PlanError::Decode(DecodeError::Malformed(what));
    let Ok(Value::Object(body)) = serde_json::from_slice(answer.body) else {
        return Err(malformed("login answer"));
    };
    note_others("the login's answer", &body, &DOCUMENTED);
    let status = body.get("status").ok_or(PlanError::Missing("status"))?;
    if status.as_str().ok_or(malformed("status"))? != "success" {
        return Ok(Err(LoginRefusal::Other));
    }

    // Every value of the header `name`, whatever the case of its name.
    let values = |name: &'static str| {
        let named = move |header: &&(&str, &str)| header.0.eq_ignore_ascii_case(name);
        answer.headers.iter().filter(named).map(|header| header.1)
    };
    // A cookie's name and value are what stands before its attributes.
    let gravity = values("Set-Cookie").filter_map(|cookie| {
        let pair = cookie.split(';').next()?;
        pair.trim().strip_prefix("gravity=")
    });
    let cookie = only(gravity, "gravity cookie")?;
    let account = only(values(ACCOUNT_ID), ACCOUNT_ID)?;
    // Each copied in one allocation, which its `Secret` wipes.
    Ok(Ok(vec![
        (COOKIE, Secret::new(["gravity=", cookie].concat())),
        (ACCOUNT_ID, Secret::new(account.to_owned())),
    ]))
}

/// What a 403 with this body refuses: the caller's location when its `error` is exactly
/// [`LOCATION_REFUSED`], and otherwise, whatever the body holds, the credential.
fn forbidden(body: &[u8]) -> LoginRefusal {
    let Ok(Value::Object(body)) = serde_json::from_slice(body) else {
        return LoginRefusal::Credential;
    };
    let [status, location, address, sub_account] = DOCUMENTED;
    let known = ["error", status, location, address, sub_account];
    note_others("a refused login's answer", &body, &known);
    match body.get("error").and_then(Value::as_str) {
        Some(LOCATION_REFUSED) => LoginRefusal::Region,
        _ => LoginRefusal::Credential,
    }
}

/// The one value of `found`. More than one is malformed, since nothing says which GRVT means, and
/// so is one that is empty or holds a space, a control character or anything not ASCII.
fn only<'a>(
    mut found: impl Iterator<Item = &'a str>,
    what: &'static str,
) -> Result<&'a str, PlanError> {
    let value = found.next().ok_or(PlanError::Missing(what))?;
    let whole = !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic());
    if !whole || found.next().is_some() {
        return Err(PlanError::Decode(DecodeError::Malformed(what)));
    }
    Ok(value)
}
