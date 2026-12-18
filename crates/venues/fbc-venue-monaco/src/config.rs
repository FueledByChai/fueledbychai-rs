//! The configuration Monaco reads so far: where its REST API is and how long a request to it
//! waits. Every key is required and none has a default, so no host is written in the crate's
//! source: Monaco's testnet and mainnet hosts are named in the fixture README
//! (`fixtures/monaco/rest/README.md`) and used as configuration values in the tests.

use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use fbc_core::{ConfigError, ConfigScope, FieldSpec, FieldUnit, VenueConfig};

/// The REST origin: scheme, host and optional port, nothing more. HTTPS, or plain HTTP to a
/// loopback host for a test stub. Every route this crate calls is under `/api/v1` on it
/// (Monaco's REST API page, <https://docs.0xmonaco.com/api-reference.md>, and its testnet page,
/// <https://docs.0xmonaco.com/testnet.md>, whose REST base is the origin followed by `/api`).
/// Discovery is `GET /api/v1/market/pairs` on it.
pub const KEY_REST_URL: &str = "monaco.rest_url";
/// How long a request to the REST API waits for its answer, in whole milliseconds (`5000ms`;
/// zero refused).
pub const KEY_REST_TIMEOUT: &str = "monaco.rest_timeout";

pub(crate) const SCHEMA: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_REST_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "REST origin (https://host[:port], or http:// to a loopback host for a test stub); \
              discovery is GET /api/v1/market/pairs on it",
    },
    FieldSpec {
        key: KEY_REST_TIMEOUT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long a REST request waits for its answer, in whole milliseconds (e.g. 5000ms; \
              zero refused)",
    },
];

/// A configuration read and checked.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Settings {
    /// The REST origin, without a trailing slash.
    pub rest_origin: String,
    /// How long a REST request waits.
    pub rest_timeout: Duration,
}

impl Settings {
    /// Every key, each checked.
    pub fn read(cfg: &VenueConfig) -> Result<Settings, ConfigError> {
        Ok(Settings {
            rest_origin: rest_origin(cfg)?.to_owned(),
            rest_timeout: rest_timeout(cfg)?,
        })
    }
}

/// Why an origin is refused.
const NOT_AN_ORIGIN: &str = "not an https:// origin, or an http:// origin on a loopback host";

/// The REST origin without a trailing slash: `https://`, or `http://` to a loopback host, then
/// `host[:port]` and nothing more.
fn rest_origin(cfg: &VenueConfig) -> Result<&str, ConfigError> {
    let raw = cfg
        .get(KEY_REST_URL)
        .ok_or(ConfigError::Missing(KEY_REST_URL))?;
    let bad = ConfigError::Invalid {
        key: KEY_REST_URL,
        reason: NOT_AN_ORIGIN,
    };
    let origin = raw.strip_suffix('/').unwrap_or(raw);
    let (authority, plain) = match origin.strip_prefix("https://") {
        Some(authority) => (authority, false),
        None => (origin.strip_prefix("http://").ok_or(bad)?, true),
    };
    let host = host_of(authority).ok_or(bad)?;
    if plain && !is_loopback(host) {
        return Err(bad);
    }
    Ok(origin)
}

/// How long a REST request waits: a positive whole number of milliseconds written `<n>ms`.
fn rest_timeout(cfg: &VenueConfig) -> Result<Duration, ConfigError> {
    let raw = cfg
        .get(KEY_REST_TIMEOUT)
        .ok_or(ConfigError::Missing(KEY_REST_TIMEOUT))?;
    raw.strip_suffix("ms")
        .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|digits| digits.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
        .ok_or(ConfigError::Invalid {
            key: KEY_REST_TIMEOUT,
            reason: "not a positive whole number of milliseconds (<n>ms)",
        })
}

/// The host of `authority` when it is `host[:port]` and nothing more: a DNS name of letters,
/// digits and hyphens between dots, a dotted IPv4 address, or a bracketed IPv6 address, and a
/// port from 1 to 65535. No user information, path, query or fragment: the request path is
/// appended to the origin.
fn host_of(authority: &str) -> Option<&str> {
    let (host, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let (host, after) = rest.split_once(']')?;
            host.parse::<Ipv6Addr>().ok()?;
            let port = match after {
                "" => None,
                _ => Some(after.strip_prefix(':')?),
            };
            (host, port)
        }
        None => {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            let label = |l: &str| {
                !l.is_empty() && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            };
            let valid = if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
                host.parse::<Ipv4Addr>().is_ok()
            } else {
                host.split('.').all(label)
            };
            if !valid {
                return None;
            }
            (host, port)
        }
    };
    let port_ok = port.is_none_or(|p| {
        !p.is_empty()
            && p.bytes().all(|b| b.is_ascii_digit())
            && p.parse::<u16>().is_ok_and(|n| n > 0)
    });
    port_ok.then_some(host)
}

/// Whether `host` (unbracketed) names this machine: `localhost` or a loopback address.
fn is_loopback(host: &str) -> bool {
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}
