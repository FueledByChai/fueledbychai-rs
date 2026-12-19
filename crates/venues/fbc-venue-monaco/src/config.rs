//! The configuration Monaco reads: where its REST API is, how long a request to it waits, where
//! its market-data WebSocket is, and how long the market-data codec waits for the snapshot a
//! resubscribe of its own asks for. Every key is required and none has a default, so no host is
//! written in the crate's source: Monaco's testnet and mainnet hosts are named in the fixture
//! READMEs (`fixtures/monaco/rest/README.md`, `fixtures/monaco/md/README.md`) and used as
//! configuration values in the tests.
//!
//! The two settings of an order, its leverage and margin mode, are read here too
//! ([`OrderSettings`]), for [`exec`](crate::exec) alone: the factory's schema lists neither while
//! it builds no order entry (decision 0180 item 7).

use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use fbc_core::{ConfigError, ConfigScope, FieldSpec, FieldUnit, VenueConfig};
use rust_decimal::Decimal;

use crate::discover::plain_decimal;

/// The REST origin: scheme, host and optional port, nothing more. HTTPS, or plain HTTP to a
/// loopback host for a test stub. Every route this crate calls is under `/api/v1` on it
/// (Monaco's REST API page, <https://docs.0xmonaco.com/api-reference.md>, and its testnet page,
/// <https://docs.0xmonaco.com/testnet.md>, whose REST base is the origin followed by `/api`).
/// Discovery is `GET /api/v1/market/pairs` on it.
pub const KEY_REST_URL: &str = "monaco.rest_url";
/// How long a request to the REST API waits for its answer, in whole milliseconds (`5000ms`;
/// zero refused).
pub const KEY_REST_TIMEOUT: &str = "monaco.rest_timeout";
/// The market-data WebSocket origin: scheme, host and optional port, nothing more. `wss://`, or
/// plain `ws://` to a loopback host for a test stub. The one market-data connection is `/ws` on
/// it (Monaco's WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>,
/// Endpoint, and its testnet page, <https://docs.0xmonaco.com/testnet.md>, Endpoints).
pub const KEY_WS_URL: &str = "monaco.ws_url";
/// How long the market-data codec waits, after it unsubscribes and subscribes a book, touch or
/// trades channel again on its own, for that channel's snapshot (or a `SNAPSHOT_UNAVAILABLE`
/// naming it) before it asks the runtime for a reconnect, in whole milliseconds (`2000ms`; zero
/// refused). The pages state no time within which a snapshot answers a subscribe, and the
/// runtime's rate limiter may drop the resubscribe itself, so the wait is the consumer's.
pub const KEY_RESUBSCRIBE_WAIT: &str = "monaco.resubscribe_wait";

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
    FieldSpec {
        key: KEY_WS_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "market-data WebSocket origin (wss://host[:port], or ws:// to a loopback host for a \
              test stub); the market-data connection is /ws on it",
    },
    FieldSpec {
        key: KEY_RESUBSCRIBE_WAIT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long, in whole milliseconds (e.g. 2000ms; zero refused), the market-data codec \
              waits for the snapshot a resubscribe of its own asks for before it asks for a \
              reconnect",
    },
];

/// The leverage every order that may open a position states, a decimal from 1 to 100 in plain
/// digits (`10`, `2.5`). Monaco requires it on a perpetual's order that is not reduce-only and
/// refuses, never caps, one above the order's risk tier (Monaco's order fields page,
/// <https://docs.0xmonaco.com/reference/details/order-fields.md>, Perps fields).
///
/// The two bounds are ours, against a mistyped value: no page states any for the field. 1 is the
/// `minLeverage` its OpenAPI document shows for a pair, and 100 the highest "Max leverage" its
/// markets page lists (<https://docs.0xmonaco.com/markets.md>, read 2026-12-17). A pair's own
/// highest is Monaco's to refuse.
pub const KEY_LEVERAGE: &str = "monaco.leverage";
/// The margin mode every order states: `isolated` or `cross`. Monaco takes one mode a market for
/// each margin account (the same page).
pub const KEY_MARGIN_MODE: &str = "monaco.margin_mode";

/// The schema entries of the two order settings, for order entry to list (FBC-rpu3); the factory
/// does not list them while nothing it builds reads them.
pub const ORDER_FIELDS: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_LEVERAGE,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "the leverage of every order that may open a position: a decimal from 1 to 100 in \
              plain digits (e.g. 10)",
    },
    FieldSpec {
        key: KEY_MARGIN_MODE,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "the margin mode of every order: isolated or cross",
    },
];

/// The order settings and the REST timeout, read and checked.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct OrderSettings {
    /// With no zeros after its last digit.
    pub leverage: Decimal,
    /// As Monaco writes it.
    pub margin_mode: &'static str,
    /// How long a request waits.
    pub rest_timeout: Duration,
}

impl OrderSettings {
    /// Every key, each checked.
    pub fn read(cfg: &VenueConfig) -> Result<OrderSettings, ConfigError> {
        let leverage = cfg
            .get(KEY_LEVERAGE)
            .ok_or(ConfigError::Missing(KEY_LEVERAGE))?;
        let leverage = plain_decimal(leverage)
            .filter(|l| (Decimal::ONE..=Decimal::ONE_HUNDRED).contains(l))
            .ok_or(ConfigError::Invalid {
                key: KEY_LEVERAGE,
                reason: "not a decimal from 1 to 100 in plain digits",
            })?;
        let margin_mode = match cfg.get(KEY_MARGIN_MODE) {
            Some("isolated") => "ISOLATED",
            Some("cross") => "CROSS",
            Some(_) => {
                return Err(ConfigError::Invalid {
                    key: KEY_MARGIN_MODE,
                    reason: "neither isolated nor cross",
                });
            }
            None => return Err(ConfigError::Missing(KEY_MARGIN_MODE)),
        };
        Ok(OrderSettings {
            leverage: leverage.normalize(),
            margin_mode,
            rest_timeout: millis(cfg, KEY_REST_TIMEOUT)?,
        })
    }
}

/// A configuration read and checked.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Settings {
    /// The REST origin, without a trailing slash.
    pub rest_origin: String,
    /// How long a REST request waits.
    pub rest_timeout: Duration,
    /// The market-data WebSocket origin, without a trailing slash.
    pub ws_origin: String,
    /// How long the market-data codec waits for a resubscribe's snapshot.
    pub resubscribe_wait: Duration,
}

impl Settings {
    /// Every key, each checked.
    pub fn read(cfg: &VenueConfig) -> Result<Settings, ConfigError> {
        Ok(Settings {
            rest_origin: rest_origin(cfg)?.to_owned(),
            rest_timeout: millis(cfg, KEY_REST_TIMEOUT)?,
            ws_origin: origin(cfg, KEY_WS_URL, ("wss://", "ws://"), NOT_A_WS_ORIGIN)?.to_owned(),
            resubscribe_wait: millis(cfg, KEY_RESUBSCRIBE_WAIT)?,
        })
    }
}

/// The REST origin, without a trailing slash.
pub(crate) fn rest_origin(cfg: &VenueConfig) -> Result<&str, ConfigError> {
    origin(cfg, KEY_REST_URL, ("https://", "http://"), NOT_AN_ORIGIN)
}

/// Why a REST origin is refused.
const NOT_AN_ORIGIN: &str = "not an https:// origin, or an http:// origin on a loopback host";
/// Why a WebSocket origin is refused.
const NOT_A_WS_ORIGIN: &str = "not a wss:// origin, or a ws:// origin on a loopback host";

/// The origin `key` names, without a trailing slash: the secure scheme of `schemes`, or the plain
/// one to a loopback host, then `host[:port]` and nothing more. Refused for `reason` otherwise.
fn origin<'a>(
    cfg: &'a VenueConfig,
    key: &'static str,
    (secure, plain): (&str, &str),
    reason: &'static str,
) -> Result<&'a str, ConfigError> {
    let raw = cfg.get(key).ok_or(ConfigError::Missing(key))?;
    let bad = ConfigError::Invalid { key, reason };
    let origin = raw.strip_suffix('/').unwrap_or(raw);
    let (authority, is_plain) = match origin.strip_prefix(secure) {
        Some(authority) => (authority, false),
        None => (origin.strip_prefix(plain).ok_or(bad)?, true),
    };
    let host = host_of(authority).ok_or(bad)?;
    if is_plain && !is_loopback(host) {
        return Err(bad);
    }
    Ok(origin)
}

/// The duration `key` names: a positive whole number of milliseconds written `<n>ms`.
pub(crate) fn millis(cfg: &VenueConfig, key: &'static str) -> Result<Duration, ConfigError> {
    let raw = cfg.get(key).ok_or(ConfigError::Missing(key))?;
    raw.strip_suffix("ms")
        .filter(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|digits| digits.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
        .ok_or(ConfigError::Invalid {
            key,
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
