//! The configuration Monaco reads: where its REST API is, how long a request to it waits, where
//! its WebSocket is, and how long the market-data codec waits for the snapshot a resubscribe of
//! its own asks for. Each of these is required and none has a default. The only hosts written in
//! the crate's source are Monaco's own, for the guard below.
//!
//! Order entry is off unless [`KEY_EXEC_MODE`] turns it on. Then an order's settings are required
//! too ([`OrderSettings`]), and both origins must be those of the mode, or this machine
//! ([`order_entry`]).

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
/// The WebSocket origin: scheme, host and optional port, nothing more. `wss://`, or plain `ws://`
/// to a loopback host for a test stub. Every connection, market data's and order entry's, is to
/// `/ws` on it (Monaco's WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>,
/// Endpoint, and its testnet page, <https://docs.0xmonaco.com/testnet.md>, Endpoints).
pub const KEY_WS_URL: &str = "monaco.ws_url";
/// How long the market-data codec waits, after it unsubscribes and subscribes a book, touch or
/// trades channel again on its own, for that channel's snapshot (or a `SNAPSHOT_UNAVAILABLE`
/// naming it) before it asks the runtime for a reconnect, in whole milliseconds (`2000ms`; zero
/// refused). The pages state no time within which a snapshot answers a subscribe, and the
/// runtime's rate limiter may drop the resubscribe itself, so the wait is the consumer's.
pub const KEY_RESUBSCRIBE_WAIT: &str = "monaco.resubscribe_wait";

/// Every key but the sign-in's and an order's.
const MARKET_DATA: &[FieldSpec] = &[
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
        doc: "WebSocket origin (wss://host[:port], or ws:// to a loopback host for a test stub); \
              every connection, market data's and order entry's, is to /ws on it",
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

/// Turns order entry on: [`MODE_ORDERS`] or [`MODE_PRODUCTION_PROBE`], and no other value. Without it
/// the adapter is market data alone and reads no other key of order entry.
pub const KEY_EXEC_MODE: &str = "monaco.exec.mode";
/// Orders are sent, on Monaco's testnet or a loopback host alone.
pub const MODE_ORDERS: &str = "orders";
/// Orders are sent on Monaco's production, or on loopback hosts, for the owner's own first run there
/// (decision 0193): a place above the pair's smallest order is refused unsent.
pub const MODE_PRODUCTION_PROBE: &str = "production_probe";
/// How long the codec waits before it reads again what a read did not settle, in whole
/// milliseconds (`2000ms`; zero refused). Monaco's reads lag what it has done, by a time no page
/// bounds.
pub const KEY_RECHECK_WAIT: &str = "monaco.recheck_wait";

/// The schema entries of order entry, beside the sign-in's
/// ([`auth::FIELDS`](crate::auth::FIELDS)).
pub const ORDER_FIELDS: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_EXEC_MODE,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "orders: order entry on, on Monaco's testnet or a loopback host alone; \
              production_probe: on its production, or loopback hosts, each place at most the \
              pair's smallest order; left out: market data only, no other order-entry key read",
    },
    FieldSpec {
        key: KEY_RECHECK_WAIT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long, in whole milliseconds (e.g. 2000ms; zero refused), order entry waits \
              before it reads again what a read did not settle",
    },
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

/// Every key: market data's, the sign-in's and an order's.
pub(crate) const SCHEMA: &[FieldSpec] = &{
    const PARTS: [&[FieldSpec]; 3] = [MARKET_DATA, crate::auth::FIELDS, ORDER_FIELDS];
    const COUNT: usize = PARTS[0].len() + PARTS[1].len() + PARTS[2].len();
    let mut all = [MARKET_DATA[0]; COUNT];
    let (mut part, mut at) = (0, 0);
    while part < PARTS.len() {
        let mut i = 0;
        while i < PARTS[part].len() {
            all[at] = PARTS[part][i];
            at += 1;
            i += 1;
        }
        part += 1;
    }
    all
};

/// The hosts of each mode, by key: Monaco's REST and WebSocket ones of its testnet and of its
/// production (<https://docs.0xmonaco.com/testnet.md>, Endpoints).
const TESTNET: [(&str, &str); 2] = [
    (KEY_REST_URL, "staging.apimonaco.xyz"),
    (KEY_WS_URL, "ws-staging.apimonaco.xyz"),
];
const PRODUCTION: [(&str, &str); 2] = [
    (KEY_REST_URL, "apimonaco.xyz"),
    (KEY_WS_URL, "ws.apimonaco.xyz"),
];

/// How `cfg` turns order entry on, if it does. Refused, naming the key, when it does so on an origin
/// that is neither its mode's nor this machine's. [`MODE_ORDERS`] names no production host: no order
/// goes there but the smallest, under [`MODE_PRODUCTION_PROBE`], until FBC-u93h's run has measured
/// what the capabilities assume (decision 0193). That mode takes both origins on this machine or
/// neither.
pub(crate) fn order_entry(cfg: &VenueConfig) -> Result<bool, ConfigError> {
    let (hosts, reason) = match cfg.get(KEY_EXEC_MODE) {
        None => return Ok(false),
        Some(MODE_ORDERS) => (
            TESTNET,
            "order entry is on, and this is neither Monaco's testnet nor a loopback host",
        ),
        Some(MODE_PRODUCTION_PROBE) => (
            PRODUCTION,
            "the mode is production_probe, and this is not Monaco's production, nor are both \
             origins loopback hosts",
        ),
        Some(_) => {
            return Err(ConfigError::Invalid {
                key: KEY_EXEC_MODE,
                reason: "neither `orders` nor `production_probe`; leave it out for market data \
                         alone",
            });
        }
    };
    let settings = Settings::read(cfg)?;
    let host = |origin: &str| {
        let (_, rest) = origin.split_once("://")?;
        host_of(rest).map(str::to_owned)
    };
    let ours = [&settings.rest_origin, &settings.ws_origin].map(|origin| host(origin));
    let local = |host: &Option<String>| host.as_deref().is_some_and(is_loopback);
    let mixed = local(&ours[0]) != local(&ours[1]) && hosts == PRODUCTION;
    for ((key, theirs), host) in hosts.into_iter().zip(&ours) {
        let named = host
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case(theirs));
        if !named && (mixed || !local(host)) {
            return Err(ConfigError::Invalid { key, reason });
        }
    }
    Ok(true)
}

/// The order settings and the REST timeout, read and checked.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct OrderSettings {
    /// With no zeros after its last digit.
    pub leverage: Decimal,
    /// As Monaco writes it.
    pub margin_mode: &'static str,
    /// How long a request waits.
    pub rest_timeout: Duration,
    /// No place is above the pair's smallest order ([`MODE_PRODUCTION_PROBE`]).
    pub smallest_only: bool,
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
            smallest_only: cfg.get(KEY_EXEC_MODE) == Some(MODE_PRODUCTION_PROBE),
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
    /// The WebSocket origin, without a trailing slash.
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
