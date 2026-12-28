//! The configuration GRVT reads: where its market-data API and WebSocket are, how long a request
//! waits, and how long a stream asked for has to send its snapshot. Each is required and none has a
//! default, so no host is written in the crate's source: GRVT's hosts are named in the fixture
//! READMEs (`fixtures/grvt/rest/README.md`, `fixtures/grvt/md/README.md`).
//!
//! Order entry is off unless [`KEY_EXEC_MODE`] turns it on. Then its own keys are required too:
//! [`KEY_TRADE_WS_URL`], [`auth::FIELDS`](crate::auth::FIELDS) and
//! [`exec::FIELDS`](crate::exec::FIELDS).

use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use fbc_core::{ConfigError, ConfigScope, FieldSpec, FieldUnit, VenueConfig};

/// The market-data REST origin: scheme, host and optional port, nothing more. HTTPS, or plain
/// HTTP to a loopback host for a test stub. GRVT serves market data, trading and the login each
/// on a host of its own (<https://api-docs.grvt.io/market_data_api/>, Try it out;
/// <https://api-docs.grvt.io/>), so this names market data's alone. Discovery is
/// `POST /full/v1/all_instruments` on it.
pub const KEY_DATA_REST_URL: &str = "grvt.data_rest_url";
/// How long a request to the REST API waits for its answer, in whole milliseconds (`5000ms`;
/// zero refused).
pub const KEY_REST_TIMEOUT: &str = "grvt.rest_timeout";
/// The market-data WebSocket origin: scheme, host and optional port, nothing more. `wss://`, or
/// `ws://` to a loopback host for a test stub. The codec connects to `/ws/full` on it, the
/// endpoint whose frames carry full field names (<https://api-docs.grvt.io/>, Encoding).
pub const KEY_DATA_WS_URL: &str = "grvt.data_ws_url";
/// How long the codec waits, in whole milliseconds (`2000ms`; zero refused), for a stream it asked
/// for to send its snapshot, or for trades what its answer announces. Past it the codec asks for a
/// stream that was answered once more, and for one that was not, or was already asked for again, it
/// asks the runtime for a reconnect, once an epoch.
pub const KEY_RESUBSCRIBE_WAIT: &str = "grvt.resubscribe_wait";

/// How order entry is turned on: [`MODE_ORDERS`], or left out for market data alone.
pub const KEY_EXEC_MODE: &str = "grvt.exec.mode";
/// Orders are sent, and only to this machine: every origin must be a loopback host's. No order goes to
/// GRVT, production or testnet, until its own ticket opens it (decision 0194 item 9).
pub const MODE_ORDERS: &str = "orders";
/// The trading WebSocket origin: scheme, host and optional port, nothing more. GRVT trades on a host of
/// its own. The codec connects to `/ws/full` on it.
pub const KEY_TRADE_WS_URL: &str = "grvt.trade_ws_url";

const MARKET_DATA: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_DATA_REST_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "market-data REST origin (https://host[:port], or http:// to a loopback host for a \
              test stub); discovery is POST /full/v1/all_instruments on it",
    },
    FieldSpec {
        key: KEY_REST_TIMEOUT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long a REST request waits for its answer, in whole milliseconds (e.g. 5000ms; \
              zero refused)",
    },
    FieldSpec {
        key: KEY_DATA_WS_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "market-data WebSocket origin (wss://host[:port], or ws:// to a loopback host for a \
              test stub); the codec connects to /ws/full on it",
    },
    FieldSpec {
        key: KEY_RESUBSCRIBE_WAIT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long a market-data stream has to send its snapshot before the codec asks for it \
              again, and then for a reconnect, in whole milliseconds (e.g. 2000ms; zero refused)",
    },
];

const ORDER_ENTRY: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_EXEC_MODE,
        scope: ConfigScope::Account,
        unit: FieldUnit::Dimensionless,
        doc: "orders: order entry on, while every origin is a loopback host's; left out: market \
              data only, no other order-entry key read",
    },
    FieldSpec {
        key: KEY_TRADE_WS_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "trading WebSocket origin (ws:// or wss:// to a loopback host[:port]); the codec \
              connects to /ws/full on it",
    },
];

/// Every key: market data's, then order entry's, the login's and the order requests'.
pub(crate) const SCHEMA: &[FieldSpec] = &{
    const PARTS: [&[FieldSpec]; 4] = [
        MARKET_DATA,
        ORDER_ENTRY,
        crate::auth::FIELDS,
        crate::exec::FIELDS,
    ];
    const COUNT: usize = PARTS[0].len() + PARTS[1].len() + PARTS[2].len() + PARTS[3].len();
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

/// The trading WebSocket origin where `cfg` turns order entry on, without a trailing slash, and none
/// where it does not. Refused, naming the key, when any origin is not a loopback host's.
pub(crate) fn order_entry(cfg: &VenueConfig) -> Result<Option<&str>, ConfigError> {
    match cfg.get(KEY_EXEC_MODE) {
        None => return Ok(None),
        Some(MODE_ORDERS) => {}
        Some(_) => {
            return Err(ConfigError::Invalid {
                key: KEY_EXEC_MODE,
                reason: "not `orders`; leave it out for market data alone",
            });
        }
    }
    let local = |key, schemes| {
        let origin = origin(cfg, key, schemes)?;
        let host = origin.split_once("://").and_then(|(_, rest)| host_of(rest));
        if !host.is_some_and(is_loopback) {
            return Err(ConfigError::Invalid {
                key,
                reason: "order entry is on, and this is not a loopback host",
            });
        }
        Ok(origin)
    };
    local(KEY_DATA_REST_URL, &HTTP)?;
    local(KEY_DATA_WS_URL, &WS)?;
    local(crate::auth::EDGE_URL, &HTTP)?;
    local(KEY_TRADE_WS_URL, &WS).map(Some)
}

/// A configuration read and checked.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(crate) struct Settings {
    /// The market-data REST origin, without a trailing slash.
    pub data_rest_origin: String,
    /// How long a REST request waits.
    pub rest_timeout: Duration,
    /// The market-data WebSocket origin, without a trailing slash.
    pub data_ws_origin: String,
    /// How long a stream asked for has to send its snapshot.
    pub resubscribe_wait: Duration,
}

impl Settings {
    /// Every key, each checked.
    pub fn read(cfg: &VenueConfig) -> Result<Settings, ConfigError> {
        Ok(Settings {
            data_rest_origin: origin(cfg, KEY_DATA_REST_URL, &HTTP)?.to_owned(),
            rest_timeout: millis(cfg, KEY_REST_TIMEOUT)?,
            data_ws_origin: origin(cfg, KEY_DATA_WS_URL, &WS)?.to_owned(),
            resubscribe_wait: millis(cfg, KEY_RESUBSCRIBE_WAIT)?,
        })
    }
}

/// The schemes an origin may have, and why any other is refused.
pub(crate) struct Schemes {
    /// The one that runs over TLS.
    secure: &'static str,
    /// The one that does not, for a loopback host alone.
    plain: &'static str,
    refused: &'static str,
}

pub(crate) const HTTP: Schemes = Schemes {
    secure: "https://",
    plain: "http://",
    refused: "not an https:// origin, or an http:// origin on a loopback host",
};

const WS: Schemes = Schemes {
    secure: "wss://",
    plain: "ws://",
    refused: "not a wss:// origin, or a ws:// origin on a loopback host",
};

/// The origin `key` holds, without a trailing slash: the secure scheme, or the plain one to a
/// loopback host, then `host[:port]` and nothing more.
pub(crate) fn origin<'a>(
    cfg: &'a VenueConfig,
    key: &'static str,
    schemes: &Schemes,
) -> Result<&'a str, ConfigError> {
    let raw = cfg.get(key).ok_or(ConfigError::Missing(key))?;
    let bad = ConfigError::Invalid {
        key,
        reason: schemes.refused,
    };
    let origin = raw.strip_suffix('/').unwrap_or(raw);
    let (authority, plain) = match origin.strip_prefix(schemes.secure) {
        Some(authority) => (authority, false),
        None => (origin.strip_prefix(schemes.plain).ok_or(bad)?, true),
    };
    let host = host_of(authority).ok_or(bad)?;
    if plain && !is_loopback(host) {
        return Err(bad);
    }
    Ok(origin)
}

/// The duration `key` holds: a positive whole number of milliseconds written `<n>ms`.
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
