//! QFEX's probe modes (decision 0132 item 6, FBC-mfey; decision 0143 item 2, FBC-3prm): the
//! two configurations under which this adapter declares order entry, each for the owner-assisted
//! probe alone (0132 item 7), and the guard that keeps each on the environment it names.
//!
//! - **The modes.** [`KEY_EXEC_MODE`] is absent, [`PREPROD_PROBE`] or [`PRODUCTION_PROBE`]; any
//!   other value is a configuration error. Absent, the factory declares `exec: None` and builds
//!   no order-entry codec, as before these modes existed. Readiness stays `Record` in every mode.
//!   Each mode names its [`Environment`]; it is not the admission of QFEX order entry on
//!   production (decision 0143 item 5). Under [`PRODUCTION_PROBE`], whose environment is
//!   [`Environment::Production`] on loopback origins too, the codec refuses every place, batch
//!   place and amend unsent (decision 0145), unless [`KEY_PRODUCTION_PLACES`] is
//!   [`PROBE_PLACE_STAGES`]: then it encodes a single place only as a post-only GTC or a limit
//!   IOC at exactly the instrument's `min_size`, for the probe's place stages (decision 0148
//!   item 4). That key under [`PREPROD_PROBE`] or with no mode is a configuration error naming
//!   the key, never its value.
//! - **The guard.** Under a mode, every QFEX origin the configuration names is required and must
//!   pass it: either each is exactly its origin in the mode's environment, a trailing `/` ignored
//!   ([`Environment::origins`]: [`PREPROD_TRADE`], [`PREPROD_REST`] and [`PREPROD_MDS`], or
//!   [`PRODUCTION_TRADE`], [`PRODUCTION_REST`] and [`PRODUCTION_MDS`]), or each is a loopback
//!   address (`127.0.0.0/8` or `[::1]`, never a host name) for a test stub. A mix of the two,
//!   any host of the other environment's domain (`qfex.com` under [`PREPROD_PROBE`], `qfex.io`
//!   under [`PRODUCTION_PROBE`]) and any other origin are refused before anything is planned. An
//!   origin QFEX supplies outside these lists needs a reviewed change, not a setting.
//! - **Its settings**, each required with no default under either mode: [`KEY_PAGE_SIZE`] (1 to
//!   1000, item 5's `get_user_orders` page), [`KEY_RESYNC_TIMEOUT`] (item 5's own resync
//!   deadline) and [`KEY_RPC_TIMEOUT`] (each request's deadline, after which a place ends
//!   `Unknown`), the last refused unless longer than QFEX's 500 ms speed bump ([`SPEED_BUMP`]),
//!   since a limit GTC or IOC place may get no `ACK` until its hold ends. The place stages
//!   measured each such place's `ACK` 613 ms to 624 ms after its write, and each post-only's 109
//!   ms to 161 ms (`fixtures/qfex/exec-recorded/places-production/evidence.json`, FBC-jdj7), so
//!   a deadline the floor admits below about 625 ms ends such places `Unknown` before their
//!   `ACK`: never unsafe, since an `Unknown` place is never resent and counts as resting, but
//!   none of them is settled. The floor is decision 0132 item 6's, kept by FBC-jdj7.
//! - **The probe's own connections** ([`connections`]): every connection and request the probe
//!   makes outside an order-entry session takes its origin from here, after the guard and
//!   decision 0122 item 1's account check (item 7).
//! - **No probe mode** ([`unprobed`], FBC-aecm): the order-entry codec without the probe's
//!   fences reads the same settings by the same rules ([`settings`]) and decision 0122 item 1's
//!   account, and admits a loopback trade and REST origin alone. The factory still declares
//!   `exec: None` and builds no codec for such a configuration, so it never builds that one,
//!   which this crate's tests build, until a record admits QFEX order entry and names the origins
//!   it may reach (FBC-cnyh).
//!
//! The factory sees no proxy setting, so the guard checks origins only. A probe that builds its
//! connector refuses to start when the origins are loopback and the proxy is not direct
//! ([`Origins::Loopback`]); nothing in fbc-runtime names QFEX.
//!
//! The pre-production origins are the
//! [builder wallet registration page](https://docs.qfex.com/api-reference/builder-wallet-registration)'s
//! REST API and Trade WebSocket, and QFEX's [CLI README](https://github.com/QFEX-org/cli)'s
//! market-data socket for the same environment. The production origins are the REST
//! reference's one server, the [trade AsyncAPI](https://docs.qfex.com/websocket/trade.yaml)'s
//! production server, and the market-data socket this adapter's public captures were read from
//! (`fixtures/qfex/README.md`), as decision 0143 cites them.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use fbc_core::{AccountKey, ConfigError, ConfigScope, FieldSpec, FieldUnit, VenueConfig, WireUrl};

use crate::{KEY_MDS_URL, KEY_REST_URL, auth, valid_host_port};

/// What the order-entry side of this configuration may do: absent, [`PREPROD_PROBE`] or
/// [`PRODUCTION_PROBE`].
pub const KEY_EXEC_MODE: &str = "qfex.exec.mode";
/// The pre-production probe mode (decision 0132 item 6).
pub const PREPROD_PROBE: &str = "preprod_probe";
/// The production probe mode (decision 0143 item 2): the probe's stage one on production.
pub const PRODUCTION_PROBE: &str = "production_probe";
/// The page size of item 5's `get_user_orders` reads: 1 to 1000, QFEX's default and largest
/// documented page being 1000 ([get_user_orders](https://docs.qfex.com/websocket/channels/trade/get_user_orders)).
pub const KEY_PAGE_SIZE: &str = "qfex.exec.page_size";
/// Item 5's resync deadline, after which the codec asks to reconnect.
pub const KEY_RESYNC_TIMEOUT: &str = "qfex.exec.resync_timeout";
/// Each request's deadline, after which it ends `Unknown`: longer than [`SPEED_BUMP`]. A limit GTC
/// or IOC place's `ACK` came 613 ms to 624 ms after its write in the place stages (FBC-jdj7):
/// a shorter deadline ends such a place `Unknown` before its `ACK` (the module documentation).
pub const KEY_RPC_TIMEOUT: &str = "qfex.exec.rpc_timeout";
/// Under [`PRODUCTION_PROBE`] alone, optional: absent, or [`PROBE_PLACE_STAGES`] (decision 0148
/// item 4).
pub const KEY_PRODUCTION_PLACES: &str = "qfex.exec.production_places";
/// The one value of [`KEY_PRODUCTION_PLACES`]: the codec encodes a single place only as a
/// post-only GTC or a limit IOC at exactly the instrument's `min_size` (decision 0148 item 4).
pub const PROBE_PLACE_STAGES: &str = "probe_place_stages";

/// The pre-production Trade WebSocket.
pub const PREPROD_TRADE: &str = "wss://trade.qfex.io";
/// The pre-production REST origin: reference data and every private REST read.
pub const PREPROD_REST: &str = "https://api.qfex.io";
/// The pre-production market-data socket.
pub const PREPROD_MDS: &str = "wss://mds.qfex.io";

/// The production Trade WebSocket: the trade AsyncAPI's production server.
pub const PRODUCTION_TRADE: &str = "wss://trade.qfex.com";
/// The production REST origin: the REST reference's one server.
pub const PRODUCTION_REST: &str = "https://api.qfex.com";
/// The production market-data socket, which this adapter's public captures were read from.
pub const PRODUCTION_MDS: &str = "wss://mds.qfex.com";

/// The hold every order but an ALO waits in ([architecture](https://docs.qfex.com/qfex/architecture)).
pub const SPEED_BUMP: Duration = Duration::from_millis(500);

/// The largest page size QFEX documents.
const MAX_PAGE_SIZE: u16 = 1000;

/// The mode's schema entry.
pub const EXEC_MODE_FIELD: FieldSpec = FieldSpec {
    key: KEY_EXEC_MODE,
    scope: ConfigScope::Process,
    unit: FieldUnit::Dimensionless,
    doc: "absent (market data only, no order entry); preprod_probe: order entry against \
          QFEX's pre-production origins or a loopback stub only (decision 0132); or \
          production_probe: the same, with every place, batch place and amend refused \
          unsent (decision 0145) unless qfex.exec.production_places admits the place stages' \
          two shapes (decision 0148), against QFEX's production origins or a loopback stub \
          only, for the owner-assisted probe alone (decision 0143)",
};

/// The page size's schema entry.
pub const PAGE_SIZE_FIELD: FieldSpec = FieldSpec {
    key: KEY_PAGE_SIZE,
    scope: ConfigScope::Account,
    unit: FieldUnit::Dimensionless,
    doc: "required by either probe mode and by QfexExec::unprobed, the codec with no mode, \
          which the factory never builds; the factory reads it under a probe mode alone: the \
          get_user_orders page size, 1 to 1000",
};

/// The resync deadline's schema entry.
pub const RESYNC_TIMEOUT_FIELD: FieldSpec = FieldSpec {
    key: KEY_RESYNC_TIMEOUT,
    scope: ConfigScope::Account,
    unit: FieldUnit::Duration,
    doc: "required by either probe mode and by QfexExec::unprobed, the codec with no mode, \
          which the factory never builds; the factory reads it under a probe mode alone: the \
          resync's own deadline as positive <n>ms or <n>s",
};

/// The request deadline's schema entry.
pub const RPC_TIMEOUT_FIELD: FieldSpec = FieldSpec {
    key: KEY_RPC_TIMEOUT,
    scope: ConfigScope::Account,
    unit: FieldUnit::Duration,
    doc: "required by either probe mode and by QfexExec::unprobed, the codec with no mode, \
          which the factory never builds; the factory reads it under a probe mode alone: each \
          request's deadline as <n>ms or <n>s, longer than the 500 ms speed bump",
};

/// The production place stages' schema entry: per account, since the probe sets it on each
/// place stage's sessions alone.
pub const PRODUCTION_PLACES_FIELD: FieldSpec = FieldSpec {
    key: KEY_PRODUCTION_PLACES,
    scope: ConfigScope::Account,
    unit: FieldUnit::Dimensionless,
    doc: "production_probe only, optional: probe_place_stages, under which the codec encodes \
          a single place only as a post-only GTC or a limit IOC at exactly the instrument's \
          min_size (decision 0148); absent, every place is refused unsent (decision 0145)",
};

/// [`KEY_PRODUCTION_PLACES`] under [`PREPROD_PROBE`] or with no mode.
const PLACES_OUTSIDE_PRODUCTION: ConfigError = ConfigError::Invalid {
    key: KEY_PRODUCTION_PLACES,
    reason: "admitted only under production_probe",
};

/// The environment a probe mode names: its guard admits that environment's origins, or a
/// loopback stub, and nothing else.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Environment {
    /// [`PREPROD_PROBE`]: QFEX's pre-production environment (decision 0132 item 6).
    PreProduction,
    /// [`PRODUCTION_PROBE`]: QFEX's production environment (decision 0143 item 2).
    Production,
}

impl Environment {
    /// The [`KEY_EXEC_MODE`] value that names it.
    pub fn mode(self) -> &'static str {
        match self {
            Environment::PreProduction => PREPROD_PROBE,
            Environment::Production => PRODUCTION_PROBE,
        }
    }

    /// Its trade, REST and market-data origins, which its mode's guard admits exactly.
    pub fn origins(self) -> [&'static str; 3] {
        match self {
            Environment::PreProduction => [PREPROD_TRADE, PREPROD_REST, PREPROD_MDS],
            Environment::Production => [PRODUCTION_TRADE, PRODUCTION_REST, PRODUCTION_MDS],
        }
    }

    /// The side of the guard its own origins are on.
    fn side(self) -> Origins {
        match self {
            Environment::PreProduction => Origins::PreProduction,
            Environment::Production => Origins::Production,
        }
    }

    /// What its guard says of each refused origin: a mixed set, a host of the other
    /// environment's domain (and that domain), and any other origin.
    fn refusals(self) -> Refusals {
        match self {
            Environment::PreProduction => Refusals {
                mixed: "mixes a loopback origin with a pre-production one",
                domain: "qfex.com",
                elsewhere: "a production qfex.com host",
                other: "neither its pre-production origin nor a loopback origin",
            },
            Environment::Production => Refusals {
                mixed: "mixes a loopback origin with a production one",
                domain: "qfex.io",
                elsewhere: "a pre-production qfex.io host",
                other: "neither its production origin nor a loopback origin",
            },
        }
    }
}

/// What one mode's guard refuses an origin with.
struct Refusals {
    mixed: &'static str,
    /// The other environment's domain, every host of which is refused.
    domain: &'static str,
    elsewhere: &'static str,
    other: &'static str,
}

/// Which side of the guard a probe configuration's origins are on.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Origins {
    /// Every origin is exactly its pre-production origin, under [`PREPROD_PROBE`].
    PreProduction,
    /// Every origin is exactly its production origin, under [`PRODUCTION_PROBE`].
    Production,
    /// Every origin is a loopback address: a test stub, under either mode. A probe refuses to
    /// start with a proxy that is not direct (decision 0132 item 6).
    Loopback,
}

/// The order-entry codec's settings ([`settings`]): [`KEY_PAGE_SIZE`], [`KEY_RESYNC_TIMEOUT`]
/// and [`KEY_RPC_TIMEOUT`], read under either probe mode ([`Probe::settings`]) and with none
/// ([`unprobed`]) by the same rules.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct Settings {
    page_size: u16,
    resync_timeout: Duration,
    rpc_timeout: Duration,
}

impl Settings {
    /// The `get_user_orders` page size, 1 to 1000.
    pub fn page_size(&self) -> u16 {
        self.page_size
    }

    /// The resync's own deadline.
    pub fn resync_timeout(&self) -> Duration {
        self.resync_timeout
    }

    /// Each request's deadline, longer than [`SPEED_BUMP`].
    pub fn rpc_timeout(&self) -> Duration {
        self.rpc_timeout
    }
}

/// A configuration the guard admitted under [`PREPROD_PROBE`] or [`PRODUCTION_PROBE`], and its
/// settings.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct Probe {
    environment: Environment,
    origins: Origins,
    page_size: u16,
    resync_timeout: Duration,
    rpc_timeout: Duration,
    place_stages: bool,
}

impl Probe {
    /// The environment its mode names, whichever side of the guard its origins are on.
    pub fn environment(&self) -> Environment {
        self.environment
    }

    /// Which side of the guard its origins are on.
    pub fn origins(&self) -> Origins {
        self.origins
    }

    /// The `get_user_orders` page size, 1 to 1000.
    pub fn page_size(&self) -> u16 {
        self.page_size
    }

    /// The resync's own deadline.
    pub fn resync_timeout(&self) -> Duration {
        self.resync_timeout
    }

    /// Each request's deadline, longer than [`SPEED_BUMP`].
    pub fn rpc_timeout(&self) -> Duration {
        self.rpc_timeout
    }

    /// Whether [`KEY_PRODUCTION_PLACES`] is [`PROBE_PLACE_STAGES`]: only ever under
    /// [`PRODUCTION_PROBE`] (decision 0148 item 4).
    pub fn place_stages(&self) -> bool {
        self.place_stages
    }

    /// Its settings, as the codec reads them in every mode that decodes ([`Settings`]).
    pub fn settings(&self) -> Settings {
        Settings {
            page_size: self.page_size,
            resync_timeout: self.resync_timeout,
            rpc_timeout: self.rpc_timeout,
        }
    }
}

/// The mode `cfg` sets: `None` when [`KEY_EXEC_MODE`] is absent, the guarded probe when it is
/// [`PREPROD_PROBE`] or [`PRODUCTION_PROBE`]. Refused, naming the key and never its value, for
/// any other mode, an origin the mode's guard refuses, origins that mix the two sides, a
/// setting missing or out of range, and [`KEY_PRODUCTION_PLACES`] with any value but
/// [`PROBE_PLACE_STAGES`] or under any mode but [`PRODUCTION_PROBE`], none included, whatever
/// the origins (decision 0148 item 4). The factory asks this before it plans or builds anything.
pub fn mode(cfg: &VenueConfig) -> Result<Option<Probe>, ConfigError> {
    let places = cfg.get(KEY_PRODUCTION_PLACES);
    let environment = match cfg.get(KEY_EXEC_MODE) {
        None if places.is_some() => return Err(PLACES_OUTSIDE_PRODUCTION),
        None => return Ok(None),
        Some(PREPROD_PROBE) => Environment::PreProduction,
        Some(PRODUCTION_PROBE) => Environment::Production,
        Some(_) => {
            return Err(ConfigError::Invalid {
                key: KEY_EXEC_MODE,
                reason: "expected preprod_probe, production_probe, or no value",
            });
        }
    };
    let place_stages = match (environment, places) {
        (_, None) => false,
        (Environment::PreProduction, Some(_)) => return Err(PLACES_OUTSIDE_PRODUCTION),
        (Environment::Production, Some(PROBE_PLACE_STAGES)) => true,
        (Environment::Production, Some(_)) => {
            return Err(ConfigError::Invalid {
                key: KEY_PRODUCTION_PLACES,
                reason: "expected probe_place_stages or no value",
            });
        }
    };
    let origins = guard(cfg, environment)?;
    let settings = settings(cfg)?;
    Ok(Some(Probe {
        environment,
        origins,
        page_size: settings.page_size,
        resync_timeout: settings.resync_timeout,
        rpc_timeout: settings.rpc_timeout,
        place_stages,
    }))
}

/// The order-entry codec's settings `cfg` sets, each required with no default, by decision 0132
/// item 6's rules in every mode: [`KEY_PAGE_SIZE`] from 1 to 1000, then [`KEY_RESYNC_TIMEOUT`],
/// then [`KEY_RPC_TIMEOUT`], refused unless longer than [`SPEED_BUMP`]. Refusals name the key,
/// never its value. It reads no mode and no origin: [`mode`] and [`unprobed`] ask it after
/// their guards.
pub fn settings(cfg: &VenueConfig) -> Result<Settings, ConfigError> {
    let page_size = page_size(cfg)?;
    let resync_timeout = duration(cfg, KEY_RESYNC_TIMEOUT)?;
    let rpc_timeout = duration(cfg, KEY_RPC_TIMEOUT)?;
    if rpc_timeout <= SPEED_BUMP {
        return Err(ConfigError::Invalid {
            key: KEY_RPC_TIMEOUT,
            reason: "must be longer than QFEX's 500 ms speed bump",
        });
    }
    Ok(Settings {
        page_size,
        resync_timeout,
        rpc_timeout,
    })
}

/// What the order-entry codec with no probe mode reads of a configuration ([`unprobed`],
/// FBC-aecm): its settings, the REST origin of its resync's positions read, and the consumer's
/// account key the configuration binds its provider account to.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct Unprobed<'a> {
    /// Its settings, by the probe modes' rules ([`settings`]).
    pub settings: Settings,
    /// The REST origin, without a trailing `/`: a loopback address alone.
    pub rest: &'a str,
    /// The consumer's account key (decision 0122 item 1).
    pub account: AccountKey,
}

/// What [`unprobed`] says of a trade or REST origin that is no loopback address.
const UNPROBED_ORIGIN: &str =
    "with no probe mode, only a loopback origin until a record admits QFEX order entry";

/// The order-entry codec's reading of `cfg` with no probe mode (FBC-aecm), a codec the factory
/// never builds, since it declares `exec: None` for such a configuration (decisions 0117 and
/// 0122 item 4, 0143 item 2), until a record admits QFEX order entry and names its origins
/// (FBC-cnyh). Refused, naming the key and never its value, in this order: when [`mode`] finds
/// a probe mode (that codec is the probe's) or refuses `cfg`, [`KEY_PRODUCTION_PLACES`] with no
/// mode among it (decision 0148 item 4); when the provider account or the account key is
/// missing or invalid ([`auth::account_key`], decision 0122 item 1); when the trade or REST
/// origin is missing or is anything but a loopback address (`127.0.0.0/8` or `[::1]`, never a
/// host name) under its schemes, with an optional port and nothing else, so neither QFEX
/// environment's origins nor any other host is admitted (decision 0132's Alternatives reject a
/// flag with no host guard); and when a setting is missing or out of range ([`settings`]). The
/// market-data origin is not read: the factory's public market data reads it (decision 0117),
/// so, unlike the probe modes' guard (decision 0132 item 6), a loopback trade and REST origin
/// beside another market-data origin is no mix it refuses. A loopback origin is loopback only
/// over a direct connector, which the caller ensures, as the probe does for its own (decision
/// 0132 item 6).
pub fn unprobed(cfg: &VenueConfig) -> Result<Unprobed<'_>, ConfigError> {
    if mode(cfg)?.is_some() {
        return Err(ConfigError::Invalid {
            key: KEY_EXEC_MODE,
            reason: "a probe mode's codec is the probe's",
        });
    }
    let account = auth::account_key(cfg)?;
    loopback(cfg, auth::TRADE_URL, ["ws://", "wss://"])?;
    let rest = loopback(cfg, KEY_REST_URL, ["http://", "https://"])?;
    Ok(Unprobed {
        settings: settings(cfg)?,
        rest,
        account,
    })
}

/// The origins the probe's own connections take (decision 0132 item 7): read only from a
/// configuration under [`PREPROD_PROBE`] or [`PRODUCTION_PROBE`] that the mode's guard admits
/// and whose provider account decision 0122 item 1 admits, so each of them passes both before
/// it opens, as an order-entry session's do.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct Connections<'a> {
    /// The trade socket's URL, as an order-entry session opens it (its key a redaction span).
    pub trade: WireUrl,
    /// The REST origin, without a trailing `/`.
    pub rest: &'a str,
    /// The market-data socket's origin, without a trailing `/`.
    pub mds: &'a str,
    /// The environment the mode names.
    pub environment: Environment,
    /// Which side of the guard they are on.
    pub origins: Origins,
    /// The consumer's account key the configuration binds its provider account to.
    pub account: AccountKey,
}

/// The probe's own connections under `cfg`: refused unless [`KEY_EXEC_MODE`] is a probe mode
/// and [`mode`] admits it, and unless its provider account and account key are explicit and
/// valid ([`auth::account_key`], decision 0122 item 1). Refusals name the setting, never its
/// value.
pub fn connections(cfg: &VenueConfig) -> Result<Connections<'_>, ConfigError> {
    let probe = mode(cfg)?.ok_or(ConfigError::Missing(KEY_EXEC_MODE))?;
    let account = auth::account_key(cfg)?;
    let trade = auth::opening_url(cfg)?;
    Ok(Connections {
        trade,
        rest: origin(cfg, KEY_REST_URL)?,
        mds: origin(cfg, KEY_MDS_URL)?,
        environment: probe.environment,
        origins: probe.origins,
        account,
    })
}

/// The three origins, each on one side of `environment`'s guard, all on the same side.
fn guard(cfg: &VenueConfig, environment: Environment) -> Result<Origins, ConfigError> {
    let sockets = ["ws://", "wss://"];
    let [trade, rest, mds] = environment.origins();
    let checked = [
        (auth::TRADE_URL, trade, sockets),
        (KEY_REST_URL, rest, ["http://", "https://"]),
        (KEY_MDS_URL, mds, sockets),
    ];
    let mut first = None;
    for (key, exact, schemes) in checked {
        let side = side(key, origin(cfg, key)?, environment, exact, schemes)?;
        match first {
            None => first = Some(side),
            Some(seen) if seen == side => {}
            Some(_) => {
                return Err(ConfigError::Invalid {
                    key,
                    reason: environment.refusals().mixed,
                });
            }
        }
    }
    Ok(first.expect("three origins were checked"))
}

/// The origin `key` names, one trailing `/` ignored.
fn origin<'a>(cfg: &'a VenueConfig, key: &'static str) -> Result<&'a str, ConfigError> {
    let raw = cfg.get(key).ok_or(ConfigError::Missing(key))?;
    Ok(raw.strip_suffix('/').unwrap_or(raw))
}

/// Which side of `environment`'s guard `origin` is on: exactly `exact`, its origin in that
/// environment, or a loopback address under one of `schemes` with an optional port and nothing
/// else.
fn side(
    key: &'static str,
    origin: &str,
    environment: Environment,
    exact: &str,
    schemes: [&str; 2],
) -> Result<Origins, ConfigError> {
    if origin == exact {
        return Ok(environment.side());
    }
    let says = environment.refusals();
    let refused = |reason| ConfigError::Invalid { key, reason };
    let Some((host, loopback)) = host(origin, schemes) else {
        return Err(refused(says.other));
    };
    if loopback {
        return Ok(Origins::Loopback);
    }
    let host = host.to_ascii_lowercase();
    let elsewhere = host
        .strip_suffix(says.domain)
        .is_some_and(|sub| sub.is_empty() || sub.ends_with('.'));
    if elsewhere {
        return Err(refused(says.elsewhere));
    }
    Err(refused(says.other))
}

/// The host of `origin`, an origin under one of `schemes` with an optional port and nothing
/// else, and whether it is a loopback address (`127.0.0.0/8` or `[::1]`, never a host name):
/// `None` for anything else. The probe modes' guard ([`side`]) and [`unprobed`]'s read it alike.
fn host<'a>(origin: &'a str, schemes: [&str; 2]) -> Option<(&'a str, bool)> {
    let authority = schemes
        .iter()
        .find_map(|scheme| origin.strip_prefix(scheme))
        .filter(|authority| valid_host_port(authority))?;
    let host = match authority.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map_or("", |(host, _)| host),
        None => authority.split(':').next().unwrap_or(""),
    };
    let loopback = match authority.starts_with('[') {
        true => host.parse::<Ipv6Addr>().is_ok_and(|ip| ip.is_loopback()),
        false => host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_loopback()),
    };
    Some((host, loopback))
}

/// The origin `key` names, one trailing `/` ignored, when it is a loopback address under one of
/// `schemes` ([`host`]); refused, naming the key, otherwise.
fn loopback<'a>(
    cfg: &'a VenueConfig,
    key: &'static str,
    schemes: [&str; 2],
) -> Result<&'a str, ConfigError> {
    let origin = origin(cfg, key)?;
    match host(origin, schemes) {
        Some((_, true)) => Ok(origin),
        _ => Err(ConfigError::Invalid {
            key,
            reason: UNPROBED_ORIGIN,
        }),
    }
}

/// [`KEY_PAGE_SIZE`]: a whole number from 1 to 1000, written as it prints.
fn page_size(cfg: &VenueConfig) -> Result<u16, ConfigError> {
    let raw = cfg
        .get(KEY_PAGE_SIZE)
        .ok_or(ConfigError::Missing(KEY_PAGE_SIZE))?;
    match raw.parse::<u16>() {
        Ok(n) if (1..=MAX_PAGE_SIZE).contains(&n) && n.to_string() == raw => Ok(n),
        _ => Err(ConfigError::Invalid {
            key: KEY_PAGE_SIZE,
            reason: "expected a whole number from 1 to 1000",
        }),
    }
}

/// A positive whole `<n>ms` or `<n>s`, as `qfex.rest_timeout` is written.
fn duration(cfg: &VenueConfig, key: &'static str) -> Result<Duration, ConfigError> {
    let raw = cfg.get(key).ok_or(ConfigError::Missing(key))?;
    let (number, unit) = if let Some(n) = raw.strip_suffix("ms") {
        (n, 1u64)
    } else if let Some(n) = raw.strip_suffix('s') {
        (n, 1000u64)
    } else {
        ("", 0)
    };
    number
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0 && number.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|n| n.checked_mul(unit))
        .map(Duration::from_millis)
        .ok_or(ConfigError::Invalid {
            key,
            reason: "expected positive whole <n>ms or <n>s",
        })
}
