//! QFEX public market data and instrument discovery, with the trade socket's offline HMAC signer
//! and authentication (`sign` and `auth`, review paths, decision 0009) and its order-entry codec
//! ([`exec::QfexExec`]: authentication, private subscriptions, rate feedback, the private state,
//! the offline v1 order encoder and, under a probe mode, under either production mode or with no
//! mode, the arm's answer, decision 0132 item 5's resync, with no probe mode its read of missed
//! fills decision 0164's, and item 8's cancel settlement; FBC-jxau).
//!
//! Order entry is off unless the configuration sets a mode ([`probe::exec_mode`]): decision 0132
//! item 6's `preprod_probe` or decision 0143 item 2's `production_probe`, each for the
//! owner-assisted probe alone, or decision 0166's `production_supervised` or decision 0175's
//! `production_reconnecting`, QFEX order entry on production for sessions on one account, neither
//! a probe mode. With
//! `qfex.exec.mode` absent, `caps.exec` is `None`, `plan_exec` plans nothing and `exec_codec`
//! builds nothing (decisions 0117 and 0122). For such a configuration the codec has a constructor
//! of its own ([`exec::QfexExec::unprobed`], FBC-aecm): the probe's codec without the probe's
//! fences, on loopback trade and REST origins alone, which this factory never builds and this
//! crate's tests build, through a factory of their own declaring the probe's caps, as decision
//! 0163 allows (the [`exec`] module's documentation); decision 0166 leaves that rule standing.
//!
//! Under a probe mode, whose guard admits only the origins of the environment it names or
//! loopback stubs, the factory declares the probe's `ExecCaps` ([`exec::probe_exec_caps`]), plans
//! the one trade socket and builds the codec in its probe mode, which under `production_probe`
//! refuses every place, batch place and amend unsent (decision 0145), unless
//! `qfex.exec.production_places` admits the place stages' post-only GTC or limit IOC at the
//! minimum (decision 0148). In either probe mode the codec decodes the private state into events,
//! answers the cancel-on-disconnect arm from its own echo, settles a cancel by the
//! `order_response` naming its order and a place by the one echoing its client id and symbol
//! exactly (FBC-jdj7), and resyncs over a signed `GET /user/positions` and the trade socket's own
//! pages (decisions 0132, 0143 item 4 and 0147).
//!
//! Decision 0175's `production_reconnecting` is `production_supervised` but for the codec's first
//! fence and the flatness of its second: every connection is served, each start with no order open
//! and the position the account holds on the symbols the spec table holds. By decision 0179 it also
//! subscribes the `balances` channel and reports the account's balance, whose refusal ends nothing
//! but in the cases that record lists.
//!
//! Under `production_supervised` (decision 0166 items 2 to 5) the factory guards the origins as
//! `production_probe` does (QFEX's three production origins exactly, or all three loopback for a
//! test stub), requires the probe's settings with a request deadline of at least the 1.5 s risk
//! window, refuses `qfex.exec.production_places`, declares the probe's `ExecCaps` with a
//! trustworthy resync and a 6 s lag bound ([`exec::supervised_exec_caps`]), plans the same one
//! trade socket and builds the codec with no probe mode under three fences
//! ([`exec::QfexExec::supervised`]): one connection epoch per codec, an empty and flat start, and
//! no filled part taken from a cancel. What the record leaves to the consumer and the owner (one
//! account, no reconnect, the empty start checked by hand, the proxy, the span and the two
//! shapes) the library does not check.
//!
//! Readiness stays `Record` in every mode, and a configuration with no mode stays `exec: None`.
//! Under a probe mode alone, [`account_reads`] builds and decodes the probe's own account reads
//! (decision 0132 item 7): each account's positions and its open orders on a trade socket of its
//! own, and the account listing, which the probe no longer sends (decision 0144).
//!
//! The public WebSocket and its `bbo`, `level2`, `trade`, `mark_price`, `underlier` and
//! `funding` messages are documented at <https://docs.qfex.com/websocket/main> and the
//! corresponding MDS channel pages; [`QfexMd`] says what each becomes.
//!
//! Where the consumer sets both [`KEY_STATUS_INTERVAL`] and [`KEY_STATUS_MAX_AGE`], which need
//! [`KEY_REST_URL`] and [`KEY_REST_TIMEOUT`] beside them, each subscribed market's trading status is
//! read again from `GET /refdata` on a poll endpoint beside that socket, in every mode, and reported
//! as [`MdEvent::Status`](fbc_core::MdEvent) each time it changes (decision 0178). The consumer
//! passes it on as `PlanVenue::status` to `fbc-oms`'s planner, which plans no place and no amend on
//! a halted market, reducing orders included (decision 0111). A lost read changes nothing, but a
//! market no read has shown for the maximum age is reported halted until an answer shows it again:
//! an outage of QFEX's REST that long holds back a Flatten though QFEX halted nothing.

pub mod account_reads;
pub mod auth;
mod caps;
pub mod discover;
pub mod exec;
mod md;
pub mod probe;
mod rate;
pub mod sign;
mod status;
mod trade_rate;
mod unknown;

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, Ipv6Addr};

use fbc_core::{
    AccountKey, AccountSummary, AssetKey, BookId, ConfigError, ConfigScope, EndpointPlan,
    ExecCodec, ExecEndpoint, FeedSource, FieldSpec, FieldUnit, Handshake, HttpPlan,
    InstrumentSpecDraft, MdCodec, MdTransport, Secrets, SpecTable, StreamId, Subscription,
    SymbolError, TouchSourceId, VenueCaps, VenueConfig, VenueError, VenueFactory, WireUrl,
};

use md::channel;
pub use md::{QfexMd, QfexMdCounts};
use probe::ExecMode;
pub use status::{KEY_STATUS_INTERVAL, KEY_STATUS_MAX_AGE, STATUS_STREAM};

/// The public MDS WebSocket URL, e.g. `wss://mds.qfex.com`.
pub const KEY_MDS_URL: &str = "qfex.mds_url";
/// The public REST origin used for `GET /refdata`, e.g. `https://api.qfex.com`.
pub const KEY_REST_URL: &str = "qfex.rest_url";
/// The public reference-data request timeout, e.g. `5000ms`.
pub const KEY_REST_TIMEOUT: &str = "qfex.rest_timeout";
/// The `bbo` channel's touch source.
pub const TOUCH_BBO: TouchSourceId = TouchSourceId(0);
/// The `level2` channel's 20-level windowed book.
pub const BOOK_LEVEL2: BookId = BookId(0);

const SCHEMA: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_MDS_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "public MDS WebSocket URL (ws:// or wss:// with host and optional port)",
    },
    FieldSpec {
        key: KEY_REST_URL,
        scope: ConfigScope::Process,
        unit: FieldUnit::Dimensionless,
        doc: "public REST origin (https://, or http:// loopback for a test stub)",
    },
    FieldSpec {
        key: KEY_REST_TIMEOUT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "positive public REST request timeout as <n>ms or <n>s",
    },
    // Both or neither, in every mode (decision 0178 item 1).
    status::STATUS_INTERVAL_FIELD,
    status::STATUS_MAX_AGE_FIELD,
    // Read by `exec_account_key` (decision 0122).
    auth::ACCOUNT_ID_FIELD,
    auth::ACCOUNT_KEY_FIELD,
    // The modes and what they read (decision 0132 item 6, decision 0143 item 2, decision 0166).
    probe::EXEC_MODE_FIELD,
    auth::TRADE_URL_FIELD,
    auth::PUBLIC_KEY_FIELD,
    auth::SECRET_KEY_FIELD,
    probe::PAGE_SIZE_FIELD,
    probe::RESYNC_TIMEOUT_FIELD,
    probe::RPC_TIMEOUT_FIELD,
    probe::PRODUCTION_PLACES_FIELD,
    // Read with no mode alone, and refused under every mode (decision 0174 items 1 and 2).
    probe::HISTORY_REREAD_FIELD,
    probe::HISTORY_WAIT_FIELD,
];

fn mds_url(cfg: &VenueConfig) -> Result<&str, ConfigError> {
    let url = cfg
        .get(KEY_MDS_URL)
        .ok_or(ConfigError::Missing(KEY_MDS_URL))?;
    let authority = url
        .strip_prefix("ws://")
        .or_else(|| url.strip_prefix("wss://"))
        .map(|authority| authority.strip_suffix('/').unwrap_or(authority));
    if !authority.is_some_and(valid_host_port) {
        return Err(ConfigError::Invalid {
            key: KEY_MDS_URL,
            reason: "expected a WebSocket origin",
        });
    }
    Ok(url)
}

/// WebSocket origin authority: DNS name, IPv4, or bracketed IPv6, with an optional valid port.
pub(crate) fn valid_host_port(authority: &str) -> bool {
    let (host_ok, port) = match authority.strip_prefix('[') {
        Some(rest) => {
            let Some((host, after)) = rest.split_once(']') else {
                return false;
            };
            let port = match after {
                "" => None,
                _ => match after.strip_prefix(':') {
                    Some(port) => Some(port),
                    None => return false,
                },
            };
            (host.parse::<Ipv6Addr>().is_ok(), port)
        }
        None => {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            let dns_label = |label: &str| {
                !label.is_empty()
                    && label.len() <= 63
                    && label
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .as_bytes()
                        .last()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            };
            let valid = if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
                host.parse::<Ipv4Addr>().is_ok()
            } else {
                host.len() <= 253 && host.split('.').all(dns_label)
            };
            (valid, port)
        }
    };
    host_ok
        && port.is_none_or(|p| {
            p.bytes().all(|b| b.is_ascii_digit()) && p.parse::<u16>().is_ok_and(|n| n > 0)
        })
}

/// The QFEX venue factory: market data, and order entry only under a mode
/// ([`probe::exec_mode`]: decision 0132's `preprod_probe`, decision 0143's `production_probe` or
/// decision 0166's `production_supervised`), which every method that plans or builds anything
/// asks first, so a configuration the mode or its guard refuses plans nothing.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct Qfex;

impl VenueFactory for Qfex {
    fn id(&self) -> &'static str {
        "QFEX"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        SCHEMA
    }

    /// Market data only, or with the probe's order entry under a probe mode, or under
    /// `production_supervised` with decision 0166's (its item 5); its trading status polled where
    /// both status keys are set (decision 0178 item 1).
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        let mode = probe::exec_mode(cfg)?;
        mds_url(cfg)?;
        let mut caps = match mode {
            ExecMode::MarketData => caps::caps(),
            ExecMode::Probe(_) => caps::probe_caps(),
            ExecMode::Supervised(_) => caps::supervised_caps(),
        };
        if status::settings(cfg)?.is_some() {
            caps.md.status = FeedSource::Poll;
        }
        Ok(caps)
    }

    /// The consumer's account key `cfg` binds its explicitly selected provider account to
    /// (decision 0122): refused when either is missing or invalid, never defaulted to the
    /// primary account, and refused too when the mode or its guard refuses `cfg`.
    fn exec_account_key(&self, cfg: &VenueConfig) -> Result<Option<AccountKey>, ConfigError> {
        probe::exec_mode(cfg)?;
        auth::account_key(cfg).map(Some)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        discover::parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        probe::exec_mode(cfg)?;
        status::settings(cfg)?;
        discover::plan(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        probe::exec_mode(cfg)?;
        let url = mds_url(cfg)?;
        let poll = status::settings(cfg)?;
        for sub in subs {
            channel(specs, *sub)?;
        }
        if subs.is_empty() {
            return Ok(Vec::new());
        }
        let subs: Vec<Subscription> = subs.iter().copied().collect();
        let mut plans = vec![EndpointPlan {
            stream: StreamId(0),
            transport: MdTransport::Socket {
                url: WireUrl::plain(url.to_owned()),
            },
            subs: subs.clone(),
        }];
        if let Some(poll) = poll {
            plans.push(EndpointPlan {
                stream: STATUS_STREAM,
                transport: MdTransport::Poll {
                    base_url: WireUrl::plain(poll.origin),
                },
                subs,
            });
        }
        Ok(plans)
    }

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        match &ep.transport {
            MdTransport::Socket { .. } => Box::new(QfexMd::new(ep.stream)),
            MdTransport::Poll { .. } => Box::new(status::QfexStatus::new(cfg)),
        }
    }

    /// Nothing, or under a probe mode or either production mode exactly one order-entry
    /// connection, the account's trade socket (decision 0132 items 2 and 6, decision 0166 item
    /// 2): it authenticates in its frames, so its handshake carries no header.
    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        if probe::exec_mode(cfg)? == ExecMode::MarketData {
            return Ok(Vec::new());
        }
        Ok(vec![ExecEndpoint {
            stream: exec::TRADE,
            url: auth::opening_url(cfg)?,
            handshake: Handshake::NONE,
        }])
    }

    /// Nothing, or under a probe mode the codec in its probe mode, and under
    /// `production_supervised` or `production_reconnecting` the codec with no probe mode under
    /// decision 0166's fences, as decision 0175 amends them for the second
    /// ([`exec::QfexExec::for_mode`]), its credentials handed to `src/auth` unread.
    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        match probe::exec_mode(cfg) {
            Ok(ExecMode::MarketData) => None,
            // The codec reads its settings and the REST origin of its resync's positions read
            // from the configuration the guard admitted.
            Ok(_) => Some(
                auth::TradeAuth::new(cfg, creds)
                    .and_then(|auth| Ok(exec::QfexExec::for_mode(auth, cfg)?))
                    .map(|codec| Box::new(codec) as Box<dyn ExecCodec>),
            ),
            Err(err) => Some(Err(err.into())),
        }
    }

    fn test_connection(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}
