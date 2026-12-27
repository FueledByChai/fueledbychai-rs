//! What `tests/unprobed.rs` (FBC-aecm), `tests/unprobed_resync.rs` (FBC-evge) and
//! `tests/unprobed_crossing.rs` (FBC-xf9y) share: the configurations with no probe mode, the codec
//! `QfexExec::unprobed` builds from one, the test's factory that runs it in an `ExecSession`
//! against a loopback stub (decision 0163 item 4), the session's configuration, and the registry
//! its places are authorized through.
//!
//! Every key, account, id and frame here is synthetic, built from the shapes QFEX's pages show.

use std::collections::BTreeSet;
use std::time::Duration;

use fbc_core::{
    AccountKey, AccountLease, AccountSummary, AssetKey, ConfigError, EndpointPlan, ExecCodec,
    ExecEndpoint, FieldSpec, Handshake, HttpPlan, InstrumentSpecDraft, Lots, MarketLease, MdCodec,
    MonoNs, NonceBlock, NonceSource, OrderCaps, Secrets, SignedLots, SnapshotSource, SpecTable,
    Subscription, SymbolError, VenueCaps, VenueConfig, VenueError, VenueFactory, WallNs,
};
use fbc_journal::NonceSourceId;
use fbc_oms::{
    LadderConfig, LeaseKeys, Leases, MarketCapsConfig, OrderKey, PreTradeCaps, Registry,
    ResyncSnapshot,
};
use fbc_runtime::{
    AccountWideCodAuthority, Connector, ExecSessionConfig, InFlight, IngestClock, ProxyConfig,
    RateLimiter, RateUserKey, ReconnectPacing, ReservedBound, RpcIds, SafetyReserve, WriteStall,
};
use fbc_venue_qfex::auth::{self, TradeAuth};
use fbc_venue_qfex::exec::{QfexExec, TRADE, probe_exec_caps};
use fbc_venue_qfex::probe::{self, KEY_PAGE_SIZE, KEY_RESYNC_TIMEOUT, KEY_RPC_TIMEOUT};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL, Qfex};

use super::probe_harness::{NS, PUBLIC, secrets};
use super::setup;

/// A configuration with no probe mode for `account` on these three origins: the probe
/// harness's settings, keys and values (`probe_harness::on`), but no `qfex.exec.mode`.
pub fn unprobed_on(account: &str, trade: &str, rest: &str, mds: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(auth::TRADE_URL, trade);
    cfg.insert(KEY_REST_URL, rest);
    cfg.insert(KEY_MDS_URL, mds);
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_PAGE_SIZE, "1000");
    cfg.insert(KEY_RESYNC_TIMEOUT, "30s");
    cfg.insert(KEY_RPC_TIMEOUT, "2500ms");
    cfg.insert(auth::ACCOUNT_ID, account);
    cfg.insert(
        auth::ACCOUNT_KEY,
        if account == "primary" { "4" } else { "9" },
    );
    cfg.insert(auth::PUBLIC_KEY, PUBLIC);
    cfg
}

/// [`unprobed_on`] on the probe harness's loopback origins, which `probe_harness::loopback`
/// names under `preprod_probe`.
pub fn unprobed(account: &str) -> VenueConfig {
    unprobed_on(
        account,
        "ws://127.0.0.1:9001",
        "http://127.0.0.1:9002",
        "ws://127.0.0.1:9003",
    )
}

/// The codec with no probe mode that `cfg` configures, built directly.
pub fn unprobed_codec(cfg: &VenueConfig) -> QfexExec {
    QfexExec::unprobed(TradeAuth::new(cfg, secrets()).unwrap(), cfg).unwrap()
}

/// QFEX's factory, but for order entry with no probe mode (the module documentation): the probe's
/// `ExecCaps`, the one trade socket, and the codec `QfexExec::unprobed` builds. It serves a
/// configuration `probe::unprobed` admits alone: its caps and its plan are refused, naming the
/// key, for everything that refuses, so it never plans an origin the codec's guard refuses.
pub struct UnprobedVenue;

impl VenueFactory for UnprobedVenue {
    fn id(&self) -> &'static str {
        Qfex.id()
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        Qfex.config_schema()
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        probe::unprobed(cfg)?;
        Ok(VenueCaps {
            exec: Some(probe_exec_caps()),
            ..Qfex.caps(cfg)?
        })
    }

    fn exec_account_key(&self, cfg: &VenueConfig) -> Result<Option<AccountKey>, ConfigError> {
        Qfex.exec_account_key(cfg)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        Qfex.parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        Qfex.discover(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        Qfex.plan_md(cfg, specs, subs)
    }

    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Qfex.md_codec(cfg, ep)
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        probe::unprobed(cfg)?;
        Ok(vec![ExecEndpoint {
            stream: TRADE,
            url: auth::opening_url(cfg)?,
            handshake: Handshake::NONE,
        }])
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let codec = TradeAuth::new(cfg, creds).and_then(|a| Ok(QfexExec::unprobed(a, cfg)?));
        Some(codec.map(|codec| Box::new(codec) as Box<dyn ExecCodec>))
    }

    fn test_connection(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        Qfex.test_connection(cfg, creds)
    }
}

/// Nonces counted up: every nonce a session reserves is new, as QFEX asks.
pub struct Counting(pub u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).unwrap();
        self.0 += u64::from(len);
        block
    }
}

/// An order-entry session's configuration for `venue` under `cfg`: one connection attempt, the
/// shared buckets of `caps.exec_limits` where `venue` declares them.
pub fn session_config(venue: &'static dyn VenueFactory, cfg: &VenueConfig) -> ExecSessionConfig {
    let acct = venue.exec_account_key(cfg).unwrap().unwrap();
    let limits = venue.caps(cfg).unwrap().exec_limits.unwrap();
    let reserve = SafetyReserve::percent(10).unwrap();
    let limiter = RateLimiter::for_user(RateUserKey::new(0xaec), &limits, reserve).unwrap();
    let day = Duration::from_secs(86_400);
    let bound = ReservedBound::new(8, 8).unwrap();
    ExecSessionConfig {
        venue,
        cfg: cfg.clone(),
        creds: setup::secrets(),
        acct,
        account_wide_cod_authority: Some(AccountWideCodAuthority::new(acct)),
        dead_man: None,
        dead_man_authority: None,
        dead_man_lease: None,
        rpc_ids: RpcIds::default(),
        ns: NS,
        specs: setup::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(day, day, 1, day, Duration::from_secs(10)).unwrap(),
        clock: IngestClock::new(),
        nonces: Box::new(Counting(1_000)),
        nonce_source: NonceSourceId(0),
        conn: 0,
        limiter,
        write_stall: WriteStall::new(Duration::from_secs(10)).unwrap(),
        resync_deadline: fbc_runtime::ResyncDeadline::new(Duration::from_secs(3_600)).unwrap(),
        liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1)).unwrap(),
        http_max_body: 1 << 20,
        http_keep: fbc_runtime::HttpKeep::none(),
        outbound: bound,
        in_flight: InFlight::new(bound),
    }
}

/// A configuration with no probe mode as the conformance setup assumes one (its account, its
/// account key 1 and its public key), on these origins.
pub fn setup_cfg(trade: &str, rest: &str, mds: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(auth::TRADE_URL, trade);
    cfg.insert(KEY_REST_URL, rest);
    cfg.insert(KEY_MDS_URL, mds);
    for key in [
        KEY_REST_TIMEOUT,
        KEY_PAGE_SIZE,
        KEY_RESYNC_TIMEOUT,
        KEY_RPC_TIMEOUT,
        auth::ACCOUNT_ID,
        auth::ACCOUNT_KEY,
        auth::PUBLIC_KEY,
    ] {
        cfg.insert(key, setup::cfg().get(key).unwrap());
    }
    cfg
}

/// A directory of the test's own, removed when dropped.
pub struct Dir(pub std::path::PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The account's registry for `XMPL-USD`, bound to `acct`, seeded flat by a snapshot of the
/// test's own (decision 0087: QFEX's resync is untrustworthy and seeds nothing, 0132 item 5) and
/// Started under its market and account leases in `dir`.
pub fn registry(order: &OrderCaps, acct: AccountKey, dir: &std::path::Path) -> Registry {
    registry_at(order, acct, dir, SignedLots(0))
}

/// [`registry`], but seeded at `position` on `XMPL-USD` rather than flat.
pub fn registry_at(
    order: &OrderCaps,
    acct: AccountKey,
    dir: &std::path::Path,
    position: SignedLots,
) -> Registry {
    let symbol = setup::spec().venue_symbol;
    let keys = LeaseKeys::new(Qfex.id(), "aecm", order).with_market(setup::XMPL, symbol.clone());
    let cap = Some(Lots::new(1_000).unwrap());
    let limits = MarketCapsConfig {
        inventory: cap,
        resting: cap,
    };
    let pre = PreTradeCaps::new()
        .with_market(setup::XMPL, limits)
        .unwrap();
    let mut reg = Registry::with_caps(pre).with_lease_keys(keys);
    reg.bind_account(acct).unwrap();
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: Vec::new(),
        positions: vec![(setup::XMPL, position)],
    };
    let trusted = OrderCaps {
        snapshot_source: SnapshotSource::Trustworthy,
        ..order.clone()
    };
    let key = OrderKey {
        venue: None,
        ingest: 1,
    };
    reg.resync(&ladder(), &trusted, &snap, key).unwrap();
    let market = MarketLease::acquire(dir, Qfex.id(), "aecm", &symbol).unwrap();
    let account = AccountLease::acquire(dir, Qfex.id(), "aecm").unwrap();
    reg.start(setup::XMPL, Leases::market(market).with_account(account))
        .unwrap();
    reg
}

pub fn ladder() -> LadderConfig {
    let second = Duration::from_secs(1);
    LadderConfig::new(second, Duration::ZERO, 10 * second, 1).unwrap()
}
