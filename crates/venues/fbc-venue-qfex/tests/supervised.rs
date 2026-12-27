//! FBC-cnyh: QFEX order entry on production for owner-supervised sessions on one account,
//! decision 0166's `production_supervised` mode, as the factory declares, guards and builds it.
//!
//! - **The caps** (items 5 to 7). Under the mode the factory declares the probe's `ExecCaps`
//!   (`probe_exec_caps`, FBC-jdj7) with `SnapshotSource::Trustworthy` and a `snapshot_lag_bound`
//!   of 6 s, every other value unchanged, at `Readiness::Record`, and the probe modes' caps are
//!   unchanged. The bound is held to the place-stage run's evidence: every `first_agreed_ms` in
//!   `fixtures/qfex/exec-recorded/drop-production/evidence.json`, 26 values, the largest 2199 ms,
//!   which 6 s passes by over 2.7 times (item 7), the ticket's 2.5 times included.
//! - **The guard and the plan** (item 2). The mode admits `production_probe`'s origins exactly,
//!   a trailing `/` ignored, or an all-loopback stub, and plans exactly one order-entry endpoint,
//!   the account's trade socket; every other origin, a mix and any `qfex.io` host is refused in
//!   every factory method with `production_probe`'s texts, naming the key and never its value, and
//!   so is `qfex.exec.production_places` (0148 item 4).
//! - **The settings** (item 3). 0132 item 6's three, none defaulted, with
//!   `qfex.exec.rpc_timeout` at least the 1.5 s risk window under this mode alone: 1499 ms is
//!   refused naming the key, 1500 ms admitted, while both probe modes still admit 501 ms.
//! - **The neighbours** (items 2 and 15). The mode is no probe mode: the probe's own reads, the
//!   probe's codec and the codec with no probe mode each refuse it, and the same configuration
//!   with no mode is market data only, as before.
//! - **`caps_truthful`** (decision 0003) passes on the factory under the mode, nothing breached.
//! - **The record** (its Proof). Decision 0166 is found by its slug, accepted, indexed, and
//!   names what the code relies on; `src/exec/caps.rs` cites it above both changed fields.
//!
//! Every key, account and value here is synthetic. The evidence and reports read are the
//! committed place-stage run's (`fixtures/qfex/exec-recorded/drop-production/`); no test reads
//! `trades-by-order-production/`, which the record cites as text alone.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fbc_conformance::suite::{self, Setup, Subject, Verdict};
use fbc_core::{
    AccountKey, AckModel, CancelOnDisconnect, ConfigError, ExecCaps, Handshake, OrderCaps,
    Readiness, SnapshotSource, Support, VenueCaps, VenueConfig, VenueError, VenueFactory,
};
use fbc_venue_qfex::account_reads::{self, BuildError, PageAsk};
use fbc_venue_qfex::auth::{self, TradeAuth};
use fbc_venue_qfex::exec::{
    QfexExec, RISK_REJECT_WINDOW, SUPERVISED_SNAPSHOT_LAG_BOUND, TRADE, probe_exec_caps,
    supervised_exec_caps,
};
use fbc_venue_qfex::probe::{
    self, ExecMode, KEY_EXEC_MODE, KEY_PAGE_SIZE, KEY_PRODUCTION_PLACES, KEY_RESYNC_TIMEOUT,
    KEY_RPC_TIMEOUT, Origins, PREPROD_MDS, PREPROD_REST, PREPROD_TRADE, PROBE_PLACE_STAGES,
    PRODUCTION_MDS, PRODUCTION_RECONNECTING, PRODUCTION_REST, PRODUCTION_SUPERVISED,
    PRODUCTION_TRADE,
};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL, Qfex};
use serde_json::Value;

use probe_harness::{PUBLIC, SUB, secrets, specs, with};

// ----- Configurations -----

/// `production_supervised` for `account` on these three origins: the probe harness's settings,
/// keys and values (`probe_harness::on`), its request deadline 2500 ms.
fn supervised_on(account: &str, trade: &str, rest: &str, mds: &str) -> VenueConfig {
    let cfg = probe_harness::on(account, trade, rest, mds);
    with(cfg, KEY_EXEC_MODE, PRODUCTION_SUPERVISED)
}

/// The mode on QFEX's production origins.
fn supervised(account: &str) -> VenueConfig {
    supervised_on(account, PRODUCTION_TRADE, PRODUCTION_REST, PRODUCTION_MDS)
}

/// The mode on a loopback stub.
fn supervised_loopback(account: &str) -> VenueConfig {
    supervised_on(
        account,
        "ws://127.0.0.1:9001",
        "http://127.0.0.1:9002",
        "ws://127.0.0.1:9003",
    )
}

/// `full` without `key`: rebuilt from what it holds, since a configuration removes nothing.
fn dropped(full: &VenueConfig, key: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for name in [
        KEY_EXEC_MODE,
        auth::TRADE_URL,
        KEY_REST_URL,
        KEY_MDS_URL,
        KEY_REST_TIMEOUT,
        KEY_PAGE_SIZE,
        KEY_RESYNC_TIMEOUT,
        KEY_RPC_TIMEOUT,
        auth::ACCOUNT_ID,
        auth::ACCOUNT_KEY,
        auth::PUBLIC_KEY,
    ] {
        if name != key
            && let Some(value) = full.get(name)
        {
            cfg.insert(name, value);
        }
    }
    cfg
}

/// The codec the mode builds from `cfg`, directly.
fn supervised_codec(cfg: &VenueConfig) -> Result<QfexExec, ConfigError> {
    QfexExec::supervised(TradeAuth::new(cfg, secrets()).unwrap(), cfg)
}

/// The market-data caps: QFEX's factory with no mode.
fn market_data() -> VenueCaps {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_MDS_URL, PRODUCTION_MDS);
    Qfex.caps(&cfg).unwrap()
}

/// `cfg` under `production_reconnecting`, which shares the mode's guard, settings, caps and plan
/// (decision 0175 item 1), when it is under `production_supervised`.
fn reconnecting(cfg: &VenueConfig) -> Option<VenueConfig> {
    (cfg.get(KEY_EXEC_MODE) == Some(PRODUCTION_SUPERVISED))
        .then(|| with(cfg.clone(), KEY_EXEC_MODE, PRODUCTION_RECONNECTING))
}

/// Every factory method that reads the mode, and the mode's own reading, refuse `cfg` with
/// `want`, naming its key and never `value`: nothing is planned or built.
fn refused_everywhere(cfg: &VenueConfig, want: ConfigError, value: &str, what: &str) {
    if let Some(cfg) = reconnecting(cfg) {
        refused_everywhere(&cfg, want, value, what);
    }
    assert_eq!(probe::exec_mode(cfg).err(), Some(want), "{what}");
    assert_eq!(Qfex.caps(cfg).err(), Some(want), "{what}");
    assert_eq!(Qfex.exec_account_key(cfg), Err(want), "{what}");
    assert!(
        matches!(Qfex.discover(cfg), Err(VenueError::Config(e)) if e == want),
        "{what}"
    );
    let subs = Default::default();
    assert_eq!(
        Qfex.plan_md(cfg, &specs(), &subs),
        Err(VenueError::Config(want)),
        "{what}"
    );
    assert_eq!(Qfex.plan_exec(cfg), Err(VenueError::Config(want)), "{what}");
    assert!(
        matches!(Qfex.exec_codec(cfg, secrets()), Some(Err(VenueError::Config(e))) if e == want),
        "{what}"
    );
    let (ConfigError::Invalid { key, .. } | ConfigError::Missing(key)) = want;
    for text in [
        Qfex.caps(cfg).unwrap_err().to_string(),
        probe::exec_mode(cfg).unwrap_err().to_string(),
    ] {
        assert!(text.contains(key), "{what}: {text}");
        assert!(value.is_empty() || !text.contains(value), "{what}: {text}");
    }
}

/// Every factory method admits `cfg` under the mode, its origins on `side` of the guard: the
/// supervised caps, the account's binding, the one trade socket, the codec, discovery and market
/// data.
fn admitted_everywhere(cfg: &VenueConfig, side: Origins, what: &str) {
    let ExecMode::Supervised(read) =
        probe::exec_mode(cfg).unwrap_or_else(|e| panic!("{what}: {e}"))
    else {
        panic!("{what}: not production_supervised");
    };
    assert_eq!(read.origins, side, "{what}");
    match reconnecting(cfg) {
        Some(cfg) => {
            assert!(!read.reconnects, "{what}");
            admitted_everywhere(&cfg, side, what);
        }
        None => assert!(read.reconnects, "{what}"),
    }
    let caps = Qfex.caps(cfg).unwrap();
    assert_eq!(caps.exec, Some(supervised_exec_caps()), "{what}");
    assert!(Qfex.exec_account_key(cfg).unwrap().is_some(), "{what}");
    let plan = Qfex.plan_exec(cfg).unwrap();
    assert_eq!(plan.len(), 1, "{what}");
    assert_eq!(plan[0].stream, TRADE, "{what}");
    assert!(
        matches!(Qfex.exec_codec(cfg, secrets()), Some(Ok(_))),
        "{what}"
    );
    assert!(Qfex.discover(cfg).is_ok(), "{what}");
    assert!(
        Qfex.plan_md(cfg, &specs(), &Default::default()).is_ok(),
        "{what}"
    );
}

// ----- (a) The caps (items 5, 6 and 7) -----

/// The done line's caps: `exec` is the probe's `ExecCaps` but for the resync's snapshot source,
/// trustworthy, and its lag bound, 6 s; every other field of the venue's caps is the market-data
/// caps', readiness `Record` included; and the probe modes' caps are unchanged.
#[test]
fn production_supervised_declares_the_probe_caps_with_a_trustworthy_resync_and_a_6_s_bound() {
    let md = market_data();
    assert_eq!(md.exec, None);
    for cfg in [
        supervised(SUB),
        supervised_loopback(SUB),
        supervised("primary"),
    ] {
        let caps = Qfex.caps(&cfg).unwrap();
        let e = caps.exec.clone().expect("order entry under the mode");
        // The two changed fields.
        assert_eq!(e.order.snapshot_source, SnapshotSource::Trustworthy);
        assert_eq!(e.order.snapshot_lag_bound, Duration::from_secs(6));
        // No resync mid-epoch under the mode, as in every mode (decision 0171 item 2).
        assert_eq!(e.order.resync_on_demand, Support::Unsupported);
        // Every other field, each with its citation, the probe's.
        let back = ExecCaps {
            order: OrderCaps {
                snapshot_source: SnapshotSource::Untrustworthy,
                snapshot_lag_bound: Duration::ZERO,
                ..e.order.clone()
            },
            ..e.clone()
        };
        assert_eq!(back, probe_exec_caps());
        assert_eq!(e, supervised_exec_caps());
        // Readiness stays Record, and the rest of the caps are the market-data caps'.
        assert_eq!(caps.readiness_ceiling, Readiness::Record);
        assert_eq!(VenueCaps { exec: None, ..caps }, md);
        // Spot checks of what items 8 and 10 rest on.
        assert_eq!(
            e.order.cancel_on_disconnect,
            CancelOnDisconnect::AccountWide {
                offers_disarm: false
            }
        );
        assert_eq!(e.order.cancel_all_account, Support::Unsupported);
        assert_eq!(e.order.cancel_all_instrument, Support::Unsupported);
        assert_eq!(
            e.order.ack,
            AckModel::TwoPhase {
                risk_reject_window: RISK_REJECT_WINDOW
            }
        );
        assert_eq!(RISK_REJECT_WINDOW, Duration::from_millis(1_500));
        assert_eq!(e.max_conn_lifetime, None);
    }
    assert_eq!(SUPERVISED_SNAPSHOT_LAG_BOUND, Duration::from_secs(6));

    // The probe modes' caps are unchanged: untrustworthy, no lag bound.
    for cfg in probe_harness::every_mode(SUB) {
        let e = Qfex.caps(&cfg).unwrap().exec.unwrap();
        assert_eq!(e, probe_exec_caps());
        assert_eq!(e.order.snapshot_source, SnapshotSource::Untrustworthy);
        assert_eq!(e.order.snapshot_lag_bound, Duration::ZERO);
        assert_eq!(e.order.resync_on_demand, Support::Unsupported);
    }
}

// ----- (b) The lag bound held to the evidence (item 7) -----

/// The committed place-stage run's directory of `fixtures/qfex/exec-recorded/`.
fn recorded(dir: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/qfex/exec-recorded")
        .join(dir)
}

/// Every object of `value` naming `first_agreed_ms`: its value and its `ended`.
fn first_agreed(value: &Value, out: &mut Vec<(u64, String)>) {
    match value {
        Value::Object(members) => {
            if let Some(ms) = members.get("first_agreed_ms") {
                let ended = members["ended"].as_str().unwrap_or("").to_owned();
                out.push((ms.as_u64().expect("whole milliseconds"), ended));
            }
            members.values().for_each(|v| first_agreed(v, out));
        }
        Value::Array(items) => items.iter().for_each(|v| first_agreed(v, out)),
        _ => {}
    }
}

/// Item 7: no lag was resolved. Every comparison of the place-stage run agreed at its first
/// read, the 26 ending 1420 ms to 2199 ms after their clock's start, and 6 s is over 2.7 times
/// the largest (the ticket's 2.5 times too); the report's lag lines say no comparison lagged or
/// disagreed.
#[test]
fn the_6_s_bound_is_over_2_7_times_every_first_agreeing_read_of_the_place_stage_run() {
    let text = fs::read_to_string(recorded("drop-production").join("evidence.json")).unwrap();
    let evidence: Value = serde_json::from_str(&text).unwrap();
    let mut reads = Vec::new();
    first_agreed(&evidence, &mut reads);
    assert_eq!(reads.len(), 26, "{reads:?}");
    assert!(
        reads.iter().all(|(_, ended)| ended == "agreed"),
        "{reads:?}"
    );
    let least = reads.iter().map(|(ms, _)| *ms).min().unwrap();
    let most = reads.iter().map(|(ms, _)| *ms).max().unwrap();
    assert_eq!((least, most), (1420, 2199));
    let bound = u64::try_from(SUPERVISED_SNAPSHOT_LAG_BOUND.as_millis()).unwrap();
    // Over 2.7 times (the record's figure), so at least 2.5 times (the ticket's).
    assert!(bound * 10 > most * 27, "{bound} ms against {most} ms");
    assert!(bound * 10 >= most * 25);

    let report = fs::read_to_string(recorded("drop-production").join("report.md")).unwrap();
    let lines: Vec<&str> = (report.lines())
        .filter(|l| l.contains("The lag between the stream and the reads"))
        .collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    for line in lines {
        assert!(line.contains("0 ended lagged; 0 disagreed"), "{line}");
    }
}

// ----- (c) The guard and the plan (item 2) -----

/// The done line's plan: on QFEX's production origins exactly, a trailing `/` ignored, or an
/// all-loopback stub, the factory plans the private endpoint, exactly one: the account's trade
/// socket, its public key a redaction span, its handshake empty.
#[test]
fn production_supervised_plans_one_trade_socket_on_the_production_origins_or_a_loopback_stub() {
    for account in ["primary", SUB] {
        admitted_everywhere(&supervised(account), Origins::Production, "production");
        admitted_everywhere(&supervised_loopback(account), Origins::Loopback, "loopback");
    }
    let slashed = |key: &str, cfg: VenueConfig| {
        let value = format!("{}/", cfg.get(key).unwrap());
        with(cfg, key, &value)
    };
    for key in [auth::TRADE_URL, KEY_REST_URL, KEY_MDS_URL] {
        admitted_everywhere(&slashed(key, supervised(SUB)), Origins::Production, key);
        let local = slashed(key, supervised_loopback(SUB));
        admitted_everywhere(&local, Origins::Loopback, key);
    }
    let all = slashed(
        auth::TRADE_URL,
        slashed(KEY_REST_URL, slashed(KEY_MDS_URL, supervised(SUB))),
    );
    admitted_everywhere(&all, Origins::Production, "every origin slashed");
    for (trade, rest, mds) in [
        ("wss://127.0.0.1", "https://127.0.0.1", "wss://127.0.0.1"),
        ("ws://[::1]:9001", "http://[::1]:9002", "wss://[::1]"),
    ] {
        let cfg = supervised_on(SUB, trade, rest, mds);
        admitted_everywhere(&cfg, Origins::Loopback, trade);
    }

    // The one endpoint, as an order-entry session opens it.
    for (cfg, origin) in [
        (all, PRODUCTION_TRADE),
        (supervised("primary"), PRODUCTION_TRADE),
        (supervised_loopback(SUB), "ws://127.0.0.1:9001"),
    ] {
        let plan = Qfex.plan_exec(&cfg).unwrap();
        let [endpoint] = plan.as_slice() else {
            panic!("{plan:?}");
        };
        let url = format!("{origin}/?api_key={PUBLIC}");
        assert_eq!(endpoint.stream, TRADE);
        assert_eq!(endpoint.url.as_str(), url);
        let at = url.find(PUBLIC).unwrap() as u32;
        let span = at..at + PUBLIC.len() as u32;
        assert_eq!(endpoint.url.redactions(), std::slice::from_ref(&span));
        assert_eq!(endpoint.handshake, Handshake::NONE);
        // The REST origin the codec's resync reads positions from is the guarded one.
        let ExecMode::Supervised(read) = probe::exec_mode(&cfg).unwrap() else {
            panic!("not production_supervised");
        };
        assert_eq!(
            read.rest,
            cfg.get(KEY_REST_URL).unwrap().trim_end_matches('/')
        );
    }
    assert_eq!(PRODUCTION_SUPERVISED, "production_supervised");
}

/// Every other origin is refused in every factory method with `production_probe`'s texts (0143
/// item 2), naming the key and never its value: each `qfex.io` origin, look-alikes, a host name
/// for loopback, another scheme, a path, a mix of loopback and production, and a missing origin
/// or setting; and `qfex.exec.production_places`, whatever its value (0148 item 4).
#[test]
fn production_supervised_refuses_every_other_origin_and_the_place_stages_key_naming_the_key() {
    let invalid = |key, reason| ConfigError::Invalid { key, reason };
    let mixed = "mixes a loopback origin with a production one";
    let preproduction = "a pre-production qfex.io host";
    let other = "neither its production origin nor a loopback origin";
    let mut cases: Vec<(VenueConfig, ConfigError, String)> = Vec::new();
    let mut case = |cfg: VenueConfig, want, value: &str| cases.push((cfg, want, value.to_owned()));

    // Each qfex.io origin, and every one of them.
    for (key, value) in [
        (auth::TRADE_URL, PREPROD_TRADE),
        (KEY_REST_URL, PREPROD_REST),
        (KEY_MDS_URL, PREPROD_MDS),
        (auth::TRADE_URL, "wss://TRADE.QFEX.IO"),
    ] {
        case(
            with(supervised(SUB), key, value),
            invalid(key, preproduction),
            value,
        );
    }
    let every = supervised_on(SUB, PREPROD_TRADE, PREPROD_REST, PREPROD_MDS);
    case(
        every,
        invalid(auth::TRADE_URL, preproduction),
        PREPROD_TRADE,
    );
    // Look-alikes, another scheme, a path, a port and a host name for loopback.
    for (key, value) in [
        (auth::TRADE_URL, "wss://trade.qfex.com.evil.example"),
        (auth::TRADE_URL, "wss://xn--trde-6na.qfex.com"),
        (auth::TRADE_URL, "wss://trade.qfex.com."),
        (auth::TRADE_URL, "ws://trade.qfex.com"),
        (auth::TRADE_URL, "wss://trade.qfex.com/v1"),
        (auth::TRADE_URL, "wss://trade.qfex.com:443"),
        (KEY_REST_URL, "https://api.qfex.co"),
        (KEY_REST_URL, "http://api.qfex.com"),
        (KEY_REST_URL, "https://api.qfex.com/refdata"),
        (KEY_MDS_URL, "https://mds.qfex.com"),
    ] {
        case(
            with(supervised(SUB), key, value),
            invalid(key, other),
            value,
        );
    }
    for (key, value) in [
        (auth::TRADE_URL, "ws://localhost:9001"),
        (auth::TRADE_URL, "ws://10.0.0.1:9001"),
        (KEY_MDS_URL, "ws://127.0.0.1:9003/path"),
    ] {
        let cfg = with(supervised_loopback(SUB), key, value);
        case(cfg, invalid(key, other), value);
    }
    // A mix of loopback and production, whichever origin differs.
    let local = supervised_loopback(SUB);
    for key in [KEY_REST_URL, KEY_MDS_URL] {
        let value = local.get(key).unwrap();
        case(
            with(supervised(SUB), key, value),
            invalid(key, mixed),
            value,
        );
    }
    let cfg = with(supervised_loopback(SUB), KEY_MDS_URL, PRODUCTION_MDS);
    case(cfg, invalid(KEY_MDS_URL, mixed), PRODUCTION_MDS);
    let cfg = with(supervised_loopback(SUB), auth::TRADE_URL, PRODUCTION_TRADE);
    case(cfg, invalid(KEY_REST_URL, mixed), "127.0.0.1:9002");
    // A missing origin or setting: none has a default.
    for key in [
        auth::TRADE_URL,
        KEY_REST_URL,
        KEY_MDS_URL,
        KEY_PAGE_SIZE,
        KEY_RESYNC_TIMEOUT,
        KEY_RPC_TIMEOUT,
    ] {
        case(
            dropped(&supervised(SUB), key),
            ConfigError::Missing(key),
            "",
        );
    }
    // The place stages' key, with its one value or another, on either side of the guard.
    let places = invalid(
        KEY_PRODUCTION_PLACES,
        "admitted only under production_probe",
    );
    for value in [PROBE_PLACE_STAGES, "other"] {
        for cfg in [supervised(SUB), supervised_loopback(SUB)] {
            case(with(cfg, KEY_PRODUCTION_PLACES, value), places, value);
        }
    }

    for (cfg, want, value) in &cases {
        refused_everywhere(cfg, *want, value, value);
    }
    assert!(cases.len() >= 30, "{} cases", cases.len());
}

// ----- (d) The settings (item 3) -----

/// The request deadline is at least the 1.5 s risk window under this mode alone, refused naming
/// the key and never its value; the speed bump's refusal still comes first; both probe modes
/// still admit their floor; and the codec reads the configuration's settings.
#[test]
fn under_production_supervised_the_request_deadline_is_at_least_the_risk_window() {
    let floor = ConfigError::Invalid {
        key: KEY_RPC_TIMEOUT,
        reason: "under production_supervised or production_reconnecting, at least the 1.5 s risk window",
    };
    for value in ["1499ms", "1s", "1000ms", "501ms"] {
        for cfg in [supervised(SUB), supervised_loopback(SUB)] {
            let cfg = with(cfg, KEY_RPC_TIMEOUT, value);
            refused_everywhere(&cfg, floor, value, value);
            assert_eq!(supervised_codec(&cfg).err(), Some(floor), "{value}");
        }
    }
    let bump = ConfigError::Invalid {
        key: KEY_RPC_TIMEOUT,
        reason: "must be longer than QFEX's 500 ms speed bump",
    };
    refused_everywhere(
        &with(supervised(SUB), KEY_RPC_TIMEOUT, "500ms"),
        bump,
        "500ms",
        "the speed bump first",
    );
    for (value, ms) in [("1500ms", 1_500), ("2s", 2_000)] {
        let cfg = with(supervised(SUB), KEY_RPC_TIMEOUT, value);
        admitted_everywhere(&cfg, Origins::Production, value);
        let codec = supervised_codec(&cfg).unwrap();
        let settings = codec.settings().unwrap();
        assert_eq!(settings.rpc_timeout(), Duration::from_millis(ms));
    }
    // Both probe modes keep their floor, the speed bump's.
    for cfg in probe_harness::every_mode(SUB) {
        let cfg = with(cfg, KEY_RPC_TIMEOUT, "501ms");
        let probe = probe::mode(&cfg).unwrap().unwrap();
        assert_eq!(probe.rpc_timeout(), Duration::from_millis(501));
    }

    // The mode's reading and the codec's settings are the configuration's.
    let cfg = supervised(SUB);
    let ExecMode::Supervised(read) = probe::exec_mode(&cfg).unwrap() else {
        panic!("not production_supervised");
    };
    assert_eq!(read.settings.page_size(), 1000);
    assert_eq!(
        read.settings.resync_timeout(),
        probe_harness::RESYNC_TIMEOUT
    );
    assert_eq!(read.settings.rpc_timeout(), probe_harness::RPC_TIMEOUT);
    assert_eq!(
        (read.origins, read.rest),
        (Origins::Production, PRODUCTION_REST)
    );
    let codec = supervised_codec(&cfg).unwrap();
    assert_eq!(codec.settings(), Some(read.settings));
    assert!(codec.probe_settings().is_none());
    // The handle must be for the account the configuration binds (decision 0122 item 1).
    let other = TradeAuth::new(&supervised("primary"), secrets()).unwrap();
    assert_eq!(
        QfexExec::supervised(other, &cfg).err(),
        Some(ConfigError::Invalid {
            key: auth::ACCOUNT_KEY,
            reason: "the trade handle was built for another account",
        })
    );
    // A missing or invalid account binding is refused before anything is planned.
    let unbound = dropped(&cfg, auth::ACCOUNT_KEY);
    assert_eq!(
        Qfex.exec_account_key(&unbound),
        Err(ConfigError::Missing(auth::ACCOUNT_KEY))
    );
    assert_eq!(Qfex.exec_account_key(&cfg), Ok(Some(AccountKey::new(9))));
}

// ----- (e) The neighbours, unchanged (items 2 and 15) -----

/// The mode is no probe mode (0132 item 7, 0143 item 2): the probe's own connections and reads,
/// the probe's codec and the codec with no probe mode each refuse it, and the mode's codec
/// refuses a configuration under a probe mode or none. With its mode removed the same
/// configuration is market data only, as before (0132 item 6).
#[test]
fn the_mode_is_no_probe_mode_and_with_no_mode_the_factory_is_market_data_only() {
    let not_a_probe = ConfigError::Invalid {
        key: KEY_EXEC_MODE,
        reason: "production_supervised and production_reconnecting are not probe modes",
    };
    let again = reconnecting(&supervised(SUB)).unwrap();
    for cfg in [supervised(SUB), supervised_loopback(SUB), again] {
        assert_eq!(probe::mode(&cfg), Err(not_a_probe));
        assert_eq!(probe::connections(&cfg).err(), Some(not_a_probe));
        assert_eq!(
            account_reads::subscriptions(&cfg).err(),
            Some(BuildError::Config(not_a_probe))
        );
        let ask = PageAsk::new(10, 0).unwrap();
        assert_eq!(
            account_reads::user_orders(&cfg, ask).err(),
            Some(BuildError::Config(not_a_probe))
        );
        let handle = TradeAuth::new(&cfg, secrets()).unwrap();
        assert_eq!(QfexExec::probe(handle, &cfg).err(), Some(not_a_probe));
    }
    // The codec with no probe mode keeps its own rule (decision 0163 item 1).
    let own = ConfigError::Invalid {
        key: KEY_EXEC_MODE,
        reason: "a production mode's codec is QfexExec::supervised",
    };
    let cfg = supervised_loopback(SUB);
    for cfg in [&cfg, &reconnecting(&cfg).unwrap()] {
        assert_eq!(probe::unprobed(cfg).err(), Some(own));
        let handle = TradeAuth::new(cfg, secrets()).unwrap();
        assert_eq!(QfexExec::unprobed(handle, cfg).err(), Some(own));
    }

    // The mode's codec refuses a probe configuration and one with no mode.
    let probe_cfg = probe_harness::loopback(SUB);
    assert_eq!(
        supervised_codec(&probe_cfg).err(),
        Some(ConfigError::Invalid {
            key: KEY_EXEC_MODE,
            reason: "a probe mode's codec is the probe's",
        })
    );
    let bare = dropped(&cfg, KEY_EXEC_MODE);
    assert_eq!(
        supervised_codec(&bare).err(),
        Some(ConfigError::Missing(KEY_EXEC_MODE))
    );
    // The factory builds each mode's codec: the probe's under a probe mode, this one under it.
    assert!(matches!(
        QfexExec::for_mode(TradeAuth::new(&probe_cfg, secrets()).unwrap(), &probe_cfg),
        Ok(codec) if codec.probe_settings().is_some()
    ));
    assert!(matches!(
        QfexExec::for_mode(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg),
        Ok(codec) if codec.probe_settings().is_none() && codec.settings().is_some()
    ));

    // With its mode removed, on production's origins or loopback: market data only.
    for cfg in [supervised(SUB), supervised_loopback(SUB)] {
        let bare = dropped(&cfg, KEY_EXEC_MODE);
        assert_eq!(probe::mode(&bare), Ok(None));
        assert_eq!(probe::exec_mode(&bare), Ok(ExecMode::MarketData));
        let caps = Qfex.caps(&bare).unwrap();
        assert_eq!(caps.exec, None);
        assert_eq!(caps.readiness_ceiling, Readiness::Record);
        assert_eq!(Qfex.plan_exec(&bare), Ok(Vec::new()));
        assert!(Qfex.exec_codec(&bare, secrets()).is_none());
    }
    // A probe configuration still reads as its probe.
    assert!(matches!(
        probe::exec_mode(&probe_cfg),
        Ok(ExecMode::Probe(p)) if p.origins() == Origins::Loopback
    ));
    // The unknown-mode refusal lists the new value.
    let bogus = with(supervised(SUB), KEY_EXEC_MODE, "production_supervised ");
    let want = ConfigError::Invalid {
        key: KEY_EXEC_MODE,
        reason: "expected preprod_probe, production_probe, production_supervised, \
                 production_reconnecting, or no value",
    };
    refused_everywhere(&bogus, want, "", "an unknown mode");
}

// ----- (f) caps_truthful under the mode (decision 0003) -----

/// What the conformance fixtures assume (`tests/conformance/setup.rs`), under the mode on
/// loopback origins: nothing connects.
fn supervised_setup() -> Setup {
    let mut cfg = setup::cfg();
    cfg.insert(KEY_EXEC_MODE, PRODUCTION_SUPERVISED);
    cfg.insert(auth::TRADE_URL, "ws://127.0.0.1:9");
    cfg.insert(KEY_REST_URL, "http://127.0.0.1:9");
    cfg.insert(KEY_MDS_URL, "ws://127.0.0.1:9");
    Setup {
        cfg,
        ..setup::probe()
    }
}

/// `caps_truthful` passes on the factory under the mode, nothing breached: what the caps leave
/// out is refused unsent and what they declare is sent, a placement among it, since neither
/// 0145's refusal nor 0148 item 4's fence applies (item 2). Each command is encoded by a fresh
/// codec, so fence (a) does not reach it; the whole named suite does not run here, since its
/// reconnect check is what fence (a) refuses by design.
#[test]
fn caps_truthful_breaches_nothing_under_production_supervised() {
    let subject = Subject::new(&Qfex, setup::FIXTURES, supervised_setup).unwrap();
    let verdict = suite::caps_truthful(&subject).unwrap_or_else(|f| panic!("{f}"));
    let Verdict::Passed { probed, .. } = verdict else {
        panic!("{verdict:?}");
    };
    for name in [
        "control: a placement",
        "OrderCaps.flag_conflicts has (PostOnly, Ioc)",
        "control: protection (arm)",
        "OrderCaps.cancel_on_disconnect offers no disarm",
        "control: a cancel",
        "control: a query",
    ] {
        assert!(probed.iter().any(|p| p == name), "{name}: {probed:?}");
    }
}

// ----- (g) The record, and the code's citations of it -----

/// Whitespace runs folded into one space, so a phrase wrapped across lines is found.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

/// Decision 0166's text, found by its slug.
fn record() -> String {
    let dir = repo().join("docs/decisions");
    let slug = "qfex-order-entry-is-admitted-on-production-for-owner-supervi";
    let found: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().contains(slug))
        .collect();
    let [path] = found.as_slice() else {
        panic!("{found:?}");
    };
    assert!(
        path.file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("0166-")
    );
    fs::read_to_string(path).unwrap()
}

/// Item 13's synthetic tests of the charges and `RateLimited` replies: each file and the test
/// names the record lists in it.
const RATE_TESTS: &[(&str, &[&str])] = &[
    (
        "crates/venues/fbc-venue-qfex/tests/rate_topology.rs",
        &["private_buckets_share_across_accounts_but_not_provider_users"],
    ),
    (
        "crates/fbc-runtime/src/ratelimit.rs",
        &[
            "one_provider_user_budget_covers_primary_and_subaccounts_across_threads",
            "qfex_provider_refusal_holds_the_shared_bucket_without_spending_cancel_reserve",
            "unknown_provider_echo_holds_frames_even_without_a_matching_bucket",
        ],
    ),
    (
        "crates/fbc-runtime/src/session_core.rs",
        &["provider_rate_effect_updates_the_shared_budget_without_writing_or_answering"],
    ),
    (
        "crates/venues/fbc-venue-qfex/src/rate.rs",
        &[
            "each_mapped_type_has_its_bucket_and_nothing_else_does",
            "only_the_two_documented_forms_give_a_hint",
            "an_echo_is_found_literally_or_behind_ascii_escapes",
        ],
    ),
    (
        "crates/venues/fbc-venue-qfex/tests/private_codec.rs",
        &[
            "every_documented_rate_refusal_holds_the_budget_and_settles_or_reconnects_nothing",
            "a_hold_reaches_the_budget_the_primary_and_its_subaccounts_share",
            "a_frame_kept_whole_answers_live_as_its_blanked_bytes_answer_in_replay",
            "an_auth_failure_a_missing_auth_reply_and_a_malformed_frame_each_end_their_own_epoch_only",
        ],
    ),
    (
        "crates/venues/fbc-venue-qfex/tests/private_orders.rs",
        &[
            "each_supported_place_encodes_the_documented_add_order_frame_for_the_selected_account_with_its_charge",
            "cancel_and_get_order_by_venue_uuid_encode_exactly",
            "the_charges_reach_the_provider_users_shared_buckets",
        ],
    ),
    (
        "crates/venues/fbc-venue-qfex/tests/probe_settle.rs",
        &[
            "an_err_echoing_the_arm_rejects_it_and_a_rate_limited_one_holds_for_its_hint_and_settles_nothing",
            "a_rate_limited_arm_echo_holds_every_frame_budget_for_its_hint_or_the_declared_window",
        ],
    ),
    (
        "crates/venues/fbc-venue-qfex/tests/rate_end_to_end.rs",
        &[
            "every_frame_the_codec_writes_carries_its_documented_weight_in_the_bucket_trade_rate_maps",
            "two_accounts_of_one_provider_user_hold_what_each_refusal_names",
        ],
    ),
];

/// The record's Proof: decision 0166 is found by its slug, accepted and indexed; it names the
/// mode, the trusted snapshot, the 6 s bound, the ceiling and the three fences; it cites the six
/// evidence directories as text; each of item 13's 19 tests is a test where it says; it quotes
/// the owner's answers exactly; and item 11 names the three tickets it amends 0156 item 8 for.
#[test]
fn decision_0166_is_accepted_indexed_and_names_what_the_code_relies_on() {
    let raw = record();
    let text = flat(&raw);
    assert!(raw.contains("\nStatus: accepted\n"));
    let index = fs::read_to_string(repo().join("docs/decisions/README.md")).unwrap();
    assert!(index.contains(
        "- [0166](0166-qfex-order-entry-is-admitted-on-production-for-owner-supervi.md)"
    ));
    for phrase in [
        "`production_supervised`",
        "`SnapshotSource::Trustworthy`",
        "a `snapshot_lag_bound` of 6 s",
        "`Readiness::Record`",
        "**(a) Serves one connection epoch.**",
        "**(b) Starts empty and flat.**",
        "**(c) Takes no filled part from a cancel.**",
        "carries `cum_filled` 0",
        "at least the 1.5 s risk window",
        "`qfex.exec.production_places` is refused",
    ] {
        assert!(text.contains(phrase), "the record lacks: {phrase}");
    }
    for dir in [
        "fixtures/qfex/exec-recorded/arm-production/",
        "fixtures/qfex/exec-recorded/hold-production/",
        "fixtures/qfex/exec-recorded/drop-production/",
        "`places-production/`",
        "`pages-production/`",
        "fixtures/qfex/exec-recorded/trades-by-order-production/",
    ] {
        assert!(text.contains(dir), "the record does not cite {dir}");
    }
    let mut named = 0;
    for (file, tests) in RATE_TESTS {
        assert!(text.contains(file), "the record does not cite {file}");
        let source = fs::read_to_string(repo().join(file)).unwrap();
        for name in *tests {
            assert!(text.contains(&format!("`{name}`")), "{name}");
            assert!(
                source.contains(&format!("fn {name}(")),
                "{file} has no {name}"
            );
            named += 1;
        }
    }
    assert_eq!(named, 19);
    for quote in [
        "\"Yes, wait for it\"",
        "\"Yes, all four\"",
        "\"The named subaccount\"",
        "\"Record (Recommended)\"",
        "\"Approve as drafted (Recommended)\"",
    ] {
        assert!(text.contains(quote), "the record does not quote {quote}");
    }
    let eleven = &text[text.find("11. **0156 item 8, amended**").unwrap()..];
    let eleven = &eleven[..eleven.find("12. **").unwrap()];
    for ticket in ["FBC-a4wm", "FBC-xf9y", "FBC-mfcm"] {
        assert!(eleven.contains(ticket), "item 11 lacks {ticket}");
    }
}

/// The code cites the record where it states the mode, and `src/exec/caps.rs` cites it in the
/// comment above each of `supervised_exec_caps`' two changed fields.
#[test]
fn the_code_cites_decision_0166_where_it_states_the_mode() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for file in [
        "lib.rs",
        "probe.rs",
        "caps.rs",
        "exec/mod.rs",
        "exec/caps.rs",
        "exec/private.rs",
        "exec/resync.rs",
    ] {
        let text = fs::read_to_string(src.join(file)).unwrap();
        assert!(text.contains("0166"), "src/{file} does not cite 0166");
    }
    let caps = fs::read_to_string(src.join("exec/caps.rs")).unwrap();
    let start = caps.find("pub fn supervised_exec_caps").unwrap();
    let end = caps.find("pub fn probe_exec_caps").unwrap();
    assert!(
        start < end,
        "above the probe's caps and their citation scan"
    );
    let lines: Vec<&str> = caps[start..end].lines().collect();
    let mut cited = 0;
    for (at, line) in lines.iter().enumerate() {
        let name = line.trim_start().split(':').next().unwrap_or("");
        if !["snapshot_source", "snapshot_lag_bound"].contains(&name) {
            continue;
        }
        let comment: String = lines[..at]
            .iter()
            .rev()
            .take_while(|above| above.trim_start().starts_with("//"))
            .map(|above| above.to_ascii_lowercase())
            .collect();
        assert!(
            comment.contains("decision 0166"),
            "no citation above {line}"
        );
        cited += 1;
    }
    assert_eq!(cited, 2);
}
