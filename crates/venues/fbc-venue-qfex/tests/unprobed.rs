//! FBC-aecm: QFEX's order-entry codec for a configuration with no probe mode, built ahead of
//! admission (`QfexExec::unprobed`), for FBC-cnyh's record to wire into the production factory.
//!
//! - **The factory is unchanged.** A configuration with no `qfex.exec.mode` still declares
//!   `exec: None`, plans no order entry and builds no codec, so fbc-runtime's `ExecSession`
//!   refuses it (decisions 0117 and 0122, 0143 item 2): the factory never builds this codec.
//! - **Its guard.** With no probe mode the constructor admits only loopback trade and REST
//!   origins, and refuses everything else naming the key, never its value: QFEX's production and
//!   pre-production origins, host names, a probe mode, the place stages' key, a setting missing
//!   or out of range, and a trade handle built for another account (0122 item 1). The probe
//!   modes' own guards are unchanged (0132 item 6, 0143 item 2; `tests/probe_mode.rs`).
//! - **The probe's codec, with no probe-only fence.** Driven input by input, journaled and
//!   replayed (`probe_harness::run_twice_on`), it answers every input as the `preprod_probe` codec
//!   does: authentication, the arm answered by its own echo, the resync's bracket, places
//!   settled on their exact echo with their second phase (decision 0162), cancels by venue id,
//!   reject statuses, fills keyed by their `trade_id`, and an unheld symbol counted (0147), up to
//!   a second epoch's orders' page, after which the probe reads the trades from its start time
//!   and the codec with no probe mode reads decision 0164's, the order it holds by venue id, the
//!   page that answers both giving each the same bracket (its item 10; the rest of that read in
//!   `tests/unprobed_resync.rs`); an echo of a place that is not its own exactly (re-cased,
//!   escaped, or on another held symbol) answers nothing (FBC-jdj7). Under
//!   `production_probe` with `qfex.exec.production_places` the same places above the minimum are
//!   refused unsent (0145, 0148 item 4); with no probe mode a place meets no place-stage fence,
//!   and what `order.rs` refuses in every mode, the instrument's listed shapes (0136) among it,
//!   still refuses.
//! - **Against the conformance stub.** An `ExecSession` runs the codec, through a factory of the
//!   test's own, against `fbc-conformance`'s stub on 127.0.0.1 answering as
//!   `tests/conformance/setup.rs` says QFEX does, every order command built and authorized by
//!   fbc-oms (decision 0045): it authenticates, arms, resyncs, settles a post-only place above
//!   the instrument's minimum size and cancels it by venue id. And the named suite runs on that
//!   factory with every check passing, `caps_truthful` breaching nothing.
//!
//! The test factory is QFEX's but for order entry: it declares the probe's `ExecCaps`
//! (`probe_exec_caps`, FBC-jdj7's caps from the place stages' captures; FBC-cnyh's record decides
//! what the production factory is to declare, its resync's snapshot source among it), plans the
//! one trade socket and builds the codec with no probe mode, each only for a configuration the
//! codec's guard admits (`probe::unprobed`). The codec reads no caps: fbc-oms, the session's gates
//! and `caps_truthful` judge it against them.
//!
//! Decision 0122 item 4 reads: "A factory can construct the private plan and codec for offline
//! synthetic proof, but no `ExecSession` can open it until a later decision establishes complete
//! order/fill/resync truth, private conformance, human review and owner-authorized provider
//! acceptance." The sessions here open no plan of QFEX's factory, which plans none: they open the
//! test factory's plan, a loopback stub alone, never a QFEX host, and the codec refuses every
//! origin but loopback. Decision 0163 item 4 reads that as the item's offline synthetic proof,
//! with the private conformance the item names among what a later decision needs, and its item 3
//! lets this codec arm and keep its epoch open, as the probe's does.
//!
//! Every key, account, id and frame here is synthetic, built from the shapes QFEX's pages show.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
#[path = "clustered_move/glue.rs"]
mod glue;

#[allow(dead_code)]
mod unprobed_venue;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use fbc_conformance::suite::{self, Answer, Setup, Subject, Verdict};
use fbc_conformance::{Frame, Responder, Step as WsStep, StubServer, WsScript};
use fbc_core::{
    AccountKey, AckLevel, CidMatch, CidMint, ConfigError, ConnKey, ConnState, CtxCall, Effect,
    Envelope, ExecCodec, ExecEvent, FieldUnit, InstrumentId, ItemRef, Lots, NamespaceLease,
    NewOrder, NotSentReason, OpKind, OrderKind, OrderShapes, RateCharge, Readiness, RejectKind,
    RpcId, Side, SignedLots, SpecTable, SubmitHandle, SubmitOutcome, TagSet, Ticks, Tif,
    TrafficClass, VenueCommand, VenueConfig, VenueError, VenueFactory, VenueOrderState, WallNs,
    WireSlice, encode_cid,
};
use fbc_oms::CancelChoice;
use fbc_runtime::{ExecControl, ExecHandler, ExecSession, ExecSessionError};
use fbc_venue_qfex::account_reads::{self, PageAsk};
use fbc_venue_qfex::auth::{self, TradeAuth};
use fbc_venue_qfex::exec::{
    ARM, CLIENT_ID_FORMAT, QfexExec, QfexExecCounts, REJECTS, ResyncEvidence, TRADE, TRADES_WEIGHT,
};
use fbc_venue_qfex::probe::{
    self, ExecMode, KEY_EXEC_MODE, KEY_HISTORY_REREAD, KEY_HISTORY_WAIT, KEY_PAGE_SIZE,
    KEY_PRODUCTION_PLACES, KEY_RESYNC_TIMEOUT, KEY_RPC_TIMEOUT, PREPROD_MDS, PREPROD_PROBE,
    PREPROD_REST, PREPROD_TRADE, PROBE_PLACE_STAGES, PRODUCTION_MDS, PRODUCTION_PROBE,
    PRODUCTION_RECONNECTING, PRODUCTION_REST, PRODUCTION_SUPERVISED, PRODUCTION_TRADE,
};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_URL, Qfex};
use serde_json::Value;

use glue::{Glue, GlueHandler};
use probe_harness::{
    ARM_ON, DISARM, NS, Out, RESYNC_TIMEOUT, RPC_TIMEOUT, Step, ack, authenticate, cancel, cids,
    encode, encode_on, epoch, fill_frame, gtc, loopback, order_frame, position_frame, probe_on,
    production_loopback, query, quoted, refused, run_twice_on, secrets, spec, venue_id, wire_cid,
    with,
};
use unprobed_venue::{
    Dir, UnprobedVenue, ladder, registry, session_config, setup_cfg, unprobed, unprobed_codec,
    unprobed_on,
};

// ----- (a) The factory still declares exec: None -----

/// The done line's factory half: for the very configuration the codec is built from below, and
/// again on QFEX's production and pre-production origins, QFEX's factory declares `exec: None`
/// at readiness `Record`, plans no order entry and builds no codec, so fbc-runtime's session
/// refuses it; the constructor alone builds the codec, its settings the configuration's.
#[test]
fn the_factory_still_declares_exec_none_and_builds_no_codec_for_a_no_probe_configuration() {
    let on_qfex = [
        unprobed_on("primary", PRODUCTION_TRADE, PRODUCTION_REST, PRODUCTION_MDS),
        unprobed_on(probe_harness::SUB, PREPROD_TRADE, PREPROD_REST, PREPROD_MDS),
    ];
    for cfg in [unprobed("primary"), unprobed(probe_harness::SUB)]
        .into_iter()
        .chain(on_qfex)
    {
        assert_eq!(probe::mode(&cfg), Ok(None));
        let caps = Qfex.caps(&cfg).unwrap();
        assert_eq!(caps.exec, None);
        assert_eq!(caps.readiness_ceiling, Readiness::Record);
        assert_eq!(Qfex.plan_exec(&cfg), Ok(Vec::new()));
        assert!(Qfex.exec_codec(&cfg, secrets()).is_none());
        // The account binding is read as before (decision 0122).
        let key = if cfg.get(auth::ACCOUNT_ID) == Some("primary") {
            4
        } else {
            9
        };
        assert_eq!(Qfex.exec_account_key(&cfg), Ok(Some(AccountKey::new(key))));
    }

    // fbc-runtime's session refuses QFEX's factory on it: it takes no orders.
    let cfg = setup_cfg(
        "ws://127.0.0.1:9001",
        "http://127.0.0.1:9002",
        "ws://127.0.0.1:9003",
    );
    let mut config = session_config(&UnprobedVenue, &cfg);
    config.venue = &Qfex;
    match ExecSession::new(config, Quiet) {
        Err(ExecSessionError::NoOrderEntry) => {}
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("a session opened QFEX's factory with no probe mode"),
    }

    // The constructor builds the codec from the same configuration: its settings are the
    // configuration's, and it is no probe.
    for account in ["primary", probe_harness::SUB] {
        let codec = unprobed_codec(&unprobed(account));
        let settings = codec.settings().unwrap();
        assert_eq!(settings.page_size(), 1000);
        assert_eq!(settings.resync_timeout(), RESYNC_TIMEOUT);
        assert_eq!(settings.rpc_timeout(), RPC_TIMEOUT);
        assert!(codec.probe_settings().is_none());
        // The probe's settings, read by the same rule.
        let probe = probe_on(&loopback(account));
        assert_eq!(probe.settings(), Some(settings));
        assert_eq!(probe.probe_settings().unwrap().settings(), settings);
    }
    // The recording-only codec has none.
    assert!(
        probe_harness::recording(&unprobed("primary"))
            .settings()
            .is_none()
    );

    // The test factory declares exactly what the probe modes declare.
    assert_eq!(
        UnprobedVenue.caps(&unprobed("primary")),
        Qfex.caps(&loopback("primary"))
    );
}

/// A handler hearing nothing: [`ExecSession::new`] refuses before it is used.
struct Quiet;

impl ExecHandler for Quiet {
    fn on_exec(&mut self, _env: Envelope<ExecEvent>) {}
}

// ----- (b) The constructor's guard -----

/// What the constructor refuses `cfg` with, its handle built from a valid configuration of the
/// primary account; and that the refusal names `value` nowhere.
fn refusal(cfg: &VenueConfig, value: &str) -> ConfigError {
    let auth = TradeAuth::new(&unprobed("primary"), secrets()).unwrap();
    let err = QfexExec::unprobed(auth, cfg).err().expect("refused");
    assert!(
        value.is_empty() || !format!("{err:?} {err}").contains(value),
        "{err:?} names {value}"
    );
    err
}

/// Refused as invalid, naming `key`.
fn invalid(cfg: &VenueConfig, key: &str, value: &str) {
    match refusal(cfg, value) {
        ConfigError::Invalid { key: named, .. } => assert_eq!(named, key, "{value}"),
        other => panic!("{key}: {other:?}"),
    }
}

/// Refused as missing, naming `key`.
fn missing(cfg: &VenueConfig, key: &'static str) {
    assert_eq!(refusal(cfg, ""), ConfigError::Missing(key));
}

#[test]
fn the_unprobed_constructor_admits_loopback_origins_alone_and_refuses_the_rest_naming_the_key() {
    let primary = unprobed("primary");
    // Admitted: any loopback address, IPv4 or IPv6, plain or secure, a trailing `/` ignored;
    // the market-data origin is not read.
    for (trade, rest, mds) in [
        (
            "ws://127.0.0.1:9001",
            "http://127.0.0.1:9002",
            "ws://127.0.0.1:9003",
        ),
        ("wss://127.1.2.3", "https://127.0.0.1/", PRODUCTION_MDS),
        ("ws://[::1]:9001/", "http://[::1]:9002", PREPROD_MDS),
        ("wss://[::1]", "https://[::1]:443", "wss://example.invalid"),
    ] {
        let cfg = unprobed_on("primary", trade, rest, mds);
        let read = probe::unprobed(&cfg).unwrap();
        assert_eq!(read.rest, rest.strip_suffix('/').unwrap_or(rest));
        assert_eq!(read.account, AccountKey::new(4));
        assert_eq!(read.settings, unprobed_codec(&primary).settings().unwrap());
        unprobed_codec(&cfg);
    }

    // Refused, naming the origin's key: QFEX's own origins, either environment's, host names,
    // other addresses, other schemes, and anything past the authority.
    let trades = [
        PRODUCTION_TRADE,
        PREPROD_TRADE,
        "wss://localhost:9001",
        "ws://localhost:9001",
        "wss://10.0.0.1:9001",
        "ws://127.0.0.1:9001/path",
        "http://127.0.0.1:9001",
        "ws://[::2]:9001",
        "ws://127.0.0.1:0",
    ];
    for trade in trades {
        let cfg = with(primary.clone(), auth::TRADE_URL, trade);
        invalid(&cfg, auth::TRADE_URL, trade);
    }
    let rests = [
        PRODUCTION_REST,
        PREPROD_REST,
        "https://localhost:9002",
        "http://192.168.1.1:9002",
        "http://127.0.0.1:9002/user",
        "ws://127.0.0.1:9002",
    ];
    for rest in rests {
        let cfg = with(primary.clone(), KEY_REST_URL, rest);
        invalid(&cfg, KEY_REST_URL, rest);
    }

    // Either probe mode, even on loopback origins, is the probe's codec; an unknown mode and the
    // place stages' key with no mode are refused as the factory refuses them (0148 item 4).
    for mode in [PREPROD_PROBE, PRODUCTION_PROBE, "live"] {
        invalid(
            &with(primary.clone(), KEY_EXEC_MODE, mode),
            KEY_EXEC_MODE,
            mode,
        );
    }
    let places = with(primary.clone(), KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES);
    invalid(&places, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES);

    // Its settings, each required, by 0132 item 6's rules.
    for (key, value) in [
        (KEY_PAGE_SIZE, "0"),
        (KEY_PAGE_SIZE, "1001"),
        (KEY_PAGE_SIZE, "01"),
        (KEY_RESYNC_TIMEOUT, "0s"),
        (KEY_RESYNC_TIMEOUT, "30"),
        (KEY_RPC_TIMEOUT, "500ms"),
        (KEY_RPC_TIMEOUT, "-1s"),
    ] {
        invalid(&with(primary.clone(), key, value), key, "");
    }
    let without = |gone: &str| {
        let mut cfg = VenueConfig::new();
        for key in [
            auth::TRADE_URL,
            KEY_REST_URL,
            KEY_MDS_URL,
            KEY_PAGE_SIZE,
            KEY_RESYNC_TIMEOUT,
            KEY_RPC_TIMEOUT,
            auth::ACCOUNT_ID,
            auth::ACCOUNT_KEY,
            auth::PUBLIC_KEY,
        ] {
            if key != gone {
                cfg.insert(key, primary.get(key).unwrap());
            }
        }
        cfg
    };
    for key in [
        auth::TRADE_URL,
        KEY_REST_URL,
        KEY_PAGE_SIZE,
        KEY_RESYNC_TIMEOUT,
        KEY_RPC_TIMEOUT,
        auth::ACCOUNT_ID,
        auth::ACCOUNT_KEY,
    ] {
        missing(&without(key), key);
    }
    // Neither the market-data origin nor the public key is the guard's to read: the factory's
    // market data reads the one, and src/auth's handle the other.
    unprobed_codec(&without(KEY_MDS_URL));
    assert!(probe::unprobed(&without(auth::PUBLIC_KEY)).is_ok());

    // The provider account and the consumer's key (decision 0122 item 1).
    invalid(
        &with(primary.clone(), auth::ACCOUNT_ID, "Primary"),
        auth::ACCOUNT_ID,
        "",
    );
    invalid(
        &with(primary.clone(), auth::ACCOUNT_KEY, "04"),
        auth::ACCOUNT_KEY,
        "",
    );
    // A handle built for another account key, or for the primary account where the
    // configuration selects a subaccount under the same key.
    invalid(
        &with(primary.clone(), auth::ACCOUNT_KEY, "5"),
        auth::ACCOUNT_KEY,
        "",
    );
    let sub_same_key = with(unprobed(probe_harness::SUB), auth::ACCOUNT_KEY, "4");
    invalid(&sub_same_key, auth::ACCOUNT_KEY, probe_harness::SUB);
    let sub = unprobed(probe_harness::SUB);
    let auth = TradeAuth::new(&sub, secrets()).unwrap();
    let cfg = with(primary.clone(), auth::ACCOUNT_KEY, "9");
    assert!(matches!(
        QfexExec::unprobed(auth, &cfg).err(),
        Some(ConfigError::Invalid {
            key: auth::ACCOUNT_KEY,
            ..
        })
    ));

    // The test's factory guards as the constructor does, so its plan never names an origin the
    // constructor refuses: for QFEX's own origins, another host and a probe mode it plans no
    // trade socket and declares no order entry, naming the key the constructor names.
    for (cfg, key) in [
        (
            unprobed_on("primary", PRODUCTION_TRADE, PRODUCTION_REST, PRODUCTION_MDS),
            auth::TRADE_URL,
        ),
        (
            with(primary.clone(), auth::TRADE_URL, "wss://example.invalid"),
            auth::TRADE_URL,
        ),
        (
            with(primary.clone(), KEY_REST_URL, PREPROD_REST),
            KEY_REST_URL,
        ),
        (loopback("primary"), KEY_EXEC_MODE),
    ] {
        let planned = UnprobedVenue.plan_exec(&cfg);
        assert!(
            matches!(
                &planned,
                Err(VenueError::Config(ConfigError::Invalid { key: named, .. })) if *named == key
            ),
            "{key}: {planned:?}"
        );
        let declared = UnprobedVenue.caps(&cfg);
        assert!(
            matches!(&declared, Err(ConfigError::Invalid { key: named, .. }) if *named == key),
            "{key}: {declared:?}"
        );
    }
}

// ----- (c) The probe's codec, with no probe-only fence -----

/// The venue order ids of the script's five places.
const ORDERS: [&str; 5] = [
    "2f05173c-992a-426b-bcaf-6b341644bb62",
    "3a16284d-0a3b-437c-8d0b-7c452755cc73",
    "4b27395e-1b4c-448d-9e1c-8d563866dd84",
    "5c384a6f-2c5d-459e-af2d-9e674977ee95",
    "7e5a6c81-4e7f-47af-b02f-b08967991fb7",
];

/// The venue order id of the echoes that are not our place's exactly.
const STRAY: &str = "6d495b70-3d6e-46af-b01e-af7856880fa6";

/// A second instrument the script's spec table holds, so an echo naming it is of a held symbol.
const OTHER: &str = "XMPL-USD";

/// The script's spec table: `AAPL-USD`, the places' instrument, and [`OTHER`].
fn two_symbols() -> SpecTable {
    let mut specs = probe_harness::specs();
    specs.insert(probe_harness::spec_for(OTHER, InstrumentId::new(8)));
    specs
}

/// `GET /user/positions`: the account flat.
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;
/// An empty `get_user_orders` page.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;

/// Our `n`th place of 1.00 at 200.50 on `AAPL-USD`, of the shape `post_only` and `tif` give: a
/// hundred times the instrument's minimum size.
fn place(n: usize, post_only: bool, tif: Tif) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid: cids()[n],
        post_only,
        tif,
        ..gtc()
    })
}

/// An `order_response` of our `n`th order under the venue id `vid`, at 200.50, with `changes`.
fn ours(n: usize, vid: &str, changes: &[(&str, Option<&str>)]) -> Step {
    let (cid, vid) = (quoted(&wire_cid(n)), quoted(vid));
    let mut all = vec![
        ("client_order_id", Some(cid.as_str())),
        ("order_id", Some(vid.as_str())),
        ("price", Some("200.5")),
    ];
    all.extend_from_slice(changes);
    Step::Frame(order_frame(&all))
}

/// The script both codecs are driven by (the module documentation).
fn script() -> Vec<Step> {
    let status = |s: &str| quoted(s);
    let (cancelled, filled) = (status("CANCELLED"), status("FILLED"));
    let reject = status(REJECTS[0].0);
    let alo = Some(r#""ALO""#);
    // Each request's own `request_id` (decision 0177).
    let request = |n: u32| quoted(&format!("0000ffff-0000-4000-8000-{n:012x}"));
    let (gtc, crossing, our_cancel) = (request(1), request(2), request(3));
    let (our_cid_2, order_2) = (quoted(&wire_cid(2)), quoted(ORDERS[2]));
    let no_such = format!(
        r#"{{"order_response":{{"order_id":{},"status":"NO_SUCH_ORDER"}}}}"#,
        quoted(ORDERS[1])
    );
    let trades = format!(
        concat!(
            r#"{{"user_trades_response":[{{"trade_id":"77777777-7777-4777-8777-777777777777","#,
            r#""symbol":"AAPL-USD","price":200.5,"quantity":1.0,"aggressor_side":"BUY","#,
            r#""order_id":{},"fee":0.002,"timestamp":1760000009,"client_order_id":{}}}]}}"#,
        ),
        quoted(ORDERS[4]),
        quoted(&wire_cid(4)),
    );
    // Echoes of our first place's client id that are not its own exactly: the id upper-cased,
    // its first character written as an escape, and the id exact on another held symbol.
    let upper = quoted(&wire_cid(0).to_uppercase());
    assert_ne!(
        upper,
        quoted(&wire_cid(0)),
        "a client id with a letter to re-case"
    );
    let escaped = {
        let wire = wire_cid(0);
        let first = wire.chars().next().unwrap();
        format!(
            r#""\u{:04x}{}""#,
            u32::from(first),
            &wire[first.len_utf8()..]
        )
    };
    let elsewhere = quoted(OTHER);
    let inexact = |cid: &str, symbol: Option<&str>| {
        let (cid, vid) = (cid.to_owned(), quoted(STRAY));
        let mut all = vec![
            ("client_order_id", Some(cid.as_str())),
            ("order_id", Some(vid.as_str())),
            ("price", Some("200.5")),
        ];
        if let Some(symbol) = symbol {
            all.push(("symbol", Some(symbol)));
        }
        Step::Frame(order_frame(&all))
    };
    let mut steps = epoch(1);
    steps.extend([
        // 5-8: the arm, answered by its own echo; a second arm and a disarm refused unsent.
        Step::Encode(ARM_ON, 1),
        Step::frame(&ack(ARM)),
        Step::Encode(ARM_ON, 2),
        Step::Encode(DISARM, 3),
        // 9-11: the resync's positions read and first page, then its bracket.
        Step::Resync(4),
        Step::Http {
            nth: 0,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
        // 12-17: a limit GTC; three ACKs that are not its own exactly, which answer nothing
        // (FBC-jdj7); its ACK; then the next position of its instrument (0162).
        Step::Encode(place(0, false, Tif::Gtc), 5),
        inexact(&upper, None),
        inexact(&escaped, None),
        inexact(&quoted(&wire_cid(0)), Some(&elsewhere)),
        ours(0, ORDERS[0], &[("request_id", Some(&gtc))]),
        Step::Frame(position_frame(&[])),
        // 18-20: a post-only GTC: its ACK, then a CANCELLED of the same request with nothing
        // filled.
        Step::Encode(place(1, true, Tif::Gtc), 6),
        ours(
            1,
            ORDERS[1],
            &[("request_id", Some(&crossing)), ("type", alo)],
        ),
        ours(
            1,
            ORDERS[1],
            &[
                ("request_id", Some(&crossing)),
                ("type", alo),
                ("status", Some(&cancelled)),
            ],
        ),
        // 21-23: a limit IOC filled whole, then its fill, keyed by its trade id.
        Step::Encode(place(2, false, Tif::Ioc), 7),
        ours(
            2,
            ORDERS[2],
            &[
                ("status", Some(&filled)),
                ("quantity_remaining", Some("0")),
                ("time_in_force", Some(r#""IOC""#)),
            ],
        ),
        Step::Frame(fill_frame(&[
            ("order_id", Some(&order_2)),
            ("client_order_id", Some(&our_cid_2)),
            ("quantity", Some("1.0")),
        ])),
        // 24-25: a limit GTC refused with a reject status.
        Step::Encode(place(3, false, Tif::Gtc), 8),
        ours(3, ORDERS[3], &[("status", Some(&reject))]),
        // 26-29: cancels by venue id: one CANCELLED, one NO_SUCH_ORDER.
        Step::Encode(cancel(ORDERS[0]), 9),
        ours(
            0,
            ORDERS[0],
            &[
                ("request_id", Some(&our_cancel)),
                ("status", Some(&cancelled)),
            ],
        ),
        Step::Encode(cancel(ORDERS[1]), 10),
        Step::frame(&no_such),
        // 30-31: a query by venue id that nothing answers: Unknown at its deadline.
        Step::Encode(query(ORDERS[0]), 11),
        Step::Deadline(11),
        // 32: a position on a symbol the spec table does not hold, counted (0147 item 2).
        Step::Frame(position_frame(&[("symbol", Some(r#""ZZZZ-USD""#))])),
        // 33-35: a limit GTC, its ACK, then its instrument's next position; it stays open.
        Step::Encode(place(4, false, Tif::Gtc), 12),
        ours(4, ORDERS[4], &[]),
        Step::Frame(position_frame(&[])),
    ]);
    // 36-40, then 41-46: a second epoch, armed again, whose resync reads the trades of the
    // orders it holds, its row, of the GTC left open, a replayed fill keyed by its trade id.
    steps.extend(epoch(2));
    steps.extend([
        Step::Encode(ARM_ON, 13),
        Step::frame(&ack(ARM)),
        Step::Resync(14),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
        Step::Frame(trades),
    ]);
    steps
}

/// Whether `out` holds an event `pick` takes.
fn has(out: &Out, pick: impl Fn(&ExecEvent) -> bool) -> bool {
    out.events.iter().any(|(_, e)| pick(e))
}

/// Whether `out` answers request `rpc` with `want`.
fn answers(out: &Out, rpc: u64, want: impl Fn(&SubmitOutcome) -> bool) -> bool {
    has(out, |e| match outcome(e) {
        Some((r, _, outcome)) => r == RpcId(rpc) && want(&outcome),
        None => false,
    })
}

/// `e`'s request, item and outcome, when it is an outcome.
fn outcome(e: &ExecEvent) -> Option<(RpcId, Option<ItemRef>, SubmitOutcome)> {
    match e {
        ExecEvent::Outcome { rpc, item, outcome } => Some((*rpc, item.clone(), outcome.clone())),
        _ => None,
    }
}

fn accepted(ack: AckLevel) -> SubmitOutcome {
    SubmitOutcome::Accepted { ack }
}

fn at(level: AckLevel) -> impl Fn(&SubmitOutcome) -> bool {
    move |o| *o == accepted(level)
}

/// The second epoch's `get_user_orders` page in [`script`].
const SECOND_ORDERS_PAGE: usize = 45;

/// The trades page that answers the second epoch's read in [`script`].
const SECOND_TRADES_PAGE: usize = 46;

/// The reuse proof: one script, live and replayed from its journal, through the codec with no
/// probe mode and through the `preprod_probe` codec on the same loopback origins, gives the same
/// result, events and effects at every step up to the second epoch's orders' page, the same
/// journal and the same nonces asked for, and the same counts but for the trades read and the
/// orders the codec holds, which decision 0164 decides with no probe mode (its item 10); and
/// what it gives is the done line's: authentication, the arm answered by its echo, the resync's
/// bracket, places above the minimum settled as FBC-jdj7 settles them, on their exact echo alone
/// (decision 0162), cancels by venue id, and a fill keyed by its trade id. On that page the probe
/// asks the trades from its start time (decision 0132 item 5), and the codec with no probe mode
/// asks decision 0164's read: the one order it holds with a venue id, the limit GTC left open on
/// the first epoch, by that id with no start time (items 4 and 5), while the order refused by a
/// reject status, which no reply bound to a venue id, is counted and not read. The page that
/// answers both, the GTC's one trade, gives each the same bracket and the same replayed fill
/// (item 6), and the codec with no probe mode then forgets both orders (item 8). In both codecs
/// the IOC filled before its fill came went owing, and the fill released it, with no output of
/// its own (decision 0164 item 3; under the probe, decision 0173 item 3). The other cases of
/// decision 0164's read are held in `tests/unprobed_resync.rs`.
#[test]
fn the_unprobed_codec_answers_every_input_as_the_preprod_probe_codec_does() {
    for account in ["primary", probe_harness::SUB] {
        let steps = script();
        let specs = two_symbols();
        let (codec, outs, disk) =
            run_twice_on(&specs, || unprobed_codec(&unprobed(account)), &steps);
        let (probe, probe_outs, probe_disk) =
            run_twice_on(&specs, || probe_on(&loopback(account)), &steps);
        let alike = outs.iter().zip(&probe_outs).take(SECOND_ORDERS_PAGE);
        for (n, (a, b)) in alike.enumerate() {
            assert_eq!(a, b, "step {n}: {:?}", steps[n]);
        }
        assert_eq!(outs.len(), probe_outs.len());
        assert_eq!(disk.frames, probe_disk.frames);
        assert_eq!(disk.requests, probe_disk.requests);
        assert_eq!(disk.bodies, probe_disk.bodies);
        // Alike but for decision 0164's: the order with no venue id counted, and it and the GTC
        // read by its venue id forgotten at the second ResyncEnd. The IOC went owing until its
        // fill came in both (decision 0173 item 6).
        let mut want: QfexExecCounts = probe.counts();
        want.orders_unbound += 1;
        want.orders_forgotten += 2;
        assert_eq!(codec.counts(), want);
        assert_eq!(probe.counts().orders_owing, 1);
        let evidence = ResyncEvidence {
            start_ts: None,
            ..probe.last_resync().unwrap().clone()
        };
        assert_eq!(codec.last_resync(), Some(&evidence));
        assert!(evidence.finished);
        // The nonces it asks for, the probe codec's: the authentication's two, and the two of
        // the resync's signed positions read (decision 0132 item 5).
        for call in [CtxCall::Open(TRADE), CtxCall::Resync] {
            assert_eq!(codec.nonces_for(call), probe.nonces_for(call), "{call:?}");
        }
        assert_eq!(codec.nonces_for(CtxCall::Open(TRADE)), TradeAuth::NONCES);
        assert_eq!(codec.nonces_for(CtxCall::Resync), TradeAuth::REST_NONCES);

        // Authenticated on the last confirmation; the arm accepted at Final by its echo, and a
        // second arm and a disarm refused unsent.
        let authenticated = |e: &ExecEvent| {
            matches!(
                e,
                ExecEvent::Conn {
                    state: ConnState::Authenticated,
                    ..
                }
            )
        };
        assert!(has(&outs[4], authenticated));
        assert!(answers(&outs[6], 1, at(AckLevel::Final)));
        assert_eq!(outs[7], refused(NotSentReason::Unsupported));
        assert_eq!(outs[8], refused(NotSentReason::Unsupported));
        // The resync's bracket, pushed once both reads answered.
        let bracket: Vec<&ExecEvent> = outs[11].events.iter().map(|(_, e)| e).collect();
        assert!(matches!(
            bracket.as_slice(),
            [ExecEvent::ResyncBegin { .. }, ExecEvent::ResyncEnd]
        ));
        // Every place sent, though each is a hundred times the minimum: no place-stage fence.
        for n in [12, 18, 21, 24, 33] {
            assert!(outs[n].result.is_ok() && outs[n].effects.len() == 1, "{n}");
        }
        // The limit GTC: no echo but its own exactly answers it (FBC-jdj7), then Provisional on
        // its ACK, Final on its instrument's next position.
        for (n, out) in outs.iter().enumerate().take(16).skip(13) {
            assert!(!has(out, |e| outcome(e).is_some()), "{n}: {out:?}");
        }
        assert!(answers(&outs[16], 5, at(AckLevel::Provisional)));
        assert!(answers(&outs[17], 5, at(AckLevel::Final)));
        // The post-only: refused after its ACK as crossing.
        assert!(answers(&outs[19], 6, at(AckLevel::Provisional)));
        assert!(has(&outs[20], |e| matches!(
            e,
            ExecEvent::AsyncReject { op: OpKind::Place, reject, .. }
                if reject.kind == RejectKind::PostOnlyWouldCross
        )));
        // The IOC: Final on its executed status, then its fill keyed by its trade id.
        assert!(answers(&outs[22], 7, at(AckLevel::Final)));
        assert!(has(&outs[23], |e| matches!(e, ExecEvent::Fill(_))));
        // The reject status: the place rejected with the status as its code.
        assert!(answers(&outs[25], 8, |o| matches!(
            o,
            SubmitOutcome::Rejected(r) if r.venue_code.as_deref() == Some(REJECTS[0].0)
        )));
        // Cancels by venue id: accepted at Final, and refused NotFound.
        let by_vid = |out: &Out, rpc: u64, vid: &str| {
            has(out, |e| match outcome(e) {
                Some((r, Some(item), _)) => r == RpcId(rpc) && item.vid == Some(venue_id(vid)),
                _ => false,
            })
        };
        assert!(answers(&outs[27], 9, at(AckLevel::Final)) && by_vid(&outs[27], 9, ORDERS[0]));
        assert!(answers(&outs[29], 10, |o| matches!(
            o,
            SubmitOutcome::Rejected(r) if r.kind == RejectKind::NotFound
        )));
        // The query: Unknown at its deadline.
        assert!(answers(&outs[31], 11, |o| *o == SubmitOutcome::Unknown));
        // The GTC left open: Provisional on its ACK, Final on its instrument's next position.
        assert!(answers(&outs[34], 12, at(AckLevel::Provisional)));
        assert!(answers(&outs[35], 12, at(AckLevel::Final)));
        // The second epoch: armed again. The probe's resync asks the trades from its start
        // time (decision 0132 item 5).
        assert!(answers(&outs[42], 13, at(AckLevel::Final)));
        let [Effect::Send { frame, .. }] = probe_outs[SECOND_ORDERS_PAGE].effects.as_slice() else {
            panic!("{:?}", probe_outs[SECOND_ORDERS_PAGE]);
        };
        let asked = String::from_utf8(frame.bytes().to_vec()).unwrap();
        assert!(asked.contains(r#""start_ts":"#), "{asked}");
        assert!(!asked.contains("order_id"), "{asked}");
        // With no probe mode, decision 0164's read: the GTC's trades by its venue id, from
        // offset 0, with no start time, Safety traffic charged as the probe's page is.
        let body = account_reads::user_trades_by_order_body(
            &venue_id(ORDERS[4]),
            PageAsk::new(1000, 0).unwrap(),
        );
        let by_order = Effect::Send {
            stream: TRADE,
            frame: WireSlice::plain(body.into_bytes()),
            rpc: None,
            class: TrafficClass::Safety,
            charge: RateCharge {
                op: OpKind::Query,
                inst: None,
                weight: TRADES_WEIGHT,
            },
        };
        assert_eq!(outs[SECOND_ORDERS_PAGE].effects, vec![by_order]);
        assert!(outs[SECOND_ORDERS_PAGE].events.is_empty());
        // The page answering both: the same bracket, its one fill the GTC's, replayed.
        assert_eq!(outs[SECOND_TRADES_PAGE], probe_outs[SECOND_TRADES_PAGE]);
        let last: Vec<&ExecEvent> = (outs[SECOND_TRADES_PAGE].events.iter())
            .map(|(_, e)| e)
            .collect();
        let [
            ExecEvent::ResyncBegin { .. },
            ExecEvent::Fill(fill),
            ExecEvent::ResyncEnd,
        ] = last.as_slice()
        else {
            panic!("{last:?}");
        };
        assert!(
            fill.replay && fill.vid() == Some(&venue_id(ORDERS[4])),
            "{fill:?}"
        );
        assert!(outs[SECOND_TRADES_PAGE].effects.is_empty());

        let counts = codec.counts();
        assert_eq!((counts.arm_accepted, counts.resyncs), (2, 2));
        assert_eq!((counts.places_accepted, counts.places_final), (4, 2));
        assert_eq!((counts.places_refused, counts.places_rejected), (1, 1));
        assert_eq!((counts.cancels_accepted, counts.cancels_not_found), (1, 1));
        assert_eq!(counts.unheld, 1);
    }
}

/// The contrast: under `production_probe` with `qfex.exec.production_places`, the same places,
/// each above the minimum, are refused unsent (decisions 0145 and 0148 item 4); with no probe
/// mode each is sent. With no probe mode what the instrument lists still refuses (decision
/// 0136): an IOC on an instrument listing GTC alone is refused `Unsupported` unsent.
#[test]
fn a_place_above_the_minimum_meets_no_stage_fence_and_the_instruments_lists_still_refuse() {
    let staged = with(
        production_loopback("primary"),
        KEY_PRODUCTION_PLACES,
        PROBE_PLACE_STAGES,
    );
    let places = [
        place(0, false, Tif::Gtc),
        place(1, true, Tif::Gtc),
        place(2, false, Tif::Ioc),
    ];
    for (n, cmd) in places.iter().enumerate() {
        let mut fenced = probe_on(&staged);
        authenticate(&mut fenced, 1);
        assert_eq!(
            encode(&mut fenced, cmd, 1),
            refused(NotSentReason::Unsupported),
            "{n}"
        );
        let mut codec = unprobed_codec(&unprobed("primary"));
        authenticate(&mut codec, 1);
        let out = encode(&mut codec, cmd, 1);
        assert!(out.result.is_ok() && out.effects.len() == 1, "{n}: {out:?}");
    }

    let gtc_only = {
        let mut spec = spec();
        spec.order_shapes = Some(OrderShapes {
            kinds: TagSet::of(&[fbc_core::OrderKindTag::Limit]),
            post_only: true,
            tifs: TagSet::of(&[Tif::Gtc]),
        });
        let mut specs = SpecTable::new();
        specs.insert(spec);
        specs
    };
    let mut codec = unprobed_codec(&unprobed("primary"));
    authenticate(&mut codec, 1);
    assert_eq!(
        encode_on(&mut codec, &places[2], 1, &gtc_only),
        refused(NotSentReason::Unsupported)
    );
    let out = encode_on(&mut codec, &places[0], 2, &gtc_only);
    assert!(out.result.is_ok() && out.effects.len() == 1, "{out:?}");
}

// ----- (d) A session against the conformance stub -----

/// What the session's handler heard, in order, beside the glue routing it into fbc-oms.
#[derive(Clone, Default)]
struct Heard(Rc<RefCell<Vec<ExecEvent>>>);

impl Heard {
    fn events(&self) -> Vec<ExecEvent> {
        self.0.borrow().clone()
    }

    fn any(&self, pick: impl Fn(&ExecEvent) -> bool) -> bool {
        self.0.borrow().iter().any(pick)
    }
}

/// The session's handler: what it heard, then the glue's routing into the registry.
struct Handler {
    heard: Heard,
    glue: GlueHandler,
    ended: Rc<RefCell<Vec<ConnKey>>>,
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.0.borrow_mut().push(env.body.clone());
        self.glue.on_exec(env);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.ended.borrow_mut().push(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.glue.submitted(handle);
    }
}

/// What the session showed so far, for a wait's failure: what its handler heard, the glue's
/// problems and the epochs that ended.
struct Watch {
    heard: Heard,
    glue: Rc<RefCell<Glue>>,
    ended: Rc<RefCell<Vec<ConnKey>>>,
}

impl Watch {
    /// What went wrong so far, if anything: a problem the glue met (a request reported not sent
    /// among them), an epoch that ended, or an answer refusing a request or leaving it unknown.
    fn trouble(&self) -> Option<String> {
        let problems = self.glue.borrow().problems.clone();
        if !problems.is_empty() {
            return Some(format!("the glue's problems: {problems:?}"));
        }
        let ended = self.ended.borrow().clone();
        if !ended.is_empty() {
            return Some(format!("epochs ended: {ended:?}"));
        }
        self.heard.0.borrow().iter().find_map(|e| match e {
            ExecEvent::Outcome {
                outcome: SubmitOutcome::Accepted { .. },
                ..
            } => None,
            ExecEvent::Outcome { .. } | ExecEvent::AsyncReject { .. } => Some(format!("{e:?}")),
            _ => None,
        })
    }

    /// Lets the session run until `done`. It fails at once on [`Watch::trouble`], and after
    /// 30 s, each time with everything the handler heard, so a regression fails saying why
    /// instead of hanging.
    async fn until(&self, what: &str, done: impl Fn() -> bool) {
        let end = tokio::time::Instant::now() + Duration::from_secs(30);
        while !done() {
            let late = tokio::time::Instant::now() >= end;
            let why = self
                .trouble()
                .or_else(|| late.then(|| "not within 30 s".to_owned()));
            if let Some(why) = why {
                panic!("{what}: {why}\nheard: {:#?}", self.heard.events());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// The frames the stub received on its one connection, as JSON.
fn received(server: &StubServer) -> Vec<Value> {
    let conns = server.connections();
    assert_eq!(conns.len(), 1, "one connection");
    (conns[0].received.iter())
        .map(|f| match f {
            Frame::Text(t) => serde_json::from_str(t).unwrap(),
            Frame::Binary(_) => panic!("a binary frame"),
        })
        .collect()
}

/// The done line's stub half: an `ExecSession` runs the codec with no probe mode, through the
/// test's factory, against the conformance stub on 127.0.0.1 answering as QFEX does
/// (`tests/conformance/setup.rs`): it authenticates, the arm is answered by its echo, the
/// resync's bracket comes, a post-only place of three times the instrument's minimum size,
/// authorized by fbc-oms, is settled as FBC-jdj7 settles it (Provisional on its `ACK`, Final on
/// its instrument's next position, decision 0162), and its cancel by venue id is accepted at
/// Final and ends the order.
#[tokio::test]
async fn an_unprobed_session_against_the_conformance_stub_settles_a_place_and_its_cancel() {
    let stub = setup::order_entry();
    let mut steps = vec![WsStep::Accept];
    for with in &stub.opening {
        let with = with.clone();
        steps.push(WsStep::Respond { conn: 0, with });
    }
    // The place, then its cancel, each accepted.
    for _ in 0..2 {
        let reply = stub.reply.clone();
        let with = Responder::new(move |frame| reply.reply(frame, &[Answer::Accept]));
        steps.push(WsStep::Respond { conn: 0, with });
    }
    let server = StubServer::start(WsScript::new(steps), stub.http)
        .await
        .unwrap();
    let ws = server.ws_url("");
    let cfg = setup_cfg(&ws, &server.http_url(""), &ws);
    assert_eq!(probe::mode(&cfg), Ok(None));
    assert!(Qfex.exec_codec(&cfg, secrets()).is_none());

    let dir = Dir(std::env::temp_dir().join(format!("fbc-qfex-aecm-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    let config = session_config(&UnprobedVenue, &cfg);
    let acct = config.acct;
    let order = UnprobedVenue.caps(&cfg).unwrap().exec.unwrap().order;
    let glue = Rc::new(RefCell::new(Glue::new(
        registry(&order, acct, &dir.0),
        order.clone(),
        ladder(),
    )));
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let heard = Heard::default();
    let ended = Rc::new(RefCell::new(Vec::new()));
    let handler = Handler {
        heard: heard.clone(),
        glue: GlueHandler(Rc::clone(&glue)),
        ended: Rc::clone(&ended),
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    let cid = mint.mint().unwrap();
    let mut control: Option<ExecControl> = Some(control);

    let watch = Watch {
        heard: heard.clone(),
        glue: Rc::clone(&glue),
        ended: Rc::clone(&ended),
    };
    let mut rpcs = (RpcId(0), RpcId(0));
    let script = async {
        watch
            .until("the session may place", || orders.may_place())
            .await;
        let new = NewOrder {
            cid,
            inst: setup::XMPL,
            side: Side::Buy,
            qty: Lots::new(3).unwrap(),
            kind: OrderKind::Limit { px: Ticks(20_050) },
            tif: Tif::Gtc,
            channel: fbc_core::Channel::Public,
            post_only: true,
            reduce_only: false,
            reducing: false,
        };
        let auth = {
            let mut g = glue.borrow_mut();
            let cmd = g.reg.place(new).unwrap();
            g.reg.authorize(acct, cmd).unwrap()
        };
        let placed = glue.borrow_mut().submit(&orders, auth);
        let settled = |rpc: RpcId, ack: AckLevel| {
            let heard = heard.clone();
            move || {
                heard.any(|e| outcome(e).is_some_and(|(r, _, o)| r == rpc && o == accepted(ack)))
            }
        };
        watch
            .until("the place's final phase", settled(placed, AckLevel::Final))
            .await;

        let auth = {
            let mut g = glue.borrow_mut();
            let CancelChoice::Send(cmd) = g.reg.cancellable(cid).unwrap().cancel(&order) else {
                panic!("the place's cancel waits for its acknowledgement");
            };
            g.reg.authorize(acct, cmd).unwrap()
        };
        let cancelled = glue.borrow_mut().submit(&orders, auth);
        watch
            .until("the cancel's answer", settled(cancelled, AckLevel::Final))
            .await;
        watch
            .until("the order's end", || {
                heard.any(|e| {
                matches!(e, ExecEvent::Order(u) if matches!(u.state, VenueOrderState::Canceled(_)))
            })
            })
            .await;
        rpcs = (placed, cancelled);
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    server.finished().await.unwrap();
    let (placed, cancelled) = rpcs;

    // What the handler heard: authenticated, the arm accepted by its echo and the resync's
    // bracket, in the session's order, then the place and its cancel.
    let events = heard.events();
    assert_eq!(
        events.first(),
        Some(&ExecEvent::Conn {
            stream: TRADE,
            state: ConnState::Authenticated
        })
    );
    let arm = (events.iter()).position(|e| {
        outcome(e).is_some_and(|(rpc, item, o)| {
            item.is_none() && o == accepted(AckLevel::Final) && rpc != placed && rpc != cancelled
        })
    });
    let begin = (events.iter()).position(|e| matches!(e, ExecEvent::ResyncBegin { .. }));
    let end = (events.iter()).position(|e| *e == ExecEvent::ResyncEnd);
    let (arm, begin, end) = (arm.unwrap(), begin.unwrap(), end.unwrap());
    assert!(begin < end && arm < 4 && end < 4, "{events:#?}");
    // The place: Provisional on its ACK, its item naming our client id and the stub's venue id.
    let Some((rpc, Some(item), first)) = outcome(&events[4]) else {
        panic!("{events:#?}");
    };
    assert_eq!(rpc, placed);
    assert_eq!(first, accepted(AckLevel::Provisional));
    assert_eq!((item.idx, item.cid), (0, Some(cid)));
    let vid = item.vid.clone().expect("the ACK's order_id");
    // Then the order open, Final on its instrument's next position (0162), the position; the
    // cancel accepted at Final naming the order by its venue id, the order ended, the position.
    let [
        ExecEvent::Order(open),
        place_final,
        ExecEvent::Position {
            inst: first_inst,
            qty: first_qty,
            ..
        },
        cancel_final,
        ExecEvent::Order(gone),
        ExecEvent::Position {
            inst: last_inst,
            qty: last_qty,
            ..
        },
    ] = &events[5..]
    else {
        panic!("{events:#?}");
    };
    assert_eq!(open.state, VenueOrderState::Open);
    assert_eq!(open.cid, Some(CidMatch::Ours(cid)));
    assert_eq!(open.vid.as_ref(), Some(&vid));
    assert_eq!(open.qty, Some(Lots::new(3).unwrap()));
    assert_eq!(open.post_only, Some(true));
    assert_eq!(
        outcome(place_final),
        Some((placed, Some(item.clone()), accepted(AckLevel::Final)))
    );
    let by_vid = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid.clone()),
    };
    assert_eq!(
        outcome(cancel_final),
        Some((cancelled, Some(by_vid), accepted(AckLevel::Final)))
    );
    assert!(
        matches!(gone.state, VenueOrderState::Canceled(_)),
        "{gone:?}"
    );
    assert_eq!(gone.vid.as_ref(), Some(&vid));
    for (inst, qty) in [(first_inst, first_qty), (last_inst, last_qty)] {
        assert_eq!((*inst, *qty), (setup::XMPL, SignedLots(0)));
    }

    // What the stub received: the authentication, three subscriptions, the arm byte for byte
    // and the resync's first page, then one add_order above the minimum under our client id and
    // one cancel_order naming the ACK's order_id by its venue id.
    let frames = received(&server);
    let kinds: Vec<&str> = (frames.iter())
        .map(|f| f["type"].as_str().unwrap())
        .collect();
    let mut opening = kinds[..6].to_vec();
    opening.sort_unstable();
    assert_eq!(
        opening,
        [
            "auth",
            "cancel_on_disconnect",
            "get_user_orders",
            "subscribe",
            "subscribe",
            "subscribe"
        ]
    );
    assert_eq!(kinds[6..], ["add_order", "cancel_order"]);
    let conns = server.connections();
    assert!(conns[0].received.contains(&Frame::text(ARM)));
    let add = &frames[6]["params"];
    let wire = encode_cid(&CLIENT_ID_FORMAT, cid).unwrap();
    assert_eq!(add["client_order_id"], wire.as_str());
    assert_eq!(add["order_type"], "ALO");
    assert_eq!(add["order_time_in_force"], "GTC");
    // Three lots of 0.01: above the instrument's minimum of one.
    assert_eq!(setup::spec().min_size, Lots::new(1).unwrap());
    assert_eq!(add["quantity"].to_string(), "0.03");
    let cancel = &frames[7]["params"];
    assert_eq!(cancel["order_id"], vid.as_str());
    assert_eq!(cancel["cancel_order_id_type"], "order_id");

    // One connection, no epoch ended before the stop, nothing the glue could not apply, and the
    // order ended in fbc-oms.
    assert!(ended.borrow().len() <= 1);
    let glue = glue.borrow();
    assert!(glue.problems.is_empty(), "{:?}", glue.problems);
    assert!(glue.reg.get(cid).unwrap().state().is_terminal());
}

// ----- (e) The named suite on the codec with no probe mode -----

/// What the conformance fixtures assume (`tests/conformance/setup.rs`), but with no probe mode,
/// on loopback origins: each order-entry check points them at its stub, and nothing else
/// connects.
fn unprobed_setup() -> Setup {
    Setup {
        cfg: setup_cfg("ws://127.0.0.1:9", "http://127.0.0.1:9", "ws://127.0.0.1:9"),
        ..setup::probe()
    }
}

fbc_conformance::suite! {
    factory: UnprobedVenue,
    fixtures: "../../../fixtures/qfex/conformance",
    setup: unprobed_setup,
}

/// With no probe mode a place meets no place-stage fence: `caps_truthful` passes on the probe's
/// caps with nothing breached, its placement control and declared flag conflict answered as the
/// caps say, where `production_probe` breaches both (`tests/conformance.rs`).
#[test]
fn caps_truthful_breaches_nothing_with_no_probe_mode_its_placement_control_sent() {
    let subject = Subject::new(&UnprobedVenue, setup::FIXTURES, unprobed_setup).unwrap();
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

// ----- (f) Decision 0174's history keys -----

/// `cfg` with both history keys: `reread` between reads, `wait` the bound.
fn keyed(cfg: VenueConfig, reread: &str, wait: &str) -> VenueConfig {
    with(
        with(cfg, KEY_HISTORY_REREAD, reread),
        KEY_HISTORY_WAIT,
        wait,
    )
}

/// Decision 0174 items 1 and 2: the history keys, both or neither, each a positive whole `<n>ms`
/// or `<n>s` and the reread no longer than the wait, are read only where the codec with no mode
/// reads its settings (`probe::unprobed`); with no mode the factory accepts them unread, its
/// market-data-only answer unchanged; and under every mode either key is refused, naming the
/// key and never its value, by the factory and by every constructor.
#[test]
fn the_history_keys_are_optional_with_no_mode_and_refused_under_every_mode() {
    // The schema names both, as it names the codec's other durations.
    let schema = Qfex.config_schema();
    assert_eq!(schema[0].key, KEY_MDS_URL);
    let field = |key: &str| schema.iter().find(|f| f.key == key).unwrap();
    for key in [KEY_HISTORY_REREAD, KEY_HISTORY_WAIT] {
        assert_eq!(field(key).unit, FieldUnit::Duration, "{key}");
        assert_eq!(field(key).scope, field(KEY_RESYNC_TIMEOUT).scope, "{key}");
    }

    // With no mode the factory reads neither, so even values no codec takes leave its answer.
    for (reread, wait) in [("500ms", "2s"), ("bogus", "0s")] {
        let cfg = keyed(unprobed("primary"), reread, wait);
        assert!(matches!(probe::exec_mode(&cfg), Ok(ExecMode::MarketData)));
        assert_eq!(Qfex.caps(&cfg).unwrap().exec, None);
        assert_eq!(Qfex.plan_exec(&cfg), Ok(Vec::new()));
        assert!(Qfex.exec_codec(&cfg, secrets()).is_none());
    }

    // The codec with no mode reads both, or neither.
    let both = keyed(unprobed("primary"), "500ms", "2s");
    let keys = probe::unprobed(&both).unwrap().history.unwrap();
    assert_eq!(keys.reread(), Duration::from_millis(500));
    assert_eq!(keys.wait(), Duration::from_secs(2));
    assert_eq!(unprobed_codec(&both).history_keys(), Some(keys));
    assert_eq!(probe::unprobed(&unprobed("primary")).unwrap().history, None);
    assert_eq!(unprobed_codec(&unprobed("primary")).history_keys(), None);
    let equal = keyed(unprobed("primary"), "2s", "2000ms");
    assert!(probe::unprobed(&equal).unwrap().history.is_some());
    unprobed_codec(&equal);

    // Refused by it, naming the key and never its value: one alone, the other missing; either
    // not a positive whole <n>ms or <n>s; and the reread past the wait.
    missing(
        &with(unprobed("primary"), KEY_HISTORY_REREAD, "500ms"),
        KEY_HISTORY_WAIT,
    );
    missing(
        &with(unprobed("primary"), KEY_HISTORY_WAIT, "2s"),
        KEY_HISTORY_REREAD,
    );
    for bad in ["5", "0s", "0ms", "-1s", "1.5s", "+2s", "2 s"] {
        let reread = keyed(unprobed("primary"), bad, "2s");
        invalid(&reread, KEY_HISTORY_REREAD, bad);
        let wait = keyed(unprobed("primary"), "500ms", bad);
        invalid(&wait, KEY_HISTORY_WAIT, bad);
    }
    let past = keyed(unprobed("primary"), "2001ms", "2s");
    invalid(&past, KEY_HISTORY_REREAD, "2001ms");

    // Under every mode, on either environment's origins or on loopback, either key alone or both
    // is refused naming the first set, never its value, before anything else is read.
    let supervised = |cfg: VenueConfig| with(cfg, KEY_EXEC_MODE, PRODUCTION_SUPERVISED);
    let reconnecting = |cfg: VenueConfig| with(cfg, KEY_EXEC_MODE, PRODUCTION_RECONNECTING);
    let modes = [
        loopback("primary"),
        probe_harness::preprod("primary"),
        production_loopback("primary"),
        probe_harness::production("primary"),
        supervised(loopback("primary")),
        supervised(probe_harness::production("primary")),
        reconnecting(loopback("primary")),
        reconnecting(probe_harness::production("primary")),
    ];
    for base in modes {
        assert!(probe::exec_mode(&base).is_ok());
        let auth = || TradeAuth::new(&base, secrets()).unwrap();
        for (cfg, key) in [
            (
                with(base.clone(), KEY_HISTORY_REREAD, "123ms"),
                KEY_HISTORY_REREAD,
            ),
            (
                with(base.clone(), KEY_HISTORY_WAIT, "123ms"),
                KEY_HISTORY_WAIT,
            ),
            (keyed(base.clone(), "123ms", "123ms"), KEY_HISTORY_REREAD),
        ] {
            let named = |err: Option<ConfigError>| {
                let err = err.expect("refused");
                assert!(
                    matches!(err, ConfigError::Invalid { key: k, .. } if k == key),
                    "{key}: {err:?}"
                );
                assert!(!format!("{err:?} {err}").contains("123ms"), "{err:?}");
            };
            named(probe::exec_mode(&cfg).err());
            named(probe::mode(&cfg).err());
            named(probe::unprobed(&cfg).err());
            named(Qfex.caps(&cfg).err());
            named(Qfex.exec_account_key(&cfg).err());
            match Qfex.plan_exec(&cfg) {
                Err(VenueError::Config(err)) => named(Some(err)),
                other => panic!("{key}: {other:?}"),
            }
            let Some(Err(VenueError::Config(err))) = Qfex.exec_codec(&cfg, secrets()) else {
                panic!("{key}: a codec built");
            };
            named(Some(err));
            named(QfexExec::probe(auth(), &cfg).err());
            named(QfexExec::supervised(auth(), &cfg).err());
            named(QfexExec::for_mode(auth(), &cfg).err());
            named(QfexExec::unprobed(auth(), &cfg).err());
        }
    }
    // An unknown mode is refused as before, whatever the keys.
    let unknown = keyed(
        with(unprobed("primary"), KEY_EXEC_MODE, "live"),
        "123ms",
        "123ms",
    );
    assert!(matches!(
        probe::exec_mode(&unknown),
        Err(ConfigError::Invalid {
            key: KEY_EXEC_MODE,
            ..
        })
    ));
}
