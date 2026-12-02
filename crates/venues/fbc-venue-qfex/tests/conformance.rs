//! FBC-jdj7: fbc-venue-qfex runs the named conformance suite on the QFEX factory under the
//! pre-production probe (decisions 0132 item 6 and 0145 item 3), its fixtures in
//! `fixtures/qfex/conformance` and what they assume in `tests/conformance/setup.rs`; every check
//! passes, but those the caps leave nothing to check: `liquidity_reported` (no liquidity flag),
//! `continuity` (a windowed book), `amend_ack` (no amend) and `mixed_batch` (no batch).
//!
//! FBC-3ymj: `caps_truthful` (decision 0003) on the probe's caps declaring
//! `CancelOnDisconnect::AccountWide` offering no disarm (decision 0141) expects the arm sent and
//! every disarm refused `NotSent(Unsupported)` with no effect, as the codec does (decision 0132
//! item 1).
//!
//! FBC-5d7x (decision 0145 item 3): on a `production_probe` configuration, whose codec refuses
//! every place, batch place and amend unsent, `caps_truthful` breaches exactly the placement
//! checks that refusal accounts for, and nothing else.
//!
//! FBC-qnv1 (decision 0148 item 4): with `qfex.exec.production_places` on that configuration,
//! whose codec then encodes only a post-only GTC or a limit IOC at the minimum, `caps_truthful`
//! breaches the same two placement checks, and nothing else.
//!
//! Every key, account, id and frame here is synthetic.

#[path = "conformance/setup.rs"]
mod setup;

use fbc_conformance::suite::{self, Setup, Subject, Verdict};
use fbc_venue_qfex::Qfex;
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::QfexExec;
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES, PRODUCTION_MDS, PRODUCTION_PROBE,
    PRODUCTION_REST, PRODUCTION_TRADE,
};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_URL, auth};
use setup::{FIXTURES, probe, secrets};

fbc_conformance::suite! {
    factory: Qfex,
    fixtures: "../../../fixtures/qfex/conformance",
    setup: probe,
}

/// Each golden file is the frame QFEX's pages document for its command, written by hand: the
/// `add_order`, `cancel_order` and `get_order` pages' members in their examples' order
/// (`src/exec/order.rs`), the setup's golden client ids and the made-up venue order id; and
/// `signing_golden` holds the codec to those bytes. QFEX signs no order frame.
#[test]
fn each_golden_is_the_frame_qfexs_pages_document_for_its_command() {
    let dir = std::path::Path::new(FIXTURES).join("signing_golden");
    let place = |side: &str, kind: &str, tif: &str, qty: &str, px: &str, n: usize| {
        format!(
            r#"{{"type":"add_order","params":{{"symbol":"XMPL-USD","side":"{side}","order_type":"{kind}","order_time_in_force":"{tif}","quantity":{qty},"price":{px},"client_order_id":"{}"}}}}"#,
            setup::uuid(n)
        )
    };
    let order = setup::GOLDEN_ORDER;
    let files = [
        ("place", place("BUY", "LIMIT", "GTC", "0.01", "200.5", 0)),
        (
            "place-post-only",
            place("SELL", "ALO", "GTC", "0.02", "201", 1),
        ),
        (
            "place-ioc",
            place("BUY", "LIMIT", "IOC", "0.01", "199.99", 2),
        ),
        (
            "cancel",
            format!(
                r#"{{"type":"cancel_order","params":{{"order_id":"{order}","symbol":"XMPL-USD","cancel_order_id_type":"order_id"}}}}"#
            ),
        ),
        (
            "query",
            format!(
                r#"{{"type":"get_order","params":{{"symbol":"XMPL-USD","order_id":"{order}"}}}}"#
            ),
        ),
    ];
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .filter(|f| f.ends_with(".golden"))
        .collect();
    names.sort();
    let mut want: Vec<String> = files.iter().map(|(n, _)| format!("{n}.golden")).collect();
    want.sort();
    assert_eq!(names, want);
    for (name, frame) in files {
        let golden = std::fs::read_to_string(dir.join(format!("{name}.golden"))).unwrap();
        assert_eq!(golden, frame, "{name}.golden");
    }
}

/// FBC-jdj7 (a reviewer's finding): `reject_coverage`'s table is exactly the codec's reject
/// list, in its order, each kind as its `Debug` spells it, so neither can gain or lose a status,
/// or remap one, without the other (decision 0132 item 8).
#[test]
fn the_reject_coverage_table_is_exactly_the_codecs_reject_list() {
    let table =
        std::fs::read_to_string(std::path::Path::new(FIXTURES).join("reject_coverage/table.txt"))
            .unwrap();
    let rows: Vec<String> = table
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect();
    let rejects: Vec<String> = fbc_venue_qfex::exec::REJECTS
        .iter()
        .map(|(status, kind)| format!("{status} {kind:?}"))
        .collect();
    assert_eq!(rows, rejects);
}

/// The done line's QFEX half: `caps_truthful` passes on the probe's caps, probing the arm as a
/// control and the disarm as an absence the codec refuses.
#[test]
fn caps_truthful_passes_on_the_probe_its_disarm_refused_as_the_caps_declare() {
    let subject = Subject::new(&Qfex, FIXTURES, probe).unwrap();
    let verdict = suite::caps_truthful(&subject).unwrap_or_else(|f| panic!("{f}"));
    let Verdict::Passed { probed, .. } = verdict else {
        panic!("{verdict:?}");
    };
    for name in [
        "control: protection (arm)",
        "OrderCaps.cancel_on_disconnect offers no disarm",
        "OrderCaps.cancel_on_disconnect has no dead-man timer (refresh)",
        "control: a placement",
        "control: a cancel",
        "control: a query",
    ] {
        assert!(probed.iter().any(|p| p == name), "{name}: {probed:?}");
    }
}

/// The probe with venue order ids `conformance-<i>`, which are not UUIDs.
fn unspelled() -> Setup {
    Setup {
        venue_order_ids: |i| format!("conformance-{i}"),
        ..probe()
    }
}

/// Why the setup writes UUIDs: with any other form the codec refuses the cancel and the query
/// controls as unencodable, so the check could not pass on the probe whatever its disarm.
#[test]
fn without_uuid_venue_order_ids_the_cancel_and_query_controls_fail() {
    let subject = Subject::new(&Qfex, FIXTURES, unspelled).unwrap();
    let failure = suite::caps_truthful(&subject).unwrap_err();
    let named: Vec<&str> = failure
        .breaches
        .iter()
        .map(|b| b.capability.as_str())
        .collect();
    assert_eq!(
        named,
        ["control: a cancel", "control: a query"],
        "{failure}"
    );
    for breach in &failure.breaches {
        assert!(
            breach.what.starts_with("refused as NotSent(Unencodable)"),
            "{failure}"
        );
    }
}

/// The probe on QFEX's production origins, under `production_probe` (decision 0143 item 2).
fn production() -> Setup {
    let mut cfg = setup::cfg();
    cfg.insert(KEY_EXEC_MODE, PRODUCTION_PROBE);
    cfg.insert(auth::TRADE_URL, PRODUCTION_TRADE);
    cfg.insert(KEY_REST_URL, PRODUCTION_REST);
    cfg.insert(KEY_MDS_URL, PRODUCTION_MDS);
    Setup { cfg, ..probe() }
}

/// FBC-5d7x (decision 0145 item 3): under `production_probe` the codec refuses every place its
/// caps declare, so `caps_truthful` breaches exactly the two checks a sent place answers: the
/// placement control, and the declared flag conflict, a post-only IOC place that is refused
/// `Unsupported` before its flags are read. Every other probe passes as under `preprod_probe`:
/// the arm, the disarm, the cancel and query controls, and every absence, the batch place and
/// amend among them, refused `Unsupported` as the caps leave them out.
#[test]
fn under_production_probe_caps_truthful_breaches_exactly_the_refused_placements() {
    let subject = Subject::new(&Qfex, FIXTURES, production).unwrap();
    let failure = suite::caps_truthful(&subject).unwrap_err();
    let found: Vec<(&str, &str)> = failure
        .breaches
        .iter()
        .map(|b| (b.capability.as_str(), b.what.as_str()))
        .collect();
    assert_eq!(
        found,
        [
            (
                "control: a placement",
                "refused as NotSent(Unsupported) though the caps declare it, so the probes \
                 beside it prove nothing"
            ),
            (
                "OrderCaps.flag_conflicts has (PostOnly, Ioc)",
                "refused as NotSent(Unsupported), not NotSent(FlagConflict)"
            ),
        ],
        "{failure}"
    );
}

/// The probe on QFEX's production origins with `qfex.exec.production_places` (decision 0148
/// item 4).
fn staged() -> Setup {
    let mut setup = production();
    setup.cfg.insert(KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES);
    setup
}

/// FBC-qnv1 (decision 0148 item 4): with `qfex.exec.production_places` the codec encodes only a
/// post-only GTC or a limit IOC at the minimum, and `caps_truthful` asks neither. Its probes are
/// sized at the least size the spec admits, so size decides none of them. Its placement control
/// is a limit GTC on the public book with no flag, which the key does not admit, refused
/// `Unsupported`; its declared flag conflict is a post-only IOC, refused `Unsupported` before its
/// flags are read, not `FlagConflict`. So it breaches the same two checks as without the key, and
/// every other probe passes: each absence it builds on the limit GTC wants `Unsupported` and gets
/// it, the batch place and amend among them, and the cancels, queries, arm and disarm are
/// untouched.
///
/// Those breaches alone would be the same were the key ignored, so the test first holds the
/// setup's configuration to a codec that reads the key, and [`production`]'s to one that reads
/// none; that the key admits the two shapes, through the factory too, is `tests/probe_mode.rs`'s
/// proof.
#[test]
fn with_production_places_caps_truthful_breaches_the_same_two_placement_probes() {
    let reads_stages = |setup: Setup| {
        QfexExec::probe(TradeAuth::new(&setup.cfg, secrets()).unwrap(), &setup.cfg)
            .unwrap()
            .probe_settings()
            .unwrap()
            .place_stages()
    };
    assert!(reads_stages(staged()));
    assert!(!reads_stages(production()));
    let subject = Subject::new(&Qfex, FIXTURES, staged).unwrap();
    let failure = suite::caps_truthful(&subject).unwrap_err();
    let found: Vec<(&str, &str)> = failure
        .breaches
        .iter()
        .map(|b| (b.capability.as_str(), b.what.as_str()))
        .collect();
    assert_eq!(
        found,
        [
            (
                "control: a placement",
                "refused as NotSent(Unsupported) though the caps declare it, so the probes \
                 beside it prove nothing"
            ),
            (
                "OrderCaps.flag_conflicts has (PostOnly, Ioc)",
                "refused as NotSent(Unsupported), not NotSent(FlagConflict)"
            ),
        ],
        "{failure}"
    );
}
