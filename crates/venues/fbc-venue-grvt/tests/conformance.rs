//! fbc-venue-grvt runs the named conformance suite, on `fixtures/grvt/conformance/`: the market-data
//! checks (FBC-asng), `continuity` among them on the `v1.book.d` stream's `Continuity::PrevId`; and, with
//! order entry on (FBC-ry5q), the order-entry checks, the live ones over the stub server, where the
//! session's commands, its timer's refreshes and the codec's own reads all come in frames (decision 0199).

mod common;
mod orders;
#[path = "conformance/setup.rs"]
mod setup;
mod signing_vectors;
mod stub;
mod wire;

use fbc_conformance::suite::{self, Failure, Subject, Verdict};
use fbc_venue_grvt::Grvt;
use setup::assumed;

fbc_conformance::suite! {
    factory: Grvt,
    fixtures: "../../../fixtures/grvt/conformance",
    setup: assumed,
}

type Check = fn(&Subject<'static>) -> Result<Verdict, Failure>;

/// Every check passes but the two GRVT's caps leave nothing to check: they declare no amend and no batch.
#[test]
fn only_the_checks_the_caps_leave_nothing_for_skip() {
    let subject = Subject::new(&Grvt, setup::FIXTURES, assumed).unwrap();
    let checks: [(&str, Check, bool); 22] = [
        ("book_channels", |s| suite::book_channels(s), true),
        (
            "no_exch_ts_synthesized",
            |s| suite::no_exch_ts_synthesized(s),
            true,
        ),
        (
            "subscriptions_idempotent",
            |s| suite::subscriptions_idempotent(s),
            true,
        ),
        ("continuity", |s| suite::continuity(s), true),
        ("price_grid", |s| suite::price_grid(s), true),
        ("caps_truthful", |s| suite::caps_truthful(s), true),
        (
            "commands_selfcontained",
            |s| suite::commands_selfcontained(s),
            true,
        ),
        ("signing_golden", |s| suite::signing_golden(s), true),
        ("fee_sign", |s| suite::fee_sign(s), true),
        ("liquidity_reported", |s| suite::liquidity_reported(s), true),
        ("position_signed", |s| suite::position_signed(s), true),
        (
            "decoder_deterministic",
            |s| suite::decoder_deterministic(s),
            true,
        ),
        (
            "encode_deterministic",
            |s| suite::encode_deterministic(s),
            true,
        ),
        ("ids_roundtrip", |s| suite::ids_roundtrip(s), true),
        ("restart_cid", |s| suite::restart_cid(s), true),
        ("legacy_symbols", |s| suite::legacy_symbols(s), true),
        ("unknown_on_timeout", suite::unknown_on_timeout, true),
        (
            "resync_after_reconnect",
            suite::resync_after_reconnect,
            true,
        ),
        ("two_phase_ack", suite::two_phase_ack, true),
        ("reject_coverage", suite::reject_coverage, true),
        ("amend_ack", suite::amend_ack, false),
        ("mixed_batch", suite::mixed_batch, false),
    ];
    let mut wrong = Vec::new();
    for (name, check, passes) in checks {
        let verdict = check(&subject);
        let as_said = match &verdict {
            Ok(Verdict::Passed { .. }) => passes,
            Ok(Verdict::Skipped { .. }) => !passes,
            Err(_) => false,
        };
        if !as_said {
            wrong.push(format!("{name}: {verdict:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
