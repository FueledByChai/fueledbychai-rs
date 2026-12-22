//! fbc-venue-monaco runs the named conformance suite: the market-data checks (FBC-e25h) on the
//! `depth` channel's hand-built cases, `continuity` among them, since each frame names the one
//! before it (`Continuity::PrevId`); and the order-entry checks (FBC-rpu3) on a codec signed in by
//! the setup's bootstrap, the live ones over the stub server, its orders and its timer's refreshes
//! over HTTP. Everything it reads is in `fixtures/monaco/conformance/`.

mod common;
mod orders;
#[path = "conformance/setup.rs"]
mod setup;
mod sign_in;
mod signing_vectors;
mod wire;

use fbc_conformance::suite::{self, Failure, Subject, Verdict};
use fbc_venue_monaco::Monaco;
use setup::assumed;

fbc_conformance::suite! {
    factory: Monaco,
    fixtures: "../../../fixtures/monaco/conformance",
    setup: assumed,
}

/// Every check passes but those Monaco's caps leave nothing to check: it lists no amend and no
/// batch, and no Java-era ticker names one of its instruments.
#[test]
fn only_the_checks_the_caps_leave_nothing_for_skip() {
    type Check = fn(&Subject<'static>) -> Result<Verdict, Failure>;
    let subject = Subject::new(&Monaco, setup::FIXTURES, assumed).unwrap();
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
        ("legacy_symbols", |s| suite::legacy_symbols(s), false),
    ];
    for (name, check, passes) in checks {
        let verdict = check(&subject).unwrap_or_else(|f| panic!("{name}: {f}"));
        let passed = matches!(verdict, Verdict::Passed { .. });
        assert_eq!(passed, passes, "{name}: {verdict:?}");
    }
}
