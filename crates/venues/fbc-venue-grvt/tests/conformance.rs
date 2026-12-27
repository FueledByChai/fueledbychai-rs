//! FBC-asng: fbc-venue-grvt runs the named conformance suite. GRVT declares no order entry
//! (`exec: None`), so the order-entry and fill checks skip by name; the market-data checks run on
//! the hand-built cases in `fixtures/grvt/conformance/`, `continuity` among them, on the
//! `v1.book.d` stream's `Continuity::PrevId`.

mod common;
#[path = "conformance/setup.rs"]
mod setup;

use fbc_venue_grvt::Grvt;
use setup::assumed;

fbc_conformance::suite! {
    factory: Grvt,
    fixtures: "../../../fixtures/grvt/conformance",
    setup: assumed,
}

/// Every check of the suite, by name, and whether it passes: every market-data check for a
/// `Continuity::PrevId` JSON channel does, and the others, which need order entry, skip.
#[test]
fn the_market_data_checks_pass_and_the_order_entry_checks_skip_by_name() {
    use fbc_conformance::suite::{self, Failure, Subject, Verdict};
    type Check = fn(&Subject<'static>) -> Result<Verdict, Failure>;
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
            false,
        ),
        ("signing_golden", |s| suite::signing_golden(s), false),
        ("fee_sign", |s| suite::fee_sign(s), false),
        (
            "liquidity_reported",
            |s| suite::liquidity_reported(s),
            false,
        ),
        ("position_signed", |s| suite::position_signed(s), false),
        (
            "decoder_deterministic",
            |s| suite::decoder_deterministic(s),
            false,
        ),
        (
            "encode_deterministic",
            |s| suite::encode_deterministic(s),
            false,
        ),
        ("ids_roundtrip", |s| suite::ids_roundtrip(s), false),
        ("restart_cid", |s| suite::restart_cid(s), false),
        ("unknown_on_timeout", suite::unknown_on_timeout, false),
        (
            "resync_after_reconnect",
            suite::resync_after_reconnect,
            false,
        ),
        ("two_phase_ack", suite::two_phase_ack, false),
        ("reject_coverage", suite::reject_coverage, false),
        ("amend_ack", suite::amend_ack, false),
        ("mixed_batch", suite::mixed_batch, false),
        ("legacy_symbols", |s| suite::legacy_symbols(s), true),
    ];
    for (name, check, passes) in checks {
        let verdict = check(&subject).unwrap_or_else(|f| panic!("{name}: {f}"));
        let passed = matches!(verdict, Verdict::Passed { .. });
        assert_eq!(passed, passes, "{name}: {verdict:?}");
    }
}
