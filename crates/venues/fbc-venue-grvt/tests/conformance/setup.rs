//! What `fixtures/grvt/conformance` assumes: the spec table discovery reads from
//! `fixtures/grvt/rest/all_instruments.json` (BTC, ETH and DOGE against USDT) and the tests'
//! configuration, and venue order ids in the form GRVT's pages show. GRVT has no order entry yet,
//! so it takes no credential.

use fbc_conformance::suite::Setup;
use fbc_core::{Secrets, StreamId};

/// The fixture directory, as the suite reads it.
pub const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/grvt/conformance"
);

/// What the fixtures assume.
pub fn assumed() -> Setup {
    Setup {
        specs: super::common::specs(),
        cfg: super::common::config(),
        creds: Secrets::new(),
        goldens: Vec::new(),
        exec_stream: StreamId(0),
        order_entry: None,
        bootstrap: None,
        venue_order_ids,
    }
}

/// Order `i`'s venue id as GRVT writes one, a hexadecimal number
/// (<https://api-docs.grvt.io/trading_api/>, `order_id`), though no check sends one while GRVT has
/// no order entry.
pub fn venue_order_ids(i: usize) -> String {
    format!("0x{:x}", 1_000_000 + i)
}
