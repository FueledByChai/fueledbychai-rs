//! What `fixtures/monaco/conformance` assumes: the spec table discovery reads from
//! `fixtures/monaco/rest/` (BTC/USDC, ETH/USDC and DOGE/USDC) and the tests' configuration, and
//! venue order ids in Monaco's UUID form. Monaco's market data takes no credential, and the
//! adapter has no order entry.

use fbc_conformance::suite::Setup;
use fbc_core::{Secrets, StreamId};

/// The fixture directory, as the suite reads it.
pub const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/monaco/conformance"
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

/// Order `i`'s venue id as Monaco writes one, a UUID (made up and patterned), though no check
/// sends one while the adapter has no order entry.
pub fn venue_order_ids(i: usize) -> String {
    format!("0bde0000-0000-4000-8000-{i:012}")
}
