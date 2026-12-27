use std::time::Duration;

use fbc_core::{CancelOnDisconnect, DeadManScope};

fn main() {
    // A dead-man timer states the range of lengths the venue takes, both ends (decision 0182
    // item 1): one that leaves out the shortest does not compile.
    let _ = CancelOnDisconnect::DeadMan {
        scope: DeadManScope::Instrument,
        max_ttl: Duration::from_secs(900),
    };
    // It states what its timer covers (decision 0196 item 1): one that leaves the scope out does
    // not compile.
    let _ = CancelOnDisconnect::DeadMan {
        min_ttl: Duration::from_secs(5),
        max_ttl: Duration::from_secs(900),
    };
    // It offers no disarm by definition (decision 0182 item 2), so it has no field that says
    // whether it does.
    let _ = CancelOnDisconnect::DeadMan {
        scope: DeadManScope::Instrument,
        min_ttl: Duration::from_secs(5),
        max_ttl: Duration::from_secs(900),
        offers_disarm: false,
    };
}
