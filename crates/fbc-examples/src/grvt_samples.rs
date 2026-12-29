//! What the samples that trade on GRVT's production share: its origins, the market's name, the clock, the
//! labels of the leases, the Unknown ladder's numbers, and how an error is told without a value. Included by
//! path by each of them and by their tests.

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use fbc_core::{Ticks, WallNs};
use fbc_oms::{LadderConfig, LadderConfigError};
use fbc_runtime::WallClock;

use crate::testnet::UNSHOWN;

/// GRVT's production origins, the only ones beside a loopback stub's that the adapter admits.
pub const DATA_REST: &str = "https://market-data.grvt.io";
pub const DATA_WS: &str = "wss://market-data.grvt.io";
pub const EDGE: &str = "https://edge.grvt.io";
pub const TRADE: &str = "wss://trades.grvt.io";

/// The wait the market's read is configured with; nothing here subscribes market data.
pub const GRVT_RESUBSCRIBE_WAIT_MS: u64 = 2_000;

/// What md_watch's read of the market takes (`examples/md_watch/grvt.rs`, included by path).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrvtOpts {
    pub symbol: String,
    pub rest: String,
    pub ws: String,
    pub timeout_ms: u64,
}

/// A market's name as GRVT spells a perpetual.
pub fn symbol(value: &str) -> Result<String, String> {
    let plain = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    if value.len() <= 40 && value.ends_with("_Perp") && value.bytes().all(plain) {
        Ok(value.to_owned())
    } else {
        Err(format!(
            "--symbol: not a perpetual as GRVT names it, e.g. BTC_USDT_Perp{UNSHOWN}"
        ))
    }
}

/// The venue's label in the lease files, and the account's: never an id of the account's.
pub const VENUE: &str = "GRVT";
pub const ACCOUNT: &str = "production";
/// How long an order request waits for its answer.
pub const RPC: Duration = Duration::from_secs(5);

/// What the environment holds, by name.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;
/// The wall clock: the system's when run, one the test moves under test.
pub type Wall = Arc<dyn Fn() -> WallNs + Send + Sync>;

/// It as the runtime asks for it.
pub struct WallOf(pub Wall);

impl WallClock for WallOf {
    fn now(&self) -> WallNs {
        (self.0)()
    }
}

/// The names an error's `Debug` text begins with, such as `Capped, RestingCap`, and nothing that it holds: a
/// cap, a size, a client id, a path.
pub fn names(debug: &str) -> String {
    let mut names = Vec::new();
    let mut rest = debug;
    loop {
        let end = rest.find(|c: char| !c.is_ascii_alphabetic());
        let (name, after) = rest.split_at(end.unwrap_or(rest.len()));
        if !name.starts_with(|c: char| c.is_ascii_uppercase()) {
            break;
        }
        names.push(name);
        let Some(within) = after.strip_prefix('(') else {
            break;
        };
        rest = within;
    }
    names.join(", ")
}

/// `what` went wrong, with the names of `debug` alone.
pub fn in_words(what: &str, debug: &str) -> String {
    match names(debug) {
        names if names.is_empty() => what.to_owned(),
        names => format!("{what} ({names})"),
    }
}

pub fn millis(of: Duration) -> String {
    format!("{}ms", of.as_millis())
}

/// This run's journal key: 32 bytes from the operating system's random source, never written.
pub fn run_key() -> Result<Vec<u8>, String> {
    use std::io::Read as _;
    let mut key = vec![0u8; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut key))
        .map_err(|e| format!("no journal key from /dev/urandom: {e}"))?;
    Ok(key)
}

/// `px` moved by `bps` of itself, up or down.
pub fn moved(px: Ticks, bps: u32, up: bool) -> Ticks {
    let by = px.0 / 10_000 * i64::from(bps) + px.0 % 10_000 * i64::from(bps) / 10_000;
    Ticks(if up { px.0 + by } else { px.0 - by })
}

pub fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// Whose the origins are: the adapter admitted them, so they are GRVT's production ones or this machine's.
pub fn whose(trade: &str) -> &'static str {
    let host = trade.split_once("://").map_or("", |(_, rest)| rest);
    let local = ["localhost", "127.", "[::1]"];
    if local.iter().any(|name| host.starts_with(name)) {
        "a loopback test stub, not GRVT"
    } else {
        "GRVT's PRODUCTION, real money"
    }
}

/// The Unknown ladder's numbers. Its settle time never passes, so no order ends because a list of GRVT's
/// leaves it out (decision 0201 item 2).
pub fn ladder() -> Result<LadderConfig, LadderConfigError> {
    let secs = Duration::from_secs;
    LadderConfig::new(RPC + secs(1), Duration::MAX, secs(60), 2)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testnet::INST;
    use fbc_core::{Lots, Side};

    /// Decision 0201 item 2: on what the adapter declares, no absence ever counts.
    #[test]
    fn no_absence_ends_an_order() {
        let caps = fbc_venue_grvt::exec::caps().order;
        assert_eq!(ladder().unwrap().absence_settle(&caps), Duration::MAX);
    }

    /// Every error of the registry's by its names alone, whatever it holds.
    #[test]
    fn an_error_is_told_by_its_names_and_no_value() {
        let resting = fbc_oms::CapRefusal::RestingCap {
            side: Side::Buy,
            inst: INST,
            resting: Lots::new(918),
            cap: Lots::new(645).expect("a size"),
        };
        for (e, names) in [
            (
                format!("{:?}", fbc_oms::OmsError::Capped(resting)),
                "Capped, RestingCap",
            ),
            (
                "DuplicateCid(ClientOrderId(918273645))".to_owned(),
                "DuplicateCid, ClientOrderId",
            ),
            ("Io { path: \"/a/b\" }".to_owned(), "Io"),
        ] {
            assert_eq!(in_words("refused", &e), format!("refused ({names})"));
        }
        assert_eq!(in_words("refused", "/a/b/mark: denied"), "refused");
        assert_eq!(in_words("refused", ""), "refused");
    }
}
