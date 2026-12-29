//! grvt_session's command line, parsed by hand as the other samples' are. Every number of the owner's is
//! required and has no default (decision 0113).

use std::path::PathBuf;
use std::time::Duration;

use fbc_runtime::ProxyConfig;
use rust_decimal::Decimal;

pub use crate::grvt_samples::{
    DATA_REST, DATA_WS, EDGE, GRVT_RESUBSCRIBE_WAIT_MS, GrvtOpts, TRADE, symbol,
};
use crate::testnet::{
    Target, UNSHOWN, absolute, bounded, direct_to_stub, flag_name, lease_dir_named, positive,
    socks5,
};

/// The help text `--help` prints.
pub const USAGE: &str = "\
grvt_session: one short supervised session on one perpetual of GRVT's PRODUCTION, under your own caps.
A PLUMBING TEST, NOT A STRATEGY: one post-only order a side, a fixed distance behind the touch, placed
again as the touch moves. It has no testnet mode.

THE MONEY IS REAL. Its orders are there to be filled, and it never closes a position: what a fill leaves
is yours. Stay beside it until it says DONE.

THE TIMER CANCELS EVERYTHING ON THE SUB-ACCOUNT. GRVT's cancel-on-disconnect timer, which protects the
orders this program places, cancels every order of the sub-account when it runs out, on every market,
one you placed by hand included. Place nothing there until the program has ended and --timer-s has passed.

Usage: cargo run -p fbc-examples --example grvt_session -- [OPTIONS]

Environment (read at start; no value is ever printed):
  GRVT_API_KEY              the API key, with the Trade permission alone
  GRVT_SIGNING_KEY          the key's signing key (0x and 64 hex digits)
  GRVT_SUB_ACCOUNT_ID       the id of the sub-account the session has to itself (digits)

Required:
  --production              you mean to trade on GRVT's production, with real money
  --sole-trader             you confirm what the program cannot check: until it has ended
                              - nothing else, a program or a person, trades this sub-account or sets
                                its cancel-on-disconnect timer
                              - it holds no take-profit, stop-loss or other trigger order, which
                                GRVT's list of open orders may not show
                              - no other sub-account of the main account spends its rate limits
                              - the API key has the Trade permission alone
  --namespace <N>           the client-id namespace your configuration allocates this sample, 1 to
                            65535
  --symbol <NAME>           the perpetual as GRVT names it, e.g. BTC_USDT_Perp
  --size <DEC>              the size of every order. It is never changed: one that does not fit is
                            refused
  --resting-cap-usd <USD>   your resting cap a side
  --inventory-cap-usd <USD> your inventory cap. A side whose fill would pass it is not quoted
  --away-bps <N>            how far behind the touch each order is placed, 20 to 2000
  --requote-bps <N>         how far an order may be from where it would be placed now before it is
                            cancelled and placed again, 1 to 500 and under --away-bps
  --timer-s <N>             the timer's length, 60 to 300 whole seconds. It is set again every quarter
                            of it
  --duration-s <N>          how long the session runs before the program Stops, 60 to 3600. Stop itself
                            may take the timer's length and a minute or two more
  --evidence-dir <DIR>      an absolute path that does not exist yet: report.md and the journal are
                            written there. The journal holds account data; keep it to yourself

Options:
  --socks5 <HOST:PORT>      connect through this SOCKS5 proxy (default: directly)
  --lease-dir <DIR>         an absolute path where the leases and the client-id high-water mark are kept
                            across runs. By default grvt_production's, $HOME/.fueledbychai/grvt_production,
                            so that the two never run at once on one sub-account
  --data-rest-url, --data-ws-url, --edge-url, --trade-url <URL>
                            the four origins, for a loopback stub: any but GRVT's production ones or
                            four loopback ones is refused before anything connects
  -h, --help                print this help

What Stops it: --duration-s, Ctrl-C, a position of GRVT's that differs from the one the fills add up to
and still does when read again, an order in doubt for a minute, an open order, a fill or a position that is
not the session's, a refusal it does not expect, or a connection that is not back in 30 s. An order of
someone else's on this market that opens and ends at once, with no trade, may go unseen. Stop turns the kill
switch on, cancels every order of the session, closes it, and then reads the sub-account.

Before you run it, look at the sub-account on GRVT's site: no position and no order, a trigger order
included. After it, read the OWNER lines and look there again. If the program was killed, nothing names
what is left: look there first. Ctrl-C Stops: press it once and wait for the last line.
";

/// What to do and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    pub namespace: u16,
    pub symbol: String,
    pub size: Decimal,
    pub resting_cap_usd: Decimal,
    pub inventory_cap_usd: Decimal,
    pub away_bps: u32,
    pub requote_bps: u32,
    pub timer: Duration,
    pub duration: Duration,
    pub evidence_dir: PathBuf,
    pub data_rest: String,
    pub data_ws: String,
    pub edge: String,
    pub trade: String,
    pub proxy: ProxyConfig,
    pub lease_dir: PathBuf,
}

impl Options {
    /// How long after a refresh the next one is written, and how long before the timer's end nothing is
    /// placed.
    pub fn quarter(&self) -> Duration {
        self.timer / 4
    }

    /// The expiry each order is signed with: past it no order can rest, whatever else goes wrong. It outlasts
    /// the session, since an order whose price stays right is never placed again.
    pub fn expiry(&self) -> Duration {
        self.duration + self.timer * 2
    }

    /// What the market's read takes.
    pub fn market(&self) -> GrvtOpts {
        GrvtOpts {
            symbol: self.symbol.clone(),
            rest: self.data_rest.clone(),
            ws: self.data_ws.clone(),
            timeout_ms: 5_000,
        }
    }

    /// Whether the origins are GRVT's production ones, spelled as this program spells them.
    pub fn production(&self) -> bool {
        let origins = [&self.data_rest, &self.data_ws, &self.edge, &self.trade];
        origins == [DATA_REST, DATA_WS, EDGE, TRADE]
    }
}

/// What the command line asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Parsed {
    Help,
    Run(Box<Options>),
}

/// Parses the arguments after the program name; an error says which argument is wrong and shows no value.
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Parsed, String> {
    let (mut namespace, mut market, mut size) = (None, None, None);
    let (mut resting, mut inventory) = (None, None);
    let (mut away, mut requote) = (None, None);
    let (mut timer, mut duration) = (None, None);
    let (mut evidence, mut lease_dir) = (None, None);
    let (mut production, mut sole, mut proxy) = (false, false, ProxyConfig::Direct);
    let mut origins = [DATA_REST, DATA_WS, EDGE, TRADE].map(str::to_owned);
    let mut args = args.into_iter();
    // The position of the argument read last, from 1: a refusal names it, not what was typed.
    let mut at = 0usize;
    while let Some(flag) = args.next() {
        at += 1;
        let mut value = || {
            at += 1;
            args.next()
                .filter(|v| !v.is_empty() && !v.starts_with("--"))
                .ok_or_else(|| format!("{flag} needs a value"))
        };
        let within = |value: String, lo, hi| bounded(&flag, &value, lo, hi);
        let path = |value: String| {
            absolute(&value).map_err(|_| format!("{flag}: not an absolute path{UNSHOWN}"))
        };
        let seconds = Duration::from_secs;
        match flag.as_str() {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--production" => production = true,
            "--sole-trader" => sole = true,
            "--namespace" => namespace = Some(within(value()?, 1, 65_535)? as u16),
            "--symbol" => market = Some(symbol(&value()?)?),
            "--size" => size = Some(positive(&flag, &value()?)?),
            "--resting-cap-usd" => resting = Some(positive(&flag, &value()?)?),
            "--inventory-cap-usd" => inventory = Some(positive(&flag, &value()?)?),
            "--away-bps" => away = Some(within(value()?, 20, 2_000)? as u32),
            "--requote-bps" => requote = Some(within(value()?, 1, 500)? as u32),
            "--timer-s" => timer = Some(seconds(within(value()?, 60, 300)?)),
            "--duration-s" => duration = Some(seconds(within(value()?, 60, 3_600)?)),
            "--evidence-dir" => evidence = Some(path(value()?)?),
            "--lease-dir" => lease_dir = Some(path(value()?)?),
            "--socks5" => proxy = socks5(&value()?)?,
            "--data-rest-url" => origins[0] = value()?,
            "--data-ws-url" => origins[1] = value()?,
            "--edge-url" => origins[2] = value()?,
            "--trade-url" => origins[3] = value()?,
            // Named only when shaped like a flag: anything else may be a pasted secret.
            _ => {
                let name = flag.split('=').next().unwrap_or_default();
                return Err(match flag_name(name) {
                    Some(name) => format!("unknown argument {name}; --help lists them"),
                    None => format!("argument {at}: not a flag{UNSHOWN}; --help lists them"),
                });
            }
        }
    }
    let need = |name: &str| format!("{name} is required; --help says what it is");
    for (given, name) in [(production, "--production"), (sole, "--sole-trader")] {
        if !given {
            return Err(need(name));
        }
    }
    let away_bps = away.ok_or_else(|| need("--away-bps"))?;
    let requote_bps = requote.ok_or_else(|| need("--requote-bps"))?;
    if requote_bps >= away_bps {
        return Err("--requote-bps: not under --away-bps".to_owned());
    }
    let [data_rest, data_ws, edge, trade] = origins;
    let opts = Options {
        namespace: namespace.ok_or_else(|| need("--namespace"))?,
        symbol: market.ok_or_else(|| need("--symbol"))?,
        size: size.ok_or_else(|| need("--size"))?,
        resting_cap_usd: resting.ok_or_else(|| need("--resting-cap-usd"))?,
        inventory_cap_usd: inventory.ok_or_else(|| need("--inventory-cap-usd"))?,
        away_bps,
        requote_bps,
        timer: timer.ok_or_else(|| need("--timer-s"))?,
        duration: duration.ok_or_else(|| need("--duration-s"))?,
        evidence_dir: evidence.ok_or_else(|| need("--evidence-dir"))?,
        data_rest,
        data_ws,
        edge,
        trade,
        proxy,
        lease_dir: match lease_dir {
            Some(dir) => dir,
            None => lease_dir_named(std::env::var_os("HOME"), "grvt_production")?,
        },
    };
    // A proxy reaches GRVT, never a stub on this machine. `Testnet` is how `testnet.rs` says "the
    // venue's own network".
    let target = if opts.production() {
        Target::Testnet
    } else {
        Target::LoopbackStub
    };
    direct_to_stub(target, &opts.proxy)?;
    Ok(Parsed::Run(Box::new(opts)))
}
