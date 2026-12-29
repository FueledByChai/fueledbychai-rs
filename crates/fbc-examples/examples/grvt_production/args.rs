//! grvt_production's command line, parsed by hand as the other samples' are. Every number of the owner's
//! is required and has no default (decision 0200 item 6).

use std::path::PathBuf;
use std::time::Duration;

use fbc_runtime::ProxyConfig;
use rust_decimal::Decimal;

use crate::testnet::{
    Target, UNSHOWN, absolute, bounded, direct_to_stub, flag_name, lease_dir_named, positive,
    socks5,
};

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

/// The help text `--help` prints.
pub const USAGE: &str = "\
grvt_production: a fixed list of order-entry steps on one perpetual of GRVT's PRODUCTION, and a report
of what GRVT did (decision 0200). It has no testnet mode.

THE MONEY IS REAL. The run opens by buying only, at your size on every buy, and each buy is held to a
fence of twice GRVT's smallest order value. It drops its connection with an order resting, three times,
to see what GRVT does: an order may fill, and you may have to cancel one or close a position by hand.

THE TIMER CANCELS EVERYTHING ON THE SUB-ACCOUNT. GRVT's cancel-on-disconnect timer, which protects the
orders this program places, cancels every order of the sub-account when it runs out, on every market,
one you placed by hand included. Place nothing there until the program has ended and --timer-s has passed.

Usage: cargo run -p fbc-examples --example grvt_production -- [OPTIONS]

Environment (read at start and for each session; no value is ever printed):
  GRVT_API_KEY              the API key, with the Trade permission alone
  GRVT_SIGNING_KEY          the key's signing key (0x and 64 hex digits)
  GRVT_SUB_ACCOUNT_ID       the id of the sub-account the run has to itself (digits)

Required:
  --sole-trader             you confirm what the program cannot check: until the run has ended
                              - nothing else, a program or a person, trades this sub-account or sets
                                its cancel-on-disconnect timer
                              - it holds no take-profit, stop-loss or other trigger order, which
                                GRVT's list of open orders may not show
                              - no other sub-account of the main account spends its rate limits
                              - the API key has the Trade permission alone
  --namespace <N>           the client-id namespace your configuration allocates this sample, 1 to
                            65535
  --symbol <NAME>           the perpetual as GRVT names it, e.g. BTC_USDT_Perp
  --size <DEC>              the size of every buy. It is never changed: one that does not fit is
                            refused, and the sizes that would do are printed
  --resting-cap-usd <USD>   your resting cap
  --inventory-cap-usd <USD> your inventory cap
  --away-bps <N>            how far below the touch the buys that rest are placed, 20 to 2000
  --through-bps <N>         how far through the touch an order that takes may be priced, 1 to 100
  --fall-bps <N>            how far the price may fall and still leave the position large enough for
                            GRVT to let it be closed, 1 to 5000
  --timer-s <N>             the timer's length, 60 to 300 whole seconds. It is set again every quarter
                            of it
  --long-expiry-s <N>       how long the orders of steps 4 to 9 live, at least twice --timer-s and 60
                            more, at most 86400
  --short-expiry-s <N>      how long the orders of steps 2 and 3 live, at least 15 and under --timer-s
  --duration-s <N>          the longest the steps may take before the program Stops, 60 to 3600. Stop
                            itself may take the timer's length and a few minutes more
  --evidence-dir <DIR>      an absolute path that does not exist yet: report.md, evidence.json and the
                            journal are written there. The journal holds account data; keep it to
                            yourself

Options:
  --allow-fill              also step 6: a buy that takes, then a reduce-only sell that closes it. It
                            also lets the program close a position a resting order left. Without it,
                            nothing here may fill on purpose and any position is yours to close
  --socks5 <HOST:PORT>      connect through this SOCKS5 proxy (default: directly)
  --lease-dir <DIR>         an absolute path where the leases and the client-id high-water mark are
                            kept across runs (default $HOME/.fueledbychai/grvt_production)
  --data-rest-url, --data-ws-url, --edge-url, --trade-url <URL>
                            the four origins, for a loopback stub: any but GRVT's production ones or
                            four loopback ones is refused before anything connects
  -h, --help                print this help

The steps, each a BEGIN line, FACT lines and an OK, FAILED or NOT RUN line:
  account      the sub-account read, and empty; the size checked at every price the steps would use
  1-open       the order-entry session opened beside the program's own reading socket, its timer set
  2-expiry     a buy rests until its own expiry
  3-race       a buy, and its cancel by our id sent without waiting for the answer
  4-cancel     a buy rests, and is cancelled by GRVT's id
  5-cross      a post-only buy that would cross
  6-fill       a buy that takes, and its close (only with --allow-fill)
  7-drop       the socket dropped with a buy resting; a new session finds and cancels it
  8-timer      the refreshes stopped with a buy resting, until the timer cancels it
  9-timer      the same for a buy placed after the last refresh
  10-history   the order and fill histories read back to the first order
  stop         always: every order of the run cancelled and read, the session closed, a last look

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
    pub through_bps: u32,
    pub fall_bps: u32,
    pub timer: Duration,
    pub long_expiry: Duration,
    pub short_expiry: Duration,
    pub duration: Duration,
    pub evidence_dir: PathBuf,
    pub allow_fill: bool,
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
    let (mut away, mut through, mut fall) = (None, None, None);
    let (mut timer, mut long, mut short, mut duration) = (None, None, None, None);
    let (mut evidence, mut lease_dir) = (None, None);
    let (mut sole, mut allow_fill, mut proxy) = (false, false, ProxyConfig::Direct);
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
            "--sole-trader" => sole = true,
            "--allow-fill" => allow_fill = true,
            "--namespace" => namespace = Some(within(value()?, 1, 65_535)? as u16),
            "--symbol" => market = Some(symbol(&value()?)?),
            "--size" => size = Some(positive(&flag, &value()?)?),
            "--resting-cap-usd" => resting = Some(positive(&flag, &value()?)?),
            "--inventory-cap-usd" => inventory = Some(positive(&flag, &value()?)?),
            "--away-bps" => away = Some(within(value()?, 20, 2_000)? as u32),
            "--through-bps" => through = Some(within(value()?, 1, 100)? as u32),
            "--fall-bps" => fall = Some(within(value()?, 1, 5_000)? as u32),
            "--timer-s" => timer = Some(seconds(within(value()?, 60, 300)?)),
            "--long-expiry-s" => long = Some(seconds(within(value()?, 180, 86_400)?)),
            "--short-expiry-s" => short = Some(seconds(within(value()?, 15, 299)?)),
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
    if !sole {
        return Err(
            "--sole-trader is required: confirm what --help lists under it, which the program \
             cannot check"
                .to_owned(),
        );
    }
    let need = |name: &str| format!("{name} is required; --help says what it is");
    let timer = timer.ok_or_else(|| need("--timer-s"))?;
    let long_expiry = long.ok_or_else(|| need("--long-expiry-s"))?;
    let short_expiry = short.ok_or_else(|| need("--short-expiry-s"))?;
    if long_expiry < timer * 2 + Duration::from_secs(60) {
        return Err("--long-expiry-s: under twice --timer-s and 60 more".to_owned());
    }
    if short_expiry >= timer {
        return Err("--short-expiry-s: not under --timer-s".to_owned());
    }
    let [data_rest, data_ws, edge, trade] = origins;
    let opts = Options {
        namespace: namespace.ok_or_else(|| need("--namespace"))?,
        symbol: market.ok_or_else(|| need("--symbol"))?,
        size: size.ok_or_else(|| need("--size"))?,
        resting_cap_usd: resting.ok_or_else(|| need("--resting-cap-usd"))?,
        inventory_cap_usd: inventory.ok_or_else(|| need("--inventory-cap-usd"))?,
        away_bps: away.ok_or_else(|| need("--away-bps"))?,
        through_bps: through.ok_or_else(|| need("--through-bps"))?,
        fall_bps: fall.ok_or_else(|| need("--fall-bps"))?,
        timer,
        long_expiry,
        short_expiry,
        duration: duration.ok_or_else(|| need("--duration-s"))?,
        evidence_dir: evidence.ok_or_else(|| need("--evidence-dir"))?,
        allow_fill,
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

/// A market's name as GRVT spells a perpetual.
fn symbol(value: &str) -> Result<String, String> {
    let plain = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    if value.len() <= 40 && value.ends_with("_Perp") && value.bytes().all(plain) {
        Ok(value.to_owned())
    } else {
        Err(format!(
            "--symbol: not a perpetual as GRVT names it, e.g. BTC_USDT_Perp{UNSHOWN}"
        ))
    }
}
