//! monaco_testnet's command line, parsed by hand as the other samples' are.

use std::path::PathBuf;
use std::time::Duration;

use fbc_core::Side;
use fbc_runtime::ProxyConfig;
use rust_decimal::Decimal;

use crate::testnet::{
    Target, UNSHOWN, bounded, direct_to_stub, flag_name, lease_dir_named, positive, socks5,
};

pub const TESTNET_REST: &str = "https://staging.apimonaco.xyz";
pub const TESTNET_WS: &str = "wss://ws-staging.apimonaco.xyz";
/// Monaco's production, which `--production` alone reaches (decision 0193).
pub const PRODUCTION_REST: &str = "https://apimonaco.xyz";
pub const PRODUCTION_WS: &str = "wss://ws.apimonaco.xyz";

/// The wait the pair's read is configured with; nothing here subscribes market data.
pub const MONACO_RESUBSCRIBE_WAIT_MS: u64 = 2_000;

/// What md_watch's read of the pair takes (`examples/md_watch/monaco.rs`, included by path).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonacoOpts {
    pub symbol: String,
    pub rest: String,
    pub ws: String,
    pub timeout_ms: u64,
}

/// The help text `--help` prints.
pub const USAGE: &str = "\
monaco_testnet: a fixed list of order-entry steps on one perpetual of Monaco, and a report of what
Monaco did. Its TESTNET, unless --production is given: any origin but Monaco's testnet or a loopback
stub is then refused before anything connects. The market is seeded by hand, flat, since Monaco's
order snapshot may lag: a declared owner-assisted testnet run (decision 0067), or with --production a
declared probe's (decision 0193).

WITH --production THE MONEY IS REAL. Every order is of the pair's smallest size, on the account of
MONACO_OWNER_ID. The run drops its connection with an order resting, three or four times, to see
what Monaco does: an order may fill, and you may have to cancel one or close a position by hand.

THE TIMER CANCELS EVERYTHING ON THE MARKET. Monaco's dead-man timer, which protects the orders this
program places, cancels every order the account has on the market when it fires, one you placed by
hand included. It fires --timer-s after the last time this program set it, so wait that long after
the program ends before you place an order by hand on that market.

Usage: cargo run -p fbc-examples --example monaco_testnet -- [OPTIONS]

Environment (read once at start; no value is ever printed):
  MONACO_AGENT_WALLET_KEY   the delegated agent wallet's private key (0x and 64 hex digits)
  MONACO_SESSION_SEED       the secret the session keys are derived from (64 hex digits; not the
                            wallet's key)
  MONACO_OWNER_ID           the user id of the account that delegated to the agent (a lowercase
                            UUID)
  MONACO_CLIENT_ID          the client id Monaco issued you

Required:
  --sole-trader             you confirm that nothing else, a program or a person, trades this
                            market on this account during the run (but for --by-hand)
  --namespace <N>           the client-id namespace your configuration allocates this sample, 1 to
                            65535
  --symbol <BASE/QUOTE>     the perpetual, e.g. BTC/USDC
  --side <buy|sell>         the side of every order that rests, and of the one that takes
  --size <DEC>              the size of every order, a whole number of the pair's size steps; with
                            --production the pair's smallest order, and nothing else
  --away-bps <N>            how far behind the touch the orders that rest are placed, 100 to 2000
  --resting-cap-usd <USD>   your resting cap per side
  --inventory-cap-usd <USD> your inventory cap
  --leverage <DEC>          the leverage every order that may open a position states, 1 to 100
  --margin-mode <MODE>      isolated or cross
  --timer-s <N>             the timer's length, 5 to 900 whole seconds (30 is a fair choice). It is
                            set again every quarter of it
  --duration-s <N>          the longest the steps may take before the program Stops, 30 to 3600
  --evidence-dir <DIR>      an absolute path that does not exist yet: report.md and the journal are
                            written there. The journal holds account data; keep it to yourself

Options:
  --production              run on Monaco's production, with real money, in place of its testnet: any
                            other origin but a loopback stub is refused before anything connects
  --allow-fill <BPS>        also take: an IOC limit order priced this far through the touch, 1 to
                            100, then a reduce-only one that flattens it. Without it nothing here
                            may fill on purpose
  --by-hand <SECONDS>       in the first timer step, wait up to this long, 10 to 600, for you to
                            place one order by hand on the market in Monaco's app, far from the
                            touch, to see the timer cancel it too
  --wait-s <N>              how long each awaited thing may take, 1 to 60 (default 15)
  --rest-url <URL>          REST origin (default https://staging.apimonaco.xyz, with --production
                            https://apimonaco.xyz)
  --ws-url <URL>            WebSocket origin (default wss://ws-staging.apimonaco.xyz, with
                            --production wss://ws.apimonaco.xyz)
  --socks5 <HOST:PORT>      connect through this SOCKS5 proxy (default: directly)
  --lease-dir <DIR>         an absolute path where the leases and the client-id high-water mark are
                            kept across runs (default $HOME/.fueledbychai/monaco_testnet, with
                            --production $HOME/.fueledbychai/monaco_production)
  -h, --help                print this help

The steps, each a BEGIN line, FACT lines and an OK or FAILED line:
  sign-in      the program's own session: the text the wallet signs, one refresh
  arm          the order-entry session signs in, its timer set, its first snapshots read
  rest         a post-only order that rests, then its cancel
  cross        a post-only order that would cross
  fill         an IOC and its reduce-only flatten (only with --allow-fill)
  reconnect    the socket dropped with an order resting, and opened again
  timer-1      an order resting, the refreshes stopped, and the time until the timer cancels it
  timer-2      the same again: whether the timer protects after it has fired
  restart      every memory of the orders dropped with one resting, found and cancelled again
  stop         always: the kill switch, a cancel of each order of ours, a last look at the account
  key-again    whether a session key can be registered twice

After each step the account's open orders, positions and trades are read until they agree with what
the stream said; how long that took is a FACT. An order missing from a list is never taken for a
cancelled one.

OWNER lines say what is left for you to do. Ctrl-C Stops: press it once and wait for the last line.
";

/// What to do and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// On Monaco's production, with real money.
    pub production: bool,
    pub namespace: u16,
    pub symbol: String,
    pub side: Side,
    pub size: Decimal,
    pub away_bps: u32,
    pub resting_cap_usd: Decimal,
    pub inventory_cap_usd: Decimal,
    pub leverage: String,
    pub margin_mode: String,
    pub timer: Duration,
    pub duration: Duration,
    pub evidence_dir: PathBuf,
    /// How far through the touch the order that takes is priced; `None`: nothing takes.
    pub allow_fill: Option<u32>,
    pub by_hand: Option<Duration>,
    pub wait: Duration,
    pub rest_url: String,
    pub ws_url: String,
    pub proxy: ProxyConfig,
    pub lease_dir: PathBuf,
}

impl Options {
    /// How long after a refresh the next one is written, and how long before the timer's end
    /// nothing is placed.
    pub fn quarter(&self) -> Duration {
        self.timer / 4
    }

    /// How long a request waits for its answer: under the quarter, by more than Monaco may hold a
    /// place before it rests, and never more than 5 s.
    pub fn rest_timeout(&self) -> Duration {
        (self.timer / 5).min(Duration::from_secs(5))
    }

    /// What the pair's read takes.
    pub fn pair(&self) -> MonacoOpts {
        MonacoOpts {
            symbol: self.symbol.clone(),
            rest: self.rest_url.clone(),
            ws: self.ws_url.clone(),
            timeout_ms: 5_000,
        }
    }
}

/// What the command line asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Parsed {
    Help,
    Run(Box<Options>),
}

/// Parses the arguments after the program name; an error says which argument is wrong and shows no
/// value.
pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Parsed, String> {
    let (mut namespace, mut pair, mut side, mut size, mut away) = (None, None, None, None, None);
    let (mut resting, mut inventory, mut leverage, mut mode) = (None, None, None, None);
    let (mut timer, mut duration, mut evidence) = (None, None, None);
    let (mut allow_fill, mut by_hand, mut wait) = (None, None, 15);
    let (mut rest_url, mut ws_url, mut production) = (None, None, false);
    let (mut proxy, mut lease_dir, mut sole) = (ProxyConfig::Direct, None, false);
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
        let seconds = Duration::from_secs;
        match flag.as_str() {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--sole-trader" => sole = true,
            "--production" => production = true,
            "--namespace" => namespace = Some(bounded(&flag, &value()?, 1, 65_535)? as u16),
            "--symbol" => pair = Some(symbol(&value()?)?),
            "--side" => {
                side = Some(match value()?.as_str() {
                    "buy" => Side::Buy,
                    "sell" => Side::Sell,
                    _ => return Err(format!("--side: not buy or sell{UNSHOWN}")),
                })
            }
            "--size" => size = Some(positive(&flag, &value()?)?),
            "--away-bps" => away = Some(bounded(&flag, &value()?, 100, 2_000)? as u32),
            "--resting-cap-usd" => resting = Some(positive(&flag, &value()?)?),
            "--inventory-cap-usd" => inventory = Some(positive(&flag, &value()?)?),
            "--leverage" => leverage = Some(positive(&flag, &value()?)?.normalize().to_string()),
            "--margin-mode" => {
                mode = Some(match value()?.as_str() {
                    known @ ("isolated" | "cross") => known.to_owned(),
                    _ => return Err(format!("--margin-mode: not isolated or cross{UNSHOWN}")),
                })
            }
            "--timer-s" => timer = Some(seconds(bounded(&flag, &value()?, 5, 900)?)),
            "--duration-s" => duration = Some(seconds(bounded(&flag, &value()?, 30, 3_600)?)),
            "--evidence-dir" => evidence = Some(directory(&flag, &value()?)?),
            "--allow-fill" => allow_fill = Some(bounded(&flag, &value()?, 1, 100)? as u32),
            "--by-hand" => by_hand = Some(seconds(bounded(&flag, &value()?, 10, 600)?)),
            "--wait-s" => wait = bounded(&flag, &value()?, 1, 60)?,
            "--rest-url" => rest_url = Some(value()?),
            "--ws-url" => ws_url = Some(value()?),
            "--socks5" => proxy = socks5(&value()?)?,
            "--lease-dir" => lease_dir = Some(directory(&flag, &value()?)?),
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
            "--sole-trader is required: confirm that nothing else trades this market on this \
             account during the run"
                .to_owned(),
        );
    }
    let need = |name: &str| format!("{name} is required; --help says what it is");
    let (rest, ws, leases) = if production {
        (PRODUCTION_REST, PRODUCTION_WS, "monaco_production")
    } else {
        (TESTNET_REST, TESTNET_WS, "monaco_testnet")
    };
    let rest_url = rest_url.unwrap_or_else(|| rest.to_owned());
    let ws_url = ws_url.unwrap_or_else(|| ws.to_owned());
    // Whichever of Monaco's networks it is, a proxy may reach it.
    let target = if rest_url == rest && ws_url == ws {
        Target::Testnet
    } else {
        Target::LoopbackStub
    };
    direct_to_stub(target, &proxy)?;
    let opts = Options {
        production,
        namespace: namespace.ok_or_else(|| need("--namespace"))?,
        symbol: pair.ok_or_else(|| need("--symbol"))?,
        side: side.ok_or_else(|| need("--side"))?,
        size: size.ok_or_else(|| need("--size"))?,
        away_bps: away.ok_or_else(|| need("--away-bps"))?,
        resting_cap_usd: resting.ok_or_else(|| need("--resting-cap-usd"))?,
        inventory_cap_usd: inventory.ok_or_else(|| need("--inventory-cap-usd"))?,
        leverage: leverage.ok_or_else(|| need("--leverage"))?,
        margin_mode: mode.ok_or_else(|| need("--margin-mode"))?,
        timer: timer.ok_or_else(|| need("--timer-s"))?,
        duration: duration.ok_or_else(|| need("--duration-s"))?,
        evidence_dir: evidence.ok_or_else(|| need("--evidence-dir"))?,
        allow_fill,
        by_hand,
        wait: Duration::from_secs(wait),
        rest_url,
        ws_url,
        proxy,
        lease_dir: match lease_dir {
            Some(dir) => dir,
            None => lease_dir_named(std::env::var_os("HOME"), leases)?,
        },
    };
    Ok(Parsed::Run(Box::new(opts)))
}

/// `BASE/QUOTE` in letters and digits, as Monaco spells a pair.
fn symbol(value: &str) -> Result<String, String> {
    let part =
        |p: &str| (1..=16).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_alphanumeric());
    match value.split_once('/') {
        Some((base, quote)) if part(base) && part(quote) => Ok(value.to_owned()),
        _ => Err(format!(
            "--symbol: not a pair as Monaco spells it, e.g. BTC/USDC{UNSHOWN}"
        )),
    }
}

/// An absolute path, so that a value pasted by mistake never becomes a directory here.
fn directory(flag: &str, value: &str) -> Result<PathBuf, String> {
    let dir = PathBuf::from(value);
    if dir.is_absolute() {
        Ok(dir)
    } else {
        Err(format!("{flag}: not an absolute path{UNSHOWN}"))
    }
}
