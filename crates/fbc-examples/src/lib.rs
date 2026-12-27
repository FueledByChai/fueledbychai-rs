//! Sample programs the owner runs by hand; CI builds them but never runs one against a venue.
//!
//! This library target is empty. Each sample is an example target of this crate, with its
//! wiring in a module its integration test includes by path and runs against the conformance
//! kit's stub server on 127.0.0.1:
//!
//! - `md_watch` (`examples/md_watch/`): subscribes to a Paradex market (bbo, trades and the
//!   `deltas` book), a Binance USD-M symbol (`bookTicker` and the diff-depth book), a Hibachi
//!   contract, a Monaco perpetual and a GRVT perpetual (each its touch, trades, book and trading
//!   status) through fbc-runtime, keeps one fbc-book book per channel, and prints a line per
//!   update. It never sends an order and never reads a credential.
//!   `cargo run -p fbc-examples --example md_watch -- --help` lists its arguments.
//! - `testnet_trade` (`examples/testnet_trade/`): Paradex TESTNET only. Logs in, arms
//!   cancel-on-disconnect, resyncs, seeds the market by hand as a declared owner-assisted testnet
//!   run (decision 0067), places one post-only order of the size given on its command line
//!   (bounded by the resting cap), well away from the touch, through an fbc-oms authorization,
//!   cancels it, and Stops. Its credentials are read from the
//!   environment by `src/auth.rs` (a review path), which the sample and its test include by
//!   path: it is not a module of this empty library target.
//! - `paradex_testnet_acceptance` (`examples/paradex_testnet_acceptance/`): Paradex TESTNET only,
//!   FBC-8xr's acceptance run (FBC-xji8). testnet_trade's flags and helpers, reused by path;
//!   one run each of place, amend, cancel, batch create, cancel-many, an IOC expiry and
//!   cancel-on-disconnect on a dropped socket and on a graceful close, each through an fbc-oms
//!   authorization; after every step GET /orders and GET /positions compared with the order
//!   stream through its own authenticated REST reads (`src/auth_rest.rs`, a review path). It
//!   writes an evidence report, its machine-readable form, its journal and a scrubbed fixture
//!   slice. The crate's `README.md` says how the owner runs it.
//! - `testnet_quote` (`examples/testnet_quote/`, FBC-elg7): Paradex TESTNET only, a PLUMBING
//!   TEST, NOT A STRATEGY. Keeps one post-only order of a fixed size on each side a fixed number
//!   of basis points behind the touch and requotes them through fbc-oms's `ExecutionPlanner`
//!   (cancel-and-replace only, the caps checked on every place), cancelling every order of ours
//!   still open after each reconnect before it places, until Ctrl-C, `--duration` or
//!   `--cycles`; then Stop and a summary. With `--mainnet` (FBC-tyft), the same loop on Paradex
//!   MAINNET for a short supervised session behind `--mainnet` and `--sole-trader`: mainnet's
//!   guard (`src/mainnet.rs`, shared with `mainnet_smoke`), its credentials
//!   (`src/auth_mainnet.rs`), the operator's own positive caps (required, no default, no
//!   ceiling), offsets of at least 20 bps, at most an hour, never seeded by hand.
//! - `mainnet_smoke` (`examples/mainnet_smoke/`, FBC-p0aa): Paradex MAINNET, the owner's first
//!   prod order: testnet_trade's round trip (its `trade.rs`, by path), never seeded by hand, behind
//!   `--mainnet` and `--sole-trader`, the operator's own positive caps (required, no default, no
//!   ceiling), mainnet's URLs and chain id (checked against `GET /system/config`), the order sized
//!   to the minimum notional at the mark price. Its credentials come from mainnet-only variables
//!   (`src/auth_mainnet.rs`, a review path). It Starts only after a trustworthy resync seeded the
//!   market (Paradex's snapshot source is trustworthy, decision 0094).
//! - `qfex_preprod_probe` (`examples/qfex_preprod_probe/`, FBC-l931): QFEX PRE-PRODUCTION, or with
//!   `--production` QFEX PRODUCTION (decision 0143), stage one of decision 0132 item 7's probe.
//!   Before anything connects it refuses any origin but the environment's own (or, for a stub, all
//!   loopback), so a production origin without `--production` and a pre-production one with it, an
//!   account decision 0122 refuses, missing credentials and a proxied loopback origin. A production
//!   run's registries carry no testnet declaration (decision 0067). It reads the accounts its
//!   configuration names through the adapter's `account_reads` (decision 0144), never a subaccount
//!   the configuration does not name, which a run admits only while that subaccount is empty and
//!   idle from before the run until the owner's look after it (decision 0159: before the run the
//!   owner stops every client of every account of the user, clears and checks every account of the
//!   user in QFEX's app and waits at least 60 s after the app session of that check closed; a run
//!   that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a host the owner
//!   controls, other than the probe's; after the run the owner restarts that proxy there, makes the
//!   hand actions on the named accounts and the probe's read where decision 0159 asks for one, then
//!   that look, except that after a run that armed with no such proxy no hand action follows and
//!   each such subaccount stays empty and idle until a decision record decides), and starts a
//!   session only when each account it reads holds no open order and a flat position; then one
//!   `ExecSession` per account, one after the other, arms cancel-on-disconnect once and is stopped
//!   at the arm's outcome with no second attempt. It places nothing. It writes a report, its
//!   evidence, its journal and a scrubbed fixture slice of what answered the arm. Its credentials
//!   come from the environment through `src/auth_qfex.rs` (a review path), which also hands each
//!   signed read to the connector.
//! - `monaco_testnet` (`examples/monaco_testnet/`, FBC-hwz4): Monaco's testnet, a declared
//!   owner-assisted testnet run (decision 0067), or with `--production` its production at the pair's
//!   smallest size, a declared probe's (decision 0193). A fixed list of steps on one perpetual (sign in,
//!   the dead-man timer, an order that rests and its cancel, a post-only that would cross, behind
//!   `--allow-fill` an IOC and its flatten, a dropped socket, the timer left to fire twice, a
//!   restart with an order resting), each order through an fbc-oms authorization; after each step
//!   the account's lists compared with the stream; Stop whatever came before it; then a report.
//!   Its credentials and its own signed reads are `src/auth_monaco.rs`'s (a review path).
//!
//! The samples that trade, `qfex_preprod_probe` included, route their sessions into fbc-oms
//! through `fbc_live::link`, the ExecHandler-to-Registry glue in fbc-live (decision 0155), each
//! session's handler its `LinkHandler` with a boxed closure for its wake; the re-export shim the
//! probe included by path is gone (FBC-bddu). They share, by path, `src/testnet.rs` (the testnet
//! guard, the market's spec, the session's wiring, the client-id high-water mark, the touch and
//! mark reads); the mainnet ones `src/mainnet.rs` (the mainnet guard); `testnet_trade` (and so
//! `mainnet_smoke`) and `testnet_quote` also
//! share `src/positions.rs` (FBC-hpg6: `GET /positions` compared with the registry's position
//! after the first fill and at Stop, a mismatch the re-read confirms Stopping the run), which
//! reads through `src/auth_rest.rs`; none is a module of this library target.
