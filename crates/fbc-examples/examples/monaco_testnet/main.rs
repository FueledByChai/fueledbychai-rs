//! monaco_testnet (FBC-hwz4): a fixed list of order-entry steps on one perpetual of Monaco, run by
//! hand by the owner, and a report of what Monaco did. Never in CI. It runs on Monaco's testnet, or
//! with `--production` (FBC-es3s, decision 0193) on its production at the pair's smallest size: any
//! other origin but a loopback stub is refused before anything connects.
//!
//! ```text
//! export MONACO_AGENT_WALLET_KEY=... MONACO_SESSION_SEED=... MONACO_OWNER_ID=... MONACO_CLIENT_ID=...
//! cargo run -p fbc-examples --example monaco_testnet -- --help
//! ```
//!
//! `tests/monaco_testnet.rs` runs every step against a Monaco-shaped stub, offline.

mod args;
#[path = "../../src/auth_monaco.rs"]
mod auth_monaco;
use fbc_live::link;
// The pair's read, md_watch's: this sample uses a part of it.
#[allow(dead_code)]
#[path = "../md_watch/monaco.rs"]
mod monaco;
#[allow(dead_code)]
#[path = "../md_watch/read.rs"]
mod read;
mod reads;
mod report;
mod run;
// Shared by the samples that trade: each uses a part of it.
#[allow(dead_code)]
#[path = "../../src/testnet.rs"]
mod testnet;
#[path = "../../src/unread.rs"]
mod unread;
/// The wall clock md_watch's pair read asks for.
mod watch {
    pub use crate::testnet::wall_now as now;
}

use std::cell::RefCell;
use std::io;
use std::process::ExitCode;
use std::rc::Rc;

use args::Parsed;

fn main() -> ExitCode {
    let opts = match args::parse(std::env::args().skip(1)) {
        Ok(Parsed::Run(opts)) => *opts,
        Ok(Parsed::Help) => {
            print!("{}", args::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("monaco_testnet: {e}");
            return ExitCode::from(2);
        }
    };
    // One thread, as the runtime's sessions run (design §5.1).
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("monaco_testnet: cannot start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Written by a thread of its own: a stalled standard output never blocks the runtime the
    // timer's refreshes and the cancels run on.
    let (writer, printing) = testnet::detached(io::stdout());
    let out: testnet::Out = Rc::new(RefCell::new(writer));
    let lookup = |var: &str| std::env::var(var).ok();
    // The first Ctrl-C Stops; tokio keeps the later ones from ending the program half way.
    let interrupt = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let ran = runtime.block_on(run::run(&opts, &lookup, out, interrupt));
    drop(runtime);
    let _ = printing.join();
    match ran {
        Ok(outcome) if outcome.ok => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("monaco_testnet: {e}");
            ExitCode::FAILURE
        }
    }
}
