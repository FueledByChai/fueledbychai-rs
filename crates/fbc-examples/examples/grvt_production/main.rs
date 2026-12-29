//! grvt_production (FBC-o7bh): decision 0200's fixed list of order-entry steps on one perpetual of GRVT's
//! PRODUCTION, run by hand by the owner, with real money, and a report of what GRVT did. Never in CI. It has
//! no testnet mode: any origin but GRVT's production ones or a loopback stub's is refused before anything
//! connects.
//!
//! ```text
//! export GRVT_API_KEY=... GRVT_SIGNING_KEY=... GRVT_SUB_ACCOUNT_ID=...
//! cargo run -p fbc-examples --example grvt_production -- --help
//! ```
//!
//! `tests/grvt_production.rs` runs every step against a model of GRVT, offline.

mod args;
#[path = "../../src/auth_grvt.rs"]
mod auth_grvt;
use fbc_live::link;
// The market's read, md_watch's: this sample uses a part of it.
#[allow(dead_code)]
#[path = "../md_watch/counting.rs"]
mod counting;
#[allow(dead_code)]
#[path = "../md_watch/grvt.rs"]
mod grvt;
#[path = "../../src/grvt_samples.rs"]
mod grvt_samples;
#[allow(dead_code)]
#[path = "../md_watch/read.rs"]
mod read;
mod reads;
#[path = "../monaco_testnet/report.rs"]
mod report;
mod run;
mod sizes;
// Shared by the samples that trade: each uses a part of it.
#[allow(dead_code)]
#[path = "../../src/testnet.rs"]
mod testnet;
#[path = "../../src/unread.rs"]
mod unread;
/// The wall clock md_watch's market read asks for.
mod watch {
    pub use crate::testnet::wall_now as now;
}

use std::cell::RefCell;
use std::io;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;

use args::Parsed;

fn main() -> ExitCode {
    let opts = match args::parse(std::env::args().skip(1)) {
        Ok(Parsed::Run(opts)) => *opts,
        Ok(Parsed::Help) => {
            print!("{}", args::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprintln!("grvt_production: {e}");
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
            eprintln!("grvt_production: cannot start the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Written by a thread of its own: a stalled standard output never blocks the runtime the
    // timer's refreshes and the cancels run on.
    let (writer, printing) = testnet::detached(io::stdout());
    let out: testnet::Out = Rc::new(RefCell::new(writer));
    let wall: grvt_samples::Wall = Arc::new(testnet::wall_now);
    let lookup = |var: &str| std::env::var(var).ok();
    // The first Ctrl-C Stops; tokio keeps the later ones from ending the program half way.
    let interrupt = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let ran = runtime.block_on(run::run(&opts, &lookup, out, wall, interrupt));
    drop(runtime);
    let _ = printing.join();
    match ran {
        Ok(outcome) if outcome.ok => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("grvt_production: {e}");
            ExitCode::FAILURE
        }
    }
}
