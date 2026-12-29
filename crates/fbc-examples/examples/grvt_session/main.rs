//! grvt_session (FBC-pwzb): one short supervised session on one perpetual of GRVT's PRODUCTION, run by hand
//! by the owner, with real money, under the owner's own caps (BT-904). A PLUMBING TEST, NOT A STRATEGY: one
//! post-only order a side, a fixed distance behind the touch, on fbc-live's order-safety glue. Never in CI. It
//! has no testnet mode: any origin but GRVT's production ones or a loopback stub's is refused before anything
//! connects.
//!
//! ```text
//! export GRVT_API_KEY=... GRVT_SIGNING_KEY=... GRVT_SUB_ACCOUNT_ID=...
//! cargo run -p fbc-examples --example grvt_session -- --help
//! ```
//!
//! `tests/grvt_session.rs` runs it against a model of GRVT, offline.

mod args;
// grvt_production's credentials and login, unchanged.
#[allow(dead_code)]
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
#[allow(dead_code)]
#[path = "../../src/grvt_samples.rs"]
mod grvt_samples;
#[allow(dead_code)]
#[path = "../md_watch/read.rs"]
mod read;
// grvt_production's reading socket: this program uses a part of it.
#[allow(dead_code)]
#[path = "../grvt_production/reads.rs"]
mod reads;
// The report of the samples that run steps: this program names none that did not run.
#[allow(dead_code)]
#[path = "../monaco_testnet/report.rs"]
mod report;
mod run;
mod session;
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
            eprintln!("grvt_session: {e}");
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
            eprintln!("grvt_session: cannot start the runtime: {e}");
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
            eprintln!("grvt_session: {e}");
            ExitCode::FAILURE
        }
    }
}
