//! The report (`report.md`) and the same machine-readable (`evidence.json`), written from what
//! stage one found ([`Evidence`], [`crate::capture`]), each through the privacy check's patterns
//! before it is written ([`outputs`]). The report answers what decision 0132 items 1, 3 and 7 ask
//! of stage one, for each session and account read; a run that holds a connection first (decision
//! 0146) reports the hold too ([`crate::hold`]). A place-stage run's (FBC-9sk2) reports its
//! preflight, its stop marker, each named account's drop test (what answered each arm, whether
//! enabling cancels open orders, whether a graceful close cancelled X, the drop test's verdict,
//! the comparisons, any stop by name: [`crate::places`]), stage two (the exact-echo gate, the
//! characters our client ids exercised, whether `add_order` was accepted as encoded, how each
//! kind of frame gave back our client id, which statuses are rejects and ends, and how each
//! named account's crossing post-only was refused, and each taker IOC: how it came back, the
//! taker fee's sign and the order of its frames: [`crate::stage_two`], [`crate::taker`]), its
//! registries ([`crate::ledger::place_markdown`]) and what the run declares and leaves the owner
//! (the key, the declarations, the fences met, the unchecked confirmations and every hand action:
//! [`crate::taker::markdown`]), every cap, distance and attempt count as a fence met, never a
//! value (0151 item 10), stage three's pages ([`crate::pager`]), and decision 0132's list answered
//! for each named account ([`crate::answers`]; decision 0148 item 10).

use std::fmt::Write as _;

use serde_json::{Value, json};

use crate::capture::{Evidence, SessionRun, has_gap, list, partial_accounts, shown};
use crate::evidence::privacy_hits;
use crate::{by_order, hold, ledger, market, pager, places, refusals, stage_two};

/// Where the accounts read came from, and the conditions of every run on every account of the
/// user, as `evidence.json` says them (decisions 0144 item 3 and 0159 item 8).
pub const ACCOUNTS_NOTE: &str = "named by the run's configuration, not listed by QFEX: the probe \
     sends no GET /user/subaccounts (decision 0144 item 3), and never reads, arms or places on a \
     subaccount the configuration does not name. Every run rests on conditions the probe cannot \
     check, whether or not such a subaccount exists: that before the run the owner stops every \
     client of every account of the user, clears every account of the user and checks in QFEX's \
     app that none holds a position or an open order, TWAP or stop order on any market and that \
     nothing is pending into or out of a subaccount the configuration does not name, then closes \
     the app session of that check and starts the run at least one declared rate window after it \
     closed (the check's time); that from that stopping until the owner's look after the run, each \
     such subaccount holds no position and no open order, TWAP or stop order from the check on, no \
     program or API client connects to it, a read-only one included, no transfer, deposit or \
     withdrawal moves funds into or out of it, and no app session acts on it but that clearing, \
     while no client but the probe connects to any account of the user and the owner opens app \
     sessions only for these steps; that a run that arms goes through a SOCKS5 proxy whose \
     connections to QFEX leave from a host the owner controls, other than the probe's, and which \
     the owner restarts there after the run, before the hand actions, no hand action following a \
     run that armed with no such proxy, after which each such subaccount stays empty and idle \
     until a decision record decides; and that after any other run the owner makes the hand \
     actions, the probe's read where decision 0159 item 5 asks for one, and that look at each such \
     subaccount's history since the check's time (decision 0159 items 2 to 5). What the reads show \
     covers the named accounts alone";

impl Evidence {
    /// What the report's title says the run is for: the arm's capture, the hold, or both.
    fn about(&self) -> &'static str {
        match (self.hold_asked, self.arms.is_empty()) {
            (false, _) => "what answers the cancel-on-disconnect arm",
            (true, true) => "how a trade connection stays alive (the liveness hold)",
            (true, false) => {
                "how a trade connection stays alive (the liveness hold), and what answers the \
                 cancel-on-disconnect arm"
            }
        }
    }
}

/// Whether the arm was written, as the capture can say: yes when the journal shows it, no only
/// when it shows none and the capture is whole, and `None`, not shown, when it is partial.
fn arm_written(run: &SessionRun) -> Option<bool> {
    (run.arm_sent || run.partial.is_empty()).then_some(run.arm_sent)
}

/// The report.
pub fn markdown(ev: &Evidence) -> String {
    let mut s = String::new();
    let result = if ev.ok() { "complete" } else { "INCOMPLETE" };
    let hold = match ev.hold_asked {
        true => " The liveness hold: FBC-39ks and decision 0146.",
        false => "",
    };
    let title = match ev.places_asked {
        false if ev.by_order_asked.is_some() => format!(
            "# QFEX {} trades by order: decision 0164 item 11's read-only capture\n\n\
             FBC-cz6w, the step the owner's run FBC-0hkx makes; decisions 0164 items 5 and 11, \
             0132 items 5 and 7, and 0159.",
            ev.environment
        ),
        true => format!(
            "# QFEX {} place stages: the preflight, each named account's drop test, stage two's \
             crossing post-only and taker IOC, and stage three's pages\n\n\
             FBC-c6kw, FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g and FBC-4plj, slices of FBC-9sk2; \
             decisions 0132 items 4, 5 and 7, 0148 and 0151.",
            ev.environment
        ),
        false => format!(
            "# QFEX {} stage one: {}\n\n\
             FBC-l931, decision 0132 items 1, 3 and 7, and decision 0143.",
            ev.environment,
            ev.about()
        ),
    };
    let _ = writeln!(
        s,
        "{title}{hold} Environment: QFEX {}, under the probe mode `{}`. Started {} against {}. \
         Result: {result}.\n",
        ev.environment, ev.mode, ev.started, ev.target
    );
    let sessions = shown(ev);
    if let Some(line) = refusals::headline(ev, &sessions) {
        let _ = writeln!(s, "{line}");
    }
    if let Some(why) = &ev.stopped {
        let _ = writeln!(
            s,
            "**The probe stopped before its sessions ended:** {why}\n"
        );
    }
    if let Some(stop) = ev.stop {
        let _ = writeln!(
            s,
            "**The place stages' stop:** {stop}. No further session runs (decision 0132 item \
             7).\n"
        );
    }
    let (gap, partial) = match has_gap(ev) {
        false => ("", "none".to_owned()),
        true => (
            "**The journal is incomplete** (decision 0006): the run is incomplete, and a partial \
             capture concludes nothing of what answered its arm. ",
            partial_accounts(&sessions),
        ),
    };
    let [normal, safety] = ev.dropped;
    let writer = (ev.writer_failed.as_ref())
        .map(|e| format!(" The journal's writer stopped at an error: {e}."))
        .unwrap_or_default();
    let _ = writeln!(
        s,
        "{gap}Records the journal's sink dropped: {normal} Normal, {safety} Safety. Sessions \
         whose capture is partial: {partial}.{writer}\n"
    );
    let (n, names) = (ev.accounts.len(), ev.accounts.join(", "));
    let (held, around) = match (ev.hold_asked, ev.by_order_asked) {
        (true, _) => (
            " The liveness hold reads them as a session does before it opens, and again after \
             it ends, whatever ended it (decision 0146 item 3).",
            " and around the hold",
        ),
        (false, Some(_)) => (
            " The trades-by-order step reads them as a session does before it opens, and again \
             after it ends, whatever ended it, as the hold does.",
            " and around the trades-by-order step",
        ),
        (false, None) => ("", ""),
    };
    let _ = writeln!(
        s,
        "## The accounts read before each session{around}\n\n\
         Accounts named by the run's configuration, to be read before every session: {n} \
         ({names}; ids not shown), not a list QFEX gave: the probe sends no \
         `GET /user/subaccounts` (decision 0144). The table below lists the reads made. The probe \
         never reads, arms or places on a subaccount the configuration does not name. Every run \
         rests on conditions the probe cannot check, whether or not such a subaccount exists: that \
         before the run the owner stops every client of every account of the user, clears every \
         account of the user and checks in QFEX's app that none holds a position or an open order, \
         TWAP or stop order on any market and that nothing is pending into or out of a subaccount \
         the configuration does not name, then closes the app session of that check and starts the \
         run at least one declared rate window after it closed (the check's time); that from that \
         stopping until the owner's look after the run, each such subaccount holds no position and \
         no open order, TWAP or stop order from the check on, no program or API client connects to \
         it, a read-only one included, no transfer, deposit or withdrawal moves funds into or out \
         of it, and no app session acts on it but that clearing, while no client but the probe \
         connects to any account of the user and the owner opens app sessions only for these \
         steps; that a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave \
         from a host the owner controls, other than the probe's, and which the owner restarts \
         there after the run, before the hand actions, no hand action following a run that armed \
         with no such proxy, after which each such subaccount stays empty and idle until a \
         decision record decides; and that after any other run the owner makes the hand actions, \
         the probe's read where decision 0159 item 5 asks for one, and that look at each such \
         subaccount's history since the check's time (decision 0159 items 2 to 5). So what the \
         checks below show covers the named accounts alone; of a subaccount the configuration does \
         not name the probe shows nothing. A session starts only when every account it reads shows \
         no open order on `get_user_orders` (a socket that never arms) and flat REST positions \
         (decision 0132 item 7), and, reading that strictly, no REST `open_orders` either.{held}\n\n\
         | read | account | position rows | flat | REST open_orders | page orders | page TWAPs | page full |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- |"
    );
    for r in &ev.reads {
        let _ = writeln!(
            s,
            "| {} | {} | {} | {} | {} | {} | {} | {} |",
            refusals::read_when(r.before),
            r.label,
            r.rows,
            yn(r.flat),
            r.rest_open_orders,
            r.page_orders,
            r.page_twaps,
            yn(r.page_full)
        );
    }
    let _ = writeln!(s);
    match &ev.hold {
        Some(held) => hold::markdown(&mut s, held, ev.environment),
        None if ev.hold_asked => {
            let _ = writeln!(
                s,
                "## The liveness hold (FBC-39ks, decision 0146)\n\n\
                 The run asked for a hold, but it did not start: the probe stopped before it.\n"
            );
        }
        None => {}
    }
    match &ev.by_order {
        Some(run) => by_order::markdown(&mut s, run, ev.environment),
        None if ev.by_order_asked.is_some() => {
            let _ = writeln!(
                s,
                "## Trades by order (FBC-cz6w, decision 0164 item 11)\n\n\
                 The run asked for the trades-by-order step, but it did not start: the probe \
                 stopped before it.\n"
            );
        }
        None => {}
    }
    if let Some(pre) = &ev.preflight {
        market::markdown(&mut s, pre);
    }
    if let Some(marker) = &ev.marker {
        places::markdown(&mut s, marker);
    }
    for (n, run) in ev.drops.iter().enumerate() {
        places::drop_markdown(&mut s, run, n + 1 == ev.accounts.len());
    }
    let paged: Vec<&'static str> = ev.stage_three.iter().map(|r| r.session.account).collect();
    if let Some(two) = &ev.stage_two {
        stage_two::markdown(&mut s, two, &paged);
    }
    if !ev.stage_three.is_empty() {
        let two = ev.stage_two.as_ref();
        let crossed: Vec<&'static str> = two.map_or(Vec::new(), |t| {
            t.crosses.iter().map(|c| c.account).collect()
        });
        let finished = two.is_some_and(|t| t.finished);
        pager::markdown(&mut s, &ev.stage_three, (&crossed, finished));
    }
    if ev.places_asked {
        crate::answers::markdown(&mut s, ev, &sessions);
    }
    let asked_only = ev.hold_asked || ev.by_order_asked.is_some();
    let asked_none = ev.arms.is_empty() && asked_only && !ev.places_asked;
    let _ = writeln!(s, "## The sessions\n");
    match (asked_none, ev.places_asked && sessions.is_empty()) {
        // A place-stage run opens drop session one once its preflight and reads pass.
        (_, true) => {
            let _ = writeln!(
                s,
                "None: no session opened: the run stopped before drop session one.\n"
            );
        }
        (true, false) => {
            let _ = writeln!(s, "None: the run asked for no session (no --arm).\n");
        }
        (false, false) => {}
    }
    for run in &sessions {
        let arm = run.arm.as_deref().unwrap_or("none reported");
        let capture = match run.partial.is_empty() {
            true => "whole: no loss the run found could hold this session's records (no gap \
                     the journal's markers show, no drop they leave unaccounted, no record its \
                     writer left unwritten, no end of the journal left unread)"
                .to_owned(),
            false => format!("PARTIAL: {}", run.partial.join("; ")),
        };
        let _ = writeln!(
            s,
            "### {}\n\n\
             - Stream authenticated (authentication and the three subscriptions confirmed): {}\n\
             - Arm written: {}; its outcome as the session reported it: {arm}\n\
             - Ended by: {}; connection attempts {} (failed {}), arm failures {}, frames the \
               codec could not decode {}\n\
             - Error: {}\n\
             - Capture: {capture}\n\
             {}\n\n\
             **What it shows:** {}\n\n\
             | n | when | what | file |\n| --- | --- | --- | --- |",
            heading(run),
            yn(run.authenticated),
            arm_written(run).map_or("not shown (the capture is partial)", yn),
            run.ended_by,
            run.attempts,
            run.failed_attempts,
            run.arm_failures,
            run.decode_errors,
            run.error.as_deref().unwrap_or("none"),
            run.pages.markdown(),
            run.answer(),
        );
        for (n, f) in run.frames.iter().enumerate() {
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} |",
                n + 1,
                run.position(f),
                f.kind,
                f.file
            );
        }
        let _ = writeln!(s);
    }
    refusals::markdown(&mut s, ev, &sessions);
    match ev.places_asked {
        true => {
            ledger::place_markdown(&mut s, &ev.place_registries);
            crate::taker::markdown(&mut s, ev);
        }
        false if !asked_none => ledger::markdown(&mut s, &ev.registries),
        false => {}
    }
    let _ = writeln!(
        s,
        "## Files\n\n\
         Fixtures written: {}. Withheld: {}. Not written or not checked: {}.\n\n\
         Members whose string value a fixture keeps as received: {}. The privacy check knows \
         credential and address shapes only: read every fixture for an identifying string (an \
         email, a user name, an address in another form) before committing it.\n\n\
         {}",
        list(&ev.fixtures),
        list(&ev.withheld),
        list(&ev.errors),
        list(&ev.strings),
        match (ev.places_asked, ev.by_order_asked) {
            (true, _) => PLACES_NOT_MEASURED,
            (false, Some(_)) => by_order::FILES,
            (false, None) => STAGE_ONE_NOT_MEASURED,
        },
    );
    s
}

/// What stage one does not measure, as its report says it.
pub const STAGE_ONE_NOT_MEASURED: &str = "Not measured by stage one (FBC-9sk2's stages): whether \
     arming cancels open orders (a session starts only on accounts whose reads above show none), \
     whether a graceful close or a drop cancels, and everything decision 0132 asks of a place. Not \
     checked by the probe: the conditions of the run of decision 0159 items 2 to 5, as the \
     accounts section states them: the owner's stopping, clearing and check of every account of \
     the user and the wait before the run; each subaccount the configuration does not name empty \
     and idle, and no client but the probe connected to any account of the user, until the owner's \
     look after the run; and, after the run, the restart of the SOCKS5 proxy a run that arms goes \
     through, the hand actions, the probe's read and that look. The probe records none of them.";

/// What a place-stage run does not measure, as its report says it.
pub const PLACES_NOT_MEASURED: &str = "Decision 0132's list is answered above for each named \
     account, each item not measured there saying why. A flatten is made only after a fill of \
     ours, and the report shows each one made. Not measured by the drop test (decision 0132 item \
     4): an order placed through another live connection after the arm, and whether an arm or a \
     drop cancels another account's orders, since no order of ours rests on another account while \
     a session runs. Not checked by the probe: `--sole-trader`, the owner's declaration of any \
     deposit, withdrawal or transfer pending into or out of a subaccount the configuration does \
     not name let settle, then every client of every account of the user stopped, every account of \
     the user cleared and checked in QFEX's app to hold no position and no open order, TWAP or \
     stop order, with nothing pending into or out of such a subaccount at that check, the app \
     session of that check closed, and the run started at least one declared rate window after it \
     closed; and, from that stopping until the owner's look after the run, each such subaccount \
     idle and, from that check on, empty, no client but the probe connected to any account of the \
     user, named or not, and app sessions opened only for the owner's steps before and after the \
     run, as decision 0159 item 6 reads the flag (decision 0148 item 7), recorded as given; and \
     the owner's steps after the run, the restart of the proxy the run went through, the hand \
     actions, the probe's read and the look at each subaccount the configuration does not name \
     (decision 0159 item 5), not recorded. Nor can the probe show that no fill of ours traded with \
     a subaccount the configuration does not name: no read shows which account a fill traded with \
     (decision 0159 item 8).";

/// A session's heading: its account, and its name when it has one of its own.
fn heading(run: &SessionRun) -> String {
    match run.name.is_empty() {
        true => run.account.to_owned(),
        false => format!("{} ({})", run.name, run.account),
    }
}

/// What the run asked for: the accounts it arms on and whether it holds, and, for a place-stage
/// run alone (FBC-c6kw), `"place_stages": true`, so a run that stops before its preflight still
/// says it was one. A stage-one run's entry is as it was.
fn asked(ev: &Evidence) -> Value {
    let mut asked = json!({"arms": ev.arms, "hold": ev.hold_asked});
    if ev.places_asked {
        asked["place_stages"] = Value::Bool(true);
    }
    if let Some(max) = ev.by_order_asked {
        asked["trades_by_order"] = Value::from(max);
    }
    asked
}

/// The evidence, machine-readable.
pub fn to_json(ev: &Evidence) -> Value {
    let reads: Vec<Value> = ev
        .reads
        .iter()
        .map(|r| {
            json!({"read": refusals::read_when(r.before), "before": r.before,
                "account": r.label, "position_rows": r.rows,
                "flat": r.flat, "rest_open_orders": r.rest_open_orders,
                "page_orders": r.page_orders, "page_twaps": r.page_twaps, "page_full": r.page_full})
        })
        .collect();
    let shown = shown(ev);
    let sessions: Vec<Value> = shown
        .iter()
        .map(|run| {
            let frames: Vec<Value> = run
                .frames
                .iter()
                .map(|f| json!({"when": run.position(f), "what": f.kind, "file": f.file}))
                .collect();
            let mut session = json!({"account": run.account, "authenticated": run.authenticated,
                "arm_sent": arm_written(run), "arm_outcome": run.arm, "ended_by": run.ended_by,
                "attempts": run.attempts, "failed_attempts": run.failed_attempts,
                "arm_failures": run.arm_failures, "decode_errors": run.decode_errors,
                "error": run.error, "answer": run.answer(), "ok": run.ok(),
                "capture": if run.partial.is_empty() { "whole" } else { "partial" },
                "partial_because": run.partial, "orders_pages": run.pages.to_json(),
                "frames": frames});
            // A place stage's session is named (FBC-23ch): stage one's runs one per account.
            if !run.name.is_empty() {
                session["session"] = Value::from(run.name);
            }
            session
        })
        .collect();
    let [normal, safety] = ev.dropped;
    // A place-stage run is FBC-9sk2's; a trades-by-order run fills FBC-0hkx, the owner's run of
    // it; stage one's and the hold's are FBC-l931's.
    let ticket = match (ev.places_asked, ev.by_order_asked) {
        (true, _) => "FBC-9sk2",
        (false, Some(_)) => by_order::RUN_TICKET,
        (false, None) => "FBC-l931",
    };
    json!({"ticket": ticket, "started": ev.started, "environment": ev.environment,
        "exec_mode": ev.mode, "target": ev.target, "ok": ev.ok(),
        "journal_dropped": {"normal": normal, "safety": safety},
        "journal_writer_failed": ev.writer_failed,
        "stopped": ev.stopped,
        "stop": ev.stop,
        "stop_marker": ev.marker.as_ref().map(places::to_json),
        "accounts": {"source": "configuration", "named": ev.accounts,
            "count": ev.accounts.len(), "others_checked": false, "note": ACCOUNTS_NOTE},
        "asked": asked(ev),
        "hold": ev.hold.as_ref().map(|held| hold::to_json(held, ev.environment)),
        "trades_by_order": ev.by_order.as_ref().map(|run| by_order::to_json(run, ev.environment)),
        "place_stages": ev.preflight.as_ref().map(market::to_json),
        "reads": reads,
        "sessions": sessions,
        "provider_rate_refusals": refusals::to_json(ev, &shown),
        "registries": ledger::to_json(&ev.registries),
        "place_registries": ledger::place_to_json(&ev.place_registries),
        "drop_tests": ev.drops.iter().map(places::drop_to_json).collect::<Vec<Value>>(),
        "stage_two": ev.stage_two.as_ref().map(stage_two::to_json),
        "stage_three": pager::to_json(&ev.stage_three),
        "answers_0132": ev.places_asked.then(|| crate::answers::to_json(ev, &shown)),
        "declared": ev.places_asked.then(|| crate::taker::to_json(ev)),
        "fixtures": ev.fixtures, "kept_string_members": ev.strings,
        "fixtures_withheld": ev.withheld, "errors": ev.errors})
}

/// The texts of `report.md` and `evidence.json`, each through the privacy check's patterns: a
/// text they find something in is replaced by a note naming what was found, never the value,
/// and the run fails.
pub fn outputs(ev: &mut Evidence) -> (String, String) {
    let texts = |ev: &Evidence| (markdown(ev), to_json(ev).to_string());
    let (report, evidence) = texts(ev);
    for (name, text) in [("report.md", &report), ("evidence.json", &evidence)] {
        let hits = privacy_hits(text);
        if !hits.is_empty() {
            ev.errors
                .push(format!("{name} withheld: it held {}", hits.join(", ")));
        }
    }
    let (report, evidence) = texts(ev);
    let keep = |text: String| match privacy_hits(&text).is_empty() {
        true => text,
        false => "withheld: the privacy check's patterns found what may be a credential; the \
                  run failed\n"
            .to_owned(),
    };
    (keep(report), keep(evidence))
}

fn yn(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}
