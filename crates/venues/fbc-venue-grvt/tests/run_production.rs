//! FBC-12p1: the owner's run on GRVT's production (decision 0200), committed in
//! `fixtures/grvt/exec-recorded/run-production/`. The program wrote `report.md` and `evidence.json`; the
//! README beside them is an agent's. This holds the README, and what `exec::caps` rests on the run for
//! (decision 0201), to that evidence, and both files to holding nothing of the account's.

use std::path::Path;

use fbc_core::{CancelOnDisconnect, SnapshotSource};
use fbc_venue_grvt::exec;
use serde_json::Value;

fn read(name: &str) -> String {
    let dir = "../../../fixtures/grvt/exec-recorded/run-production";
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(dir).join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

fn evidence() -> Value {
    serde_json::from_str(&read("evidence.json")).unwrap()
}

/// Every run of whitespace as one space, so a phrase matches however the text wraps it.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn n(value: &Value) -> u64 {
    value
        .as_u64()
        .unwrap_or_else(|| panic!("no count: {value}"))
}

fn all<'a>(evidence: &'a Value, key: &str) -> &'a [Value] {
    evidence[key].as_array().unwrap()
}

/// The orders of `step`.
fn of_step<'a>(evidence: &'a Value, step: &str) -> Vec<&'a Value> {
    let orders = all(evidence, "orders").iter();
    orders.filter(|order| order["step"] == step).collect()
}

#[track_caller]
fn says(text: &str, what: &str) {
    assert!(text.contains(what), "not there: {what}");
}

#[test]
fn the_readme_answers_the_storys_questions_from_the_evidence() {
    let (evidence, readme) = (evidence(), flat(&read("README.md")));
    assert_eq!(evidence["ok"], true);
    assert_eq!(evidence["ended_early"], Value::Null);
    assert_eq!(evidence["sessions"], 4);

    let [open_before, placed_after] = all(&evidence, "timer_runs") else {
        panic!("two runs of the timer");
    };
    let length = n(&evidence["timer_s"]);
    for (run, step) in [(open_before, "8-timer"), (placed_after, "9-timer")] {
        assert_eq!((&run["step"], &run["fired"]), (&step.into(), &true.into()));
        assert_eq!(n(&run["length_ms"]), length * 1_000);
        assert_eq!(run["seen_by"], "its event");
        let [order] = of_step(&evidence, step)[..] else {
            panic!("one order in {step}");
        };
        assert_eq!(order["end"], "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED");
    }
    let late = [open_before, placed_after].map(|run| n(&run["late_ms"]));
    let [first, second] = late;
    says(
        &readme,
        &format!("Set to {length} s, it cancelled {first} ms and {second} ms after its time"),
    );

    for (list, question) in [
        ("open orders", "the open orders lag the stream"),
        ("positions", "the positions lag"),
        ("fills", "the fills lag"),
    ] {
        let mut found = all(&evidence, "lists").iter();
        let row = found.find(|row| row["list"] == list).unwrap();
        assert_eq!(
            (n(&row["longest_behind_ms"]), n(&row["not_in_time"])),
            (0, 0)
        );
        let agreed = n(&row["agreed"]);
        says(
            &readme,
            &format!("How far do {question}? | Not seen behind: {agreed} of {agreed} agreed"),
        );
    }
    let pace = n(&evidence["list_pace_ms"]);
    says(&readme, &format!("at most every {pace} ms"));

    let orders = all(&evidence, "orders");
    let answered: Vec<u64> = orders
        .iter()
        .map(|order| n(&order["answered_ms"]))
        .collect();
    let (least, most) = (
        answered.iter().min().unwrap(),
        answered.iter().max().unwrap(),
    );
    says(
        &readme,
        &format!("In {least} to {most} ms, over {} orders", orders.len()),
    );
    // The report alone times the cancels.
    let report = read("report.md");
    let cancels: Vec<&str> = report
        .lines()
        .filter_map(|line| line.strip_prefix("- its cancel was answered after "))
        .map(|line| line.split(' ').next().unwrap())
        .collect();
    let [one, other] = cancels[..] else {
        panic!("two cancels timed");
    };
    says(&readme, &format!("In {other} and {one} ms"));

    // GRVT left step 7's order to its cancel.
    assert_eq!(evidence["cancels_as_the_connection_drops_ms"], Value::Null);
    assert_eq!(of_step(&evidence, "7-drop")[0]["end"], "CLIENT_CANCEL");
    says(
        &readme,
        "GRVT did not cancel the order in the 10 s after the drop",
    );
    says(
        &report,
        "GRVT did not cancel the order in the 10 s after the connection dropped",
    );
}

#[test]
fn what_else_the_readme_says_is_in_the_evidence() {
    let (evidence, readme) = (evidence(), flat(&read("README.md")));
    let ends = |step: &str| -> Vec<String> {
        let orders = of_step(&evidence, step);
        orders
            .iter()
            .map(|o| o["end"].as_str().unwrap().to_owned())
            .collect()
    };
    for (step, end) in [
        ("2-expiry", "EXPIRED"),
        ("3-race", "CLIENT_CANCEL"),
        ("5-cross", "FAIL_POST_ONLY"),
    ] {
        assert_eq!(ends(step), [end]);
        assert_eq!(of_step(&evidence, step)[0]["traded"], false);
        says(&readme, &format!("`{end}`"));
    }
    assert_eq!(ends("6-fill"), ["FILLED", "FILLED"]);
    let past = n(&of_step(&evidence, "2-expiry")[0]["ended_ms"]) - 30_000;
    says(
        &readme,
        &format!("An order ended {past} ms after its signed expiry of 30 s"),
    );
    for order in all(&evidence, "orders") {
        assert_eq!(order["traded"], order["step"] == "6-fill", "{order}");
    }
}

/// Decision 0201 item 2: the lists are trusted on this run, and the timer declared holds the length seen.
#[test]
fn the_capabilities_that_rest_on_the_run_are_what_it_showed() {
    let order = exec::caps().order;
    assert_eq!(order.snapshot_source, SnapshotSource::Trustworthy);
    let pace = std::time::Duration::from_millis(n(&evidence()["list_pace_ms"]));
    assert!(order.snapshot_lag_bound > pace);
    let CancelOnDisconnect::DeadMan {
        min_ttl, max_ttl, ..
    } = order.cancel_on_disconnect
    else {
        panic!("a dead-man timer");
    };
    let shown = std::time::Duration::from_secs(n(&evidence()["timer_s"]));
    assert!((min_ttl..=max_ttl).contains(&shown));
}

/// No id, address or amount: no number longer than a time in ms here, nothing in hex, no decimal.
#[test]
fn the_runs_files_hold_nothing_of_the_accounts() {
    for name in ["report.md", "evidence.json"] {
        let text = read(name);
        let words = text.split(|c: char| !c.is_ascii_alphanumeric() && c != '.');
        for word in words.map(|word| word.trim_matches('.')) {
            let digits = word.bytes().filter(u8::is_ascii_digit).count();
            assert!(digits <= 6 && !word.starts_with("0x"), "{name}: {word}");
            let decimal = word.split_once('.');
            let decimal = decimal.is_some_and(|(whole, _)| whole.parse::<u64>().is_ok());
            assert!(!decimal, "{name}: {word}");
        }
        let lower = text.to_lowercase();
        for amount in ["usd ", "$", "cookie", "gravity"] {
            assert!(!lower.contains(amount), "{name}: {amount}");
        }
    }
}
