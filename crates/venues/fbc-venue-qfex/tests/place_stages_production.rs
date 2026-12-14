//! FBC-9sk2: the owner's production run of the QFEX probe's place stages (decision 0148), on the
//! primary account and the subaccount, committed as three slices in
//! `fixtures/qfex/exec-recorded/`: `drop-production/` (both sessions of each named account's
//! drop test, decision 0132 item 4), `places-production/` (stage two's crossing and taker IOC
//! sessions) and `pages-production/` (stage three's sessions and the pages its pager read).
//!
//! The probe wrote every frame and page, the run's `report.md` and `evidence.json` (the same two
//! files in each slice) and each README's first sections; the sections from "The run's report
//! and evidence" on are an agent's. This test holds:
//!
//! - each slice to the probe's scrub (decision 0148 item 10): no `SYNTHETIC` marker and no
//!   journal, every frame JSON, each `symbol` the placeholder, each id blanked to `2`s, every
//!   number zeroed but a fee's sign, and no string kept but the values [`KEPT`] fixes, member by
//!   member, whatever the evidence names; and each README's own list of those members to them;
//! - the frames to the evidence's list of them, session by session, and the pages to stage
//!   three's evidence;
//! - the report to its evidence;
//! - each README's added sections to the evidence and the frames, every number derived from
//!   them;
//! - `fixtures/qfex/README.md` to the three directories.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

const DROP: &str = "drop-production";
const PLACES: &str = "places-production";
const PAGES: &str = "pages-production";
const SLICES: [&str; 3] = [DROP, PLACES, PAGES];
const ACCOUNTS: [&str; 2] = ["primary", "subaccount"];
/// The one placeholder each frame's `symbol` carries.
const PLACEHOLDER: &str = "22222222";
/// Where each README's added sections begin.
const ADDED: &str = "## The run's report and evidence";
/// Where the probe's part of each README lists the members keeping a string value.
const KEEPING: &str = "the members the run found keeping a string value: ";
/// Every string the probe's scrub kept, member by member, as the owner's read of these frames
/// sees them: the values this run's frames hold, fixed here and not read from the evidence, so a
/// value the scrub should not have kept fails whatever the evidence names.
const KEPT: [(&str, &[&str]); 11] = [
    ("aggressor_side", &["BUY", "SELL"]),
    ("execution_type", &["NEW"]),
    ("margin_mode", &["cross"]),
    ("order_origin", &["PORT"]),
    ("order_type", &["LIMIT"]),
    ("side", &["BUY", "SELL"]),
    ("status", &["ACK", "CANCELLED", "FILLED"]),
    ("subscribed", &["fills", "order_responses", "positions"]),
    ("tif", &["IOC"]),
    ("time_in_force", &["GTC", "IOC"]),
    ("type", &["ALO", "LIMIT", "cancel_on_disconnect"]),
];
/// The evidence's names for the items of decision 0132's list and the echoes this test reads.
const NOT_PLACED: &str = concat!(
    "get_user_trades rows naming an order the codec did not place ",
    "(decision 0132 item 5)"
);
const HISTORIC: &str = "What GET /user/historic-orders shows for each order of ours that ended";
const RESYNCS: &str = concat!(
    "Each resync against REST's open_orders ",
    "(decision 0132 item 5's cross-check)"
);
const ENDS: &str = concat!(
    "ends (a status after its order's ACK, ",
    "or a fill's or an IOC's end wherever it came)"
);

/// What each README says of the run's time of day, cut on the owner's direction (FBC-9sk2).
const TIME_OF_DAY_CUT: &str = concat!(
    "On the owner's direction (FBC-9sk2), the run's start is given by its date alone: the probe ",
    "wrote its time of day, to the second, in `report.md`'s third line and in `evidence.json`'s ",
    "`started`, and it was cut from both after the run. With every `symbol` blanked to ",
    "`22222222`, the run's trades then cannot be found by their minute on QFEX's public trade ",
    "history. Nothing else in either file differs from what the probe wrote."
);

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/qfex")
}

fn slice(name: &str) -> PathBuf {
    fixtures().join("exec-recorded").join(name)
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The run's evidence, which every slice holds byte for byte (checked below).
fn evidence() -> Value {
    serde_json::from_str(&read(&slice(DROP).join("evidence.json"))).unwrap()
}

fn report() -> String {
    read(&slice(DROP).join("report.md"))
}

fn frame(slice_name: &str, file: &str) -> Value {
    let text = read(&slice(slice_name).join(file));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{slice_name}/{file}: {e}"))
}

/// Every run of whitespace as one space, so a phrase matches however the text wraps it.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A README's added sections, flattened.
fn added(slice_name: &str) -> String {
    let readme = read(&slice(slice_name).join("README.md"));
    let at = readme
        .find(ADDED)
        .unwrap_or_else(|| panic!("{slice_name}: no section {ADDED}"));
    flat(&readme[at..])
}

#[track_caller]
fn has(readme: &str, phrase: &str) {
    assert!(readme.contains(&flat(phrase)), "the README lacks: {phrase}");
}

fn n(v: &Value) -> u64 {
    v.as_u64().unwrap_or_else(|| panic!("not a count: {v}"))
}

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or_else(|| panic!("not a string: {v}"))
}

fn arr(v: &Value) -> &Vec<Value> {
    v.as_array().unwrap_or_else(|| panic!("not an array: {v}"))
}

fn strs(v: &Value) -> Vec<&str> {
    arr(v).iter().map(s).collect()
}

/// The frame QFEX sent for each arm: an ack echoing it.
fn arm_ack() -> Value {
    json!({"ack": {"incoming_message": {
        "type": "cancel_on_disconnect",
        "params": {"cancel_on_disconnect": true}
    }}})
}

/// A frame's one top-level member.
fn kind(v: &Value) -> &str {
    let m = v.as_object().unwrap();
    assert_eq!(m.len(), 1, "one top-level member: {v}");
    m.keys().next().unwrap()
}

/// The slice that holds a session's frames.
fn slice_of(session: &str) -> &'static str {
    match session {
        "drop session one" | "drop session two" => DROP,
        "the crossing session" | "the taker IOC session" => PLACES,
        "the stage-three session" => PAGES,
        other => panic!("a session no slice holds: {other}"),
    }
}

/// A session's frame files share `<account>-<session>-`.
fn prefix(account: &str, session: &str) -> String {
    format!("{account}-{}-", session.replace(' ', "-"))
}

fn session<'a>(e: &'a Value, account: &str, name: &str) -> &'a Value {
    arr(&e["sessions"])
        .iter()
        .find(|x| x["account"] == account && x["session"] == name)
        .unwrap_or_else(|| panic!("no session {name} on {account}"))
}

/// A session's frames, in the order received, each with its file name.
fn frames(e: &Value, account: &str, name: &str) -> Vec<(String, Value)> {
    arr(&session(e, account, name)["frames"])
        .iter()
        .map(|f| {
            let file = s(&f["file"]).to_owned();
            let v = frame(slice_of(name), &file);
            (file, v)
        })
        .collect()
}

/// A session's frames of one kind.
fn of_kind<'a>(frames: &'a [(String, Value)], k: &str) -> Vec<&'a (String, Value)> {
    frames.iter().filter(|(_, v)| kind(v) == k).collect()
}

/// The counter in a frame's file name: `primary-...-019-in-window.json` gives `019`.
fn counter(file: &str) -> &str {
    let parts: Vec<&str> = file.split('-').collect();
    parts[parts.len() - 3]
}

/// Items as a README lists them: `a`, `b` and `c`.
fn listed(items: &[&str]) -> String {
    let quoted: Vec<String> = items.iter().map(|i| format!("`{i}`")).collect();
    match quoted.split_last() {
        None => String::new(),
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

/// The text between `before`, from `from` on, and the next `after`.
fn between<'a>(text: &'a str, from: usize, before: &str, after: &str) -> (&'a str, usize) {
    let start = from
        + text[from..]
            .find(before)
            .unwrap_or_else(|| panic!("{before}"))
        + before.len();
    let end = start
        + text[start..]
            .find(after)
            .unwrap_or_else(|| panic!("{after}"));
    (&text[start..end], end)
}

/// A report section: the lines after its heading, up to the next heading.
fn section<'a>(report: &'a str, heading: &str) -> &'a str {
    let start = report
        .find(&format!("\n{heading}\n"))
        .unwrap_or_else(|| panic!("no section {heading}"))
        + heading.len()
        + 2;
    let rest = &report[start..];
    &rest[..rest.find("\n#").unwrap_or(rest.len())]
}

/// The members of the trades rows a drop session's reads listed.
fn trade_fields<'a>(t: &'a Value, which: &str) -> Vec<&'a str> {
    strs(&t[which]["after"]["trade_fields"])
}

fn is_id(member: &str) -> bool {
    member == "id" || member.ends_with("_id")
}

/// What the probe's scrub leaves (decision 0148 item 10, as 0151 item 7 reads it): each `symbol`
/// the placeholder, each id blanked to `2`s at its length (or null, as QFEX sends a `trade_id`
/// before a fill), every number zero but a fee's sign, and every other string one [`KEPT`] names
/// for its member, gathered into `seen`. A failure names the member, never the value.
fn scrubbed(at: &str, v: &Value, member: Option<&str>, seen: &mut BTreeSet<(String, String)>) {
    match v {
        Value::Object(m) => {
            for (k, x) in m {
                scrubbed(&format!("{at}.{k}"), x, Some(k), seen);
            }
        }
        Value::Array(a) => {
            for (i, x) in a.iter().enumerate() {
                scrubbed(&format!("{at}[{i}]"), x, member, seen);
            }
        }
        Value::String(t) => match member {
            Some("symbol") => assert!(t == PLACEHOLDER, "{at}: a symbol not the placeholder"),
            Some(k) if is_id(k) => assert!(
                !t.is_empty() && t.bytes().all(|b| b == b'2'),
                "{at}: an id not blanked"
            ),
            Some(k) => {
                assert!(
                    KEPT.iter()
                        .any(|(m, vs)| *m == k && vs.contains(&t.as_str())),
                    "{at}: a string the scrub does not keep in {k}"
                );
                seen.insert((k.to_owned(), t.clone()));
            }
            None => panic!("{at}: a string outside a member"),
        },
        Value::Number(x) if member == Some("fee") => {
            assert!(
                matches!(x.as_i64(), Some(-1..=1)),
                "{at}: a fee kept as more than its sign"
            )
        }
        Value::Number(x) => assert_eq!(x.as_f64(), Some(0.0), "{at}: a number not zeroed"),
        Value::Null => assert!(member.is_some_and(is_id), "{at}: a null outside an id"),
        Value::Bool(_) => {}
    }
}

/// The strings a slice's frames and pages keep, member by member, each held to [`KEPT`].
fn kept_in(slice_name: &str) -> BTreeSet<(String, String)> {
    let mut seen = BTreeSet::new();
    for entry in fs::read_dir(slice(slice_name)).unwrap() {
        let file = entry.unwrap().file_name().into_string().unwrap();
        if file.ends_with(".json") && file != "evidence.json" {
            let at = format!("{slice_name}/{file}");
            scrubbed(&at, &frame(slice_name, &file), None, &mut seen);
        }
    }
    seen
}

/// The members a set of kept strings is in, in order.
fn members_of(kept: &BTreeSet<(String, String)>) -> Vec<String> {
    let members: BTreeSet<&String> = kept.iter().map(|(m, _)| m).collect();
    members.into_iter().cloned().collect()
}

/// The probe's part of a README: its list of the members keeping a string value.
fn probe_list(slice_name: &str) -> Vec<String> {
    let readme = read(&slice(slice_name).join("README.md"));
    let probe = &readme[..readme.find(ADDED).unwrap()];
    let at = probe
        .find(KEEPING)
        .unwrap_or_else(|| panic!("{slice_name}: no list of kept members"))
        + KEEPING.len();
    let line = probe[at..].lines().next().unwrap();
    line.trim_end_matches('.')
        .split("; ")
        .map(str::to_owned)
        .collect()
}

/// The paragraph every README opens its added sections with: the run's report and evidence
/// beside the frames, and how the run ended.
fn the_run(e: &Value, readme: &str, others: [&str; 2]) {
    assert_eq!(e["ok"], true);
    assert_eq!(e["errors"], json!([]));
    assert_eq!(e["stop"], Value::Null);
    assert_eq!(e["stopped"], Value::Null);
    assert_eq!(e["stop_marker"]["written"], Value::Null);
    assert_eq!(n(&e["journal_dropped"]["normal"]), 0);
    assert_eq!(n(&e["journal_dropped"]["safety"]), 0);
    for x in arr(&e["sessions"]) {
        assert_eq!(x["capture"], "whole");
        assert_eq!(x["partial_because"], json!([]));
    }
    for phrase in [
        "`report.md` and `evidence.json` beside these frames are the run's report and evidence \
         as the probe wrote them, but for the run's time of day, withheld (below)."
            .to_owned(),
        format!(
            "`{}/` and `{}/` hold the same two files, so each slice stands alone.",
            others[0], others[1]
        ),
        "this README and those two files; the run's journal stays with the owner.".to_owned(),
        format!(
            "The run started on {} (UTC) and its report says \"Result: complete\": its journal's \
             sink \
             dropped no record, no session's capture was partial, no stop came, and the run \
             wrote no stop marker.",
            s(&e["started"])
        ),
        TIME_OF_DAY_CUT.to_owned(),
        "`crates/venues/fbc-venue-qfex/tests/place_stages_production.rs` holds the sections from \
         \"The run's report and evidence\" on to the run's evidence"
            .to_owned(),
    ] {
        has(readme, &phrase);
    }
}

/// Each slice holds its frames, its README and the run's report and evidence, nothing else, and
/// every frame is scrubbed as the probe says.
#[test]
fn each_slice_holds_scrubbed_frames_its_readme_and_the_run_s_report_and_evidence() {
    let e = evidence();
    // The members the evidence names as keeping a string are the ones KEPT fixes.
    let members: Vec<String> = KEPT.iter().map(|(m, _)| (*m).to_owned()).collect();
    assert_eq!(strs(&e["kept_string_members"]), members);
    let mut seen_all = BTreeSet::new();
    let report = fs::read(slice(DROP).join("report.md")).unwrap();
    let evidence = fs::read(slice(DROP).join("evidence.json")).unwrap();
    // The evidence lists the files the run wrote: each slice's frames, then its README.
    let written = strs(&e["fixtures"]);
    let mut groups = written.split(|f| *f == "README.md");
    for name in SLICES {
        let dir = slice(name);
        let mut on_disk = BTreeSet::new();
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let file = entry.file_name().into_string().unwrap();
            assert!(
                entry.file_type().unwrap().is_file(),
                "{name}/{file}: not a file (a journal stays with the owner)"
            );
            assert_ne!(
                file, "SYNTHETIC",
                "{name}: recorded, so no SYNTHETIC marker"
            );
            assert!(
                !file.contains("journal") && !file.contains(".fbcj"),
                "{name}/{file}: the journal stays with the owner"
            );
            match file.as_str() {
                "README.md" => {}
                "report.md" => assert!(fs::read(entry.path()).unwrap() == report, "{name}"),
                "evidence.json" => assert!(fs::read(entry.path()).unwrap() == evidence, "{name}"),
                _ => {
                    assert!(file.ends_with(".json"), "{name}/{file}");
                    on_disk.insert(file);
                }
            }
        }
        for file in ["README.md", "report.md", "evidence.json"] {
            assert!(dir.join(file).is_file(), "{name}/{file}");
        }
        let listed: BTreeSet<String> = groups
            .next()
            .unwrap()
            .iter()
            .map(|f| (*f).to_owned())
            .collect();
        assert_eq!(on_disk, listed, "{name}: the frames the run wrote");
        let mut seen = BTreeSet::new();
        for file in &on_disk {
            scrubbed(
                &format!("{name}/{file}"),
                &frame(name, file),
                None,
                &mut seen,
            );
        }
        // The probe's own list in the README names this slice's members, but stage three's,
        // which names the whole run's (its added sections say so).
        let want = match name {
            PAGES => members.clone(),
            _ => members_of(&seen),
        };
        assert_eq!(
            probe_list(name),
            want,
            "{name}: the README's list of kept members"
        );
        seen_all.extend(seen);
    }
    // Every value KEPT fixes is one a frame holds: the list is no wider than the run.
    let pinned: BTreeSet<(String, String)> = KEPT
        .iter()
        .flat_map(|(m, vs)| vs.iter().map(|v| ((*m).to_owned(), (*v).to_owned())))
        .collect();
    assert_eq!(seen_all, pinned, "the strings the run's frames keep");
    assert_eq!(
        groups.next().map(<[&str]>::len),
        Some(0),
        "the last README ends the list"
    );
    assert_eq!(groups.next(), None);
    // No marker above them makes them synthetic either.
    for dir in ["exec-recorded", "."] {
        assert!(!fixtures().join(dir).join("SYNTHETIC").exists(), "{dir}");
    }
}

/// Each session's frames are the ones its evidence lists, each of the kind it names, and each of
/// the pager's pages is what stage three's evidence says it listed.
#[test]
fn each_session_s_frames_and_each_page_are_the_evidence_s() {
    let e = evidence();
    let mut covered: BTreeSet<(String, String)> = BTreeSet::new();
    for x in arr(&e["sessions"]) {
        let (account, name) = (s(&x["account"]), s(&x["session"]));
        let dir = slice_of(name);
        let pre = prefix(account, name);
        let listed = arr(&x["frames"]);
        let on_disk: Vec<String> = {
            let mut v: Vec<String> = fs::read_dir(slice(dir))
                .unwrap()
                .map(|f| f.unwrap().file_name().into_string().unwrap())
                .filter(|f| f.starts_with(&pre))
                .collect();
            v.sort();
            v
        };
        let files: Vec<&str> = listed.iter().map(|f| s(&f["file"])).collect();
        assert_eq!(files, on_disk, "{account}, {name}");
        for (i, f) in listed.iter().enumerate() {
            let file = s(&f["file"]);
            assert_eq!(file, format!("{pre}{:03}-{}.json", i + 1, s(&f["when"])));
            let v = frame(dir, file);
            match s(&f["what"]) {
                "ack echoing the arm" => assert_eq!(v, arm_ack(), "{file}"),
                what => assert_eq!(what, format!("{{{}}}", kind(&v)), "{file}"),
            }
            assert!(covered.insert((dir.to_owned(), file.to_owned())));
        }
    }
    // The pager's pages, in the order read.
    for x in arr(&e["stage_three"]) {
        let account = s(&x["account"]);
        let pages = arr(&x["pages"]);
        let pre = format!("{account}-the-pager-");
        let count = fs::read_dir(slice(PAGES))
            .unwrap()
            .filter(|f| {
                let f = f.as_ref().unwrap().file_name();
                f.to_str().unwrap().starts_with(&pre)
            })
            .count();
        assert_eq!(count, pages.len(), "{account}: a file per page");
        for (i, page) in pages.iter().enumerate() {
            let file = format!("{pre}{:02}.json", i + 1);
            let v = frame(PAGES, &file);
            let answer = &v["all_orders_response"];
            assert_eq!(kind(&v), "all_orders_response");
            let orders = arr(&answer["orders"]);
            assert_eq!(answer["twaps"], json!([]), "{file}");
            let came = s(&page["came"]);
            assert!(came.contains("; 0 orders not ours; 0 TWAPs; "), "{came}");
            let full = came.ends_with("; full");
            assert!(full || came.ends_with("; short"), "{came}");
            assert_eq!(orders.len() as u64 == n(&page["size"]), full, "{file}");
            assert_eq!(
                orders.is_empty(),
                came.starts_with("listed none of ours;"),
                "{file}"
            );
            for o in orders {
                assert_eq!(o["status"], "ACK");
                assert_eq!(o["type"], "ALO");
                assert_eq!(o["time_in_force"], "GTC");
            }
            assert!(covered.insert((PAGES.to_owned(), file)));
        }
    }
    // Nothing else: every frame of every slice is a session's or a page.
    for name in SLICES {
        for f in fs::read_dir(slice(name)).unwrap() {
            let file = f.unwrap().file_name().into_string().unwrap();
            if file.ends_with(".json") && file != "evidence.json" {
                assert!(
                    covered.contains(&(name.to_owned(), file.clone())),
                    "{name}/{file}"
                );
            }
        }
    }
}

/// The report, as the probe wrote it, states its evidence: how the run ended, the reads, each
/// session's frames and decision 0132's list for each account.
#[test]
fn the_report_states_its_evidence() {
    let e = evidence();
    let report = report();
    let head = report.lines().nth(2).unwrap();
    assert_eq!(e["environment"], "production");
    assert_eq!(e["exec_mode"], "production_probe");
    assert_eq!(e["ticket"], "FBC-9sk2");
    assert!(
        head.contains("Environment: QFEX production, under the probe mode `production_probe`.")
    );
    assert!(head.contains(&format!(
        "Started {} against QFEX production.",
        s(&e["started"])
    )));
    assert!(head.ends_with("Result: complete."), "{head}");
    assert_eq!(e["ok"], true);
    let dropped = format!(
        "Records the journal's sink dropped: {} Normal, {} Safety. Sessions whose capture is \
         partial: none.",
        n(&e["journal_dropped"]["normal"]),
        n(&e["journal_dropped"]["safety"])
    );
    assert!(report.lines().any(|l| l == dropped));
    assert!(arr(&e["sessions"]).iter().all(|x| x["capture"] == "whole"));
    // The stop marker an earlier run wrote, cleared; none written.
    let marker = &e["stop_marker"];
    assert_eq!(marker["found"], json!(["UnexpectedFill"]));
    assert_eq!(marker["cleared"], true);
    assert_eq!(marker["written"], Value::Null);
    assert!(report.contains(
        "A stop marker from an earlier place-stage run was found (its stop: UnexpectedFill)."
    ));
    assert!(report.contains(
        "It was cleared after every named account read clean. This run wrote no stop marker."
    ));
    // The reads, row by row.
    let yes = |v: &Value| if v == true { "yes" } else { "no" };
    for r in arr(&e["reads"]) {
        let row = format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} |",
            s(&r["read"]),
            s(&r["account"]),
            n(&r["position_rows"]),
            yes(&r["flat"]),
            n(&r["rest_open_orders"]),
            n(&r["page_orders"]),
            n(&r["page_twaps"]),
            yes(&r["page_full"])
        );
        assert!(report.lines().any(|l| l == row), "the report lacks {row}");
    }
    // Each session's frames, in its own section.
    for x in arr(&e["sessions"]) {
        let heading = format!("### {} ({})", s(&x["session"]), s(&x["account"]));
        let rows: Vec<&str> = section(&report, &heading)
            .lines()
            .filter(|l| {
                l.strip_prefix("| ")
                    .and_then(|l| l.split(' ').next())
                    .is_some_and(|c| c.parse::<u32>().is_ok())
            })
            .collect();
        let frames = arr(&x["frames"]);
        assert_eq!(rows.len(), frames.len(), "{heading}");
        for (i, (row, f)) in rows.iter().zip(frames).enumerate() {
            let want = format!(
                "| {} | {} | {} | {} |",
                i + 1,
                s(&f["when"]),
                s(&f["what"]),
                s(&f["file"])
            );
            assert_eq!(*row, want, "{heading}");
        }
    }
    // Decision 0132's list, account by account.
    let answers = &e["answers_0132"];
    assert_eq!(strs(&answers["accounts"]), ACCOUNTS);
    for account in ACCOUNTS {
        let list = section(&report, &format!("### Decision 0132's list on {account}"));
        let items = answers["by_account"][account].as_object().unwrap();
        assert!(items.len() >= 20, "{account}");
        for (item, answer) in items {
            let line = format!("- {item}: {}", s(answer));
            assert!(
                list.lines().any(|l| l == line),
                "{account}: the report lacks {line}"
            );
        }
    }
}

/// The drop slice's README records each account's drop test as the evidence and the frames show
/// it (decision 0132 item 4).
#[test]
fn the_drop_readme_records_each_account_s_drop_test() {
    let e = evidence();
    let readme = added(DROP);
    the_run(&e, &readme, [PLACES, PAGES]);
    let marker = &e["stop_marker"];
    assert_eq!(marker["found"], json!(["UnexpectedFill"]));
    assert_eq!(marker["cleared"], true);
    assert_eq!(marker["declaration_checked"], false);
    // The declaration, as the report prints it: `none` declares neither hand action (0151 item 6).
    let reconciled = s(&marker["reconciled"]);
    assert_eq!(reconciled, "none");
    assert!(report().contains(&format!(
        "The owner declared `--reconciled {reconciled}`: the owner's own declaration of what was \
         done by hand, which the probe does not check (decision 0148 item 9)."
    )));
    has(
        &readme,
        &format!(
            "It found the stop marker an earlier run had written (its stop: `UnexpectedFill`) and \
             cleared it once every named account read clean, on the owner's declaration \
             `--reconciled {reconciled}`: that neither a hand cancel nor a hand close was done \
             (decision 0151 item 6), which the probe does not check (decision 0148 item 9)."
        ),
    );
    has(
        &readme,
        "An order's time to its `ACK` below is the report's, which the probe takes from its \
         handing the place to its session to its seeing the order answered, not on the journal's \
         clock (`places-production/`'s README says how the two differ).",
    );

    let tests = arr(&e["drop_tests"]);
    let accounts: Vec<&str> = tests.iter().map(|t| s(&t["account"])).collect();
    assert_eq!(
        accounts, ACCOUNTS,
        "the primary account, then the subaccount"
    );
    let (primary, sub) = (&tests[0], &tests[1]);

    // The verdict.
    for t in tests {
        let v = &t["verdict"];
        assert_eq!(v["passed"], true);
        assert_eq!(v["failures"], json!([]));
        assert_eq!(v["stop"], Value::Null);
        assert_eq!(t["stop"], Value::Null);
        assert_eq!(v["terminal_status"], json!(["CANCELLED", "CANCELLED"]));
        assert_eq!(t["others_clean"], true);
        let after = &t["session_two"]["after"];
        assert_eq!(after["naming"], json!([0, 0]), "no trades row named X or Y");
        assert_eq!(n(&after["trades"]), 0);
        assert_eq!(after["trades_whole"], true);
        assert_eq!(after["terminal_status"], json!(["CANCELLED", "CANCELLED"]));
        assert_eq!(t["session_two"]["after_drop"]["others"], false);
    }
    for r in arr(&e["reads"]) {
        assert_eq!(r["flat"], true);
        assert_eq!(n(&r["rest_open_orders"]), 0);
        assert_eq!(n(&r["page_orders"]), 0);
        assert_eq!(n(&r["page_twaps"]), 0);
    }
    has(
        &readme,
        "**The verdict.** The drop test passed on both accounts. After the drop, the reads listed \
         neither X nor Y, no `get_user_trades` row named either, and `GET /user/historic-orders` \
         listed both with `terminal_status` `CANCELLED`. Every read of the other named account \
         stayed clean, and every read of a named account before and after each session showed \
         it flat with no open order.",
    );

    // What answered each arm, and each session's one order: X's, then Y's.
    let mut acks = vec![];
    let mut placed = vec![];
    for account in ACCOUNTS {
        for name in ["drop session one", "drop session two"] {
            let x = session(&e, account, name);
            assert_eq!(x["arm_outcome"], "Accepted");
            assert_eq!(x["arm_sent"], true);
            assert_eq!(x["authenticated"], true);
            assert_eq!(n(&x["arm_failures"]), 0);
            let frames = frames(&e, account, name);
            let subscribed: Vec<&str> = of_kind(&frames, "subscribed")
                .iter()
                .map(|(_, v)| s(&v["subscribed"]))
                .collect();
            assert_eq!(subscribed, ["order_responses", "fills", "positions"]);
            assert!(frames.iter().all(|(_, v)| v.get("err").is_none()), "no err");
            let answered: Vec<&str> = frames
                .iter()
                .filter(|(_, v)| *v == arm_ack())
                .map(|(f, _)| f.as_str())
                .collect();
            assert_eq!(answered.len(), 1, "{account}, {name}: one arm, one ack");
            acks.push(answered[0].to_owned());
            // One order_response, an ACK of a post-only GTC, then the session's last frame, a
            // position_response: no CANCELLED and no fill.
            let orders = of_kind(&frames, "order_response");
            assert_eq!(orders.len(), 1, "{account}, {name}");
            let (file, o) = orders[0];
            let o = &o["order_response"];
            assert_eq!(o["status"], "ACK");
            assert_eq!(o["type"], "ALO");
            assert_eq!(o["time_in_force"], "GTC");
            assert!(of_kind(&frames, "fill_response").is_empty());
            let k = frames.len();
            assert_eq!(&frames[k - 2].0, file, "{account}, {name}: its ACK, then");
            assert_eq!(kind(&frames[k - 1].1), "position_response");
            placed.push(file.clone());
        }
    }
    assert_eq!(acks.len(), 4, "the four drop sessions");
    // The same ack as answered stage one's arm (FBC-291a).
    assert_eq!(
        frame("arm-production", "primary-016-in-window.json"),
        arm_ack()
    );
    has(
        &readme,
        "had its three subscriptions (`order_responses`, `fills`, `positions`) confirmed and wrote \
         the arm once. QFEX answered each arm with an ack echoing it, as in stage one's run \
         (`arm-production/`),",
    );
    has(
        &readme,
        &format!(
            "each session reported the arm `Accepted`: `{}`, `{}`, `{}` and `{}`. No session \
             received an err.",
            acks[0], acks[1], acks[2], acks[3]
        ),
    );

    // X and the graceful close.
    for t in tests {
        let one = &t["session_one"];
        assert_eq!(one["ended_by"], "a graceful close");
        assert_eq!(one["cancels"], Value::Null, "no cancel of ours");
        assert_eq!(one["close_cancelled_x"], true);
        assert_eq!(one["x"]["acked"], true);
        assert_eq!(one["x"]["exact_echo"], true);
        assert_eq!(one["x_read_after"], true);
        assert_eq!(one["x_resting"], false);
        assert_eq!(one["after"]["trades_read"], true);
        assert_eq!(n(&one["after"]["trades"]), 0);
        assert_eq!(n(&one["after"]["trades_naming_x"]), 0);
        assert_eq!(
            t["x_before_two"], false,
            "X no longer open before drop session two"
        );
        assert_eq!(t["session_two"]["x_cancel_reported"], false);
    }
    let x_ack = |t: &Value| n(&t["session_one"]["x"]["ack_after_ms"]);
    has(
        &readme,
        &format!(
            "In drop session one QFEX acknowledged X with one `order_response`, status `ACK`, \
             type `ALO` and time in force `GTC` (`{}`, `{}`), echoing its client id byte for \
             byte, {} ms after the probe handed it to its session on the primary account and {} \
             ms on the subaccount.",
            placed[0],
            placed[2],
            x_ack(primary),
            x_ack(sub)
        ),
    );
    has(
        &readme,
        "No cancel of ours was sent, and the session ended by a graceful close. The read after it \
         no longer listed X, the account read flat, and X's trades since its send were read whole \
         with no row, so the graceful close cancelled X on both accounts (decision 0132 item 4). \
         No frame shows that cancel: the session's last frame, after X's `ACK`, is a \
         `position_response`, and the read before drop session two found X no longer open.",
    );

    // Y and the abrupt drop.
    for t in tests {
        let two = &t["session_two"];
        assert_eq!(two["y"]["acked"], true);
        assert_eq!(two["y"]["exact_echo"], true);
        assert_eq!(
            two["before_drop"],
            json!({"x_listed": false, "y_listed": true})
        );
        assert_eq!(two["y_open_at_drop"], true);
        assert_eq!(two["x_cancelled_before_drop"], false);
        assert_eq!(two["ended_by"], "the abrupt drop");
        assert_eq!(two["cancels"], Value::Null);
        let reads = arr(&two["after_drop"]["reads"]);
        assert_eq!(reads[0]["shown"], "Absent", "the first read after the drop");
    }
    let y_ack = |t: &Value| n(&t["session_two"]["y"]["ack_after_ms"]);
    let absent = |t: &Value| n(&t["session_two"]["after_drop"]["absent_after_ms"]);
    for phrase in [
        format!(
            "In drop session two QFEX acknowledged Y as it had X (`{}`, `{}`), {} ms after the \
             probe handed it to its session on the primary account and {} ms on the subaccount.",
            placed[1],
            placed[3],
            y_ack(primary),
            y_ack(sub)
        ),
        "The read before the drop listed Y and not X, and Y was open as the connection dropped, \
         with no WebSocket close."
            .to_owned(),
        format!(
            "The first read after the drop already listed neither: it ended {} ms after it began \
             on the primary account and {} ms on the subaccount.",
            absent(primary),
            absent(sub)
        ),
        "No trades row named X or Y, and `GET /user/historic-orders` listed Y `CANCELLED`, so the \
         drop's cancel took Y on both accounts. No `CANCELLED` of X or Y came on any drop \
         session's socket: drop session two's frames end at the drop, Y's `ACK` followed by a \
         `position_response`."
            .to_owned(),
    ] {
        has(&readme, &phrase);
    }

    // How long historic orders took (FBC-wwoo).
    let history = |t: &Value| {
        let after = &t["session_two"]["after"];
        assert_eq!(after["history_wait"], "all listed");
        assert_eq!(after["historic_whole"], true);
        let within: Vec<u64> = arr(&after["historic_listed_within_s"])
            .iter()
            .map(n)
            .collect();
        assert_eq!(within.len(), 2, "X, then Y");
        (within, n(&after["history_rereads"]))
    };
    let (p, p_again) = history(primary);
    let (b, b_again) = history(sub);
    assert_eq!(b[0], b[1], "both within the same time on the subaccount");
    has(
        &readme,
        &format!(
            "`GET /user/historic-orders` listed X within {} s and Y within {} s of the read's \
             start on the primary account, after {p_again} reads made after the first, and both \
             within {} s on the subaccount, after {b_again}.",
            p[0], p[1], b[0]
        ),
    );

    // A trades row's members.
    assert_eq!(
        trade_fields(primary, "session_one"),
        trade_fields(primary, "session_two")
    );
    assert!(
        trade_fields(sub, "session_one").is_empty() && trade_fields(sub, "session_two").is_empty()
    );
    let earlier = s(&e["answers_0132"]["by_account"]["primary"][NOT_PLACED]);
    assert!(earlier.starts_with(
        "none; QFEX also listed trades the read of the account's trades before the session had \
         listed, whatever start_ts said, none of them counted here (FBC-qc6y)"
    ));
    has(
        &readme,
        &format!(
            "The `get_user_trades` rows QFEX listed on the primary account carried {}. None was a \
             trade since X's send: QFEX lists earlier trades whatever `start_ts` says, and the \
             probe counts none of them (FBC-qc6y). No row was read on the subaccount.",
            listed(&trade_fields(primary, "session_one"))
        ),
    );

    // What the drop test did not measure.
    for t in tests {
        let v = &t["verdict"];
        assert!(
            s(&v["arm_cancels_open_orders"])
                .starts_with("not measured: X was not open as drop session two armed")
        );
        assert!(
            s(&v["reach_over_x"])
                .starts_with("not measured: the read before the drop did not list X")
        );
    }
    assert!(report().contains(
        "Not measured by the drop test (decision 0132 item 4): an order placed through another \
         live connection after the arm, and whether an arm or a drop cancels another account's \
         orders, since no order of ours rests on another account while a session runs."
    ));
    for phrase in [
        "**Whether enabling cancel-on-disconnect cancels open orders, and whether QFEX reports \
         it.** No order of ours was open when drop session two armed: the graceful close had \
         already cancelled X.",
        "**The drop's reach over X, an order of an earlier connection.** For the same reason: the \
         read before the drop did not list X.",
        "**An order placed through another live connection after the arm, and whether an arm or \
         a drop cancels another account's orders.** No order of ours rests on another account \
         while a session runs",
    ] {
        has(&readme, phrase);
    }
}

/// An account as a README names it after "on".
fn on(account: &str) -> &'static str {
    match account {
        "primary" => "the primary account",
        "subaccount" => "the subaccount",
        other => panic!("an account the run did not name: {other}"),
    }
}

/// `post-only places: 12 ACKs, from 109 ms to 161 ms` and the like, from the run's ACK latency.
fn ack_range(latency: &str, label: &str) -> (u64, u64, u64) {
    let (count, at) = between(latency, 0, label, " ACKs, from ");
    let (lo, at) = between(latency, at, " ACKs, from ", " ms to ");
    let (hi, _) = between(latency, at, " ms to ", " ms after its send");
    let p = |t: &str| t.parse::<u64>().unwrap_or_else(|_| panic!("{t}"));
    (p(count), p(lo), p(hi))
}

/// The places slice's README records how QFEX refused the crossing post-only, the taker IOC and
/// its flatten as the evidence and the frames show them (decision 0132 item 7, decision 0148).
#[test]
fn the_places_readme_records_the_crossing_post_only_the_taker_ioc_and_its_flatten() {
    let e = evidence();
    let readme = added(PLACES);
    the_run(&e, &readme, [DROP, PAGES]);
    let two = &e["stage_two"];
    assert_eq!(two["exact_echo_gate"], true);
    for t in arr(&e["drop_tests"]) {
        assert_eq!(t["verdict"]["passed"], true);
    }
    has(
        &readme,
        "The run's exact-echo gate was open, since an `ACK` earlier in the run had echoed one of \
         our client ids byte for byte (decision 0148 item 2). Each session armed, and each arm \
         was answered by an ack echoing it and reported `Accepted`.",
    );

    // How QFEX refused the crossing post-only.
    let crossings = arr(&two["crossings"]);
    assert_eq!(
        crossings
            .iter()
            .map(|c| s(&c["account"]))
            .collect::<Vec<_>>(),
        ACCOUNTS
    );
    let mut cross_files = vec![];
    for c in crossings {
        assert_eq!(
            c["refused"],
            "refused after an ACK: QFEX acknowledged it (ACK), then an order_response CANCELLED \
             ended it, and it did not fill"
        );
        assert_eq!(c["crossing_post_only"]["acked"], true);
        assert_eq!(c["crossing_post_only"]["exact_echo"], true);
        assert_eq!(
            c["echoes"],
            json!([
                "order_response ACK: exact",
                "order_response CANCELLED: exact"
            ])
        );
        assert_eq!(
            n(&c["cancels"]["sent"]),
            0,
            "the Stop found nothing to cancel"
        );
        assert_eq!(c["cancels"]["ended"], true);
        assert_eq!(c["ended_by"], "a graceful close");
        assert_eq!(c["stop"], Value::Null);
        let account = s(&c["account"]);
        let x = session(&e, account, "the crossing session");
        assert_eq!(x["arm_outcome"], "Accepted");
        let frames = frames(&e, account, "the crossing session");
        assert_eq!(frames.iter().filter(|(_, v)| *v == arm_ack()).count(), 1);
        assert!(of_kind(&frames, "fill_response").is_empty(), "no fill");
        assert!(frames.iter().all(|(_, v)| v.get("err").is_none()), "no err");
        let orders = of_kind(&frames, "order_response");
        let statuses: Vec<&str> = orders
            .iter()
            .map(|(_, v)| s(&v["order_response"]["status"]))
            .collect();
        assert_eq!(statuses, ["ACK", "CANCELLED"], "{account}");
        for (_, v) in &orders {
            assert_eq!(v["order_response"]["type"], "ALO");
            assert_eq!(v["order_response"]["time_in_force"], "GTC");
        }
        cross_files.push((orders[0].0.clone(), orders[1].0.clone()));
    }
    let echoes = &two["echoes"];
    assert_eq!(
        echoes["rejects (a status before its order's ACK, not a fill's or an IOC's end)"],
        "none heard"
    );
    assert_eq!(
        echoes["err echoes of an add_order (never opening the gate)"],
        "none heard"
    );
    assert!(
        s(&two["statuses"])
            .starts_with("rejects (before the order's ACK, not a fill's or an IOC's end): none;")
    );
    let cross_ack = |c: &Value| n(&c["crossing_post_only"]["ack_after_ms"]);
    for phrase in [
        "**How QFEX refused the crossing post-only: an `ACK`, then `CANCELLED`, and no fill.**"
            .to_owned(),
        format!(
            "On each account QFEX acknowledged the crossing post-only with an `order_response` \
             `ACK` (type `ALO`, time in force `GTC`), {} ms after the probe handed it to its \
             session on the primary account and {} ms on the subaccount (the report's times, which \
             the bullet on how long `ACK` took explains), then ended it with an `order_response` \
             `CANCELLED`, each echoing its client id byte for byte (`{}` and `-{}-`, `{}` and \
             `-{}-`).",
            cross_ack(&crossings[0]),
            cross_ack(&crossings[1]),
            cross_files[0].0,
            counter(&cross_files[0].1),
            cross_files[1].0,
            counter(&cross_files[1].1)
        ),
        "No `fill_response` and no err came in either crossing session, and no status came before \
         an order's `ACK` anywhere in the run. Each session's Stop then found no order of ours to \
         cancel, and the session ended by a graceful close."
            .to_owned(),
    ] {
        has(&readme, &phrase);
    }

    // The taker IOC, its fee's sign, the order of its frames and its flatten.
    let takes = arr(&two["takes"]);
    assert_eq!(
        takes.iter().map(|t| s(&t["account"])).collect::<Vec<_>>(),
        ACCOUNTS
    );
    assert_eq!(
        e["declared"]["taker_fee_signs"],
        json!(["primary: paid", "subaccount: paid"])
    );
    let mut taker_files = vec![];
    let mut flatten_files = vec![];
    for t in takes {
        let account = s(&t["account"]);
        let taken = &t["taken"];
        assert_eq!(taken["came_back"], "filled whole, its fills settled");
        assert_eq!(taken["fee_sign"], "paid");
        assert_eq!(taken["fee_signs"], json!(["paid"]));
        assert!(s(&taken["frame_order"]).starts_with(
            "order_response first: a fill_response came after the final order_response"
        ));
        assert_eq!(t["taker_ioc"]["acked"], true);
        assert_eq!(t["taker_ioc"]["exact_echo"], true);
        assert_eq!(t["stop"], Value::Null);
        assert_eq!(t["not_flat_after"], false);
        assert_eq!(t["others_after"], false);
        let f = &t["flatten"];
        assert_eq!(f["exit"], true);
        assert_eq!(f["flat"], true);
        assert_eq!(f["rest_flat"], true);
        assert_eq!(
            n(&f["cancels"]["sent"]),
            0,
            "no other order of ours to cancel"
        );
        assert_eq!(f["cancels"]["ended"], true);
        assert_eq!(
            f["ended"],
            "flat: the registry's position flat, and REST positions flat on a never-arming read \
             that agreed with it"
        );
        let iocs = arr(&f["iocs"]);
        assert_eq!(iocs.len(), 1, "{account}: one flatten IOC");
        assert_eq!(iocs[0]["came_back"], "filled whole, its fills settled");
        assert_eq!(
            session(&e, account, "the taker IOC session")["arm_outcome"],
            "Accepted"
        );
        // Its frames: the taker IOC's ACK, FILLED and fill, then the flatten IOC's, each fill
        // the aggressor's and its fee's sign 1, paid; the flatten on the other side.
        let frames = frames(&e, account, "the taker IOC session");
        assert_eq!(frames.iter().filter(|(_, v)| *v == arm_ack()).count(), 1);
        let trade: Vec<&(String, Value)> = frames
            .iter()
            .filter(|(_, v)| matches!(kind(v), "order_response" | "fill_response"))
            .collect();
        let shape: Vec<String> = trade
            .iter()
            .map(|(_, v)| match v.get("order_response") {
                Some(o) => s(&o["status"]).to_owned(),
                None => "fill".to_owned(),
            })
            .collect();
        assert_eq!(
            shape,
            ["ACK", "FILLED", "fill", "ACK", "FILLED", "fill"],
            "{account}"
        );
        let sides: Vec<&str> = trade
            .iter()
            .map(|(_, v)| {
                let o = v
                    .get("order_response")
                    .unwrap_or_else(|| &v["fill_response"]);
                s(&o["side"])
            })
            .collect();
        for (i, (_, v)) in trade.iter().enumerate() {
            if let Some(o) = v.get("order_response") {
                assert_eq!(o["type"], "LIMIT");
                assert_eq!(o["time_in_force"], "IOC");
            } else {
                let fill = &v["fill_response"];
                assert_eq!(fill["fee"], 1, "{account}: paid");
                assert_eq!(
                    fill["aggressor_side"], fill["side"],
                    "{account}: the IOC took"
                );
                assert_eq!(fill["order_type"], "LIMIT");
                assert_eq!(fill["tif"], "IOC");
            }
            assert_eq!(sides[i], sides[i / 3 * 3], "one side per IOC");
        }
        assert_ne!(
            sides[0], sides[3],
            "{account}: the flatten reduces the position"
        );
        assert!(
            strs(&t["echoes"]).iter().all(|x| x.ends_with(": exact")),
            "{account}"
        );
        taker_files.push((trade[0].0.clone(), trade[2].0.clone()));
        flatten_files.push((trade[3].0.clone(), trade[5].0.clone()));
    }
    for phrase in [
        format!(
            "came back as an `order_response` `ACK`, then an `order_response` `FILLED`, then one \
             `fill_response`, each echoing its client id byte for byte (`{}` to `-{}-`, `{}` to \
             `-{}-`): filled whole, its fills settled. Each `fill_response`'s `aggressor_side` is \
             its `side`: the IOC took.",
            taker_files[0].0,
            counter(&taker_files[0].1),
            taker_files[1].0,
            counter(&taker_files[1].1)
        ),
        "one limit IOC (type `LIMIT`, time in force `IOC`) at the instrument's minimum size \
         through the far touch"
            .to_owned(),
        "**The taker fee's sign: paid, on each account.** Each taker `fill_response` keeps its \
         `fee` as its sign alone, and it is `1`: positive, a fee we paid (decision 0004)."
            .to_owned(),
        "On each account the taker IOC's final `order_response`, `FILLED`, came before its \
         `fill_response`: the order FBC-tfxk asks about."
            .to_owned(),
        format!(
            "**The flatten.** After the taker IOC's fill, while the session was open, no other \
             order of ours was open, so no cancel was sent; the owner's Flatten put the market in \
             Exit, and one flatten IOC was sent on each account, a limit IOC at the instrument's \
             minimum size on the side that reduces the position. It filled whole, its fills \
             settled, in the same three frames in the same order, its fee's sign `1`, paid (`{}` \
             to `-{}-`, `{}` to `-{}-`). REST positions then read flat on a never-arming read that \
             agreed with the registry, and the reads after each session showed every named \
             account flat with no open order.",
            flatten_files[0].0,
            counter(&flatten_files[0].1),
            flatten_files[1].0,
            counter(&flatten_files[1].1)
        ),
    ] {
        has(&readme, &phrase);
    }
    assert!(
        report().contains(
            "one limit IOC at the instrument's minimum size at the far touch, through it"
        )
    );
    for r in arr(&e["reads"])
        .iter()
        .filter(|r| r["read"] == "after the taker IOC session")
    {
        assert_eq!(r["flat"], true);
        assert_eq!(n(&r["rest_open_orders"]), 0);
        assert_eq!(n(&r["page_orders"]), 0);
    }

    // How long ACK took, run-wide, against the places the run made: per account X, Y, the
    // crossing post-only and P1 to P3 post-only; the taker IOC and its flatten IOC not.
    let latency = s(&two["ack_latency"]);
    let (post, post_lo, post_hi) = ack_range(latency, "post-only places: ");
    let (other, other_lo, other_hi) = ack_range(latency, "other places: ");
    assert!(latency.ends_with(
        "against the speed bump's 500 ms hold on a place that is not post-only: every one came \
         after the hold, 500 ms or more after its send"
    ));
    assert!(other_lo >= 500);
    // Each post-only place, by its account and its name in the report.
    let mut post_only: Vec<(&str, String, &Value)> = vec![];
    for account in ACCOUNTS {
        let t = arr(&e["drop_tests"])
            .iter()
            .find(|t| t["account"] == account)
            .unwrap();
        post_only.push((account, "X".to_owned(), &t["session_one"]["x"]));
        post_only.push((account, "Y".to_owned(), &t["session_two"]["y"]));
        let c = crossings.iter().find(|c| c["account"] == account).unwrap();
        let crossing = &c["crossing_post_only"];
        post_only.push((account, "the crossing post-only".to_owned(), crossing));
        let st = arr(&e["stage_three"])
            .iter()
            .find(|x| x["account"] == account)
            .unwrap();
        for o in arr(&st["orders"]) {
            post_only.push((account, s(&o["name"]).to_owned(), &o["placed"]));
        }
    }
    assert_eq!(post_only.len() as u64, post);
    let others: usize = takes
        .iter()
        .map(|t| 1 + arr(&t["flatten"]["iocs"]).len())
        .sum();
    assert_eq!(others as u64, other);
    // Each order's own time runs from its hand-over to its answer, which the probe's code says
    // and the fixtures cannot show order by order: what they show is that none is below the
    // run-wide range, and which lie above it.
    let own: Vec<(&str, &str, u64)> = post_only
        .iter()
        .map(|(account, name, p)| (*account, name.as_str(), n(&p["ack_after_ms"])))
        .collect();
    assert!(own.iter().all(|(_, _, ms)| *ms >= post_lo));
    let above: Vec<&(&str, &str, u64)> = own.iter().filter(|(_, _, ms)| *ms > post_hi).collect();
    assert_eq!(
        above.len(),
        1,
        "one order's own time above the run-wide range"
    );
    let (account, name, ms) = above[0];
    has(
        &readme,
        "The time the report gives for a single order, here and in the other slices' READMEs, is \
         the probe's own: its code (`stage.rs`) takes it from its handing the place to its \
         session, before the session writes the `add_order`, to its seeing the order answered, \
         after the `ACK` arrives, so it is no shorter than that order's time on the journal's \
         clock. The frames and the evidence cannot show that order by order.",
    );
    has(
        &readme,
        &format!(
            "They show that no single order's time is below the run-wide shortest, {post_lo} ms, \
             and that one, {name}'s {ms} ms on {}, is above the run-wide longest, {post_hi} ms.",
            on(account)
        ),
    );
    has(
        &readme,
        &format!(
            "Across the run's sessions, the {post} post-only places were acknowledged from \
             {post_lo} ms to {post_hi} ms after their sends, and the {other} other places, the two \
             taker IOCs and the two flatten IOCs, from {other_lo} ms to {other_hi} ms, every one \
             after the speed bump's 500 ms hold on a place that is not post-only. The run reads \
             these on its journal's clock, from each `add_order`'s write to its `ACK`'s arrival."
        ),
    );

    // Client ids and add_order: the frames' own count of ACKs, ends and fills.
    let mut acks = 0;
    let mut ends = 0;
    let mut fills = 0;
    for x in arr(&e["sessions"]) {
        for (_, v) in frames(&e, s(&x["account"]), s(&x["session"])) {
            match (kind(&v), v["order_response"]["status"].as_str()) {
                ("order_response", Some("ACK")) => acks += 1,
                ("order_response", Some("CANCELLED" | "FILLED")) => ends += 1,
                ("order_response", other) => panic!("a status this run did not show: {other:?}"),
                ("fill_response", _) => fills += 1,
                _ => {}
            }
        }
    }
    assert_eq!(acks, post + other, "an ACK for every place");
    assert_eq!(echoes["ACK"], format!("exact, byte for byte ({acks})"));
    assert_eq!(echoes[ENDS], format!("exact, byte for byte ({ends})"));
    assert_eq!(echoes["fills"], format!("exact, byte for byte ({fills})"));
    assert_eq!(
        two["client_id_length"],
        format!(
            "{acks} of the {acks} client ids the run sent were the format's full length, 36 \
             characters; an ACK echoed one byte for byte, so QFEX accepted the format at its full \
             length"
        )
    );
    assert!(s(&two["add_order_as_encoded"]).starts_with(
        "yes: QFEX acknowledged (ACK) an add_order sent as encoded, with none of take_profit, \
         stop_loss and reduce_only"
    ));
    has(
        &readme,
        &format!(
            "Each of the {acks} client ids the run sent was the format's full length, 36 \
             characters, and every `ACK` ({acks}), end ({ends}) and fill ({fills}) echoed its \
             client id byte for byte. QFEX accepted `add_order` as encoded, with none of \
             `take_profit`, `stop_loss` and `reduce_only` (FBC-blcw)."
        ),
    );

    // Trades and historic orders, from decision 0132's list.
    let answer = |account: &str, item: &str| -> String {
        s(&e["answers_0132"]["by_account"][account][item]).to_owned()
    };
    let mut taker_listed = vec![];
    for account in ACCOUNTS {
        let sides = answer(
            account,
            "Which side field a get_user_trades row carries, and whether it is ours or the \
             aggressor's",
        );
        assert!(sides.starts_with(
            "carried: aggressor_side and side; side is not told apart: on the taker IOC's 1 row \
             (side ours on 1, the other side on 0, absent on 0; aggressor_side ours on 1, the \
             other side on 0, absent on 0) ours is the aggressor's, and no row of a maker fill of \
             ours was read"
        ));
        let times = answer(
            account,
            "What kind of time a trade's timestamp is, and whether a fill's trade_id is the same \
             in the fills channel and in get_user_trades",
        );
        assert!(times.starts_with("the timestamp: none read: absent, or not a number;"));
        assert!(times.ends_with(
            "the trade_id: the same: each of the 2 get_user_trades rows naming an order of ours \
             carried a trade_id a fill_response of ours carried, exactly"
        ));
        let historic = answer(account, HISTORIC);
        let (taker, _) = between(
            &historic,
            0,
            "the taker IOC FILLED (listed within ",
            " s of",
        );
        let (flat_iocs, _) = between(
            &historic,
            0,
            "its flatten IOCs 1 of 1 listed, the last within ",
            " s of",
        );
        taker_listed.push((taker.to_owned(), flat_iocs.to_owned()));
    }
    assert_eq!(
        taker_listed[0].1, taker_listed[1].1,
        "the flatten IOC alike on each"
    );
    for phrase in [
        "On each account the taker IOC's `get_user_trades` row carried `aggressor_side` and \
         `side`, both ours, and each of the 2 rows naming an order of ours carried a `trade_id` a \
         `fill_response` of ours carried, exactly."
            .to_owned(),
        format!(
            "`GET /user/historic-orders` listed the taker IOC `FILLED` within {} s of the read's \
             start on the primary account and within {} s on the subaccount, and its flatten IOC \
             within {} s on each.",
            taker_listed[0].0, taker_listed[1].0, taker_listed[0].1
        ),
        "**Whether a `get_user_trades` row's `side` is ours or the aggressor's.** On the taker \
         IOC's row the two are the same, and no row of a maker fill of ours was read: the \
         crossing post-only did not fill."
            .to_owned(),
        "**What kind of time a trade's `timestamp` is.** No row's `timestamp` was read: absent, or \
         not a number."
            .to_owned(),
    ] {
        has(&readme, &phrase);
    }
}

/// The pages slice's README records the order QFEX's pages list ours in, their boundaries, the
/// walk and `open_orders` against them, as stage three's evidence and the pages show them
/// (decision 0132 items 5 and 7).
#[test]
fn the_pages_readme_records_the_pages_order_boundaries_walk_and_open_orders() {
    let e = evidence();
    let readme = added(PAGES);
    the_run(&e, &readme, [DROP, PLACES]);
    let stages = arr(&e["stage_three"]);
    assert_eq!(
        stages.iter().map(|x| s(&x["account"])).collect::<Vec<_>>(),
        ACCOUNTS
    );
    let mut own: Vec<Vec<u64>> = vec![];
    for x in stages {
        let account = s(&x["account"]);
        assert_eq!(x["arm"], "Accepted");
        assert_eq!(x["ended_by"], "a graceful close");
        assert_eq!(x["stop"], Value::Null);
        assert_eq!(x["resting"], false);
        assert_eq!(x["ended_listed"], json!([]));
        assert_eq!(x["page_order"], "newest first");
        assert_eq!(x["walk"], "a short page, its end");
        let names: Vec<&str> = arr(&x["orders"]).iter().map(|o| s(&o["name"])).collect();
        assert_eq!(names, ["P1", "P2", "P3"]);
        for o in arr(&x["orders"]) {
            assert_eq!(o["placed"]["acked"], true);
            assert_eq!(o["placed"]["exact_echo"], true);
        }
        own.push(
            arr(&x["orders"])
                .iter()
                .map(|o| n(&o["placed"]["ack_after_ms"]))
                .collect(),
        );
        let cancelled: Vec<&str> = arr(&x["cancels"]).iter().map(|c| s(&c["name"])).collect();
        assert_eq!(cancelled, ["P1", "P2", "P3"]);
        for c in arr(&x["cancels"]) {
            assert_eq!(c["sent"], true);
            assert_eq!(c["outcome"], "Accepted");
            assert_eq!(c["ended"], true);
        }
        let compared = arr(&x["compared"]);
        let after: Vec<&str> = compared.iter().map(|c| s(&c["after"])).collect();
        assert_eq!(
            after,
            [
                "P1's place",
                "P2's place",
                "P3's place",
                "P1's cancel",
                "P2's cancel",
                "P3's cancel",
                "the stop's cancels"
            ],
            "{account}: three places, three cancels, the Stop's; the first while P1 rested"
        );
        assert!(compared.iter().all(|c| c["ended"] == "agreed"));
        // Its frames: the three ACKs, then the three CANCELLEDs, each a post-only GTC.
        let frames = frames(&e, account, "the stage-three session");
        assert!(of_kind(&frames, "fill_response").is_empty());
        let orders = of_kind(&frames, "order_response");
        let statuses: Vec<&str> = orders
            .iter()
            .map(|(_, v)| s(&v["order_response"]["status"]))
            .collect();
        assert_eq!(
            statuses,
            ["ACK", "ACK", "ACK", "CANCELLED", "CANCELLED", "CANCELLED"]
        );
        for (_, v) in orders {
            assert_eq!(v["order_response"]["type"], "ALO");
            assert_eq!(v["order_response"]["time_in_force"], "GTC");
        }
        // The pages: page 0 with P1 and P2 open, page 1 with P3 too, pages 2 and 3 after P1's
        // cancel, and the walk's page after every cancel; each listing what newest first puts
        // at its offset.
        let pages = arr(&x["pages"]);
        let shape: Vec<(u64, Vec<&str>, bool)> = pages
            .iter()
            .map(|p| (n(&p["offset"]), strs(&p["open"]), p["walk"] == true))
            .collect();
        assert_eq!(
            shape,
            [
                (0, vec!["P1", "P2"], false),
                (1, vec!["P1", "P2", "P3"], false),
                (2, vec!["P2", "P3"], false),
                (3, vec!["P2", "P3"], false),
                (0, vec![], true),
            ],
            "{account}"
        );
        for p in pages {
            assert_eq!(n(&p["size"]), 1);
            let open = strs(&p["open"]);
            let at = usize::try_from(n(&p["offset"])).unwrap();
            let came = match open.iter().rev().nth(at) {
                Some(name) => format!("listed {name}; 0 orders not ours; 0 TWAPs; full"),
                None => "listed none of ours; 0 orders not ours; 0 TWAPs; short".to_owned(),
            };
            assert_eq!(p["came"], came, "{account}: newest first");
        }
        let full = pages
            .iter()
            .filter(|p| s(&p["came"]).ends_with("; full"))
            .count();
        let boundaries = format!(
            "{n} pages asked at a page size of 1, {n} read, {full} of them full; the order QFEX's \
             pages list ours in: newest first; a page listing an order of ours the streams did \
             not show open: no; the walk from offset 0: a short page, its end",
            n = pages.len()
        );
        let by_account = &e["answers_0132"]["by_account"][account];
        assert_eq!(
            by_account["How the pages behave at their boundaries"],
            boundaries
        );
        has(
            &readme,
            &format!(
                "On each account {} pages were asked at a page size of 1, {} read, {full} of them \
                 full.",
                pages.len(),
                pages.len()
            ),
        );
        // open_orders against the pages: every whole read of the account, each made before or
        // after a session, so none while stage three's orders rested.
        let reads: Vec<&Value> = arr(&e["reads"])
            .iter()
            .filter(|r| s(&r["account"]).split(' ').next() == Some(account))
            .collect();
        let sessions: BTreeSet<&str> = arr(&e["sessions"])
            .iter()
            .map(|x| s(&x["session"]))
            .collect();
        for r in &reads {
            let read = s(&r["read"]);
            let of = read
                .strip_prefix("before ")
                .or_else(|| read.strip_prefix("after "));
            assert!(of.is_some_and(|x| sessions.contains(x)), "{read}");
        }
        assert!(
            reads
                .iter()
                .all(|r| r["rest_open_orders"] == r["page_orders"])
        );
        let open = reads.iter().filter(|r| n(&r["page_orders"]) > 0).count();
        assert_eq!(
            by_account["What open_orders counts"],
            format!(
                "nothing open on every whole read, as the pages list nothing: not shown with an \
                 order open: it equalled the orders the read's page listed on {r} of {r} whole \
                 reads of this account, {open} of them with an order open",
                r = reads.len()
            )
        );
        has(
            &readme,
            &format!(
                "On {r} of {r} of the run's whole reads of each account, REST's `open_orders` \
                 equalled the orders the read's page listed, but none of those reads had an order \
                 open: each was made before or after a session, none while P1 to P3 rested.",
                r = reads.len()
            ),
        );
        has(
            &readme,
            &format!(
                "None of the {} whole reads the report counts on each account had an order open, \
                 so the report gives it as not shown; stage three's comparisons, some made while \
                 its orders rested, are not among those reads.",
                reads.len()
            ),
        );
        // Each resync's pages against its own GET /user/positions.
        let resyncs = s(&by_account[RESYNCS]);
        for x in arr(&e["sessions"])
            .iter()
            .filter(|x| x["account"] == account)
        {
            assert_eq!(n(&x["orders_pages"]["orders"]), 0);
            assert_eq!(x["orders_pages"]["full_pages"], json!([]));
            assert!(resyncs.contains(&format!(
                "{}: its pages listed 0 orders, its GET /user/positions counted open_orders 0: \
                 they agree",
                s(&x["session"])
            )));
        }
        assert!(
            s(&by_account[HISTORIC])
                .ends_with("stage three's orders not read (no historic-orders read follows it)")
        );
    }
    // The probe's list of kept members is the whole run's; this slice keeps strings in fewer.
    let members: Vec<String> = KEPT.iter().map(|(m, _)| (*m).to_owned()).collect();
    assert_eq!(probe_list(PAGES), members);
    let here = members_of(&kept_in(PAGES));
    assert!(here.len() < members.len());
    let here: Vec<&str> = here.iter().map(String::as_str).collect();
    has(
        &readme,
        &format!(
            "The probe's list above of the members keeping a string value is the whole run's \
             (`evidence.json`'s `kept_string_members`): this directory's frames and pages keep one \
             only in {}.",
            listed(&here)
        ),
    );
    // Each pager file's page is held to its evidence in
    // `each_session_s_frames_and_each_page_are_the_evidence_s`.
    for phrase in [
        format!(
            "QFEX acknowledged P1, P2 and P3 with an `order_response` `ACK` echoing each client id \
             byte for byte, {}, {} and {} ms after the probe handed each to its session on the \
             primary account and {}, {} and {} ms on the subaccount, the report's times \
             (`places-production/`'s README says how the probe takes them).",
            own[0][0], own[0][1], own[0][2], own[1][0], own[1][1], own[1][2]
        ),
        "It answered each cancel with an `order_response` `CANCELLED` echoing its order's client \
         id byte for byte; each cancel's outcome was `Accepted` and its order was seen to end. \
         Each session's frames hold those three `ACK`s, then those three `CANCELLED`s. The \
         comparisons of the streams with never-arming reads after each place and cancel, and \
         after the Stop's cancels, agreed, 7 on each account."
            .to_owned(),
        "**The pages list ours newest first.** Page 0 (`-01.json`), read while P1 and P2 were \
         open, listed P2, the newer of the two. Page 1 (`-02.json`), read once P3 rested too, \
         listed P2 again, the second of three when the newest comes first."
            .to_owned(),
        "Pages 0 and 1 were full: each `all_orders_response` holds one order, its `status` `ACK`, \
         and an empty `twaps`. After P1's cancel, with P2 and P3 open, pages 2 and 3 (`-03.json`, \
         `-04.json`) were short and empty: an offset past the open orders gives an empty page, \
         not an error."
            .to_owned(),
        "No page listed an order of ours the streams did not show open, an order not ours or a \
         TWAP."
            .to_owned(),
        "**The walk.** After the last cancel, the walk from offset 0 read one page (`-05.json`), \
         short and empty: its end."
            .to_owned(),
        "Each session's resync agreed too: its `get_user_orders` pages listed no order, its `GET \
         /user/positions` counted `open_orders` 0, and no resync read a full page."
            .to_owned(),
        "**Stage three's orders on `GET /user/historic-orders`.** No historic-orders read follows \
         stage three."
            .to_owned(),
    ] {
        has(&readme, &phrase);
    }
}

/// `fixtures/qfex/README.md` names the three slices and this test.
#[test]
fn the_qfex_fixtures_readme_names_the_slices_and_this_test() {
    let index = flat(&read(&fixtures().join("README.md")));
    for name in SLICES {
        assert!(
            index.contains(&format!("`exec-recorded/{name}/`")),
            "{name}"
        );
    }
    assert!(index.contains(
        "`crates/venues/fbc-venue-qfex/tests/place_stages_production.rs` holds each README's added \
         sections to the run's evidence and frames, and every frame to a fixed list of the strings \
         the scrub keeps."
    ));
}

/// On the owner's direction (FBC-9sk2) the run's start is given by its date alone, so its trades
/// cannot be found by their minute on QFEX's public trade history: the evidence's `started` is a
/// date, and no file of the three slices holds a time of day.
#[test]
fn no_slice_keeps_the_run_s_time_of_day() {
    let e = evidence();
    let started = s(&e["started"]).as_bytes();
    assert!(
        started.len() == 10
            && started.iter().enumerate().all(|(i, c)| match i {
                4 | 7 => *c == b'-',
                _ => c.is_ascii_digit(),
            }),
        "the evidence's started is a date alone"
    );
    for name in SLICES {
        for entry in fs::read_dir(slice(name)).unwrap() {
            let path = entry.unwrap().path();
            assert!(
                !has_time_of_day(&read(&path)),
                "{name}/{}: a time of day",
                path.file_name().unwrap().to_string_lossy()
            );
        }
    }
}

/// Whether `text` holds a time of day, two digits, a colon, two digits, a colon and two digits.
fn has_time_of_day(text: &str) -> bool {
    text.as_bytes().windows(8).any(|w| {
        w.iter().enumerate().all(|(i, c)| match i {
            2 | 5 => *c == b':',
            _ => c.is_ascii_digit(),
        })
    })
}
