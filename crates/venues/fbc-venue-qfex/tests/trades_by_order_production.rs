//! FBC-0hkx: the owner's read-only capture on QFEX production of decision 0164 item 5's request,
//! an order's trades asked by its `order_id` (FBC-cz6w's step of `qfex_preprod_probe`),
//! committed in `fixtures/qfex/exec-recorded/trades-by-order-production/` for decision 0164 item
//! 11, which FBC-cnyh's record waits for.
//!
//! The probe wrote `report.md` and `evidence.json`. At the owner's choice every size of the
//! accounts' history in them is the word `blanked`, and the README beside them is an agent's.
//! This test holds:
//!
//! - the evidence to a read-only run on production that ended whole, and to item 11's results
//!   on every named account;
//! - the request the README and the report show to the adapter's own body and to decision 0164;
//! - every blanked member `blanked` in both files, and nothing else blanked or added;
//! - the report's accounts table, its lines on each account and its refusals to the evidence;
//! - the README's table, its numbers and its statements to the evidence;
//! - no id-shaped string or amount in any of the three files, and `fixtures/qfex/README.md`
//!   naming the directory.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use fbc_core::{VenueConfig, VenueFactory, dispatch_market_data};
use fbc_venue_qfex::account_reads::{PageAsk, user_trades_by_order_body};
use fbc_venue_qfex::{KEY_MDS_URL, Qfex};
use serde_json::{Value, json};

/// What each blanked size reads in both files.
const BLANKED: &str = "blanked";

/// The members of each account's step record the owner's choice blanked, as JSON pointers.
const BLANKED_MEMBERS: [&str; 9] = [
    "/whole_read/pages",
    "/whole_read/rows",
    "/whole_read/orders_named",
    "/whole_read/orders_past_max",
    "/whole_read/most_rows",
    "/whole_read/envelopes/user_trades_response/pages",
    "/frames_sent/whole_read_pages",
    "/frames_sent/by_order_pages",
    "/envelopes/user_trades_response/pages",
];

/// Decision 0164 item 5's request, as the README, the report and the decision write it.
const REQUEST: &str =
    r#"{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}"#;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/qfex")
}

fn dir() -> PathBuf {
    fixtures().join("exec-recorded/trades-by-order-production")
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn evidence() -> Value {
    serde_json::from_str(&read(&dir().join("evidence.json"))).unwrap()
}

fn report() -> String {
    read(&dir().join("report.md"))
}

fn readme() -> String {
    read(&dir().join("README.md"))
}

/// Every run of whitespace as one space, so a phrase matches however the text wraps it.
fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn n(v: &Value) -> u64 {
    v.as_u64().unwrap_or_else(|| panic!("not a count: {v}"))
}

fn s(v: &Value) -> &str {
    v.as_str().unwrap_or_else(|| panic!("not a string: {v}"))
}

/// The keys of the object `v`, in order.
fn keys(v: &Value) -> Vec<&str> {
    let object = v
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {v}"));
    object.keys().map(String::as_str).collect()
}

fn accounts(e: &Value) -> &Vec<Value> {
    e["trades_by_order"]["accounts"].as_array().unwrap()
}

/// The account named `name`'s step record.
fn account<'a>(e: &'a Value, name: &str) -> &'a Value {
    let found = accounts(e).iter().find(|a| a["account"] == name);
    found.unwrap_or_else(|| panic!("no account {name}"))
}

/// The lines of `text` from the one equal to `from` up to, not including, the first after it
/// equal to `to`.
fn lines_between<'a>(text: &'a str, from: &str, to: &str) -> Vec<&'a str> {
    let lines: Vec<&str> = text.lines().collect();
    let start = (lines.iter().position(|l| *l == from)).unwrap_or_else(|| panic!("no {from}"));
    let end = lines[start + 1..]
        .iter()
        .position(|l| *l == to)
        .unwrap_or_else(|| panic!("no {to} after {from}"));
    lines[start + 1..start + 1 + end].to_vec()
}

#[test]
fn the_run_was_read_only_on_production_and_ended_whole() {
    let e = evidence();
    assert_eq!(
        keys(&e),
        [
            "accounts",
            "answers_0132",
            "asked",
            "declared",
            "drop_tests",
            "environment",
            "errors",
            "exec_mode",
            "fixtures",
            "fixtures_withheld",
            "hold",
            "journal_dropped",
            "journal_writer_failed",
            "kept_string_members",
            "ok",
            "place_registries",
            "place_stages",
            "provider_rate_refusals",
            "reads",
            "registries",
            "sessions",
            "stage_three",
            "stage_two",
            "started",
            "stop",
            "stop_marker",
            "stopped",
            "target",
            "ticket",
            "trades_by_order",
        ]
    );
    assert_eq!(e["environment"], "production");
    assert_eq!(e["exec_mode"], "production_probe");
    assert_eq!(e["target"], "QFEX production");
    assert_eq!(e["ticket"], "FBC-0hkx");
    assert_eq!(e["ok"], true);
    for none in [
        "answers_0132",
        "declared",
        "hold",
        "journal_writer_failed",
        "place_stages",
        "stage_two",
        "stop",
        "stop_marker",
        "stopped",
    ] {
        assert_eq!(e[none], Value::Null, "{none}");
    }
    for empty in [
        "drop_tests",
        "errors",
        "fixtures",
        "fixtures_withheld",
        "kept_string_members",
        "place_registries",
        "registries",
        "sessions",
        "stage_three",
    ] {
        assert_eq!(e[empty], json!([]), "{empty}");
    }
    assert_eq!(
        e["asked"],
        json!({"arms": [], "hold": false, "trades_by_order": 20})
    );
    assert_eq!(e["journal_dropped"], json!({"normal": 0, "safety": 0}));
    assert_eq!(n(&e["accounts"]["count"]), 2);
    assert_eq!(e["accounts"]["named"], json!(["primary", "subaccount"]));
    assert_eq!(e["accounts"]["source"], "configuration");
    assert_eq!(e["accounts"]["others_checked"], false);
    let t = &e["trades_by_order"];
    assert_eq!(t["decision"], "0164");
    assert_eq!(t["built_by"], "FBC-cz6w");
    assert_eq!(t["environment"], "production");
    assert_eq!(t["armed"], false);
    assert_eq!(t["placed"], false);
    assert_eq!(t["ids_kept_past_the_run"], false);
    assert_eq!(t["ended"], "finished");
    assert_eq!(t["ok"], true);
    assert_eq!(t["accounts_read_after"], "clean");
    assert_eq!(n(&t["max_orders"]), n(&e["asked"]["trades_by_order"]));
    assert_eq!(n(&t["configured_page_size"]), 1000);
    let names: Vec<&str> = accounts(&e).iter().map(|a| s(&a["account"])).collect();
    assert_eq!(names, ["primary", "subaccount"]);
    // Both named accounts read flat, with no open order, before the step and after it.
    let reads = e["reads"].as_array().unwrap();
    let when: Vec<(&str, &str, &str)> = reads
        .iter()
        .map(|r| (s(&r["read"]), s(&r["before"]), s(&r["account"])))
        .collect();
    let (before, after) = (
        "before the trades-by-order step",
        "after the trades-by-order step",
    );
    let (step, past) = ("the trades-by-order step", "after the trades-by-order step");
    assert_eq!(
        when,
        [
            (before, step, "primary (by order)"),
            (before, step, "subaccount"),
            (after, past, "primary (by order)"),
            (after, past, "subaccount"),
        ]
    );
    for r in reads {
        assert_eq!(r["flat"], true, "{r}");
        assert_eq!(n(&r["page_orders"]), 0, "{r}");
        assert_eq!(n(&r["page_twaps"]), 0, "{r}");
        assert_eq!(n(&r["rest_open_orders"]), 0, "{r}");
        assert_eq!(r["page_full"], false, "{r}");
    }
    // No provider rate refusal on any socket, and no frame left unread.
    let refusals = &e["provider_rate_refusals"];
    assert_eq!(n(&refusals["met_at_least"]), 0);
    assert_eq!(n(&refusals["frames_unread"]), 0);
    assert_eq!(refusals["hold"], Value::Null);
    assert_eq!(refusals["record_under"], Value::Null);
    assert_eq!(refusals["sessions"], json!([]));
    assert_eq!(
        refusals["by_session"],
        json!([
            {"met_at_least": 0, "session": step, "session_ran": true},
            {"met_at_least": 0, "session": past, "session_ran": true},
        ])
    );
    let sockets: Vec<(&str, &str)> = refusals["read_sockets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let counts = r["counts"].as_object().unwrap();
            assert_eq!(counts.len(), 6, "{r}");
            assert!(counts.values().all(|c| n(c) == 0), "{r}");
            (s(&r["account"]), s(&r["before"]))
        })
        .collect();
    assert_eq!(
        sockets,
        [
            ("primary (by order)", step),
            ("subaccount", step),
            ("primary (the step's socket)", step),
            ("subaccount (the step's socket)", step),
            ("primary (by order)", past),
            ("subaccount", past),
        ]
    );
    // The two conditions the probe cannot check.
    let conditions = t["conditions_not_checked"].as_array().unwrap();
    assert_eq!(conditions.len(), 2);
    assert!(s(&conditions[0]).ends_with("(decision 0159 items 2 to 5)"));
    assert!(s(&conditions[1]).ends_with("(decision 0159 item 8)"));
}

#[test]
fn each_account_shows_what_decision_0164_item_11_asks() {
    let e = evidence();
    for a in accounts(&e) {
        let name = s(&a["account"]);
        assert_eq!(
            keys(a),
            [
                "account",
                "authenticated",
                "configured_page_size",
                "envelopes",
                "error",
                "frames_sent",
                "frames_write_unfinished",
                "most_rows_by_limit",
                "never_placed",
                "opened",
                "orders_asked",
                "orders_kept_not_asked",
                "page_size_one",
                "record_whole",
                "rows_naming_another_order",
                "rows_naming_no_order",
                "whole_read",
            ],
            "{name}"
        );
        assert_eq!(a["opened"], true, "{name}");
        assert_eq!(a["authenticated"], true, "{name}");
        assert_eq!(a["record_whole"], true, "{name}");
        assert_eq!(a["error"], Value::Null, "{name}");
        assert_eq!(n(&a["frames_write_unfinished"]), 0, "{name}");
        assert_eq!(n(&a["frames_sent"]["authentication"]), 1, "{name}");
        // No row of another order, or of none, on a page asked by order_id.
        assert_eq!(n(&a["rows_naming_another_order"]), 0, "{name}");
        assert_eq!(n(&a["rows_naming_no_order"]), 0, "{name}");
        // The whole read, whole, and every order it kept asked.
        let w = &a["whole_read"];
        assert_eq!(w["whole"], true, "{name}");
        assert_eq!(w["ended"], "a short page", "{name}");
        assert_eq!(n(&w["limit"]), 1000, "{name}");
        assert_eq!(n(&w["orders_in_no_venue_id_form"]), 0, "{name}");
        assert_eq!(n(&w["rows_naming_no_order"]), 0, "{name}");
        assert_eq!(n(&w["rows_with_no_trade_id"]), 0, "{name}");
        let asked = n(&a["orders_asked"]);
        assert!(asked >= 1, "{name}");
        assert_eq!(n(&w["orders_kept"]), asked, "{name}");
        assert_eq!(n(&a["orders_kept_not_asked"]), 0, "{name}");
        // The same trade ids by order_id as the whole read listed, on every order asked.
        let sized = &a["configured_page_size"];
        assert_eq!(sized["against_a_whole_read"], true, "{name}");
        assert_eq!(n(&sized["equal"]), asked, "{name}");
        for none in ["differing", "rows_missing", "rows_extra", "not_judged"] {
            assert_eq!(n(&sized[none]), 0, "{name}: {none}");
        }
        // At a page size of 1, a new row at each next offset on every order with two rows.
        let one = &a["page_size_one"];
        assert_eq!(one["against_a_whole_read"], true, "{name}");
        assert_eq!(
            n(&one["each_next_offset_new"]),
            n(&one["orders_with_two_or_more_rows"]),
            "{name}"
        );
        for none in ["repeated", "skipped", "not_judged"] {
            assert_eq!(n(&one[none]), 0, "{name}: {none}");
        }
        // An id never placed, an empty page.
        assert_eq!(
            a["never_placed"],
            json!({"asked": true, "empty": true, "ended": "a short page", "read": true, "rows": 0}),
            "{name}"
        );
        // The envelope, with no whole count, on the pages asked by order_id and the whole read's.
        for envelopes in [&a["envelopes"], &w["envelopes"]] {
            assert_eq!(keys(envelopes), ["user_trades_response"], "{name}");
            let counted = &envelopes["user_trades_response"]["with_whole_count"];
            assert_eq!(n(counted), 0, "{name}");
        }
        // The most rows one page gave, beside each limit asked: never more than the limit.
        let most = &a["most_rows_by_limit"];
        assert_eq!(keys(most), ["1", "1000"], "{name}");
        assert_eq!(n(&most["1"]), 1, "{name}");
        assert!((1..=1000).contains(&n(&most["1000"])), "{name}");
    }
    // The offset was shown on at least one order with two or more rows.
    let shown = accounts(&e)
        .iter()
        .map(|a| n(&a["page_size_one"]["orders_with_two_or_more_rows"]))
        .sum::<u64>();
    assert!(shown > 0);
}

#[test]
fn every_object_holds_exactly_its_members() {
    // So no size is published by adding a member beside the blanked ones.
    let e = evidence();
    let t = &e["trades_by_order"];
    let objects: [(&str, &Value, &[&str]); 4] = [
        (
            "trades_by_order",
            t,
            &[
                "accounts",
                "accounts_read_after",
                "armed",
                "built_by",
                "conditions_not_checked",
                "configured_page_size",
                "decision",
                "ended",
                "environment",
                "ids_kept_past_the_run",
                "max_orders",
                "not_measured",
                "ok",
                "placed",
            ],
        ),
        (
            "provider_rate_refusals",
            &e["provider_rate_refusals"],
            &[
                "by_session",
                "frames_unread",
                "hold",
                "met_at_least",
                "read_sockets",
                "record_under",
                "sessions",
            ],
        ),
        (
            "accounts",
            &e["accounts"],
            &["count", "named", "note", "others_checked", "source"],
        ),
        ("asked", &e["asked"], &["arms", "hold", "trades_by_order"]),
    ];
    for (name, object, members) in objects {
        assert_eq!(keys(object), members, "{name}");
    }
    for r in e["reads"].as_array().unwrap() {
        assert_eq!(
            keys(r),
            [
                "account",
                "before",
                "flat",
                "page_full",
                "page_orders",
                "page_twaps",
                "position_rows",
                "read",
                "rest_open_orders",
            ]
        );
    }
    for a in accounts(&e) {
        let name = s(&a["account"]);
        let w = &a["whole_read"];
        let nested: [(&str, &Value, &[&str]); 7] = [
            (
                "whole_read",
                w,
                &[
                    "ended",
                    "envelopes",
                    "limit",
                    "most_rows",
                    "orders_in_no_venue_id_form",
                    "orders_kept",
                    "orders_named",
                    "orders_past_max",
                    "pages",
                    "rows",
                    "rows_naming_no_order",
                    "rows_with_no_trade_id",
                    "whole",
                ],
            ),
            (
                "whole_read's envelope",
                &w["envelopes"]["user_trades_response"],
                &["pages", "with_whole_count"],
            ),
            (
                "the envelope",
                &a["envelopes"]["user_trades_response"],
                &["pages", "with_whole_count"],
            ),
            (
                "frames_sent",
                &a["frames_sent"],
                &["authentication", "by_order_pages", "whole_read_pages"],
            ),
            (
                "configured_page_size",
                &a["configured_page_size"],
                &[
                    "against_a_whole_read",
                    "differing",
                    "equal",
                    "not_judged",
                    "rows_extra",
                    "rows_missing",
                ],
            ),
            (
                "page_size_one",
                &a["page_size_one"],
                &[
                    "against_a_whole_read",
                    "each_next_offset_new",
                    "not_judged",
                    "orders_with_two_or_more_rows",
                    "repeated",
                    "skipped",
                ],
            ),
            (
                "never_placed",
                &a["never_placed"],
                &["asked", "empty", "ended", "read", "rows"],
            ),
        ];
        for (member, object, members) in nested {
            assert_eq!(keys(object), members, "{name}: {member}");
        }
    }
}

#[test]
fn the_request_shown_is_the_adapters_own_and_decision_0164s() {
    // The README and the report show item 5's request with no start_ts and no end_ts.
    let no_window = "with no `start_ts` and no `end_ts`";
    for (file, text) in [
        ("README.md", flat(&readme())),
        ("report.md", flat(&report())),
    ] {
        assert!(text.contains(&format!("`{REQUEST}`")), "{file}");
        assert!(text.contains(no_window), "{file}");
    }
    let decisions = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/decisions");
    let record = fs::read_dir(&decisions)
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("0164-")
        })
        .expect("decision 0164");
    assert!(flat(&read(&record)).contains(REQUEST));
    // The adapter writes exactly that frame, L, O and V filled in.
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_MDS_URL, "wss://mds.qfex.com");
    let caps = Qfex.caps(&cfg).unwrap();
    let id = "33333333-3333-4333-8333-00000000000a";
    let vid = dispatch_market_data(&caps, |scope| scope.venue_order_id(id)).unwrap();
    for (limit, offset) in [(1000, 0), (1, 1)] {
        let body = user_trades_by_order_body(&vid, PageAsk::new(limit, offset).unwrap());
        let want = REQUEST
            .replace("\"limit\":L", &format!("\"limit\":{limit}"))
            .replace("\"offset\":O", &format!("\"offset\":{offset}"))
            .replace("\"V\"", &format!("\"{id}\""));
        assert_eq!(body, want);
        assert!(!body.contains("start_ts") && !body.contains("end_ts"));
    }
}

#[test]
fn every_history_size_is_blanked_in_both_files_and_nothing_else() {
    let e = evidence();
    let reads = e["reads"].as_array().unwrap();
    for r in reads {
        assert_eq!(r["position_rows"], BLANKED, "{r}");
    }
    for a in accounts(&e) {
        for member in BLANKED_MEMBERS {
            let blanked = a.pointer(member).unwrap_or_else(|| panic!("{member}"));
            assert_eq!(*blanked, BLANKED, "{}: {member}", a["account"]);
        }
    }
    // Nothing else in the evidence is blanked.
    let raw = read(&dir().join("evidence.json"));
    let blanked = reads.len() + accounts(&e).len() * BLANKED_MEMBERS.len();
    assert_eq!(raw.matches(&format!("\"{BLANKED}\"")).count(), blanked);
    // The report says each of them blanked where the run wrote it, and nothing else.
    let report = report();
    assert_eq!(report.matches(BLANKED).count(), blanked);
    // Its accounts table, row by row from the evidence's reads.
    let table = lines_between(
        &report,
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
        "",
    );
    let yn = |b: &Value| if b == &Value::Bool(true) { "yes" } else { "no" };
    let rows: Vec<String> = reads
        .iter()
        .map(|r| {
            format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} |",
                s(&r["read"]),
                s(&r["account"]),
                s(&r["position_rows"]),
                yn(&r["flat"]),
                n(&r["rest_open_orders"]),
                n(&r["page_orders"]),
                n(&r["page_twaps"]),
                yn(&r["page_full"])
            )
        })
        .collect();
    assert_eq!(table, rows);
}

/// The `- ` lines the report gives account `a`, in order, from its evidence.
fn report_lines(a: &Value) -> Vec<String> {
    let (sized, one) = (&a["configured_page_size"], &a["page_size_one"]);
    let asked = n(&a["orders_asked"]);
    let two = n(&one["orders_with_two_or_more_rows"]);
    let most = &a["most_rows_by_limit"];
    let kept = n(&a["whole_read"]["orders_kept"]);
    vec![
        "- Socket opened: yes; authenticated: yes".to_owned(),
        format!(
            "- Frames written: {} authentication, blanked pages of the whole read, blanked pages \
             asked by order_id; besides them, frames whose write did not finish, which may still \
             have reached QFEX: {}",
            n(&a["frames_sent"]["authentication"]),
            n(&a["frames_write_unfinished"])
        ),
        format!(
            "- The whole read: whole; blanked pages, blanked rows, blanked distinct orders named \
             ({kept} kept, blanked past --trades-by-order, {} in no venue id's form), {} rows \
             naming no order, {} rows with no trade id",
            n(&a["whole_read"]["orders_in_no_venue_id_form"]),
            n(&a["whole_read"]["rows_naming_no_order"]),
            n(&a["whole_read"]["rows_with_no_trade_id"])
        ),
        format!(
            "- The whole read's pages: `user_trades_response` on blanked pages, {} of them with a \
             whole count; the most rows one gave: blanked, beside the limit asked, {}",
            n(&a["whole_read"]["envelopes"]["user_trades_response"]["with_whole_count"]),
            n(&a["whole_read"]["limit"])
        ),
        format!(
            "- Orders asked by order_id: {asked}; kept and not asked, its reads having ended \
             first: {}",
            n(&a["orders_kept_not_asked"])
        ),
        format!(
            "- Rows on a page asked by order_id naming another order: {}; naming no order: {}",
            n(&a["rows_naming_another_order"]),
            n(&a["rows_naming_no_order"])
        ),
        format!(
            "- At the configured page size (1000): orders whose trade ids equal those the whole \
             read listed {}; differing {} (rows missing {}, rows extra {}); not judged {}; their \
             reads ended by: a short page {asked}",
            n(&sized["equal"]),
            n(&sized["differing"]),
            n(&sized["rows_missing"]),
            n(&sized["rows_extra"]),
            n(&sized["not_judged"])
        ),
        match two {
            0 => format!(
                "- At a page size of 1: no order the whole read listed and the step asked had two \
                 or more rows, so no offset after the first was judged; their reads ended by: a \
                 short page {asked}"
            ),
            _ => format!(
                "- At a page size of 1: of {two} orders the whole read listed with two or more \
                 rows: each next offset gave a row no page before it gave on {}; a page repeated a \
                 row on {}; a trade the whole read listed never came on {}; not judged {}; their \
                 reads ended by: a short page {asked}",
                n(&one["each_next_offset_new"]),
                n(&one["repeated"]),
                n(&one["skipped"]),
                n(&one["not_judged"])
            ),
        },
        "- The never-placed id: an empty page (a short page)".to_owned(),
        format!(
            "- Envelopes of the pages asked by order_id: `user_trades_response` on blanked pages, \
             {} of them with a whole count",
            n(&a["envelopes"]["user_trades_response"]["with_whole_count"])
        ),
        format!(
            "- The most rows one page asked by order_id gave, beside the limit asked: limit 1: {} \
             rows; limit 1000: {} rows",
            n(&most["1"]),
            n(&most["1000"])
        ),
        "- Error: none".to_owned(),
    ]
    .into_iter()
    .map(|l| flat(&l))
    .collect()
}

#[test]
fn the_reports_lines_are_its_evidence() {
    let e = evidence();
    let report = report();
    let started = s(&e["started"]);
    assert!(report.contains(&format!(
        "Environment: QFEX production, under the probe mode `production_probe`. Started {started} \
         against QFEX production. Result: complete."
    )));
    assert!(report.contains("Records the journal's sink dropped: 0 Normal, 0 Safety."));
    let t = &e["trades_by_order"];
    let max = n(&t["max_orders"]);
    let size = n(&t["configured_page_size"]);
    let step = flat(&report);
    for said in [
        "from `start_ts` 0 at the configured page size".to_owned(),
        format!("up to --trades-by-order ({max})"),
        format!("at the configured page size ({size}) and at a page size of 1"),
        "Ended by: every named account's reads ran. Result: complete.".to_owned(),
        flat(s(&t["not_measured"])),
        flat(s(&t["conditions_not_checked"][0])),
        flat(s(&t["conditions_not_checked"][1])),
    ] {
        assert!(step.contains(&said), "{said}");
    }
    // Each account's lines, exactly and in order, between its heading and the next.
    let sections = [
        ("### primary", "### subaccount"),
        (
            "### subaccount",
            "Accounts read after it: every named account showed no open order and flat \
             positions, as before it.",
        ),
    ];
    for ((from, to), a) in sections.iter().zip(accounts(&e)) {
        let lines: Vec<String> = lines_between(&report, from, to)
            .into_iter()
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();
        assert_eq!(lines, report_lines(a), "{from}");
    }
    // The refusals: none counted, on each socket's row.
    assert!(report.contains("No provider rate refusal was counted."));
    assert!(report.contains(
        "Met by each session, at least, with the read sockets before it: the trades-by-order \
         step 0; after the trades-by-order step 0."
    ));
    let table = lines_between(
        &report,
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
        "",
    );
    let rows: Vec<String> = e["provider_rate_refusals"]["read_sockets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            format!(
                "| {} | read socket: {} | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |",
                s(&r["before"]),
                s(&r["account"])
            )
        })
        .collect();
    assert_eq!(table, rows);
}

/// The README's cell for account `a` on each row of its table, in the table's order.
fn readme_cells(a: &Value) -> [String; 6] {
    let one = &a["page_size_one"];
    let two = n(&one["orders_with_two_or_more_rows"]);
    let sized = &a["configured_page_size"];
    let env = &a["envelopes"]["user_trades_response"];
    assert_eq!(a["never_placed"]["empty"], true);
    [
        format!(
            "{}, and {} naming no order",
            n(&a["rows_naming_another_order"]),
            n(&a["rows_naming_no_order"])
        ),
        format!(
            "{} of {} asked; {} differing, {} rows missing, {} rows extra",
            n(&sized["equal"]),
            n(&a["orders_asked"]),
            n(&sized["differing"]),
            n(&sized["rows_missing"]),
            n(&sized["rows_extra"])
        ),
        match two {
            0 => "none: no order asked had two or more rows".to_owned(),
            _ => format!(
                "{two} such order{}; a new row at each next offset on {}; {} repeated; {} skipped",
                if two == 1 { "" } else { "s" },
                n(&one["each_next_offset_new"]),
                n(&one["repeated"]),
                n(&one["skipped"])
            ),
        },
        "an empty page".to_owned(),
        format!(
            "`user_trades_response` on every page, {} with a whole `count`",
            n(&env["with_whole_count"])
        ),
        format!(
            "{} at a limit of 1; {} at a limit of 1000",
            n(&a["most_rows_by_limit"]["1"]),
            n(&a["most_rows_by_limit"]["1000"])
        ),
    ]
}

#[test]
fn the_readme_states_what_the_evidence_shows() {
    let e = evidence();
    let readme = readme();
    let (primary, sub) = (account(&e, "primary"), account(&e, "subaccount"));
    // The table, exactly: its header, then a row for each of item 11's asks.
    let asks = [
        "Rows on a page asked by `order_id` naming another order",
        "Orders asked by `order_id` whose trade ids equal those the whole read listed, at a page \
         size of 1000",
        "At a page size of 1, orders asked by `order_id` that the whole read listed with two or \
         more rows, and on how many each next offset gave a new row",
        "An order id never placed",
        "The envelope of the pages asked by `order_id`",
        "The most rows one page asked by `order_id` gave, beside the `limit` asked",
    ];
    let (p, s_) = (readme_cells(primary), readme_cells(sub));
    let mut want = vec![
        "| Item 11 asks | primary | subaccount |".to_owned(),
        "| --- | --- | --- |".to_owned(),
    ];
    want.extend((0..asks.len()).map(|i| format!("| {} | {} | {} |", asks[i], p[i], s_[i])));
    let table = lines_between(
        &readme,
        "## What decision 0164 item 11 asks, and what the run showed",
        "On both accounts:",
    );
    let table: Vec<&str> = table.into_iter().filter(|l| !l.is_empty()).collect();
    assert_eq!(table, want);
    // The run's flags, page sizes and dates.
    let flat_readme = flat(&readme);
    let t = &e["trades_by_order"];
    let max = n(&e["asked"]["trades_by_order"]);
    let size = n(&t["configured_page_size"]);
    let started = s(&e["started"]);
    for said in [
        format!(
            "Recorded on {} on QFEX production, under the probe mode `production_probe`.",
            &started[..10]
        ),
        format!("`--production --trades-by-order {max}`"),
        format!(
            "from `start_ts` 0 at a page size of {size}, keeping the first {max} orders it named"
        ),
        format!("at a page size of {size} and again at 1, each to a short page"),
        format!("the orders past the {max} the run kept"),
        format!("Paging past offset 0 at the page size of {size}"),
    ] {
        assert!(flat_readme.contains(&said), "{said}");
    }
    // The orders kept: the run's most on the primary, every one on the subaccount.
    let (kept_p, kept_s) = (
        n(&primary["whole_read"]["orders_kept"]),
        n(&sub["whole_read"]["orders_kept"]),
    );
    assert_eq!(kept_p, max);
    assert!(kept_s < max);
    assert!(flat_readme.contains(&format!(
        "The run kept at most {max} of the orders an account's history named: {kept_p} on the \
         primary and {kept_s} on the subaccount."
    )));
    // The offset: on the primary alone, at offset 1 alone, since no order asked had more than
    // two trades (every read at 1000 ended at a short page and gave at most two rows).
    let two_p = n(&primary["page_size_one"]["orders_with_two_or_more_rows"]);
    assert!(two_p > 0);
    assert_eq!(n(&sub["page_size_one"]["orders_with_two_or_more_rows"]), 0);
    let most = accounts(&e)
        .iter()
        .map(|a| n(&a["most_rows_by_limit"]["1000"]))
        .max()
        .unwrap();
    assert_eq!(most, 2);
    for said in [
        format!(
            "The offset was shown on the primary alone, on the {two_p} orders asked that the \
             whole read listed with two trades: at a page size of 1, offset 1 gave each one's \
             second trade. No order the run asked had more than two trades, so no offset beyond \
             1 was read. The subaccount had no order asked with two or more trades, so it shows \
             no offset."
        ),
        "Whether this admits item 5's read on production, with the offset shown on one account \
         alone, is for FBC-cnyh's record to say (decision 0164 item 11)."
            .to_owned(),
        "Both named accounts were read before the step and again after it. Each time they were \
         flat, with no open order on a `get_user_orders` page and none counted by REST."
            .to_owned(),
        "no write was left unfinished, no error came, and no provider rate refusal was counted."
            .to_owned(),
        "Asked how to commit the files, the owner chose \"Blank the history counts\".".to_owned(),
        "The owner was given all three files to read before they were committed (decision 0143 \
         item 4). Asked \"Have you read FBC-0hkx's three fixture files?\", the owner answered \
         \"Read them, commit\" (FBC-0hkx)."
            .to_owned(),
        "So the blanking hides the primary's whole-read sizes and every account's position rows."
            .to_owned(),
    ] {
        assert!(flat_readme.contains(&said), "{said}");
    }
    // The blanked members it names are those blanked, and no other.
    let named = lines_between(
        &readme,
        "## What was blanked",
        "Nothing else was changed. What the blanking hides is less than that list:",
    )
    .join(" ");
    let named = flat(&named);
    // Every code span: the odd pieces between backticks.
    let members: BTreeSet<&str> = named.split('`').skip(1).step_by(2).collect();
    let members: Vec<&str> = members.into_iter().filter(|m| *m != BLANKED).collect();
    let mut want = vec![
        "--trades-by-order",
        "by_order_pages",
        "envelopes.*.pages",
        "frames_sent.whole_read_pages",
        "most_rows",
        "orders_named",
        "orders_past_max",
        "reads[].position_rows",
        "rows",
        "whole_read.envelopes.*.pages",
        "whole_read.pages",
    ];
    want.sort_unstable();
    assert_eq!(members, want);
    // The two conditions, stated as conditions.
    assert!(flat_readme.contains(
        "`report.md` and `evidence.json` state them in full, as conditions, not as things that \
         happened (decision 0159 item 8):"
    ));
    assert!(flat_readme.contains("- decision 0159 items 2 to 5:"));
    assert!(flat_readme.contains(
        "- that from the first read before the step to the last read after it, nothing but the \
         probe connected to or traded on any account of the user (decision 0159 item 8)."
    ));
}

/// Whether `text` holds a UUID's shape, eight, four, four, four and twelve hex digits joined by
/// hyphens, as a QFEX order or trade id is.
fn holds_uuid(text: &str) -> bool {
    let bytes = text.as_bytes();
    let groups = [8usize, 4, 4, 4, 12];
    (0..bytes.len()).any(|start| {
        let mut at = start;
        for (i, len) in groups.iter().enumerate() {
            if i > 0 {
                if bytes.get(at) != Some(&b'-') {
                    return false;
                }
                at += 1;
            }
            let group = bytes.get(at..at + len);
            if !group.is_some_and(|g| g.iter().all(u8::is_ascii_hexdigit)) {
                return false;
            }
            at += len;
        }
        true
    })
}

/// Whether `text` holds a run of 16 or more hex digits, or a decimal number with a fraction.
fn holds_long_hex_or_decimal(text: &str) -> bool {
    let bytes = text.as_bytes();
    let hex = bytes
        .split(|b| !b.is_ascii_hexdigit())
        .any(|run| run.len() >= 16);
    let decimal = bytes
        .windows(3)
        .any(|w| w[0].is_ascii_digit() && w[1] == b'.' && w[2].is_ascii_digit());
    hex || decimal
}

#[test]
fn no_file_holds_an_id_or_amount_and_the_fixtures_readme_names_the_directory() {
    assert!(holds_uuid("x 33333333-3333-4333-8333-00000000000a y"));
    assert!(!holds_uuid("33333333-3333-4333-8333-00000000000"));
    assert!(holds_long_hex_or_decimal("0123456789abcdef"));
    assert!(holds_long_hex_or_decimal("a fee of 0.002"));
    assert!(!holds_long_hex_or_decimal(
        "decision 0164 item 11, 16:55:02Z, 1000"
    ));
    for file in ["README.md", "report.md", "evidence.json"] {
        let text = read(&dir().join(file));
        assert!(!holds_uuid(&text), "{file}");
        assert!(!holds_long_hex_or_decimal(&text), "{file}");
        assert!(!text.contains('@'), "{file}");
        assert!(!text.contains("\"symbol\""), "{file}");
    }
    let mut files: Vec<String> = fs::read_dir(dir())
        .unwrap()
        .map(|f| f.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    files.sort();
    assert_eq!(files, ["README.md", "evidence.json", "report.md"]);
    let qfex = flat(&read(&fixtures().join("README.md")));
    assert!(qfex.contains("`exec-recorded/trades-by-order-production/`"));
    assert!(qfex.contains("tests/trades_by_order_production.rs"));
}
