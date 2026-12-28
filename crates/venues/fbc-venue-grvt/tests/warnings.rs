//! What discovery and the order requests' answers write to the log: a member not read, once
//! (decision 0186), and once an answer how many markets discovery listed as halted because their
//! status is missing or not known. The capture is the test binary's one logger, so everything it
//! proves is in one test.

mod common;
mod orders;
mod signing_vectors;

use std::sync::Mutex;

use fbc_core::{
    HttpResponse, PlanStep, VenueCommand, VenueConfig, VenueFactory, dispatch_market_data,
};
use fbc_venue_grvt::discover::INSTRUMENTS_TAG;
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};
use log::{LevelFilter, Log, Metadata, Record};
use serde_json::{Value, json};

const ANSWER: &str = include_str!("../../../../fixtures/grvt/rest/all_instruments.json");

static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Capture;

impl Log for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        let line = format!("{} {}", record.level(), record.args());
        LINES.lock().unwrap().push(line);
    }

    fn flush(&self) {}
}

/// Discovery run on `answer`: whether it was read, and the lines it logged.
fn run(answer: &Value) -> (bool, Vec<String>) {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io");
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_DATA_WS_URL, "wss://market-data.testnet.grvt.io");
    cfg.insert(KEY_RESUBSCRIBE_WAIT, "2000ms");
    let body = answer.to_string();
    LINES.lock().unwrap().clear();
    let caps = Grvt.caps(&cfg).unwrap();
    let plan = Grvt.discover(&cfg).unwrap();
    let read = dispatch_market_data(&caps, |scope| {
        let answer = HttpResponse {
            status: 200,
            headers: &[],
            body: body.as_bytes(),
        };
        let step = plan.parse(&[(INSTRUMENTS_TAG, Ok(answer))], scope);
        matches!(step, Ok(PlanStep::Done(_)))
    });
    (read, std::mem::take(&mut *LINES.lock().unwrap()))
}

/// The lines logged as `answer` was read as the one to `cmd`.
fn answered(cmd: &VenueCommand, answer: &Value) -> Vec<String> {
    let mut desk = orders::Desk::new();
    LINES.lock().unwrap().clear();
    assert!(desk.ask(41, cmd, answer).held);
    std::mem::take(&mut *LINES.lock().unwrap())
}

/// The fixture with the status of its first perpetuals on the order book set, or removed.
fn with_statuses(statuses: &[Option<Value>]) -> Value {
    let mut answer: Value = serde_json::from_str(ANSWER).unwrap();
    let rows = answer["result"].as_array_mut().unwrap();
    let mut rows = rows.iter_mut().filter(|r| {
        let on_book = r["venues"]
            .as_array()
            .unwrap()
            .contains(&json!("ORDERBOOK"));
        r["kind"] == "PERPETUAL" && on_book
    });
    for status in statuses {
        let row = rows.next().unwrap().as_object_mut().unwrap();
        match status {
            Some(v) => row.insert("status".into(), v.clone()),
            None => row.remove("status"),
        };
    }
    answer
}

#[test]
fn a_member_not_read_and_a_status_not_known_are_each_said_as_they_should_be() {
    log::set_logger(&Capture).expect("no other logger in this test binary");
    log::set_max_level(LevelFilter::Trace);

    // The answer as it stands logs nothing.
    assert_eq!(run(&with_statuses(&[])), (true, vec![]));

    // A member beside `result` is named once in the process, never with its value; one inside a
    // row is not named.
    let mut added = with_statuses(&[]);
    added["added_later"] = json!("a-value-not-shown");
    added["result"][0]["added_to_a_row"] = json!(1);
    let (read, lines) = run(&added);
    assert!(read);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("WARN "), "{lines:?}");
    assert!(lines[0].contains("`added_later`"), "{lines:?}");
    assert!(!lines[0].contains("a-value-not-shown"), "{lines:?}");
    assert_eq!(run(&added), (true, vec![]));

    // So is one of an order request's answer, in each of the three places one is looked for.
    let [post, cancel, timer, _] = orders::each_command();
    let none: [String; 0] = [];
    for (cmd, name) in [
        (&post, "create_open"),
        (&post, "refused"),
        (&cancel, "cancel"),
        (&timer, "dead_man"),
    ] {
        assert_eq!(answered(cmd, &orders::reply(name)), none, "{name}");
    }
    for (cmd, name, at, place) in [
        (&post, "create_open", "", "an order request's answer"),
        (
            &post,
            "refused",
            "/error",
            "the error of an order request's answer",
        ),
        (&cancel, "cancel", "/result", "an acknowledgement"),
    ] {
        let more = orders::changed(name, |v| {
            v.pointer_mut(at).unwrap()["added_later"] = json!("a-value-not-shown");
        });
        let lines = answered(cmd, &more);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("WARN "), "{lines:?}");
        let said = format!("`added_later` in {place};");
        assert!(lines[0].contains(&said), "{lines:?}");
        assert!(!lines[0].contains("a-value-not-shown"), "{lines:?}");
        assert_eq!(answered(cmd, &more), none, "once");
    }
    // And one beside a result within the result, of an order or of an acknowledgement.
    let nested = |name: &str, member: &str| {
        orders::changed(name, |v| {
            if v["result"].get("result").is_none() {
                v["result"] = json!({"result": v["result"].take()});
            }
            v["result"][member] = json!("a-value-not-shown");
        })
    };
    for (cmd, name, member) in [
        (&post, "create_nested", "added_around_an_order"),
        (&cancel, "cancel", "added_around_an_ack"),
    ] {
        let more = nested(name, member);
        let lines = answered(cmd, &more);
        assert_eq!(lines.len(), 1, "{lines:?}");
        let said = format!("`{member}` in the result around a result;");
        assert!(
            lines[0].starts_with("WARN ") && lines[0].contains(&said),
            "{lines:?}"
        );
        assert!(!lines[0].contains("a-value-not-shown"), "{lines:?}");
        assert_eq!(answered(cmd, &more), none, "once");
    }

    // Statuses not known: one line an answer whatever their number, and again for the next.
    for (statuses, count, said) in [
        (vec![None], "1 market", "no status"),
        (vec![Some(Value::Null)], "1 market", "no status"),
        (
            vec![Some(json!("ADDED_LATER"))],
            "1 market",
            "`ADDED_LATER`",
        ),
        (
            vec![Some(json!("ADDED_LATER")), None, Some(json!("ANOTHER"))],
            "3 markets",
            "`ADDED_LATER`",
        ),
    ] {
        let answer = with_statuses(&statuses);
        for _ in 0..2 {
            let (read, lines) = run(&answer);
            assert!(read);
            assert_eq!(lines.len(), 1, "{statuses:?}: {lines:?}");
            assert!(lines[0].starts_with("WARN "), "{lines:?}");
            assert!(lines[0].contains(count), "{lines:?}");
            assert!(lines[0].contains(said), "{lines:?}");
        }
    }

    // A status that could be an id is not written.
    for id_like in ["5A5A5A5A", "0xfbc001", "added later", "", &"A".repeat(41)] {
        let (read, lines) = run(&with_statuses(&[Some(json!(id_like))]));
        assert!(read);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("a status not shown"), "{lines:?}");
        assert!(
            id_like.is_empty() || !lines[0].contains(id_like),
            "{lines:?}"
        );
    }
}
