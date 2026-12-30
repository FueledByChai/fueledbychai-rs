//! What discovery, a refused login and the order requests' answers write to the log: a member not read, once
//! (decision 0186), and once an answer how many markets discovery listed as halted because their
//! status is missing or not known. The capture is the test binary's one logger, so everything it
//! proves is in one test.

mod common;
mod orders;
mod signing_vectors;
mod wire;

use std::sync::Mutex;

use fbc_core::{
    HttpResponse, LoginRefusal, PlanStep, Secret, Secrets, VenueCommand, VenueConfig, VenueFactory,
    dispatch_market_data,
};
use fbc_venue_grvt::auth::{
    API_KEY, Credentials, EDGE_URL, LOGIN_TAG, SIGNING_KEY, SUB_ACCOUNT_ID,
};
use fbc_venue_grvt::discover::INSTRUMENTS_TAG;
use fbc_venue_grvt::sign::PRODUCTION_CHAIN_ID;
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};
use log::{LevelFilter, Log, Metadata, Record};
use serde_json::{Value, json};

use wire::{Wire, error, feed, subscribed, trade, with};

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

/// How a login answered 403 with `body` was refused, and the lines logged as it was read.
fn refused_login(body: &Value) -> (LoginRefusal, Vec<String>) {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io");
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_DATA_WS_URL, "wss://market-data.testnet.grvt.io");
    cfg.insert(KEY_RESUBSCRIBE_WAIT, "2000ms");
    cfg.insert(EDGE_URL, "https://edge.example.com");
    let mut creds = Secrets::new();
    creds.insert(API_KEY, Secret::new("made-up-key".to_owned()));
    creds.insert(
        SIGNING_KEY,
        Secret::new(signing_vectors::header("private_key")),
    );
    creds.insert(SUB_ACCOUNT_ID, Secret::new("1234567890123456".to_owned()));
    let read = Credentials::read(&cfg, creds, PRODUCTION_CHAIN_ID).unwrap();
    let (plan, body) = (read.login.plan().unwrap(), body.to_string());
    let caps = Grvt.caps(&cfg).unwrap();
    LINES.lock().unwrap().clear();
    let step = dispatch_market_data(&caps, |scope| {
        let answer = HttpResponse {
            status: 403,
            headers: &[],
            body: body.as_bytes(),
        };
        plan.parse_any_status(&[(LOGIN_TAG, Ok(answer))], scope)
    });
    let Ok(PlanStep::Done(Err(class))) = step else {
        panic!("not a refusal")
    };
    (class, std::mem::take(&mut *LINES.lock().unwrap()))
}

/// The lines logged as `answer` was read as the one to `cmd`.
fn answered(cmd: &VenueCommand, answer: &Value) -> Vec<String> {
    let mut desk = orders::Desk::new();
    LINES.lock().unwrap().clear();
    assert!(desk.ask(41, cmd, answer).held);
    std::mem::take(&mut *LINES.lock().unwrap())
}

/// The warnings logged as `wire` was given `frame`. The driver logs each effect itself, below them.
fn told(wire: &mut Wire, frame: &Value) -> Vec<String> {
    LINES.lock().unwrap().clear();
    wire.frame(frame);
    let mut lines = std::mem::take(&mut *LINES.lock().unwrap());
    lines.retain(|line| line.starts_with("WARN "));
    lines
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

    // So is one of a login's 403, whichever way it is refused, the class as it is without it.
    let location = "Access from this location is not allowed.";
    for (error, class, name) in [
        (location, LoginRefusal::Region, "added_to_a_region"),
        ("another", LoginRefusal::Credential, "added_to_a_credential"),
    ] {
        let mut body = json!({ "error": error });
        assert_eq!(refused_login(&body), (class, vec![]));
        body[name] = json!("a-value-not-shown");
        let (as_before, lines) = refused_login(&body);
        assert_eq!((as_before, lines.len()), (class, 1), "{lines:?}");
        let said = format!("`{name}` in a refused login's answer;");
        assert!(
            lines[0].starts_with("WARN ") && lines[0].contains(&said),
            "{lines:?}"
        );
        assert!(!lines[0].contains("a-value-not-shown"), "{lines:?}");
        assert!(!lines[0].contains(error), "{lines:?}");
        assert_eq!(refused_login(&body), (class, vec![]), "once");
    }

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

    // So is one of each frame of a session: a subscription's answer, a stream's frame, a read's answer and
    // a frame of a kind not read. A history's extra list, which is passed over, is named too.
    let more = json!({"added_later": [{"held": "a-value-not-shown"}]});
    let mut wire = Wire::new();
    wire.open();
    let first = wire.read();
    let answer = subscribed(&first, 0, 0);
    let mut inside = answer.clone();
    inside["result"] = with(inside["result"].take(), more.clone());
    let mut up = Wire::ready();
    up.resync();
    let list = up.asked[0].clone();
    let rows = json!({"jsonrpc": "2.0", "id": list.id, "result": [], "added_later": []});
    let mut reads = Wire::ready();
    reads
        .try_send(1, &orders::each_command()[0])
        .expect("it is sent");
    reads.again();
    reads.next_look();
    reads.answer_until(|method| method == "v1/order");
    let one = with(error(1002), json!({"id": reads.asked[0].id}));
    let mut fed = Wire::ready();
    for (wire, frame, place) in [
        (
            &mut Wire::new(),
            with(answer, more.clone()),
            "a private subscription's answer",
        ),
        (
            &mut Wire::new(),
            inside,
            "the result of a private subscription",
        ),
        (
            &mut fed,
            with(feed("v1.fill", 1, &trade("1-1", "0.1", 1)), more.clone()),
            "a private stream's frame",
        ),
        (&mut up, rows, "a list of the account's"),
        (
            &mut reads,
            with(one, more.clone()),
            "a read of the account's",
        ),
        (
            &mut Wire::ready(),
            with(json!({"stream": "v1.news"}), more.clone()),
            "a frame of a kind not read",
        ),
    ] {
        if place.contains("subscription") {
            wire.open();
        }
        let lines = told(wire, &frame);
        let said = format!("`added_later` in {place};");
        assert_eq!(lines.len(), 1, "{place}: {lines:?}");
        assert!(lines[0].starts_with("WARN "), "{lines:?}");
        assert!(lines[0].contains(&said), "{lines:?}");
        assert!(!lines[0].contains("a-value-not-shown"), "{lines:?}");
    }

    // A cancel by our client id that GRVT takes no more is said, since such an order cannot be cancelled;
    // no other refusal of one is, nor the same of another request.
    let by_ours = orders::cancel(orders::ours());
    let refused = |code: u64| with(error(code), json!({"id": 0}));
    let lines = answered(&by_ours, &refused(2300));
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("WARN "), "{lines:?}");
    assert!(lines[0].contains("code 2300"), "{lines:?}");
    assert_eq!(answered(&by_ours, &refused(2301)), none);
    assert_eq!(answered(&post, &refused(2300)), none);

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
