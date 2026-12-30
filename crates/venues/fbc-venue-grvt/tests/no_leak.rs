//! FBC-z0mi, FBC-llua and FBC-ry5q: with the synthetic secrets of `fixtures/grvt/signing`, nothing the
//! login, the signer, an order request or the session's codec holds, sends or reads shows in any log line, error or printed form:
//! not the API key, the signing key, the cookie, the account id, the sub-account id, the wallets'
//! addresses or a signature. The one exception is a place's own signature, which the `Debug` of its
//! frame shows, since the journal keeps signatures as they are (decision 0006). The
//! method is Monaco's (`fbc-venue-monaco`'s test of this name): a logger takes every record any
//! crate emits, at TRACE; the values a careless caller might log are logged on purpose; and the
//! search ([`Needles::shows`]) is shown to find each form it looks for before it is trusted.
//!
//! The test's own lines go at DEBUG and above: a workspace build that links fbc-runtime compiles
//! TRACE out of the log facade (decision 0079).

mod common;
mod orders;
mod signing_vectors;
mod wire;

use std::collections::HashSet;
use std::sync::{Mutex, Once};
use std::thread::ThreadId;

use fbc_core::{
    Effect, HttpFailure, HttpRequest, HttpResponse, Secret, Secrets, VenueConfig, VenueFactory,
    WallNs, WireSlice, dispatch_market_data,
};
use fbc_venue_grvt::auth::{
    API_KEY, Credentials, EDGE_URL, LOGIN_TAG, SIGNING_KEY, SUB_ACCOUNT_ID,
};
use fbc_venue_grvt::sign::{GrvtSigner, SubAccountId};
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};
use log::{LevelFilter, Log, Metadata, Record};
use serde_json::json;
use signing_vectors::{header, hex, order, orders, unhex};

const KEY: &str = "made-up-key-0123";
const COOKIE: &str = "made-up-cookie-4567";
const ACCOUNT: &str = "made-up-account-89";
const SUB_ACCOUNT: &str = "7305918264415927";
/// What GRVT's edge says as it refuses a caller's location (decision 0201 item 6).
const LOCATION: &str = "Access from this location is not allowed.";

/// Every record, with the thread that logged it.
static LINES: Mutex<Vec<(ThreadId, String)>> = Mutex::new(Vec::new());

struct Capture;

impl Log for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &Record<'_>) {
        let line = format!("{} {} {}", record.level(), record.target(), record.args());
        let mut lines = LINES.lock().unwrap_or_else(|e| e.into_inner());
        lines.push((std::thread::current().id(), line));
    }

    fn flush(&self) {}
}

static CAPTURE: Capture = Capture;

/// Installs the capture once for this test binary, at TRACE: every level any crate asks for.
fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        log::set_logger(&CAPTURE).expect("no other logger in this test binary");
        log::set_max_level(LevelFilter::Trace);
    });
    assert_eq!(log::max_level(), LevelFilter::Trace);
}

/// Every line the calling thread logged.
fn lines_of_this_thread() -> Vec<String> {
    let me = std::thread::current().id();
    let lines = LINES.lock().unwrap_or_else(|e| e.into_inner());
    lines
        .iter()
        .filter(|(thread, _)| *thread == me)
        .map(|(_, line)| line.clone())
        .collect()
}

/// Values that must not show, and the one search for them. A part of a value is found as the whole
/// is, from 8 bytes or 16 hex digits on.
#[derive(Default)]
struct Needles {
    /// The values that are text and not hex digits, whole and in lower case.
    texts: Vec<String>,
    /// Every 16 digits in a row of a value's hex.
    digits: HashSet<u64>,
    /// Every 8 bytes in a row of a value.
    bytes: HashSet<u64>,
}

impl Needles {
    /// A value that is text: the text itself, and its ASCII bytes.
    fn text(&mut self, text: &str) {
        self.texts.push(text.to_ascii_lowercase());
        self.ascii(text);
    }

    /// A value written in hex, with or without its `0x`: its bytes, and its digits' ASCII bytes,
    /// as a dump of a frame shows them.
    fn hex(&mut self, text: &str) {
        let digits = text.trim_start_matches("0x");
        self.value(&unhex(digits));
        self.ascii(digits);
    }

    /// The ASCII bytes of `text`, as it is and in either case.
    fn ascii(&mut self, text: &str) {
        for text in [text, &text.to_lowercase(), &text.to_uppercase()] {
            self.value(text.as_bytes());
        }
    }

    fn value(&mut self, value: &[u8]) {
        let digits = hex(value);
        let window = |at| u64::from_str_radix(&digits[at..at + 16], 16).unwrap();
        self.digits.extend((0..=digits.len() - 16).map(window));
        let window = |eight: &[u8]| u64::from_be_bytes(eight.try_into().unwrap());
        self.bytes.extend(value.windows(8).map(window));
    }

    /// The form in which `text` shows one of the values, or a part of one, if it does.
    fn shows(&self, text: &str) -> Option<&'static str> {
        let lower = text.to_ascii_lowercase();
        if self.texts.iter().any(|value| lower.contains(value)) {
            return Some("text");
        }
        // Hex, whatever stands between the digits.
        let digits = lower.chars().map(|c| c.to_digit(16));
        if row(&self.digits, 16, 4, digits.filter(Option::is_some)) {
            return Some("hex digits");
        }
        // An array's bytes, whatever stands between them and however each is written.
        let words = || {
            let words = lower.split(|c: char| !c.is_ascii_alphanumeric());
            words.filter(|word| !word.is_empty())
        };
        let decimal = words().map(|word| word.parse::<u8>().ok().map(u32::from));
        if row(&self.bytes, 8, 8, decimal) {
            return Some("an array in decimal");
        }
        let bytes = words().map(|word| {
            let digits = word.strip_prefix("0x").unwrap_or(word);
            u8::from_str_radix(digits, 16).ok().map(u32::from)
        });
        if row(&self.bytes, 8, 8, bytes) {
            return Some("an array in hex");
        }
        // Base64, in either alphabet, the value starting anywhere in what was encoded.
        let found = text.as_bytes().split(|b| sextet(*b).is_none()).any(|run| {
            let sextets: Vec<u32> = run.iter().copied().filter_map(sextet).collect();
            (0..4.min(sextets.len())).any(|from| {
                let decoded = sextets[from..].chunks(4).flat_map(|four| {
                    let bits = four.iter().fold(0, |bits, six| bits << 6 | six);
                    let bits: u32 = bits << (6 * (4 - four.len()));
                    let bytes = bits.to_be_bytes();
                    (1..four.len()).map(move |at| Some(u32::from(bytes[at])))
                });
                row(&self.bytes, 8, 8, decoded)
            })
        });
        found.then_some("base64")
    }
}

/// Whether `len` values in a row, each of `bits` bits, are one of `windows`; `None` breaks a row.
fn row(
    windows: &HashSet<u64>,
    len: usize,
    bits: u32,
    values: impl Iterator<Item = Option<u32>>,
) -> bool {
    let (mut window, mut seen) = (0u64, 0);
    for value in values {
        let Some(value) = value else {
            seen = 0;
            continue;
        };
        (window, seen) = (window << bits | u64::from(value), seen + 1);
        if seen >= len && windows.contains(&window) {
            return true;
        }
    }
    false
}

/// What a base64 character stands for, in the standard alphabet or the URL-safe one.
fn sextet(b: u8) -> Option<u32> {
    let value = match b {
        b'A'..=b'Z' => b - b'A',
        b'a'..=b'z' => b - b'a' + 26,
        b'0'..=b'9' => b - b'0' + 52,
        b'+' | b'-' => 62,
        b'/' | b'_' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

/// `bytes` in base64, whose last two characters are `last`.
fn base64(bytes: &[u8], last: [char; 2]) -> String {
    let mut alphabet: Vec<char> = ('A'..='Z').chain('a'..='z').chain('0'..='9').collect();
    alphabet.extend(last);
    let mut text = String::new();
    for three in bytes.chunks(3) {
        let mut four = [0; 4];
        four[1..=three.len()].copy_from_slice(three);
        let bits = u32::from_be_bytes(four);
        for at in 0..=three.len() {
            text.push(alphabet[(bits >> (18 - 6 * at) & 63) as usize]);
        }
        text.extend(std::iter::repeat_n('=', 3 - three.len()));
    }
    text
}

/// `bytes` as a careless caller, a dump or an encoder would print them, each with the one form the
/// search finds it in.
fn printed(bytes: &[u8]) -> Vec<(&'static str, String)> {
    let pairs: Vec<String> = bytes.iter().map(|b| hex(&[*b])).collect();
    let mut forms = vec![
        ("hex digits", hex(bytes)),
        ("hex digits", hex(bytes).to_uppercase()),
        ("hex digits", format!("0x{}", hex(bytes))),
        ("hex digits", pairs.join(" ")),
        ("hex digits", pairs.join(":")),
        ("hex digits", format!("{bytes:02x?}")),
        ("hex digits", format!("{bytes:02X?}")),
        ("an array in decimal", format!("{bytes:?}")),
        ("an array in decimal", format!("{bytes:#?}")),
        ("an array in decimal", json!(bytes).to_string()),
        ("base64", base64(bytes, ['+', '/'])),
        ("base64", base64(bytes, ['-', '_'])),
    ];
    // These show no leading zero, so the digits alone are not the value's.
    if bytes.windows(8).all(|eight| eight.iter().any(|b| *b < 16)) {
        forms.extend([
            ("an array in hex", format!("{bytes:x?}")),
            ("an array in hex", format!("{bytes:#x?}")),
        ]);
    }
    forms
}

/// Everything that must not show.
fn hidden() -> Needles {
    let mut needles = Needles::default();
    for text in [KEY, COOKIE, ACCOUNT, SUB_ACCOUNT, LOCATION] {
        needles.text(text);
    }
    needles.value(&SUB_ACCOUNT.parse::<u64>().unwrap().to_be_bytes());
    needles.hex(&header("private_key"));
    needles.hex(&header("address"));
    for row in orders() {
        needles.hex(&row["r"]);
        needles.hex(&row["s"]);
    }
    needles
}

fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in [
        (EDGE_URL, "https://edge.example.com"),
        (KEY_DATA_REST_URL, "https://md.example.com"),
        (KEY_REST_TIMEOUT, "5000ms"),
        (KEY_DATA_WS_URL, "wss://md.example.com"),
        (KEY_RESUBSCRIBE_WAIT, "2000ms"),
    ] {
        cfg.insert(key, value);
    }
    cfg
}

/// The credentials, `key`'s set to `value`.
fn secrets(key: &'static str, value: &str) -> Secrets {
    let mut creds = Secrets::new();
    creds.insert(API_KEY, Secret::new(KEY.to_owned()));
    creds.insert(SIGNING_KEY, Secret::new(header("private_key")));
    creds.insert(SUB_ACCOUNT_ID, Secret::new(SUB_ACCOUNT.to_owned()));
    creds.insert(key, Secret::new(value.to_owned()));
    creds
}

fn read(creds: Secrets) -> Credentials {
    Credentials::read(&config(), creds, 325).unwrap()
}

/// An answer's status, headers and body.
type Answer = (u16, Vec<(&'static str, String)>, String);

/// A login's answers: one that succeeded, then every kind that did not, each still holding every
/// value GRVT sent.
fn answers() -> Vec<Answer> {
    let headers = |cookie: String, account: String| {
        vec![("set-cookie", cookie), ("x-grvt-account-id", account)]
    };
    let good = || headers(format!("gravity={COOKIE}; Path=/"), ACCOUNT.to_owned());
    let body = |status: serde_json::Value| {
        json!({
            "status": status,
            "location": "",
            "funding_account_address": header("address"),
            "sub_account_id": SUB_ACCOUNT,
            "added_later": KEY,
            (SUB_ACCOUNT): 1,
            (header("address")): 1,
        })
        .to_string()
    };
    let ok = body(json!("success"));
    let mut answers = vec![(200, good(), ok.clone())];
    for status in [301, 401, 403, 429, 451, 500] {
        answers.push((status, good(), ok.clone()));
    }
    // Refused for the caller's location, and for another reason that quotes what it refuses.
    for error in [LOCATION.to_owned(), format!("{KEY} of {SUB_ACCOUNT}")] {
        let mut refused: serde_json::Value = serde_json::from_str(&ok).unwrap();
        refused["error"] = json!(error);
        answers.push((403, good(), refused.to_string()));
    }
    for status in [json!(SUB_ACCOUNT), json!(1), json!(null)] {
        answers.push((200, good(), body(status)));
    }
    answers.push((200, good(), ok.clone() + "x"));
    let bad = [
        headers(format!("gravity={COOKIE} {COOKIE}"), ACCOUNT.to_owned()),
        headers(format!("gravity={COOKIE}"), format!("{ACCOUNT} ")),
        headers(COOKIE.to_owned(), ACCOUNT.to_owned()),
        [good(), good()].concat(),
        good()[..1].to_vec(),
    ];
    answers.extend(bad.map(|headers| (200, headers, ok.clone())));
    answers
}

/// A login's request, planned from `creds`.
fn request(creds: &Credentials) -> HttpRequest {
    let plan = creds.login.plan().unwrap();
    log::debug!("{plan:?}");
    let [Effect::Http { req, .. }] = plan.requests() else {
        panic!("one request");
    };
    req.clone()
}

#[test]
fn no_log_line_error_or_printed_form_shows_a_credential_or_an_account() {
    install();
    let creds = secrets(API_KEY, KEY);
    log::info!("{creds:?} {creds}");
    let creds = read(creds);
    log::info!("{creds:?} {creds:#?}");
    let caps = Grvt.caps(&config()).unwrap();

    // The login: its request, what is read of each answer, and one that never came.
    log::info!("{:?}", request(&creds));
    let mut succeeded = 0;
    for (status, headers, body) in answers() {
        let headers: Vec<(&str, &str)> = headers.iter().map(|(n, v)| (*n, v.as_str())).collect();
        let answer = HttpResponse {
            status,
            headers: &headers,
            body: body.as_bytes(),
        };
        let plan = creds.login.plan().unwrap();
        dispatch_market_data(&caps, |scope| {
            match plan.parse_any_status(&[(LOGIN_TAG, Ok(answer))], scope) {
                Ok(step) => {
                    log::info!("{step:?}");
                    succeeded += usize::from(format!("{step:?}").contains("Secret"));
                }
                Err(err) => log::warn!("{err} {err:?}"),
            }
        });
    }
    assert_eq!(succeeded, 1);
    let plan = creds.login.plan().unwrap();
    let lost = dispatch_market_data(&caps, |scope| {
        plan.parse_any_status(&[(LOGIN_TAG, Err(HttpFailure::Lost))], scope)
    });
    log::warn!("{:?}", lost.map(|_| ()));

    // Each credential refused, the whole of it in the refused text.
    let key = header("private_key");
    for (name, value) in [
        (API_KEY, format!("{KEY} ")),
        (SIGNING_KEY, format!("{key}00")),
        (SIGNING_KEY, format!("0x0x{key}")),
        (SUB_ACCOUNT_ID, format!("{SUB_ACCOUNT}x")),
    ] {
        let err = Credentials::read(&config(), secrets(name, &value), 325).unwrap_err();
        log::error!("{err} {err:?}");
    }
    let err = GrvtSigner::from_hex(&format!("{key} "), 325).unwrap_err();
    log::error!("{err} {err:?}");

    // Every order signed, and one refused, for the account.
    let signer = &creds.signer;
    log::info!("{signer:?} {:?}", signer.address());
    for row in orders() {
        let mut order = order(&row);
        let wall = WallNs(order.expires.0 - 1);
        let sig = signer.sign(&order, wall).unwrap();
        log::info!("{sig:?} {sig:#?}");
        order.sub_account = creds.sub_account;
        log::info!("{order:?} {order:#?}");
        let err = signer.sign(&order, order.expires).unwrap_err();
        log::error!("{err} {err:?}");
    }

    let hidden = hidden();
    let lines = lines_of_this_thread();
    assert!(lines.len() > 80, "{}", lines.len());
    // The member GRVT added is named, and one whose name could be an id is not.
    assert!(lines.iter().any(|l| l.contains("`added_later`")));
    assert!(lines.iter().any(|l| l.contains("<a name not shown>")));
    // Nor is one GRVT documents.
    assert!(
        !lines
            .iter()
            .any(|l| l.contains("`funding_account_address`"))
    );
    for line in lines {
        assert_eq!(hidden.shows(&line), None, "a log line shows a secret");
    }
}

/// Order entry (FBC-llua): the holder of the account and the key, every command's frame, and every
/// answer, those that name the account in GRVT's own text included. A frame's signature alone
/// shows, since the journal keeps signatures as they are (decision 0006).
#[test]
fn no_order_request_or_answer_shows_the_account_or_the_signer() {
    use fbc_core::{SpecTable, VenueCommand};
    use fbc_venue_grvt::exec::GrvtOrders;
    use orders::{Desk, each_command, reply, to};

    install();
    let creds = read(secrets(API_KEY, KEY));
    let mut desk = Desk::new();
    desk.orders = GrvtOrders::new(&orders::config(), creds.signer, creds.sub_account).unwrap();
    let address = header("address");
    // An answer may name another account of the same owner, which nothing here knows.
    let funding = format!("0x{}", "c4".repeat(20));
    let named = [
        funding.clone(),
        "7000000001".to_owned(),
        SUB_ACCOUNT.to_owned(),
        address.clone(),
        address.to_uppercase(),
        address[2..].to_lowercase(),
    ];
    let mut answers: Vec<serde_json::Value> = named
        .iter()
        .flat_map(|name| {
            [1000, 2003, 1006, 451, 4_242].map(|code| {
                let message = format!("account {name} refused");
                json!({"jsonrpc": "2.0", "error": {"code": code, "message": message}})
            })
        })
        .collect();
    for name in [
        "create_open",
        "create_rejected",
        "create_cancelled",
        "order_open",
        "cancel",
    ] {
        let mut answer = reply(name);
        if let Some(order) = answer["result"].as_object_mut() {
            order.insert("sub_account_id".into(), SUB_ACCOUNT.into());
            order.insert(SUB_ACCOUNT.into(), address.clone().into());
        }
        answer["signer"] = address.clone().into();
        answer[&address] = 1.into();
        answers.push(answer.clone());
        // What cannot be read of it is not shown either.
        answer["result"]["order_id"] = address.clone().into();
        answer["result"]["ack"] = SUB_ACCOUNT.into();
        answer["result"]["state"] = json!({"status": SUB_ACCOUNT, "reject_reason": address});
        answers.push(answer);
    }
    let mut refused = 0;
    for (n, answer) in answers.iter().enumerate() {
        for (k, cmd) in each_command().iter().enumerate() {
            let rpc = (n * 10 + k + 1) as u64;
            // A region refusal stops places, and one cannot be lifted.
            match desk.try_send(rpc, cmd) {
                Ok(effect) => {
                    log::debug!("{effect:?} {effect:#?}");
                    let Effect::Send { frame, .. } = &effect else {
                        panic!("{effect:?}");
                    };
                    let whole = String::from_utf8(frame.bytes().to_vec()).unwrap();
                    assert!(whole.contains(SUB_ACCOUNT), "it is sent");
                    if let VenueCommand::Place(_) = cmd {
                        assert!(whole.contains(&address));
                    }
                }
                Err(why) => {
                    log::warn!("{why:?}");
                    refused += 1;
                }
            }
            log::info!("{:?} {:#?}", desk.orders, desk.orders);
            let read = desk.take(&to(rpc, answer));
            log::info!("{:?} {:?} {:?}", read.events, read.metas, read.effects);
        }
    }
    assert!(refused > 0, "the region's refusal is among them");
    desk.specs = SpecTable::new();
    log::warn!("{:?}", desk.try_send(9_999, &each_command()[1]).map(|_| ()));

    let hidden = hidden();
    let lines = lines_of_this_thread();
    assert!(lines.len() > 300, "{}", lines.len());
    assert!(lines.iter().any(|l| l.contains("not shown")));
    for line in lines {
        assert_eq!(hidden.shows(&line), None, "a log line shows the account");
        assert!(!line.contains(&funding) && !line.contains("7000000001"));
    }
}

/// The session's codec (FBC-ry5q): what it holds, asks for, reads and refuses, across two connections,
/// every row and answer naming the account and the signer wherever GRVT may, and then where it does not.
#[test]
fn no_private_frame_or_read_shows_the_account_or_the_signer() {
    use fbc_core::{ExecCodec, VenueCommand};
    use fbc_venue_grvt::exec::GrvtExec;
    use wire::{Account, LAG, STREAM, Wire, feed, position, resting, with};

    install();
    let address = header("address");
    // What a row of GRVT's says of whose it is, and members it does not document.
    let named = |row: serde_json::Value| {
        with(
            row,
            json!({
                "sub_account_id": SUB_ACCOUNT, "main_account_id": address, "signature":
                    {"signer": address, "r": orders()[0]["r"]},
                (SUB_ACCOUNT): address, "added_later": address,
            }),
        )
    };
    let mut wire = Wire::new();
    wire.exec = GrvtExec::new(&wire::config(), secrets(API_KEY, KEY)).unwrap();
    wire.account = Account {
        open: vec![named(resting())],
        positions: vec![named(position("BTC_USDT_Perp", "0.1"))],
        orders: vec![named(wire::cancelled(wire::sale(), "0.0", 1))],
        fills: vec![named(wire::trade("1-1", "0.1", 1))],
        ..Account::default()
    };
    let login = wire.exec.login(STREAM, &wire.ctx()).unwrap();
    log::info!("{login:?} {:?}", wire.exec);
    let place = VenueCommand::Place(orders::order());
    for epoch in 0..2 {
        wire.again();
        wire.try_send(epoch * 10 + 1, &place).unwrap();
        for (stream, row) in [
            ("v1.order", resting()),
            ("v1.fill", wire::trade("2-1", "0.1", 1)),
            ("v1.position", position("BTC_USDT_Perp", "0.1")),
        ] {
            wire.hears(stream, &named(row));
        }
        wire.look();
        log::info!("{:?} {:#?}", wire.exec, wire.exec);
    }

    // The account in place of a value the codec reads, in a frame of each stream and an answer to each
    // read: each is refused, or passed over, naming the member alone.
    let mut refused = 0;
    for name in [SUB_ACCOUNT, address.as_str()] {
        for (stream, row) in [
            ("v1.order", resting()),
            ("v1.fill", wire::trade("2-1", "0.1", 1)),
            ("v1.position", position("BTC_USDT_Perp", "0.1")),
        ] {
            for member in row.as_object().unwrap().keys() {
                // Any number is a time and any text an id: one that stands there is no account's.
                if ["event_time", "trade_id"].contains(&member.as_str()) {
                    continue;
                }
                let mut wire = Wire::ready();
                wire.exec = GrvtExec::new(&wire::config(), secrets(API_KEY, KEY)).unwrap();
                wire.account = Account::default();
                wire.again();
                let mut bad = row.clone();
                bad[member] = name.into();
                if let Err(err) = wire.try_frame(&feed(stream, 1, &bad)) {
                    log::error!("{err} {err:?}");
                    refused += 1;
                }
                log::info!("{:?} {:?}", wire.reconnects, wire.exec);
            }
        }
        for at in 0..4 {
            let mut wire = Wire::new();
            wire.exec = GrvtExec::new(&wire::config(), secrets(API_KEY, KEY)).unwrap();
            wire.up();
            wire.resync();
            for _ in 0..at {
                wire.answer(|_| {}).unwrap();
            }
            let read = wire.answer(|answer| {
                answer["result"] = json!([{(name): name, "instrument": name}]);
            });
            log::error!("{read:?}");
            wire.advance(LAG);
            log::info!("{:?}", wire.exec);
        }
        let mut wire = Wire::ready();
        let refusal = json!({"error": {"code": 1000, "message": name}, (name): name});
        log::error!("{:?} {:?}", wire.try_frame(&refusal), wire.reconnects);
        let unknown = json!({"signer": name, "order": {"account": name}});
        log::error!("{:?}", wire.try_frame(&unknown));
    }
    assert!(refused > 20, "{refused}");

    let hidden = hidden();
    let lines = lines_of_this_thread();
    assert!(lines.len() > 300, "{}", lines.len());
    for line in lines {
        // The frame of a place shows its signature, which the journal keeps (decision 0006), and the
        // needles hold none of it.
        assert_eq!(hidden.shows(&line), None, "a log line shows the account");
    }
}

/// Each form the search looks for, of each value, printed as a careless caller or a dump would,
/// whole or in part and in a longer line; then what these types show when asked to.
#[test]
fn the_search_finds_every_form_it_looks_for() {
    install();
    let hidden = hidden();
    let row = &orders()[0];
    let mut values: Vec<Vec<u8>> = [KEY, COOKIE, ACCOUNT, SUB_ACCOUNT]
        .map(|text| text.as_bytes().to_vec())
        .to_vec();
    let hexes = [
        header("private_key"),
        header("address"),
        row["r"].clone(),
        row["s"].clone(),
    ];
    for digits in hexes.iter().map(|text| text.trim_start_matches("0x")) {
        values.push(unhex(digits));
        values.push(digits.as_bytes().to_vec());
        for at in 0..=digits.len() - 16 {
            let part = format!("{}...", &digits[at..at + 16]);
            assert_eq!(hidden.shows(&part), Some("hex digits"));
        }
    }
    let mut in_hex = 0;
    for value in &values {
        let mut parts: Vec<Vec<u8>> = value.windows(8).map(<[u8]>::to_vec).collect();
        parts.push(value.clone());
        parts.extend((1..4).map(|n| [&vec![0xff; n][..], value, &[0xff]].concat()));
        for (form, text) in parts.iter().flat_map(|part| printed(part)) {
            // Words with no hex digit in them, which could stand for one not printed.
            assert_eq!(hidden.shows(&format!("look: {text}; just so")), Some(form));
            in_hex += usize::from(form == "an array in hex");
        }
    }
    assert!(in_hex > 0);
    for text in [KEY, COOKIE, ACCOUNT, SUB_ACCOUNT] {
        assert_eq!(
            hidden.shows(&format!("<{}>", text.to_uppercase())),
            Some("text")
        );
    }

    let shows = |form: &str| {
        log::warn!("leaked {form}");
        hidden
            .shows(&lines_of_this_thread().pop().unwrap())
            .is_some()
    };
    let creds = read(secrets(API_KEY, KEY));
    let order = order(row);
    let sig = creds
        .signer
        .sign(&order, WallNs(order.expires.0 - 1))
        .unwrap();
    assert!(shows(creds.signer.address().as_str()));
    assert!(shows(&sig.r_hex()) && shows(&sig.s_hex()));
    let id: SubAccountId = creds.sub_account;
    assert!(shows(&id.get().to_string()));
    let mut bare = request(&creds);
    bare.body = WireSlice::plain(bare.body.bytes().to_vec());
    assert!(shows(&format!("{bare:?}")));
    // And it finds nothing where none of it is.
    assert!(!shows("nothing"));
    let other: Vec<u8> = (0..=u8::MAX).collect();
    assert!(printed(&other).iter().all(|(_, text)| !shows(text)));
}
