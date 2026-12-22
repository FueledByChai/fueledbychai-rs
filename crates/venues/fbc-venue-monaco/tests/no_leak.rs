//! FBC-z72t: with the synthetic secrets of `fixtures/monaco/signing`, nothing a sign-in holds or
//! makes shows in any log line, error or printed form: not the wallet key, the seed, a derived
//! private key, a signature, a session public key, the agent's address, the owner's id or the
//! nonce. The method is FBC-8mzv's: a logger takes every record any crate emits, at TRACE, through
//! whole sign-ins, refreshes and each refusal; the values a careless caller might log are logged
//! on purpose, by `Debug` and, where there is one, `Display`; and the search
//! ([`Needles::shows`]) is shown to find each form it looks for before it is trusted.
//!
//! The requests and frames are printed too. There fbc-core shows what is not redacted, so the
//! owner's id, which decision 0184 item 5 keeps readable in the journal, is in one request's
//! printed body, and that alone. What the journal keeps of each request and answer is searched the
//! same way. Two values may show there, and are searched for apart: that id, and our own session
//! public key in the challenge's message, which is taken out of the text before it is searched.
//!
//! The test's own lines go at DEBUG and above: a workspace build that links fbc-runtime compiles
//! TRACE out of the log facade (decision 0079).

mod common;
mod orders;
mod sign_in;
mod signing_vectors;
mod wire;

use std::collections::HashSet;
use std::fmt::{Debug, Display};
use std::sync::{Mutex, Once};
use std::thread::ThreadId;

use fbc_core::{
    ConfigError, Header, HttpFailure, HttpMethod, HttpRequest, HttpResponse, Secret, Secrets,
    WireSlice,
};
use fbc_venue_monaco::auth::{AGENT_WALLET_KEY, OWNER_ID, Round, SESSION_SEED, SignInCycle, Step};
use fbc_venue_monaco::sign::{SessionKey, SessionSeed, WalletKey, request_text, ws_auth_text};
use log::{LevelFilter, Log, Metadata, Record};
use serde_json::json;
use sign_in::{
    OWNER, REFRESHED, Rig, SECOND, START, answer, changed, config, expected, field, secrets,
};
use signing_vectors::{Derived, array, hex, unhex};

/// The nonce of `challenge.json`.
const NONCE: &str = "made-up-nonce-0001";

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

/// Everything that must not show. The owner's id is apart: 0184 item 5 lets a request's body and
/// the journal show it.
#[derive(Default)]
struct Hidden {
    secret: Needles,
    owner: Needles,
}

impl Hidden {
    /// The secrets of `derived`, every key and signature in its rows, and what `requests` carry:
    /// the signatures and public keys in their bodies and headers.
    fn new(derived: &Derived, requests: &[HttpRequest]) -> Hidden {
        let mut hidden = Hidden::default();
        hidden.owner.text(OWNER);
        hidden.owner.hex(&OWNER.replace('-', ""));
        let secret = &mut hidden.secret;
        secret.text(NONCE);
        for value in [
            derived.seed(),
            derived.wallet_key(),
            derived.wallet_address(),
        ] {
            secret.hex(value);
        }
        for row in &derived.rows {
            for column in [
                "private_key",
                "public_key",
                "ws_auth_signature",
                "get_signature",
            ] {
                secret.hex(&row[column]);
            }
        }
        for req in requests {
            for header in req.headers.iter().filter(|h| h.redact) {
                secret.hex(&header.value);
            }
            // The challenge, the verify and the opening of the owner's session have a body.
            if !req.body.bytes().is_empty() {
                secret.hex(&field(req, "sessionPublicKey"));
            }
            if req.url.as_str().ends_with("/verify") {
                secret.hex(&field(req, "signature"));
            }
        }
        hidden
    }

    /// Fails when `text` shows a secret, or the owner's id.
    fn absent(&self, text: &str, what: &str) {
        self.no_secret(text, what);
        assert_eq!(self.owner.shows(text), None, "{what} shows the owner's id");
    }

    /// Fails when `text` shows a secret.
    fn no_secret(&self, text: &str, what: &str) {
        assert_eq!(self.secret.shows(text), None, "{what} shows a secret");
    }
}

/// Logs what a call returned, and the cycle as it stands.
fn log_step(rig: &Rig, step: Step) {
    log::info!("{step} / {step:?}");
    if let Step::Failed(failure) = step {
        let (round, why, then) = (failure.round, failure.why, failure.then);
        log::warn!("{failure} / {failure:?} / {round} {round:?} {why} {why:?} {then} {then:?}");
    }
    let session = rig.cycle.session(fbc_core::WallNs(rig.wall));
    log::debug!("cycle {:?}, session {session:?}", rig.cycle);
    log::debug!("{:#?}", rig.cycle);
}

/// What the journal keeps of `body`, an answer to what `rig` waits for.
fn journaled(rig: &Rig, body: &str) -> String {
    let spans = rig.cycle.redact_inbound(HttpResponse {
        status: 200,
        headers: &[],
        body: body.as_bytes(),
    });
    let mut bytes = body.as_bytes().to_vec();
    for span in spans.body() {
        bytes[span.start as usize..span.end as usize].fill(b'2');
    }
    String::from_utf8(bytes).unwrap()
}

/// A request or frame's bytes as the journal keeps them.
fn kept(slice: &WireSlice) -> String {
    let mut bytes = slice.bytes().to_vec();
    for span in slice.redactions() {
        bytes[span.start as usize..span.end as usize].fill(b'2');
    }
    String::from_utf8(bytes).unwrap()
}

/// Every refusal, in the round that gives it: what was answered there, or `None` for no answer.
fn refusals(derived: &Derived) -> Vec<(Round, Option<(u16, String)>)> {
    let good = |round| expected(derived, round, START);
    let ours = &derived.row("agent", START)["public_key"];
    let row = |change: fn(&mut serde_json::Value)| {
        let body = changed("owners", |v| change(&mut v["owners"][1]));
        (Round::Owners, Some((200, body)))
    };
    let mut cases = vec![
        // A message that names another key, and one whose key is cut short.
        (
            Round::Challenge,
            Some((200, good(Round::Challenge).replace(ours, "none"))),
        ),
        (
            Round::Challenge,
            Some((200, good(Round::Challenge).replace(ours, &ours[1..]))),
        ),
        row(|r| r["isActive"] = json!(false)),
        row(|r| r["expiresAt"] = json!("2026-09-21T14:13:20Z")),
        (
            Round::Open,
            Some((200, changed("session", |v| v["ownerUserId"] = json!("x")))),
        ),
    ];
    for (round, name) in [
        (Round::Challenge, "challenge"),
        (Round::Verify, "verify"),
        (Round::Owners, "owners"),
        (Round::Open, "session"),
        (Round::Refresh, "refresh"),
    ] {
        cases.push((round, None));
        for status in [400, 401, 403, 404, 408, 409, 425, 429, 451, 500, 503, 302] {
            cases.push((round, Some((status, answer("refusal")))));
            cases.push((round, Some((status, good(round)))));
        }
        // Not JSON, though it shows all the rest; and an expiry that is past, or is none.
        cases.push((round, Some((200, good(round) + "x"))));
        for expiry in [json!(0), json!("soon"), json!(null)] {
            let body = changed(name, |v| v["expiresAt"] = expiry);
            let body = match round {
                Round::Challenge => body.replace("\\n", " "),
                _ => body,
            };
            cases.push((round, Some((200, body))));
        }
    }
    cases
}

#[test]
fn no_log_line_error_or_printed_value_shows_what_a_sign_in_holds() {
    install();
    let derived = Derived::read();
    let mut requests: Vec<HttpRequest> = Vec::new();
    // What the journal keeps, and the printed requests: 0184 item 5 leaves the owner's id in them.
    let mut kept_texts: Vec<String> = Vec::new();

    // A sign-in whose session is refused elsewhere, then another whose session is refreshed.
    let mut rig = Rig::new();
    log_step(&rig, Step::Ignored);
    let step = rig.open();
    log_step(&rig, step);
    let sign_in = [Round::Challenge, Round::Verify, Round::Owners, Round::Open];
    let mut pass = |rig: &mut Rig, round: Round| {
        let body = expected(&rig.derived, round, rig.started);
        let shown = journaled(rig, &body);
        // Our own key, in the message alone, is the other value 0184 item 5 keeps.
        let ours = rig.derived.row("agent", rig.started)["public_key"].clone();
        assert_eq!(shown.contains(&ours), round == Round::Challenge);
        kept_texts.push(shown.replace(&ours, "ours"));
        let step = rig.answer(200, &body);
        log_step(rig, step);
        let step = rig.fire();
        log_step(rig, step);
    };
    for round in sign_in {
        pass(&mut rig, round);
    }
    let number = {
        let session = rig.cycle.session(fbc_core::WallNs(rig.wall)).unwrap();
        log::info!("session {session:?} {:?}", session.number());
        session.number()
    };
    let step = rig.refuse(number);
    log_step(&rig, step);
    for _ in 0..2 {
        let step = rig.fire();
        log_step(&rig, step);
    }
    assert_eq!(rig.started, START + 5 * SECOND);
    for round in sign_in {
        pass(&mut rig, round);
    }
    let session = rig.cycle.session(fbc_core::WallNs(rig.wall)).unwrap();
    let frame = session.authenticate(&rig.ctx());
    let step = rig.fire();
    log_step(&rig, step);
    pass(&mut rig, Round::Refresh);
    assert_eq!(rig.expires(), Some(REFRESHED));
    requests.append(&mut rig.requests);

    // Each refusal, then what follows it.
    for (round, refusal) in refusals(&derived) {
        let mut rig = match round {
            Round::Refresh => Rig::refreshing(),
            _ => Rig::at(round),
        };
        let step = match &refusal {
            None => rig.no_answer(HttpFailure::Lost),
            Some((status, body)) => rig.answer(*status, body),
        };
        log_step(&rig, step);
        let mut failed = matches!(step, Step::Failed(_));
        if rig.timer.is_some() {
            let step = rig.fire();
            log_step(&rig, step);
            failed |= matches!(step, Step::Failed(_));
        }
        let code = refusal.map(|(status, _)| status);
        assert!(failed || round == Round::Owners, "{round} {code:?}");
        requests.append(&mut rig.requests);
    }

    // Every refusal of a credential or setting, each given with the whole secret in it.
    let (wallet, seed) = (derived.wallet_key(), derived.seed());
    let mut errors: Vec<String> = Vec::new();
    let mut shown = |err: &dyn Display, debug: &dyn Debug| {
        log::error!("{err} / {debug:?}");
        errors.push(format!("{err} {debug:?}"));
    };
    for bad in [&wallet[2..], &format!("{wallet}0"), &format!("0x{wallet}")] {
        let err = WalletKey::from_hex(bad).unwrap_err();
        shown(&err, &err);
    }
    for bad in [&format!("0x{seed}"), &format!("{seed}00")] {
        let err = SessionSeed::from_hex(bad).unwrap_err();
        shown(&err, &err);
    }
    let refused = |creds: Secrets| SignInCycle::new(&config(), creds).map(|_| ()).unwrap_err();
    let with = |key: &'static str, value: String| {
        let mut creds = secrets(&derived);
        drop(creds.take(key));
        creds.insert(key, Secret::new(value));
        creds
    };
    for creds in [
        Secrets::new(),
        with(AGENT_WALLET_KEY, format!("{wallet} ")),
        with(SESSION_SEED, format!("0x{seed}")),
        with(SESSION_SEED, wallet[2..].to_owned()),
    ] {
        let err: ConfigError = refused(creds);
        shown(&err, &err);
    }
    let mut cfg = config();
    cfg.insert(OWNER_ID, &OWNER.to_uppercase());
    let err = SignInCycle::new(&cfg, secrets(&derived)).map(|_| ());
    let err = err.unwrap_err();
    shown(&err, &err);

    // What a careless caller might log: the credentials, every key, signature and address.
    let creds = secrets(&derived);
    log::info!("credentials {creds:?} / {creds}");
    let secret = creds.get(SESSION_SEED).unwrap();
    log::info!("secret {secret:?} / {secret}");
    let mut wallet_key = WalletKey::from_hex(wallet).unwrap();
    let wallet_sig = wallet_key.personal_sign(b"made up").unwrap();
    log::info!(
        "wallet {wallet_key:?} {:?} {wallet_sig:?}",
        wallet_key.address()
    );
    let session_seed = SessionSeed::from_hex(seed).unwrap();
    log::info!("seed {session_seed:?}");
    let mut hidden = Hidden::new(&derived, &requests);
    hidden.secret.hex(&wallet_sig.to_hex());
    for row in derived.rows.iter().filter(|r| r["started_ns"].len() > 2) {
        let key = SessionKey::from_private_half(&array(&row["private_key"]));
        let sig = key.sign(b"made up");
        log::info!("session key {key:?}, signature {sig:?} {:#?}", key);
        hidden.secret.hex(&sig.to_hex());
    }

    let lines = lines_of_this_thread();
    assert!(lines.len() > 300, "the capture saw the lines logged");
    for line in &lines {
        hidden.absent(line, "a log line");
    }
    for text in &errors {
        hidden.absent(text, "an error");
    }

    // The printed requests and frame, and what the journal keeps of them and of the answers.
    assert!(requests.len() > 200);
    for req in &requests {
        kept_texts.push(format!("{req:?}"));
        kept_texts.push(req.url.as_str().to_owned());
        kept_texts.push(kept(&req.body));
        let clear = req.headers.iter().filter(|h| !h.redact);
        kept_texts.extend(clear.map(|h| format!("{}: {}", h.name, h.value)));
    }
    kept_texts.extend([format!("{frame:?}"), kept(&frame)]);
    for text in &kept_texts {
        hidden.no_secret(text, "what the journal keeps");
    }
    // The owner's id stands in the body that opens the session, where 0184 item 5 lets it, and in
    // no other request.
    for req in &requests {
        let opens = req.url.as_str().ends_with("/sessions");
        let shown = hidden.owner.shows(&format!("{req:?}"));
        assert_eq!(shown, opens.then_some("text"));
    }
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

/// Each form the search looks for, printed as a careless caller or a frame dump would, whole or in
/// part and in a longer line. The search is [`Needles::shows`], which every other check here uses.
#[test]
fn the_search_finds_every_form_it_looks_for() {
    install();
    let mut rig = Rig::live();
    assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
    let derived = Derived::read();
    let hidden = Hidden::new(&derived, &rig.requests);

    let mut hexes: Vec<String> = vec![
        derived.seed().to_owned(),
        derived.wallet_key().to_owned(),
        derived.wallet_address().to_owned(),
        field(&rig.requests[1], "signature"),
    ];
    for role in ["agent", "owner"] {
        for started in [START, START + 5 * SECOND] {
            let row = derived.row(role, started);
            for column in ["private_key", "public_key", "get_signature"] {
                hexes.push(row[column].clone());
            }
        }
    }
    for req in &rig.requests {
        let redacted = req.headers.iter().filter(|h| h.redact);
        hexes.extend(redacted.map(|h| h.value.clone()));
    }
    assert_eq!(hexes.len(), 4 + 12 + 6);

    let mut in_hex = 0;
    let mut check = |needles: &Needles, value: &[u8]| {
        // Every part of 8 bytes, the halves, the whole, and the whole inside a longer buffer, at
        // each place base64 may meet it.
        let mut parts: Vec<Vec<u8>> = value.windows(8).map(<[u8]>::to_vec).collect();
        let (first, second) = value.split_at(value.len() / 2);
        parts.extend([first.to_vec(), second.to_vec(), value.to_vec()]);
        parts.extend((1..4).map(|n| [&vec![0xff; n][..], value, &[0xff]].concat()));
        for part in parts {
            for (form, text) in printed(&part) {
                // Words with no hex digit in them, which could stand for one not printed.
                let shown = needles.shows(&format!("look: {text}; just so"));
                assert_eq!(shown, Some(form), "of {} bytes", part.len());
                in_hex += usize::from(form == "an array in hex");
                // Letters right before base64, at each place in a group of four.
                for glued in ["x", "xx", "xxx"].iter().filter(|_| form == "base64") {
                    assert_eq!(needles.shows(&format!("{glued}{text}")), Some(form));
                }
            }
        }
    };
    for text in &hexes {
        let digits = text.trim_start_matches("0x");
        check(&hidden.secret, &unhex(digits));
        for text in [digits, &digits.to_lowercase(), &digits.to_uppercase()] {
            check(&hidden.secret, text.as_bytes());
        }
        // A part that starts in the middle of a byte.
        for at in 0..=digits.len() - 16 {
            let part = format!("{}...", &digits[at..at + 16]);
            assert_eq!(hidden.secret.shows(&part), Some("hex digits"));
        }
    }
    for (needles, text) in [(&hidden.secret, NONCE), (&hidden.owner, OWNER)] {
        check(needles, text.as_bytes());
        for text in [text.to_owned(), text.to_uppercase()] {
            assert_eq!(needles.shows(&format!("<{text}>")), Some("text"));
        }
    }
    let cut = OWNER.replace('-', "");
    assert_eq!(hidden.owner.shows(&cut[8..24]), Some("hex digits"));
    assert!(in_hex > 100, "{in_hex}");

    // What these types do show when they are asked to, through the log as the other test reads it,
    // and a request that redacted nothing.
    let shows = |form: &str| {
        log::warn!("leaked {form}");
        let line = lines_of_this_thread().pop().unwrap();
        hidden.secret.shows(&line).is_some()
    };
    let mut wallet = WalletKey::from_hex(derived.wallet_key()).unwrap();
    assert!(shows(wallet.address().as_str()));
    let challenge: serde_json::Value = serde_json::from_str(&answer("challenge")).unwrap();
    let message = challenge["message"].as_str().unwrap();
    let signature = wallet.personal_sign(message.as_bytes()).unwrap();
    assert!(shows(&signature.to_hex()));
    let row = derived.row("owner", START);
    let key = SessionKey::from_private_half(&array(&row["private_key"]));
    assert!(shows(key.public_hex()));
    let at = START / 1_000_000;
    let texts = [
        request_text(HttpMethod::Get, &row["get_path"], at, b""),
        ws_auth_text(key.public_hex(), at),
    ];
    for text in texts {
        assert!(shows(&key.sign(text.as_bytes()).to_hex()));
    }
    for req in &rig.requests {
        let mut bare = req.clone();
        bare.body = WireSlice::plain(req.body.bytes().to_vec());
        for Header { redact, .. } in &mut bare.headers {
            *redact = false;
        }
        assert!(shows(&format!("{bare:?}")), "{:?}", req.url);
    }
    // And it finds nothing where none of it is.
    assert!(!shows("nothing"));
    let other: Vec<u8> = (0..=u8::MAX).collect();
    for (_, text) in printed(&other) {
        assert!(!shows(&text));
    }
}

/// The order-entry codec itself, and what it asks for and refuses (FBC-rpu3): through its sign-in,
/// the handshake that a session key signs, a resync, an order and a session refused.
#[test]
fn no_printed_form_of_the_order_entry_codec_shows_them_either() {
    install();
    let mut wire = wire::Wire::new();
    let mut requests: Vec<HttpRequest> = Vec::new();
    let mut look = |wire: &mut wire::Wire, what: &str| {
        requests.extend(wire.asked.iter().map(|asked| asked.req.clone()));
        log::info!("{what}: {:?}", wire.exec);
        log::debug!("{:?} {:?}", wire.events(), wire.reconnects);
    };
    look(&mut wire, "built");
    wire.open();
    look(&mut wire, "opened");
    wire.sign_in();
    look(&mut wire, "signed in");
    // The account's own id and address, in a frame it cannot read.
    let mut answered = wire::private("authenticated");
    answered["type"] = json!("Order");
    log::info!("{:?}", wire.try_frame(&answered));
    wire.frame(&wire::private("authenticated"));
    for name in ["orders_snapshot", "positions_snapshot", "account_snapshot"] {
        wire.frame(&wire::private(name));
    }
    wire.resync();
    look(&mut wire, "live");
    wire.answer_lists(wire::flat);
    let place = fbc_core::VenueCommand::Place(orders::order());
    wire.ask(1, &place, 401, "Unauthorized");
    look(&mut wire, "refused");

    let hidden = Hidden::new(&wire.derived, &requests);
    let lines = lines_of_this_thread();
    assert!(lines.len() > 10, "{}", lines.len());
    for line in lines {
        hidden.no_secret(&line, "a log line");
        // The account's other made-up ids share the owner's zeros, so only the id itself is told.
        assert!(!line.contains(OWNER), "a log line shows the owner's id");
    }
}
