//! FBC-z72t: the delegated agent's sign-in, its refreshes and its session, against the canned
//! answers of `fixtures/monaco/auth/`. The four rounds to a live session, each request compared
//! whole and each signature verified; every refusal, with what follows it; the refresh at its
//! exact instant; every opening; and a replay on the answers the journal gives back (0028).

mod sign_in;
mod signing_vectors;

use std::time::Duration;

use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use fbc_core::{
    ConfigError, ConfigScope, EncodeCtx, FieldUnit, HttpFailure, HttpMethod, HttpRequest,
    HttpResponse, HttpTag, Inbound, MonoNs, NonceBlock, RawFrame, Secret, Secrets, TimerTag,
    VenueFactory, WallNs, WireSlice,
};
use fbc_venue_monaco::auth::{
    AGENT_WALLET_KEY, CLIENT_ID, FIELDS, Failure, OWNER_ID, REFRESH_LEAD, Round, SESSION_SEED,
    SIGN_IN_WAIT, SignInCycle, Step, Then, Why, redact_handshake,
};
use fbc_venue_monaco::discover::USER_AGENT;
use fbc_venue_monaco::{KEY_REST_TIMEOUT, KEY_REST_URL, Monaco};
use k256::ecdsa::{RecoveryId, VerifyingKey as WalletPublic};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sha3::Keccak256;
use sign_in::{
    CLIENT, CONFIG, EXPIRES, LEAD, OWNER, REFRESHED, REST, Rig, SECOND, START, TIMEOUT, WAIT,
    answer, body, challenge, changed, config, expected, field, header, secrets,
};
use signing_vectors::{Derived, array, hex, unhex};

const ZERO: Duration = Duration::ZERO;

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn failed(round: Round, why: Why, then: Then) -> Step {
    Step::Failed(Failure { round, why, then })
}

fn status(status: u16) -> Why {
    Why::Status { status, code: None }
}

/// The key `role` has in the sign-in started at `started`, as `oracle.py` derived it.
fn public(derived: &Derived, role: &str, started: i64) -> String {
    derived.row(role, started)["public_key"].clone()
}

/// Whether `signature` is `key`'s over `message`, by ed25519's own rule.
fn verifies(key: &str, message: &str, signature: &str) -> bool {
    let public = VerifyingKey::from_bytes(&array(key)).unwrap();
    public
        .verify(
            message.as_bytes(),
            &Signature::from_bytes(&array(signature)),
        )
        .is_ok()
}

/// The address that made `signature`, `personal_sign`'s, over `message`.
fn signer_of(message: &str, signature: &str) -> String {
    let bytes = unhex(signature.strip_prefix("0x").unwrap());
    assert_eq!(bytes.len(), 65);
    let prefixed = format!("\x19Ethereum Signed Message:\n{}{message}", message.len());
    let id = RecoveryId::from_byte(bytes[64] - 27).unwrap();
    let sig = k256::ecdsa::Signature::from_slice(&bytes[..64]).unwrap();
    let hash = Keccak256::digest(prefixed.as_bytes());
    let key = WalletPublic::recover_from_prehash(&hash, &sig, id).unwrap();
    let point = key.to_encoded_point(false);
    format!(
        "0x{}",
        hex(&Keccak256::digest(&point.as_bytes()[1..])[12..])
    )
}

/// The request's parts but its headers: method, path, body, and the body's redacted values.
fn parts(req: &HttpRequest) -> (HttpMethod, &str, &str, Vec<&str>) {
    let redacted = req.body.redactions();
    let body = body(req);
    let hidden = redacted
        .iter()
        .map(|span| &body[span.start as usize..span.end as usize])
        .collect();
    assert!(req.url.redactions().is_empty(), "no credential in a URL");
    let path = req.url.as_str().strip_prefix(REST).unwrap();
    (req.method, path, body, hidden)
}

/// The request's headers, each with whether it is redacted.
fn headers(req: &HttpRequest) -> Vec<(&str, &str, bool)> {
    let shown = |h: &'_ fbc_core::Header| h.redact;
    req.headers
        .iter()
        .map(|h| (h.name, h.value.as_str(), shown(h)))
        .collect()
}

/// Checks a signed request's headers whole, its signature by `key` at `wall`.
fn check_signed(req: &HttpRequest, key: &str, wall: i64, with_body: bool) {
    let (method, path, body, _) = parts(req);
    let at = (wall / 1_000_000).to_string();
    let signature = header(req, "X-Monaco-Signature");
    let mut expected = vec![("User-Agent", USER_AGENT, false)];
    if with_body {
        expected.push(("Content-Type", "application/json", false));
    }
    expected.extend([
        ("X-Monaco-PublicKey", key, true),
        ("X-Monaco-Timestamp", at.as_str(), false),
        ("X-Monaco-Signature", signature, true),
    ]);
    assert_eq!(headers(req), expected);
    assert_eq!(body.is_empty(), !with_body);
    let method = match method {
        HttpMethod::Get => "GET",
        HttpMethod::Post => "POST",
        HttpMethod::Put => "PUT",
        HttpMethod::Delete => "DELETE",
    };
    let hash = hex(&Sha256::digest(body.as_bytes()));
    let text = format!("{method}\n{path}\n{at}\n{hash}");
    assert!(verifies(key, &text, signature), "{path}");
}

/// The four rounds, every request whole, to a session that acts for the owner.
#[test]
fn four_rounds_give_a_session_that_acts_for_the_owner() {
    let mut rig = Rig::new();
    let derived = Derived::read();
    let (agent, owner) = (
        public(&derived, "agent", START),
        public(&derived, "owner", START),
    );
    let address = derived.wallet_address();
    let unsigned = [
        ("User-Agent", USER_AGENT, false),
        ("Content-Type", "application/json", false),
    ];

    assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    assert!(rig.expires().is_none());
    let req = &rig.requests[0];
    assert_eq!(
        parts(req),
        (
            HttpMethod::Post,
            "/api/v1/auth/challenge",
            format!(
                r#"{{"address":"{address}","clientId":"{CLIENT}","sessionPublicKey":"{agent}"}}"#
            )
            .as_str(),
            vec![address, &agent],
        )
    );
    assert_eq!(headers(req), unsigned);
    assert_eq!(rig.cycle.wallet_signatures(), 0);

    // Each answer takes a while: the next request is signed when it is built.
    rig.advance(Duration::from_millis(40));
    assert_eq!(rig.pass(Round::Challenge), Step::Asked(Round::Verify));
    assert_eq!(rig.cycle.wallet_signatures(), 1);
    let req = &rig.requests[1];
    let signature = field(req, "signature");
    assert_eq!(
        parts(req),
        (
            HttpMethod::Post,
            "/api/v1/auth/verify",
            [
                format!(r#"{{"address":"{address}","signature":"{signature}","#),
                format!(r#""nonce":"made-up-nonce-0001","clientId":"{CLIENT}","#),
                format!(r#""sessionPublicKey":"{agent}"}}"#),
            ]
            .concat()
            .as_str(),
            vec![address, &signature, "made-up-nonce-0001", &agent],
        )
    );
    assert_eq!(headers(req), unsigned);
    // The wallet signed the message exactly as it came.
    let sent: Value = serde_json::from_str(&answer("challenge")).unwrap();
    let message = sent["message"].as_str().unwrap();
    assert!(message.contains(&agent) && message.contains('\n') && message.contains('—'));
    assert_eq!(signer_of(message, &signature), address.to_ascii_lowercase());

    rig.advance(Duration::from_millis(40));
    assert_eq!(rig.pass(Round::Verify), Step::Asked(Round::Owners));
    let req = &rig.requests[2];
    assert_eq!(
        parts(req),
        (
            HttpMethod::Get,
            "/api/v1/delegated-agents/owners",
            "",
            vec![]
        )
    );
    check_signed(req, &agent, START + 80_000_000, false);

    rig.advance(Duration::from_millis(40));
    assert_eq!(rig.pass(Round::Owners), Step::Asked(Round::Open));
    let req = &rig.requests[3];
    assert_eq!(
        parts(req),
        (
            HttpMethod::Post,
            "/api/v1/delegated-agents/sessions",
            format!(r#"{{"ownerUserId":"{OWNER}","sessionPublicKey":"{owner}"}}"#).as_str(),
            vec![owner.as_str()],
        )
    );
    check_signed(req, &agent, START + 120_000_000, true);
    assert!(rig.expires().is_none());

    rig.advance(Duration::from_millis(40));
    let due = Duration::from_nanos((EXPIRES.0 - START) as u64 - 160_000_000) - LEAD;
    assert_eq!(rig.pass(Round::Open), Step::SignedIn(due));
    assert_eq!(rig.expires(), Some(EXPIRES));
    assert_eq!(rig.cycle.wallet_signatures(), 1);
    assert_eq!(rig.requests.len(), 4);

    // What the session signs, it signs as the owner.
    let session = rig.cycle.session(WallNs(rig.wall)).unwrap();
    let req = session.request(
        &rig.ctx(),
        HttpMethod::Get,
        "/api/v1/accounts/balances?pageSize=20",
        WireSlice::plain(Vec::new()),
    );
    check_signed(&req, &owner, rig.wall, false);
}

/// The refusal that follows `body` as the answer to `round`, in a sign-in: no request after it,
/// and the wallet signed only if the challenge had passed.
fn refused(round: Round, body: &str, why: Why, then: Then) {
    let mut rig = Rig::at(round);
    let asked = rig.requests.len();
    let mut step = rig.answer(200, body);
    if step == Step::Answered(round) {
        step = rig.fire();
    }
    assert_eq!(step, failed(round, why, then), "{body}");
    assert_eq!(rig.requests.len(), asked, "no later round: {body}");
    assert!(rig.expires().is_none());
    let signed = u64::from(round != Round::Challenge);
    assert_eq!(rig.cycle.wallet_signatures(), signed, "{body}");
    match then {
        // Nothing until the next opening, which starts over, the wait after the last start.
        Then::Stopped => {
            assert!(rig.timer.is_none());
            rig.advance(secs(1));
            assert_eq!(rig.open(), Step::SignInDue(secs(4)));
        }
        then => assert_eq!(then, Then::SignIn(WAIT)),
    }
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    assert_eq!(rig.started, START + 5 * SECOND);
}

/// `challenge.json` with `text` in its message where our key stands.
fn naming(derived: &Derived, text: &str) -> String {
    answer("challenge").replace(&public(derived, "agent", START), text)
}

/// What our key must not stand beside in the message as it is written: more of a hex run, or an
/// escape that could spell more of one.
fn hex_beside(ours: &str) -> Vec<String> {
    let mut texts = Vec::new();
    for more in ["f", "F", "0", "9", "a", "ffff"] {
        texts.extend([
            format!("{more}{ours}"),
            format!("{ours}{more}"),
            format!("{more}{ours}{more}"),
        ]);
    }
    texts.extend([
        format!("{ours}{ours}"),
        format!(r"\u0061{ours}"),
        format!(r"{ours}\u0061"),
        format!(r"{ours}\u00e9"),
        // Written, each ends in a hex digit: a form feed, and an é.
        format!(r"\f{ours}"),
        format!(r"\u00e9{ours}"),
    ]);
    texts
}

#[test]
fn a_message_that_does_not_name_our_session_key_is_never_signed() {
    let derived = Derived::read();
    let ours = public(&derived, "agent", START);
    let cut = &ours[1..];
    let mut texts = vec![
        // Another sign-in's key, the key for the owner, no key, and one cut short.
        public(&derived, "agent", START + 1),
        public(&derived, "owner", START),
        "none".to_owned(),
        cut.to_owned(),
        ours.to_uppercase(),
        // The key's digits as written, but the first ones belong to an escape: this key starts
        // with an f, which a backslash makes a form feed.
        format!(r"\u00{ours}"),
        format!(r"\u{ours}"),
        format!(r"\{ours}"),
        // The key spelled with an escape is not looked for: refused, and not signed.
        format!(r"\u00{:02x}{cut}", ours.as_bytes()[0]),
    ];
    texts.extend(hex_beside(&ours));
    for text in texts {
        let body = naming(&derived, &text);
        refused(Round::Challenge, &body, Why::NotOurKey, Then::Stopped);
    }
}

/// The messages that name our key: one place is enough, whatever else the message holds.
fn named(ours: &str) -> Vec<String> {
    let mut texts: Vec<String> = [r"\n", r"\\", "é", "—", "g", " ", "'", r#"\""#]
        .iter()
        .map(|beside| format!("{beside}{ours}{beside}"))
        .collect();
    texts.extend([
        // Beside one that does not count, and another key.
        format!("{ours}{ours} {ours}"),
        format!("{ours} f{ours}"),
        format!("{} {ours}", "ab".repeat(32)),
    ]);
    texts
}

#[test]
fn a_message_that_names_our_key_is_signed_wherever_the_key_stands() {
    let derived = Derived::read();
    let ours = public(&derived, "agent", START);
    let mut bodies: Vec<String> = named(&ours)
        .iter()
        .map(|text| naming(&derived, text))
        .collect();
    // The whole message, its very start and its very end.
    for message in [ours.clone(), format!("{ours} x"), format!("x {ours}")] {
        bodies.push(changed("challenge", |v| v["message"] = json!(message)));
    }
    for body in bodies {
        let mut rig = Rig::at(Round::Challenge);
        let step = rig.answered(Round::Challenge, &body);
        assert_eq!(step, Step::Asked(Round::Verify), "{body}");
        assert_eq!(rig.cycle.wallet_signatures(), 1);
    }
}

/// The wallet signs the text the answer's JSON string spells, its ends included.
#[test]
fn the_wallet_signs_the_message_exactly_as_it_came() {
    let derived = Derived::read();
    let ours = public(&derived, "agent", START);
    for message in [
        format!(" \n made up: {ours}\n"),
        format!("\t\"{ours}\" \\ é — \u{1f511} \n\n"),
    ] {
        let mut rig = Rig::at(Round::Challenge);
        let body = changed("challenge", |v| v["message"] = json!(message));
        let step = rig.answered(Round::Challenge, &body);
        assert_eq!(step, Step::Asked(Round::Verify));
        let signature = field(&rig.requests[1], "signature");
        let signer = derived.wallet_address().to_ascii_lowercase();
        assert_eq!(signer_of(&message, &signature), signer);
    }
}

/// `challenge.json` with a message that is `len` bytes long as it is written, our key at its end.
fn long_message(derived: &Derived, len: usize) -> String {
    let ours = public(derived, "agent", START);
    let message = format!("{} {ours}", "x".repeat(len - 1 - ours.len()));
    changed("challenge", |v| v["message"] = json!(message))
}

#[test]
fn a_message_past_4096_bytes_is_never_signed() {
    let derived = Derived::read();
    let mut rig = Rig::at(Round::Challenge);
    let step = rig.answered(Round::Challenge, &long_message(&derived, 4096));
    assert_eq!(step, Step::Asked(Round::Verify));
    for len in [4097, 1 << 20] {
        let body = long_message(&derived, len);
        let why = Why::Malformed("message");
        refused(Round::Challenge, &body, why, Then::Stopped);
    }
}

#[test]
fn an_expired_challenge_is_never_signed() {
    let at = |seconds: i64| changed("challenge", |v| v["expiresAt"] = json!(seconds));
    for seconds in [0, 1_789_999_999, START / SECOND] {
        refused(
            Round::Challenge,
            &at(seconds),
            Why::ChallengeExpired,
            Then::SignIn(WAIT),
        );
    }
    // It is judged when the wallet would sign: the last nanosecond is in time, the next is not.
    for (late, step) in [
        (-1, Step::Asked(Round::Verify)),
        (
            0,
            failed(Round::Challenge, Why::ChallengeExpired, Then::SignIn(WAIT)),
        ),
    ] {
        let mut rig = Rig::at(Round::Challenge);
        let body = expected(&rig.derived, Round::Challenge, START);
        let answered = Step::Answered(Round::Challenge);
        assert_eq!(rig.answer(200, &body), answered);
        rig.wall = 1_790_000_300 * SECOND + late;
        assert_eq!(rig.fire(), step);
        assert_eq!(rig.cycle.wallet_signatures(), u64::from(late < 0));
    }
}

/// Ids that are almost our owner's: each character changed, the id cut short at each length, from
/// either end, and more added to either end.
fn almost_owner() -> Vec<String> {
    let mut ids: Vec<String> = vec![format!("{OWNER}0"), format!("0{OWNER}"), OWNER.repeat(2)];
    for at in 0..OWNER.len() {
        let (before, after) = (&OWNER[..at], &OWNER[at + 1..]);
        let other = if OWNER.as_bytes()[at] == b'7' {
            '8'
        } else {
            '7'
        };
        ids.push(format!("{before}{other}{after}"));
        ids.extend([OWNER[..at].to_owned(), OWNER[at + 1..].to_owned()]);
    }
    ids
}

#[test]
fn no_active_delegation_from_our_owner_stops_the_sign_in() {
    let row = |change: fn(&mut Value)| changed("owners", |v| change(&mut v["owners"][1]));
    for body in [
        // No rows, whatever stands for them.
        json!({"owners": []}).to_string(),
        json!({"owners": null}).to_string(),
        json!({}).to_string(),
        json!({"owners": {"isActive": true, "ownerUserId": OWNER}}).to_string(),
        json!({"owners": {"a": {"isActive": true, "ownerUserId": OWNER}}}).to_string(),
        json!({"owners": [OWNER, [], {}]}).to_string(),
        // Ours, but somewhere else.
        json!({"others": [{"isActive": true, "ownerUserId": OWNER}]}).to_string(),
        json!({"x": {"owners": [{"isActive": true, "ownerUserId": OWNER}]}}).to_string(),
        // Another owner's only.
        changed("owners", |v| {
            v["owners"].as_array_mut().unwrap().truncate(1)
        }),
        row(|r| r["ownerUserId"] = json!("0e0e0000-0000-4000-8000-000000000003")),
        row(|r| r["ownerUserId"] = json!(null)),
        // Ours, inactive or over.
        row(|r| r["isActive"] = json!(false)),
        row(|r| r["expiresAt"] = json!("2026-09-21T14:13:20Z")),
        row(|r| r["expiresAt"] = json!("2026-09-21T16:13:20+02:00")),
        row(|r| r["expiresAt"] = json!("1969-12-31T23:59:59Z")),
        // Over, before anything nanoseconds in 64 bits can say.
        row(|r| r["expiresAt"] = json!("1677-09-21T00:12:43Z")),
        row(|r| r["expiresAt"] = json!("1600-01-01T00:00:00Z")),
        row(|r| r["expiresAt"] = json!("0001-01-01T00:00:00Z")),
    ] {
        refused(Round::Owners, &body, Why::NoDelegation, Then::Stopped);
    }
    for id in almost_owner() {
        let body = changed("owners", |v| v["owners"][1]["ownerUserId"] = json!(id));
        refused(Round::Owners, &body, Why::NoDelegation, Then::Stopped);
    }
}

#[test]
fn an_active_delegation_is_found_however_it_is_written() {
    let row = |change: fn(&mut Value)| changed("owners", |v| change(&mut v["owners"][1]));
    let mut twice: Value = serde_json::from_str(&answer("owners")).unwrap();
    // A row of ours that is over beside one that is not, in either order.
    let mut over = twice["owners"][1].clone();
    over["expiresAt"] = json!("2026-09-21T14:13:20Z");
    twice["owners"].as_array_mut().unwrap().push(over.clone());
    let after = twice.to_string();
    twice["owners"].as_array_mut().unwrap().pop();
    twice["owners"].as_array_mut().unwrap().insert(0, over);
    for body in [
        after,
        twice.to_string(),
        row(|r| r["ownerUserId"] = json!("0E0E0000-0000-4000-8000-000000000001")),
        row(|r| r["expiresAt"] = json!(null)),
        row(|r| drop(r.as_object_mut().unwrap().remove("expiresAt"))),
        row(|r| r["expiresAt"] = json!("2026-09-21T16:13:21+02:00")),
        // Past what nanoseconds in 64 bits can say.
        row(|r| r["expiresAt"] = json!("2262-04-11T23:47:17Z")),
        row(|r| r["expiresAt"] = json!("9999-12-31T23:59:59Z")),
    ] {
        let mut rig = Rig::at(Round::Owners);
        assert_eq!(
            rig.answered(Round::Owners, &body),
            Step::Asked(Round::Open),
            "{body}"
        );
    }
}

#[test]
fn a_session_for_another_owner_is_refused() {
    let other = |id: &str| changed("session", |v| v["ownerUserId"] = json!(id));
    // An empty id is no id: the answer is malformed, as another test says.
    let mut ids = almost_owner();
    ids.retain(|id| !id.is_empty());
    ids.push("x".to_owned());
    for id in ids {
        refused(Round::Open, &other(&id), Why::NotOurOwner, Then::Stopped);
    }
    // Ours in capitals is ours.
    let mut rig = Rig::at(Round::Open);
    let body = other(&OWNER.to_uppercase());
    assert!(matches!(
        rig.answered(Round::Open, &body),
        Step::SignedIn(_)
    ));
}

/// Each field a round needs, missing and malformed, and the bodies that are not its JSON.
#[test]
fn an_answer_missing_a_field_or_malformed_stops_the_sign_in() {
    let long = "1".repeat(65);
    let mut cases: Vec<(Round, &str, String)> = Vec::new();
    let fields: [(Round, &str, &[&'static str]); 4] = [
        (
            Round::Challenge,
            "challenge",
            &["nonce", "message", "expiresAt"],
        ),
        (Round::Verify, "verify", &["expiresAt"]),
        (Round::Owners, "owners", &[]),
        (Round::Open, "session", &["expiresAt", "ownerUserId"]),
    ];
    for (round, name, needed) in fields {
        for field in needed {
            cases.push((
                round,
                field,
                changed(name, |v| drop(v.as_object_mut().unwrap().remove(*field))),
            ));
            for bad in [json!(null), json!(true), json!({}), json!([1]), json!("")] {
                cases.push((round, field, changed(name, |v| v[field] = bad)));
            }
            // Stated twice, in either order.
            let body = answer(name);
            let one = format!("{{\"{field}\": 1790086400,");
            cases.push((round, field, body.replacen('{', &one, 1)));
            let last = body.trim_end().strip_suffix('}').unwrap();
            cases.push((round, field, format!("{last}, \"{field}\": \"x\"}}")));
        }
        for body in [
            String::new(),
            "Authentication failed: made up".to_owned(),
            "null".to_owned(),
            "17".to_owned(),
            format!("[{}]", answer(name)),
            format!("{}x", answer(name)),
            answer(name).replacen('"', "", 1),
            format!("{{\"a\": {long}, {}", &answer(name)[1..]),
        ] {
            cases.push((round, "body", body));
        }
    }
    // An expiry that is no whole number of seconds nanoseconds can hold: milliseconds among them.
    for (round, name) in [
        (Round::Challenge, "challenge"),
        (Round::Verify, "verify"),
        (Round::Open, "session"),
    ] {
        for bad in [
            json!(-1),
            json!(1.5),
            json!("+1790086400"),
            json!(" 1790086400"),
            json!("2026-09-21T14:13:20Z"),
            json!(1_790_086_400_000_i64),
            json!("99999999999999999999"),
        ] {
            let body = changed(name, |v| v["expiresAt"] = bad);
            cases.push((round, "expiresAt", body));
        }
    }
    // Our owner's row.
    let row = |change: &dyn Fn(&mut Value)| changed("owners", |v| change(&mut v["owners"][1]));
    let gone = |field: &str| row(&|r| drop(r.as_object_mut().unwrap().remove(field)));
    cases.push((Round::Owners, "isActive", gone("isActive")));
    for bad in [json!(null), json!("yes"), json!(1)] {
        let body = row(&|r| r["isActive"] = bad.clone());
        cases.push((Round::Owners, "isActive", body));
    }
    for bad in [json!(1_791_209_600), json!("soon"), json!(""), json!({})] {
        let body = row(&|r| r["expiresAt"] = bad.clone());
        cases.push((Round::Owners, "expiresAt", body));
    }
    let twice = answer("owners").replace(
        "\"isActive\": true,",
        "\"isActive\": true, \"isActive\": true,",
    );
    cases.push((Round::Owners, "isActive", twice));
    for (round, part, body) in cases {
        let part = match part {
            "nonce" => "nonce",
            "message" => "message",
            "expiresAt" => "expiresAt",
            "ownerUserId" => "ownerUserId",
            "isActive" => "isActive",
            _ => "body",
        };
        refused(round, &body, Why::Malformed(part), Then::Stopped);
    }
}

/// A byte no UTF-8 text has, inside a value: no round reads the answer, nor a refusal its code.
#[test]
fn an_answer_that_is_not_utf_8_is_not_read() {
    for round in [Round::Challenge, Round::Verify, Round::Owners, Round::Open] {
        let rig = Rig::at(round);
        let mut body = expected(&rig.derived, round, START).into_bytes();
        let value = body.windows(3).position(|w| w == b": \"").unwrap() + 3;
        body.insert(value, 0xff);
        for replayed in [false, true] {
            let mut rig = Rig::at(round);
            rig.replayed = replayed;
            let why = Why::Malformed("body");
            assert_eq!(rig.answer(200, &body), failed(round, why, Then::Stopped));
        }
    }
    let body = b"{\"code\": \"INVITE_CODE_REQUIRED\", \"message\": \"\xff\"}";
    let step = Rig::at(Round::Verify).answer(403, body);
    assert_eq!(step, failed(Round::Verify, status(403), Then::Stopped));
}

#[test]
fn an_expiry_is_read_as_a_number_or_as_a_string_in_every_answer() {
    for (round, name) in [
        (Round::Challenge, "challenge"),
        (Round::Verify, "verify"),
        (Round::Open, "session"),
        (Round::Refresh, "refresh"),
    ] {
        for expiry in [json!(1_790_086_401), json!("1790086401")] {
            let mut rig = match round {
                Round::Refresh => Rig::refreshing(),
                _ => Rig::at(round),
            };
            let body = changed(name, |v| v["expiresAt"] = expiry);
            assert!(!matches!(rig.answered(round, &body), Step::Failed(_)));
            if matches!(round, Round::Open | Round::Refresh) {
                assert_eq!(rig.expires(), Some(WallNs(1_790_086_401 * SECOND)));
            }
        }
    }
}

#[test]
fn a_session_already_past_its_expiry_is_refused() {
    for (round, name) in [(Round::Verify, "verify"), (Round::Open, "session")] {
        for seconds in [0, START / SECOND] {
            let body = changed(name, |v| v["expiresAt"] = json!(seconds));
            refused(round, &body, Why::SessionExpired, Then::SignIn(WAIT));
        }
        // A second later than the sign-in's is not past yet.
        let mut rig = Rig::at(round);
        let body = changed(name, |v| v["expiresAt"] = json!(START / SECOND + 1));
        assert!(!matches!(rig.answered(round, &body), Step::Failed(_)));
    }
}

/// An answer's expiry is judged when it is acted on: its last nanosecond is in time, the next is
/// not.
#[test]
fn an_expiry_is_judged_at_its_exact_instant() {
    let retry = Then::SignIn(WAIT);
    for (round, ends, next, late) in [
        (
            Round::Verify,
            1_790_086_400,
            Step::Asked(Round::Owners),
            failed(Round::Verify, Why::SessionExpired, retry),
        ),
        (
            Round::Owners,
            1_791_209_600,
            Step::Asked(Round::Open),
            failed(Round::Owners, Why::NoDelegation, Then::Stopped),
        ),
        (
            Round::Open,
            1_790_083_600,
            Step::SignedIn(Duration::from_nanos(1)),
            failed(Round::Open, Why::SessionExpired, retry),
        ),
    ] {
        for (wall, step) in [(ends * SECOND - 1, next), (ends * SECOND, late)] {
            let mut rig = Rig::at(round);
            let body = expected(&rig.derived, round, START);
            assert_eq!(rig.answer(200, &body), Step::Answered(round));
            rig.wall = wall;
            assert_eq!(rig.fire(), step);
        }
    }
}

/// What each status does in each round: a whole new sign-in after the wait, or a stop.
#[test]
fn a_refusal_is_tried_again_after_the_wait_or_stops_by_its_status() {
    use Round::{Challenge, Open, Owners, Verify};
    for round in [Challenge, Verify, Owners, Open] {
        for (code, again) in [
            (400, round == Verify),
            (401, round == Owners || round == Open),
            (403, false),
            (404, round == Verify),
            (405, false),
            (408, true),
            (409, true),
            (425, true),
            (426, false),
            (429, true),
            (451, false),
            (500, true),
            (502, true),
            (503, true),
            (599, true),
            (600, false),
            // Not a refusal, but not the answer documented either.
            (201, false),
            (204, false),
            (302, false),
            (418, false),
        ] {
            let mut rig = Rig::at(round);
            let asked = rig.requests.len();
            rig.advance(secs(2));
            // The body a refused round carries is never read for what the round gives.
            let body = expected(&rig.derived, round, START);
            let then = if again {
                Then::SignIn(WAIT)
            } else {
                Then::Stopped
            };
            let step = rig.answer(code, &body);
            assert_eq!(step, failed(round, status(code), then));
            assert_eq!(rig.requests.len(), asked);
            if again {
                assert_eq!(rig.timer.unwrap().1, WAIT);
                assert_eq!(rig.fire(), Step::Asked(Challenge));
                assert_eq!(rig.started, START + 7 * SECOND);
            } else {
                assert!(rig.timer.is_none() && rig.sent.is_none());
            }
        }
    }
}

#[test]
fn a_round_that_got_no_answer_is_tried_again_as_a_new_sign_in() {
    for round in [Round::Challenge, Round::Verify, Round::Owners, Round::Open] {
        for failure in [
            HttpFailure::NotSent,
            HttpFailure::Stale,
            HttpFailure::TimedOut,
            HttpFailure::Lost,
        ] {
            let mut rig = Rig::at(round);
            let why = Why::NoAnswer(failure);
            let step = rig.no_answer(failure);
            assert_eq!(step, failed(round, why, Then::SignIn(WAIT)));
            assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
        }
    }
}

/// The documented code a refusal carries, and the class when it has none; nothing else of it.
#[test]
fn a_refusal_names_only_a_documented_code() {
    let refusal = |change: &dyn Fn(&mut Value)| changed("refusal", change);
    let no_code = |class: &str| {
        refusal(&|v| {
            v.as_object_mut().unwrap().remove("code");
            v["error"] = json!(class);
        })
    };
    let mut cases = vec![
        (answer("refusal"), Some("INVITE_CODE_REQUIRED")),
        (no_code("FORBIDDEN"), None),
        (refusal(&|v| v["code"] = json!("MADE_UP")), None),
        (refusal(&|v| v["code"] = json!(null)), None),
        (String::from("INVITE_CODE_REQUIRED"), None),
        (String::new(), None),
        (
            json!({"details": {"code": "INVITE_CODE_REQUIRED"}}).to_string(),
            None,
        ),
        (
            String::from(r#"{"code":"INVITE_CODE_REQUIRED","code":"INVITE_CODE_INVALID"}"#),
            None,
        ),
    ];
    for code in [
        "ACCOUNT_DEACTIVATED",
        "ADDRESS_RESTRICTED",
        "ACCOUNT_RESTRICTED",
        "INVITE_CODE_INVALID",
    ] {
        cases.push((refusal(&|v| v["code"] = json!(code)), Some(code)));
    }
    for class in [
        "REGION_RESTRICTED",
        "OPERATIONS_BLOCKED",
        "RATE_LIMIT_EXCEEDED",
    ] {
        cases.push((no_code(class), Some(class)));
    }
    // With a known code and a known class it is the code, in either order; with an unknown code,
    // the class.
    for (body, code) in [
        (
            r#"{"error":"REGION_RESTRICTED","code":"ACCOUNT_RESTRICTED"}"#,
            "ACCOUNT_RESTRICTED",
        ),
        (
            r#"{"code":"ACCOUNT_RESTRICTED","error":"REGION_RESTRICTED"}"#,
            "ACCOUNT_RESTRICTED",
        ),
        (
            r#"{"error":"REGION_RESTRICTED","code":"MADE_UP"}"#,
            "REGION_RESTRICTED",
        ),
    ] {
        cases.push((body.to_owned(), Some(code)));
    }
    for (body, code) in cases {
        let mut rig = Rig::at(Round::Verify);
        let why = Why::Status { status: 403, code };
        let step = failed(Round::Verify, why, Then::Stopped);
        assert_eq!(rig.answer(403, &body), step, "{body}");
    }
}

/// Every sign-in has two keys no other had.
#[test]
fn every_sign_in_has_new_keys() {
    let mut rig = Rig::at(Round::Open);
    let _ = rig.no_answer(HttpFailure::TimedOut);
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    rig.reach(Round::Open);
    let _ = rig.answer(503, "");
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    rig.reach(Round::Open);
    let derived = Derived::read();
    let mut keys = Vec::new();
    for (sign_in, started) in [START, START + 5 * SECOND, START + 10 * SECOND]
        .into_iter()
        .enumerate()
    {
        let sent = &rig.requests[4 * sign_in..][..4];
        let (agent, owner) = (
            public(&derived, "agent", started),
            public(&derived, "owner", started),
        );
        assert_eq!(field(&sent[0], "sessionPublicKey"), agent);
        assert_eq!(field(&sent[1], "sessionPublicKey"), agent);
        assert_eq!(header(&sent[2], "X-Monaco-PublicKey"), agent);
        assert_eq!(header(&sent[3], "X-Monaco-PublicKey"), agent);
        assert_eq!(field(&sent[3], "sessionPublicKey"), owner);
        keys.extend([agent, owner]);
    }
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 6);
    assert!(matches!(rig.pass(Round::Open), Step::SignedIn(_)));
}

/// Two epochs opened at one wall instant: the second sign-in would have the first one's keys.
#[test]
fn a_sign_in_never_starts_twice_at_one_instant() {
    let mut rig = Rig::at(Round::Challenge);
    assert_eq!(rig.open(), Step::SignInDue(WAIT));
    assert_eq!(rig.requests.len(), 1);
    // Not even with the wait over, while the wall clock reads the same.
    let (tag, after) = rig.timer.unwrap();
    rig.mono += u64::try_from(after.as_nanos()).unwrap();
    assert_eq!(rig.fire_tag(tag), Step::SignInDue(WAIT));
    rig.wall += 1;
    assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    let second = field(&rig.requests[1], "sessionPublicKey");
    assert_eq!(second, public(&rig.derived, "agent", START + 1));
    assert_ne!(second, field(&rig.requests[0], "sessionPublicKey"));
}

/// The wait is the mono clock's: a wall clock stepped back neither holds a sign-in off nor brings
/// one on. Its keys are its own instant's, and only an instant used last is passed over.
#[test]
fn a_sign_in_starts_after_the_wall_clock_stepped_back() {
    let last = Duration::from_nanos(1);
    for (back_to, early, step) in [
        (0, last, Step::Asked(Round::Challenge)),
        (START - 1, last, Step::Asked(Round::Challenge)),
        (START, WAIT, Step::SignInDue(WAIT)),
    ] {
        let mut rig = Rig::at(Round::Challenge);
        let _ = rig.answer(503, "");
        rig.advance(WAIT - last);
        rig.wall = back_to;
        assert_eq!(
            rig.open(),
            Step::SignInDue(early),
            "to {back_to}, too early"
        );
        rig.mono += 1;
        assert_eq!(rig.open(), step, "to {back_to}");
    }
    let mut rig = Rig::at(Round::Challenge);
    rig.advance(WAIT);
    rig.wall = 0;
    assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    let key = field(&rig.requests[1], "sessionPublicKey");
    assert_eq!(key, public(&rig.derived, "agent", 0));
}

/// An epoch that opens over and over starts a sign-in no sooner than the wait after the last one.
#[test]
fn an_opening_is_paced_like_any_other_sign_in() {
    // The first opening of a cycle starts at once, whatever the clocks read.
    for mono in [0, 1, u64::MAX] {
        let mut rig = Rig::new();
        rig.mono = mono;
        assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    }
    let mut rig = Rig::new();
    for millis in 0..15_000 {
        let step = rig.open();
        let started = millis % 5_000 == 0;
        let due = Step::SignInDue(Duration::from_millis(5_000 - millis % 5_000));
        let expected = if started {
            Step::Asked(Round::Challenge)
        } else {
            due
        };
        assert_eq!(step, expected, "{millis} ms");
        rig.advance(Duration::from_millis(1));
    }
    assert_eq!(rig.requests.len(), 3);
    // Left alone, its timer starts the next.
    assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    assert_eq!(rig.open(), Step::SignInDue(WAIT));
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
}

#[test]
fn a_session_is_refreshed_the_lead_before_its_expiry_however_long_the_answers_took() {
    for slow in [ZERO, secs(4)] {
        let mut rig = Rig::at(Round::Open);
        rig.advance(slow);
        let _ = rig.pass(Round::Open);
        assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
        assert_eq!(rig.wall, EXPIRES.0 - LEAD.as_nanos() as i64);
        let req = rig.sent.clone().unwrap().req;
        assert_eq!(
            parts(&req),
            (HttpMethod::Post, "/api/v1/auth/refresh", "", vec![])
        );
        // Signed by the session it extends.
        let owner = public(&rig.derived, "owner", START);
        check_signed(&req, &owner, rig.wall, false);

        // The session serves while it is being refreshed, and keeps its number and key.
        let number = rig.number();
        assert_eq!(rig.expires(), Some(EXPIRES));
        rig.advance(slow);
        let due = Duration::from_nanos((REFRESHED.0 - rig.wall) as u64) - LEAD;
        assert_eq!(rig.pass(Round::Refresh), Step::Refreshed(due));
        assert_eq!(rig.expires(), Some(REFRESHED));
        let session = rig.cycle.session(WallNs(rig.wall)).unwrap();
        assert_eq!(session.number(), number);
        assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
        assert_eq!(rig.wall, REFRESHED.0 - LEAD.as_nanos() as i64);
        check_signed(&rig.sent.clone().unwrap().req, &owner, rig.wall, false);
    }
}

/// An expiry that stands still or moves earlier is refreshed no sooner than the wait after the
/// last try, and one past the lead at that wait alone.
#[test]
fn an_expiry_that_does_not_advance_makes_no_storm() {
    for (expiry, name) in [(EXPIRES.0, "still"), (EXPIRES.0 - 60 * SECOND, "earlier")] {
        let mut rig = Rig::refreshing();
        for _ in 0..3 {
            let asked = rig.wall;
            let body = changed("refresh", |v| v["expiresAt"] = json!(expiry / SECOND));
            rig.advance(secs(2));
            // Two seconds of the wait are over.
            assert_eq!(
                rig.answered(Round::Refresh, &body),
                Step::Refreshed(secs(3)),
                "{name}"
            );
            assert_eq!(rig.expires(), Some(WallNs(expiry)));
            assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
            assert_eq!(rig.wall, asked + 5 * SECOND);
        }
        // An answer that took longer than the wait leaves none of it.
        rig.advance(secs(6));
        let body = changed("refresh", |v| v["expiresAt"] = json!(expiry / SECOND));
        assert_eq!(rig.answered(Round::Refresh, &body), Step::Refreshed(ZERO));
    }
    // Earlier than before, but well ahead: the lead before the new one.
    let mut rig = Rig::at(Round::Open);
    let _ = rig.pass(Round::Open);
    rig.advance(secs(60));
    assert!(matches!(rig.open(), Step::Kept(_)));
    let _ = rig.fire();
    let nearer = rig.wall + 1_000 * SECOND;
    let body = changed("refresh", |v| v["expiresAt"] = json!(nearer / SECOND));
    let left = Duration::from_nanos(((nearer / SECOND) * SECOND - rig.wall) as u64);
    assert_eq!(
        rig.answered(Round::Refresh, &body),
        Step::Refreshed(left - LEAD)
    );
}

#[test]
fn a_refresh_that_fails_leaves_the_session_and_is_tried_again_after_the_wait() {
    let malformed = [String::from("{}"), String::new(), answer("challenge") + "x"];
    type Fail = Box<dyn Fn(&mut Rig) -> Step>;
    let mut cases: Vec<(Why, Fail)> = Vec::new();
    for failure in [HttpFailure::TimedOut, HttpFailure::Lost] {
        let no_answer = move |rig: &mut Rig| rig.no_answer(failure);
        cases.push((Why::NoAnswer(failure), Box::new(no_answer)));
    }
    for code in [400, 408, 409, 418, 425, 429, 451, 500, 503] {
        let refused = move |rig: &mut Rig| rig.answer(code, "");
        cases.push((status(code), Box::new(refused)));
    }
    for body in malformed {
        let part = if body == "{}" { "expiresAt" } else { "body" };
        let read = move |rig: &mut Rig| rig.answer(200, &body);
        cases.push((Why::Malformed(part), Box::new(read)));
    }
    for (why, fail) in cases {
        let mut rig = Rig::refreshing();
        rig.advance(secs(3));
        let step = fail(&mut rig);
        assert_eq!(step, failed(Round::Refresh, why, Then::Refresh), "{why}");
        // The session still serves, and the refresh is asked for again the wait after it failed.
        assert_eq!(rig.expires(), Some(EXPIRES));
        let before = rig.wall;
        assert_eq!(rig.fire(), Step::Kept(WAIT));
        assert_eq!(rig.wall, before, "the time left is read at once");
        assert_eq!(rig.expires(), Some(EXPIRES));
        assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
        assert_eq!(rig.wall, before + 5 * SECOND);
        assert!(matches!(rig.pass(Round::Refresh), Step::Refreshed(_)));
        assert_eq!(rig.cycle.wallet_signatures(), 1);
    }
}

#[test]
fn a_refresh_refused_as_no_session_ends_it_and_signs_in_again() {
    for code in [401, 403, 404] {
        let mut rig = Rig::refreshing();
        let number = rig.number();
        let step = rig.answer(code, "Authentication failed: made up");
        let then = Then::SignIn(ZERO);
        assert_eq!(step, failed(Round::Refresh, status(code), then));
        assert!(rig.expires().is_none(), "no session from here on");
        assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
        assert_eq!(rig.started, EXPIRES.0 - LEAD.as_nanos() as i64);
        // A whole new session, its keys and number its own.
        let key = field(&rig.requests[5], "sessionPublicKey");
        assert_ne!(key, field(&rig.requests[0], "sessionPublicKey"));
        let message = answer("challenge")
            .replace(&public(&rig.derived, "agent", START), &key)
            .replace("1790000300", "1790086400");
        let _ = rig.answered(Round::Challenge, &message);
        let _ = rig.pass(Round::Verify);
        let _ = rig.pass(Round::Owners);
        let body = changed("session", |v| v["expiresAt"] = json!("1790126800"));
        assert!(matches!(
            rig.answered(Round::Open, &body),
            Step::SignedIn(_)
        ));
        let again = rig.cycle.session(WallNs(rig.wall)).unwrap().number();
        assert!(again > number);
    }
}

#[test]
fn a_session_past_its_expiry_ends_and_signs_in_again() {
    // Refreshed to an expiry already past.
    let mut rig = Rig::refreshing();
    let now = rig.wall;
    let body = changed("refresh", |v| v["expiresAt"] = json!(now / SECOND));
    let past = failed(Round::Refresh, Why::SessionExpired, Then::SignIn(ZERO));
    assert_eq!(rig.answered(Round::Refresh, &body), past);
    assert!(rig.expires().is_none());
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));

    // Expired while it waited to be refreshed again: at the instant itself, not before.
    for (late, step) in [(-1, Round::Refresh), (0, Round::Challenge)] {
        let mut rig = Rig::refreshing();
        let _ = rig.answer(503, "");
        assert_eq!(rig.fire(), Step::Kept(WAIT));
        let (tag, _) = rig.timer.unwrap();
        rig.advance(WAIT);
        rig.wall = EXPIRES.0 + late;
        assert_eq!(rig.expires().is_some(), late < 0);
        assert_eq!(rig.fire_tag(tag), Step::Asked(step));
        assert_eq!(rig.expires().is_some(), late < 0);
    }
}

/// A refresh timer cut short at the expiry fires with the wall clock still behind it: what is left
/// is waited for again, and no refresh goes out sooner than the wait after the last try.
#[test]
fn a_timer_that_fires_with_the_wall_clock_behind_asks_for_no_refresh_too_soon() {
    const BEHIND: i64 = 1_000;
    let mut rig = Rig::refreshing();
    rig.advance(LEAD - secs(2));
    let _ = rig.no_answer(HttpFailure::TimedOut);
    assert_eq!(rig.fire(), Step::Kept(secs(2)), "to the expiry");
    let asked = rig.requests.len();
    rig.wall -= BEHIND;
    let left = Duration::from_nanos(BEHIND as u64);
    assert_eq!(rig.fire(), Step::Kept(left));
    assert_eq!(rig.requests.len(), asked, "nothing is asked for");
    assert_eq!(rig.expires(), Some(EXPIRES));
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    assert_eq!(rig.started, EXPIRES.0);

    // With the clock held back for longer than the wait, the refresh goes out at the wait.
    let mut rig = Rig::refreshing();
    rig.advance(LEAD - secs(2));
    let _ = rig.no_answer(HttpFailure::TimedOut);
    let failed_at = rig.mono;
    assert_eq!(rig.fire(), Step::Kept(secs(2)));
    rig.wall -= 60 * SECOND;
    assert_eq!(rig.fire(), Step::Kept(WAIT - secs(2)));
    assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
    assert_eq!(rig.mono, failed_at + 5 * SECOND as u64);
}

/// Refreshes that fail to the end, each answered after a while or not at all: each is asked for no
/// sooner than the wait after the last failed, none waits past the session's end, and the next
/// sign-in starts at that end to the nanosecond.
#[test]
fn a_string_of_failed_refreshes_ends_in_a_sign_in_at_the_expiry() {
    for took in [ZERO, Duration::from_millis(1), secs(3), TIMEOUT] {
        let mut rig = Rig::refreshing();
        let mut tries = 0;
        loop {
            let left = rig.left().expect("the session lives while it is refreshed");
            // The runtime gives up where the request's own time does: at the session's end at the
            // latest, as the harness checks of every refresh.
            let slow = took >= left.min(TIMEOUT);
            rig.advance(took.min(left));
            let step = match slow {
                true => rig.no_answer(HttpFailure::TimedOut),
                false => rig.answer(503, ""),
            };
            assert!(matches!(step, Step::Failed(f) if f.then == Then::Refresh));
            tries += 1;
            let Some(left) = rig.left() else { break };
            assert_eq!(rig.fire(), Step::Kept(WAIT.min(left)), "{took:?}");
            if WAIT < left {
                assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
            } else {
                break;
            }
        }
        assert!(tries > 50, "{took:?}: {tries}");
        assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
        assert_eq!(rig.started, EXPIRES.0, "{took:?}");
        assert!(rig.expires().is_none());
    }
}

/// A session that opens with less to live than the lead, or than the wait, or whose refresh gives
/// it no more: the sign-in that follows is paced from the last one's start, as any other.
#[test]
fn a_session_with_little_life_ends_in_a_sign_in_at_its_expiry() {
    let until = |name: &str, at: i64| changed(name, |v| v["expiresAt"] = json!(at));
    let now = START / SECOND;
    let left = |seconds: i64| Duration::from_nanos(((now + seconds) * SECOND - START) as u64);

    // Less than the wait: it ends before the next sign-in may start.
    let mut rig = Rig::at(Round::Open);
    let step = rig.answered(Round::Open, &until("session", now + 2));
    assert_eq!(step, Step::SignedIn(left(2)));
    assert_eq!(rig.expires(), Some(WallNs((now + 2) * SECOND)));
    assert_eq!(rig.fire(), Step::SignInDue(WAIT - left(2)));
    assert!(rig.expires().is_none());
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    assert_eq!(rig.started, START + 5 * SECOND);

    // More than the wait: refreshed at the wait, to an expiry no later, then signed in at the end.
    let mut rig = Rig::at(Round::Open);
    let step = rig.answered(Round::Open, &until("session", now + 8));
    assert_eq!(step, Step::SignedIn(WAIT));
    assert_eq!(rig.fire(), Step::Asked(Round::Refresh));
    let step = rig.answered(Round::Refresh, &until("refresh", now + 8));
    assert_eq!(step, Step::Refreshed(left(8) - WAIT));
    assert_eq!(
        rig.open(),
        Step::Kept(left(8) - WAIT),
        "an opening likewise"
    );
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    assert_eq!(rig.started, (now + 8) * SECOND);
}

/// An opening in each state: what was in flight died with the last epoch.
#[test]
fn an_opening_starts_over_or_keeps_the_live_session() {
    let rounds = [Round::Challenge, Round::Verify, Round::Owners, Round::Open];
    for round in rounds {
        // Its request in flight, and its answer in but the timer not yet fired.
        for answered in [false, true] {
            let mut rig = Rig::at(round);
            let tag = rig.sent.clone().unwrap().tag;
            if answered {
                let body = expected(&rig.derived, round, START);
                assert_eq!(rig.answer(200, &body), Step::Answered(round));
            }
            let timer = rig.timer;
            rig.advance(secs(5));
            assert_eq!(rig.open(), Step::Asked(Round::Challenge));
            let body = expected(&rig.derived, round, START);
            assert_eq!(rig.answer_to(tag, 200, &body), Step::Ignored);
            if let Some((timer, _)) = timer {
                assert_eq!(rig.fire_tag(timer), Step::Ignored);
            }
            rig.reach(Round::Open);
            assert!(matches!(rig.pass(Round::Open), Step::SignedIn(_)));
        }
    }

    // Waiting to try again.
    let mut rig = Rig::at(Round::Challenge);
    let _ = rig.answer(503, "");
    let (timer, _) = rig.timer.unwrap();
    rig.advance(secs(1));
    assert_eq!(rig.open(), Step::SignInDue(secs(4)));
    assert_eq!(rig.fire_tag(timer), Step::Ignored);
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));

    // Live: the timer is set again for what is left, and nothing is asked for.
    let mut rig = Rig::live();
    let (timer, _) = rig.timer.unwrap();
    rig.advance(secs(100));
    let left = Duration::from_nanos((EXPIRES.0 - rig.wall) as u64) - LEAD;
    assert_eq!(rig.open(), Step::Kept(left));
    assert_eq!(rig.fire_tag(timer), Step::Ignored, "the last epoch's timer");
    assert_eq!(rig.fire(), Step::Asked(Round::Refresh));

    // Live, its refresh in flight: started over, the wait after the last try.
    rig.advance(secs(1));
    let tag = rig.sent.clone().unwrap().tag;
    assert_eq!(rig.open(), Step::Kept(secs(4)));
    assert_eq!(rig.answer_to(tag, 200, answer("refresh")), Step::Ignored);
    assert_eq!(rig.expires(), Some(EXPIRES));
    assert_eq!(rig.fire(), Step::Asked(Round::Refresh));

    // Live, its refresh answered but not yet taken in: likewise.
    assert_eq!(
        rig.answer(200, answer("refresh")),
        Step::Answered(Round::Refresh)
    );
    assert_eq!(rig.open(), Step::Kept(WAIT));
    assert_eq!(rig.expires(), Some(EXPIRES));

    // Expired: at the instant itself.
    let last = Duration::from_nanos(1);
    for (late, step) in [(-1, Step::Kept(last)), (0, Step::Asked(Round::Challenge))] {
        let mut rig = Rig::refreshing();
        rig.wall = EXPIRES.0 + late;
        assert_eq!(rig.open(), step);
    }
}

#[test]
fn an_answer_or_timer_the_cycle_does_not_wait_for_changes_nothing() {
    let mut rig = Rig::new();
    // Before anything was asked for.
    for tag in [0, 1, 1 << 63] {
        assert_eq!(rig.answer_to(HttpTag(tag), 200, "{}"), Step::Ignored);
        assert_eq!(rig.fire_tag(TimerTag(tag)), Step::Ignored);
    }
    let _ = rig.open();
    let first = rig.sent.clone().unwrap().tag;
    // The codec's own tags are told from the cycle's.
    assert!(SignInCycle::owns_request(first) && SignInCycle::owns_timer(TimerTag(first.0)));
    assert!(!SignInCycle::owns_request(HttpTag(first.0 & !(1 << 63))));
    assert!(!SignInCycle::owns_timer(TimerTag(u64::MAX >> 1)));

    assert_eq!(rig.pass(Round::Challenge), Step::Asked(Round::Verify));
    // A second answer to the first round, and the timer it set, fired again; a request's tag is
    // no timer's.
    let challenge = expected(&rig.derived, Round::Challenge, START);
    assert_eq!(rig.answer_to(first, 200, &challenge), Step::Ignored);
    assert_eq!(rig.answer_to(first, 403, ""), Step::Ignored);
    let waited = rig.sent.clone().unwrap().tag;
    for tag in first.0..=waited.0 {
        assert_eq!(rig.fire_tag(TimerTag(tag)), Step::Ignored);
    }
    // The sign-in goes on as if none had come.
    rig.reach_from(Round::Verify, Round::Open);
    assert!(matches!(rig.pass(Round::Open), Step::SignedIn(_)));

    // And while a timer is waited for, no answer acts.
    let (timer, _) = rig.timer.unwrap();
    assert_eq!(rig.answer_to(HttpTag(timer.0), 401, ""), Step::Ignored);
    assert_eq!(rig.answer_to(waited, 401, ""), Step::Ignored);
    assert_eq!(rig.expires(), Some(EXPIRES));
}

#[test]
fn a_session_refused_elsewhere_is_dropped_and_signed_in_again() {
    // Long after the sign-in: at once, dropping the refresh in flight.
    let mut rig = Rig::refreshing();
    let number = rig.number();
    let refresh = rig.sent.clone().unwrap().tag;
    assert_eq!(rig.refuse(number), Step::SignInDue(ZERO));
    assert!(rig.expires().is_none());
    assert_eq!(
        rig.answer_to(refresh, 200, answer("refresh")),
        Step::Ignored
    );
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    // Told again of the session it dropped, it goes on with the sign-in.
    assert_eq!(rig.refuse(number), Step::Ignored);

    // Between its refresh's answer and the timer that takes it in: the new expiry comes too late.
    let mut rig = Rig::refreshing();
    let step = rig.answer(200, answer("refresh"));
    assert_eq!(step, Step::Answered(Round::Refresh));
    let (taken_in, _) = rig.timer.unwrap();
    assert_eq!(rig.refuse(rig.number()), Step::SignInDue(ZERO));
    assert_eq!(rig.fire_tag(taken_in), Step::Ignored);
    assert!(rig.expires().is_none());
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));

    // After it expired and the next sign-in started: that one goes on, undisturbed.
    let mut rig = Rig::live();
    let old = rig.number();
    rig.advance(Duration::from_nanos((EXPIRES.0 - START) as u64));
    assert_eq!(rig.open(), Step::Asked(Round::Challenge));
    let asked = rig.sent.clone().unwrap().tag;
    assert_eq!(rig.refuse(old), Step::Ignored);
    assert_eq!(rig.sent.clone().unwrap().tag, asked);
    assert!(matches!(rig.answer(503, ""), Step::Failed(_)));

    // Just after it: the wait since the sign-in started comes first.
    let mut rig = Rig::live();
    let first = rig.number();
    assert_eq!(first, number, "numbered from the cycle's first");
    rig.advance(secs(2));
    assert_eq!(rig.refuse(first), Step::SignInDue(ZERO));
    assert_eq!(rig.fire(), Step::SignInDue(secs(3)));
    assert_eq!(rig.fire(), Step::Asked(Round::Challenge));
    assert_eq!(rig.started, START + 5 * SECOND);
    rig.reach(Round::Open);
    assert!(matches!(rig.pass(Round::Open), Step::SignedIn(_)));
    // A late refusal of the first session is not one of the second.
    assert_eq!(rig.refuse(first), Step::Ignored);
    assert_eq!(rig.expires(), Some(EXPIRES));
}

/// A whole sign-in and a refresh, run again on the answers as the journal gives them back: each
/// blanked where the cycle's own spans say (decision 0028).
#[test]
fn a_replay_on_blanked_answers_takes_the_same_steps_and_asks_for_the_same() {
    let run = |replayed: bool| {
        let mut rig = Rig::new();
        rig.replayed = replayed;
        let _ = rig.open();
        rig.reach(Round::Open);
        let _ = rig.pass(Round::Open);
        let signed_in = rig.expires();
        let _ = rig.fire();
        let _ = rig.pass(Round::Refresh);
        (signed_in, rig)
    };
    let ((live_expiry, live), (again_expiry, again)) = (run(false), run(true));
    assert_eq!(live.steps, again.steps);
    assert!(live.steps.iter().all(|s| !matches!(s, Step::Failed(_))));
    assert_eq!((live_expiry, again_expiry), (Some(EXPIRES), Some(EXPIRES)));
    assert_eq!(
        (live.expires(), again.expires()),
        (Some(REFRESHED), Some(REFRESHED))
    );
    let blanked = |req: &HttpRequest| {
        let mut bytes = req.body.bytes().to_vec();
        for span in req.body.redactions() {
            bytes[span.start as usize..span.end as usize].fill(b'2');
        }
        let headers: Vec<(&str, String)> = req
            .headers
            .iter()
            .map(|h| match h.redact {
                true => (h.name, "2".repeat(h.value.len())),
                false => (h.name, h.value.clone()),
            })
            .collect();
        let spans = req.body.redactions().to_vec();
        (req.method, req.url.clone(), headers, bytes, spans)
    };
    assert_eq!(live.requests.len(), 5);
    let of = |rig: &Rig| rig.requests.iter().map(blanked).collect::<Vec<_>>();
    assert_eq!(of(&live), of(&again));
    // The blanked nonce and message did reach the request: only their bytes differ.
    assert_ne!(live.requests[1], again.requests[1]);
    assert_eq!(live.requests[0], again.requests[0]);
    assert_eq!(live.requests[2..], again.requests[2..]);
}

/// Every answer this file knows, refused or malformed too, gives the same step blanked.
#[test]
fn a_replay_decides_as_the_live_cycle_did_on_every_answer() {
    let derived = Derived::read();
    let ours = public(&derived, "agent", START);
    let row = |change: &dyn Fn(&mut Value)| changed("owners", |v| change(&mut v["owners"][1]));
    let mut bodies: Vec<String> = [
        "challenge",
        "verify",
        "owners",
        "session",
        "refresh",
        "refusal",
    ]
    .map(answer)
    .to_vec();
    bodies.extend([
        String::new(),
        "Authentication failed: made up".to_owned(),
        "[1]".to_owned(),
        "1".repeat(400),
        answer("challenge").replace(&ours, "none"),
        answer("challenge").replace(&ours, &format!(r"\u00{ours}")),
        answer("challenge").replace(&ours, &format!("{ours} {ours}")),
        changed("challenge", |v| v["nonce"] = json!("é\"\\\n")),
        changed("challenge", |v| v["nonce"] = json!(null)),
        changed("challenge", |v| v["nonce"] = json!(1.5e300)),
        changed("challenge", |v| v["message"] = json!("")),
        changed("challenge", |v| v["message"] = json!([ours])),
        changed("challenge", |v| v["expiresAt"] = json!(null)),
        changed("verify", |v| v["user"] = json!(null)),
        changed("verify", |v| v["expiresAt"] = json!("soon")),
        // A number that stays one only while its zeros are zeros.
        format!("{{\"x\": 0.{}, {}", "0".repeat(400), &answer("verify")[1..]),
        row(&|r| r["ownerUserId"] = json!("0e0e0000-0000-4000-8000-000000000003")),
        row(&|r| r["ownerUserId"] = json!(null)),
        row(&|r| r["isActive"] = json!(false)),
        row(&|r| r["isActive"] = json!("no")),
        row(&|r| r["expiresAt"] = json!(null)),
        row(&|r| r["expiresAt"] = json!("soon")),
        json!({"owners": null}).to_string(),
        json!({"owners": "none"}).to_string(),
        changed("session", |v| v["ownerUserId"] = json!("x")),
        changed("session", |v| v["ownerUserId"] = json!(7)),
        changed("refusal", |v| v["code"] = json!("MADE_UP")),
        changed("refusal", |v| v["code"] = json!("INVITE_CODE_REQUIRED now")),
    ]);
    // The key beside every neighbour that refuses it and every one that does not, at each end of
    // the message, and at the message's limit.
    bodies.extend(hex_beside(&ours).iter().map(|text| naming(&derived, text)));
    bodies.extend(named(&ours).iter().map(|text| naming(&derived, text)));
    for message in [
        ours.clone(),
        format!("{ours} x"),
        format!("x {ours}"),
        format!("f{ours}"),
        format!("{ours}f"),
    ] {
        bodies.push(changed("challenge", |v| v["message"] = json!(message)));
    }
    bodies.extend([4096, 4097].map(|len| long_message(&derived, len)));
    bodies.push(row(&|r| r["expiresAt"] = json!("1600-01-01T00:00:00Z")));
    let rounds = [
        Round::Challenge,
        Round::Verify,
        Round::Owners,
        Round::Open,
        Round::Refresh,
    ];
    for round in rounds {
        for status in [200, 401, 403, 503] {
            for body in &bodies {
                let run = |replayed: bool| {
                    let mut rig = match round {
                        Round::Refresh => Rig::refreshing(),
                        _ => Rig::at(round),
                    };
                    rig.replayed = replayed;
                    let _ = rig.answer(status, body.as_str());
                    if rig.timer.is_some() {
                        let _ = rig.fire();
                    }
                    (rig.steps.clone(), rig.expires(), rig.requests.len())
                };
                assert_eq!(run(false), run(true), "{round} {status} {body}");
            }
        }
    }
}

/// What the cycle leaves the journal of `body`, each named byte blanked, while `rig` waits.
fn kept(rig: &Rig, body: &str) -> String {
    let resp = HttpResponse {
        status: 200,
        headers: &[],
        body: body.as_bytes(),
    };
    let spans = rig.cycle.redact_inbound(resp);
    spans
        .check(fbc_core::Inbound::Http(HttpTag(1), resp))
        .unwrap();
    assert!(spans.headers().is_empty());
    let mut bytes = body.as_bytes().to_vec();
    for span in spans.body() {
        bytes[span.start as usize..span.end as usize].fill(b'2');
    }
    String::from_utf8(bytes).unwrap()
}

#[test]
fn the_journal_keeps_of_an_answer_only_what_decides() {
    let derived = Derived::read();
    let ours = public(&derived, "agent", START);
    let rig = Rig::at(Round::Challenge);
    let two = |n: usize| "2".repeat(n);

    // The challenge: the expiry, and our key with the character on each side of it, whole: an
    // escape, or every byte of a letter.
    for (before, after, left, right) in [
        (
            r#"a \"b\"\n"#,
            ", é",
            format!(r"{}\n", two(7)),
            ",222".to_owned(),
        ),
        ("xé", r"\\é", "2é".to_owned(), r"\\22".to_owned()),
        ("", "", String::new(), String::new()),
        (" ", "—", " ".to_owned(), "—".to_owned()),
        ("—.", ".—", "222.".to_owned(), ".222".to_owned()),
    ] {
        let body = format!(r#"{{"nonce":"n-1","message":"{before}{ours}{after}","expiresAt":17}}"#);
        let expected =
            format!(r#"{{"nonce":"222","message":"{left}{ours}{right}","expiresAt":17}}"#);
        assert_eq!(kept(&rig, &body), expected);
    }
    // Twice, with the one character between them, and beside one that does not count.
    let body = format!(r#"{{"message":"{ours} {ours}"}}"#);
    assert_eq!(kept(&rig, &body), body);
    let body = format!(r#"{{"message":"{ours}{ours} {ours}"}}"#);
    let left = format!(r#"{{"message":"{} {ours}"}}"#, two(128));
    assert_eq!(kept(&rig, &body), left);
    // Beside a hex digit it is named whole.
    for text in hex_beside(&ours) {
        let body = format!(r#"{{"message":"{text}"}}"#);
        let left = format!(r#"{{"message":"{}"}}"#, two(text.len()));
        assert_eq!(kept(&rig, &body), left);
    }
    // Anywhere but in the message it is named, as is any key but ours in it.
    let body = format!(r#"{{"nonce":"{ours}","x":"{ours}"}}"#);
    let left = format!(r#"{{"nonce":"{0}","x":"{0}"}}"#, two(64));
    assert_eq!(kept(&rig, &body), left);
    let body = format!(r#"{{"message":"{}"}}"#, public(&derived, "owner", START));
    assert_eq!(kept(&rig, &body), format!(r#"{{"message":"{}"}}"#, two(64)));
    // With no challenge asked for, our own key in a message is named too: a late answer.
    for round in [Round::Verify, Round::Owners, Round::Open] {
        let body = format!(r#"{{"message":"{ours}"}}"#);
        let left = format!(r#"{{"message":"{}"}}"#, two(64));
        assert_eq!(kept(&Rig::at(round), &body), left);
    }

    // Every other answer: the expiries, the configured owner's id and whether a row is active.
    let read = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    for (name, expected) in [
        (
            "verify",
            json!({"expiresAt": 1_790_086_400,
                "user": {"id": two(36), "address": two(42), "username": two(13)},
                "isNewUser": 22222}),
        ),
        (
            "owners",
            json!({"owners": [
                {"ownerUserId": two(36), "delegationId": two(36), "name": two(15),
                    "isActive": true, "expiresAt": "2026-10-30T00:00:00Z"},
                {"ownerUserId": OWNER, "delegationId": two(36), "name": two(13),
                    "isActive": true, "expiresAt": "2026-10-05T14:13:20Z"}]}),
        ),
        (
            "session",
            json!({"expiresAt": "1790083600", "delegationId": two(36), "ownerUserId": OWNER,
                "agentAddress": two(42)}),
        ),
        ("refresh", read(&answer("refresh"))),
    ] {
        assert_eq!(read(&kept(&rig, &answer(name))), expected, "{name}");
    }

    // A refusal: its class, code and status, while they look like one.
    for (body, left) in [
        (
            r#"{"error":"FORBIDDEN","message":"x 1","code":"A_1","statusCode":403}"#,
            r#"{"error":"FORBIDDEN","message":"222","code":"A_1","statusCode":403}"#,
        ),
        (
            r#"{"details":{"reason":"r","retryAfter":30,"code":"lower"}}"#,
            r#"{"details":{"reason":"2","retryAfter":22,"code":"22222"}}"#,
        ),
    ] {
        assert_eq!(kept(&rig, body), left);
    }
    let long = format!(
        r#"{{"code":"{}","error":"{}"}}"#,
        "A".repeat(40),
        "A".repeat(41)
    );
    let left = format!(r#"{{"code":"{}","error":"{}"}}"#, "A".repeat(40), two(41));
    assert_eq!(kept(&rig, &long), left);

    // Values of every kind, in lists and empty; an expiry and an activity whatever they hold.
    for (body, left) in [
        (
            r#"{ "a" : [1, -2.5e1, true, "", null, "b", {"expiresAt": [7]}] }"#,
            r#"{ "a" : [2, 222222, 2222, "", 2222, "2", {"expiresAt": [2]}] }"#,
        ),
        (
            r#"{"a":[{"isActive":"no","expiresAt":"soon"},{"isActive":{"b":false}}]}"#,
            r#"{"a":[{"isActive":"no","expiresAt":"soon"},{"isActive":{"b":22222}}]}"#,
        ),
    ] {
        assert_eq!(kept(&rig, body), left);
    }

    // Whatever is not the JSON object expected is named whole.
    for body in ["Authentication failed", "[\"a\"]", "\"a\"", "{\"a\":1", "7"] {
        assert_eq!(kept(&rig, body), two(body.len()));
    }
    let long = format!("{{\"a\":{}}}", "1".repeat(65));
    assert_eq!(kept(&rig, &long), two(long.len()));
    let fits = format!("{{\"a\":{}}}", "1".repeat(64));
    assert_eq!(kept(&rig, &fits), format!("{{\"a\":{}}}", two(64)));
    assert_eq!(kept(&rig, ""), "");
}

/// The answer to the socket's `Authenticate`: its type, and a refusal's code while it looks like
/// one, are all a replay needs of it. The frames are those Monaco's WebSocket page shows.
#[test]
fn the_journal_keeps_of_a_handshakes_answer_its_type_and_code() {
    let two = |n: usize| "2".repeat(n);
    let blanked = |text: &str| {
        let frame = RawFrame::Text(text);
        let spans = redact_handshake(frame);
        spans.check(Inbound::Frame(frame)).unwrap();
        assert!(spans.headers().is_empty());
        let mut bytes = text.as_bytes().to_vec();
        for span in spans.body() {
            bytes[span.start as usize..span.end as usize].fill(b'2');
        }
        let blanked = String::from_utf8(bytes).unwrap();
        // Read again, as a replay reads it, it names nothing that was left in clear.
        let again = redact_handshake(RawFrame::Text(&blanked));
        for span in again.body() {
            assert!(spans.body().contains(span), "{text}");
        }
        blanked
    };
    let address = Derived::read().wallet_address().to_owned();
    for (frame, left) in [
        (
            format!(r#"{{"type": "Authenticated", "user_id": "{OWNER}", "address": "{address}"}}"#),
            format!(
                r#"{{"type": "Authenticated", "user_id": "{}", "address": "{}"}}"#,
                two(36),
                two(42)
            ),
        ),
        (
            r#"{"type":"Error","code":"AUTH_FAILED","message":"made up"}"#.to_owned(),
            r#"{"type":"Error","code":"AUTH_FAILED","message":"2222222"}"#.to_owned(),
        ),
        // A code that does not look like one, and every other value, whatever its name.
        (
            format!(r#"{{"type":"Error","code":"{OWNER}","ownerUserId":"{OWNER}"}}"#),
            format!(
                r#"{{"type":"Error","code":"{0}","ownerUserId":"{0}"}}"#,
                two(36)
            ),
        ),
        (
            r#"{"channel":"orders","expiresAt":17,"ok":true,"error":"AUTH_FAILED"}"#.to_owned(),
            r#"{"channel":"222222","expiresAt":22,"ok":2222,"error":"22222222222"}"#.to_owned(),
        ),
        (
            r#"{"type":"Error","x":[{"user_id":"a","code":"A_1"}]}"#.to_owned(),
            r#"{"type":"Error","x":[{"user_id":"2","code":"A_1"}]}"#.to_owned(),
        ),
        // What is not a JSON object is named whole.
        ("Authenticated".to_owned(), two(13)),
        (format!(r#"["{OWNER}"]"#), two(40)),
        (String::new(), String::new()),
    ] {
        assert_eq!(blanked(&frame), left);
    }
    let binary = redact_handshake(RawFrame::Binary(&[0xff, 0x01]));
    assert_eq!((binary.body().len(), binary.body()[0].clone()), (1, 0..2));
}

#[test]
fn a_session_signs_requests_and_the_sockets_authenticate() {
    let rig = Rig::live();
    let derived = Derived::read();
    let owner = public(&derived, "owner", START);
    let session = rig.cycle.session(WallNs(rig.wall)).unwrap();
    // At the instant the oracle signed at, so the signatures are its own, byte for byte.
    let row = derived.row("owner", START);
    let ctx = EncodeCtx {
        wall: WallNs(START),
        mono: MonoNs(1),
        nonces: NonceBlock::EMPTY,
    };
    let none = || WireSlice::plain(Vec::new());
    let path = row["get_path"].as_str();
    let req = session.request(&ctx, HttpMethod::Get, path, none());
    assert_eq!(parts(&req).1, path);
    assert_eq!(header(&req, "X-Monaco-Signature"), row["get_signature"]);
    check_signed(&req, &owner, START, false);

    let frame = session.authenticate(&ctx);
    let text = std::str::from_utf8(frame.bytes()).unwrap();
    let signature = row["ws_auth_signature"].as_str();
    assert_eq!(
        text,
        [
            format!(r#"{{"type":"Authenticate","public_key":"{owner}","#),
            format!(r#""timestamp":{},"#, START / 1_000_000),
            format!(r#""signature":"{signature}"}}"#),
        ]
        .concat()
    );
    let hidden: Vec<&str> = frame
        .redactions()
        .iter()
        .map(|span| &text[span.start as usize..span.end as usize])
        .collect();
    assert_eq!(hidden, [owner.as_str(), signature]);

    // A body is sent as given, its spans kept, and signed in every method.
    let span = 6..12;
    let body =
        || WireSlice::redacted(b"{\"a\":\"secret\"}".to_vec(), [span.clone()].into()).unwrap();
    for method in [HttpMethod::Post, HttpMethod::Put, HttpMethod::Delete] {
        let req = session.request(&ctx, method, "/api/v1/orders", body());
        assert_eq!(
            parts(&req),
            (
                method,
                "/api/v1/orders",
                "{\"a\":\"secret\"}",
                vec!["secret"]
            )
        );
        check_signed(&req, &owner, START, true);
    }

    // An empty query is neither sent nor signed; any other goes as it is written.
    for (given, sent) in [
        ("/api/v1/x?", "/api/v1/x"),
        ("/api/v1/x?a=1&b=%20?", "/api/v1/x?a=1&b=%20?"),
        ("/api/v1/x??", "/api/v1/x??"),
    ] {
        let req = session.request(&ctx, HttpMethod::Get, given, none());
        assert_eq!(parts(&req).1, sent);
        check_signed(&req, &owner, START, false);
    }
}

#[test]
fn a_setting_or_credential_missing_or_malformed_is_refused_by_its_key() {
    let derived = Derived::read();
    let make = |cfg: &[(&'static str, &str)], creds: &[(&'static str, &str)]| {
        let mut config = fbc_core::VenueConfig::new();
        for (key, value) in cfg {
            config.insert(key, value);
        }
        let mut secrets = Secrets::new();
        for (key, value) in creds {
            secrets.insert(key, Secret::new((*value).to_owned()));
        }
        SignInCycle::new(&config, secrets).map(|_| ())
    };
    let (wallet, seed) = (derived.wallet_key(), derived.seed());
    let creds = [(AGENT_WALLET_KEY, wallet), (SESSION_SEED, seed)];
    assert_eq!(make(&CONFIG, &creds), Ok(()));
    for missing in 0..CONFIG.len() {
        let mut cfg = CONFIG.to_vec();
        let (key, _) = cfg.remove(missing);
        assert_eq!(make(&cfg, &creds), Err(ConfigError::Missing(key)));
    }
    for missing in 0..creds.len() {
        let mut few = creds.to_vec();
        let (key, _) = few.remove(missing);
        assert_eq!(make(&CONFIG, &few), Err(ConfigError::Missing(key)));
    }

    const MILLIS: &str = "not a positive whole number of milliseconds (<n>ms)";
    const UUID: &str = "not a lowercase UUID";
    const ID: &str = "not one or more visible ASCII characters, without a quote or a backslash";
    const LEAD_SHORT: &str = "not longer than monaco.rest_timeout and monaco.sign_in_wait together";
    let capitals = OWNER.to_uppercase();
    for (key, value, reason) in [
        (OWNER_ID, "", UUID),
        (OWNER_ID, capitals.as_str(), UUID),
        (OWNER_ID, &OWNER[1..], UUID),
        (CLIENT_ID, "", ID),
        (CLIENT_ID, "a b", ID),
        (CLIENT_ID, "a\"b", ID),
        (CLIENT_ID, "a\\b", ID),
        (CLIENT_ID, "é", ID),
        (CLIENT_ID, "a\n", ID),
        (SIGN_IN_WAIT, "0ms", MILLIS),
        (SIGN_IN_WAIT, "5s", MILLIS),
        (REFRESH_LEAD, "0ms", MILLIS),
        (REFRESH_LEAD, "-1ms", MILLIS),
        (REFRESH_LEAD, "10000ms", LEAD_SHORT),
        (REFRESH_LEAD, "5001ms", LEAD_SHORT),
        (REFRESH_LEAD, "1ms", LEAD_SHORT),
        (KEY_REST_TIMEOUT, "0ms", MILLIS),
        (
            KEY_REST_URL,
            "http://example.com",
            "not an https:// origin, or an http:// origin on a loopback host",
        ),
    ] {
        let cfg = CONFIG.map(|(k, v)| if k == key { (k, value) } else { (k, v) });
        let refused = ConfigError::Invalid { key, reason };
        assert_eq!(make(&cfg, &creds), Err(refused), "{key}={value}");
    }
    // The lead is held to the timeout and the wait together, whichever of them is the longer, and
    // however long they are.
    let with = |timeout: &str, wait: &str, lead: &str| {
        let cfg = CONFIG.map(|(k, v)| match k {
            KEY_REST_TIMEOUT => (k, timeout),
            SIGN_IN_WAIT => (k, wait),
            REFRESH_LEAD => (k, lead),
            _ => (k, v),
        });
        make(&cfg, &creds)
    };
    let short = Err(ConfigError::Invalid {
        key: REFRESH_LEAD,
        reason: LEAD_SHORT,
    });
    assert_eq!(with("5000ms", "5000ms", "10001ms"), Ok(()));
    assert_eq!(with("1000ms", "3600000ms", "600000ms"), short);
    assert_eq!(with("1000ms", "3600000ms", "3601000ms"), short);
    assert_eq!(with("1000ms", "3600000ms", "3601001ms"), Ok(()));
    assert_eq!(with("700000ms", "1ms", "700001ms"), short);
    let most = format!("{}ms", u64::MAX);
    assert_eq!(with(&most, &most, &most), short);

    let (prefixed, zero) = (format!("0x{seed}"), format!("0x{}", "0".repeat(64)));
    const HEX: &str = "not 0x and 64 hex digits";
    for (key, value, reason) in [
        (AGENT_WALLET_KEY, &wallet[2..], HEX),
        (AGENT_WALLET_KEY, "", HEX),
        (
            AGENT_WALLET_KEY,
            zero.as_str(),
            "not a secp256k1 key in range",
        ),
        (SESSION_SEED, &seed[1..], "not 64 hex digits"),
        (SESSION_SEED, prefixed.as_str(), "not 64 hex digits"),
        (SESSION_SEED, &zero[2..], "all zeros"),
        (
            SESSION_SEED,
            &wallet[2..],
            "the agent wallet's key, where a secret of its own is needed",
        ),
    ] {
        let creds = creds.map(|(k, v)| if k == key { (k, value) } else { (k, v) });
        let refused = ConfigError::Invalid { key, reason };
        assert_eq!(make(&CONFIG, &creds), Err(refused));
    }
}

/// Order entry will list them (FBC-rpu3); until then the factory neither lists nor reads them.
#[test]
fn the_factory_does_not_list_what_the_sign_in_reads() {
    use FieldUnit::{Dimensionless, Duration};
    let listed: Vec<_> = FIELDS.iter().map(|f| (f.key, f.scope, f.unit)).collect();
    let expected = [
        (AGENT_WALLET_KEY, Dimensionless),
        (SESSION_SEED, Dimensionless),
        (OWNER_ID, Dimensionless),
        (CLIENT_ID, Dimensionless),
        (REFRESH_LEAD, Duration),
        (SIGN_IN_WAIT, Duration),
    ];
    assert_eq!(
        listed,
        expected.map(|(key, unit)| (key, ConfigScope::Account, unit))
    );
    for field in FIELDS {
        let credential = [AGENT_WALLET_KEY, SESSION_SEED].contains(&field.key);
        assert_eq!(
            field.doc.starts_with("credential:"),
            credential,
            "{}",
            field.key
        );
        assert!(field.key.starts_with("monaco."));
        let listed = Monaco.config_schema().iter().any(|f| f.key == field.key);
        assert!(!listed, "{}", field.key);
    }
    assert!(
        Monaco
            .exec_codec(&config(), secrets(&Derived::read()))
            .is_none()
    );
}

/// The fixture's challenge names the key of the sign-in it is used in.
#[test]
fn the_challenge_fixture_follows_the_sign_in() {
    let derived = Derived::read();
    let later = challenge(&derived, START + 5 * SECOND);
    assert!(later.contains(&public(&derived, "agent", START + 5 * SECOND)));
    assert!(!later.contains(&public(&derived, "agent", START)));
}
