//! FBC-z0mi: the login that comes before each opening of GRVT's trading WebSocket (decision 0195):
//! the one request it sends, the two handshake values it reads, and how each other answer is
//! classed. And the credentials it is built from, each refused by its key's name alone.

mod signing_vectors;

use std::time::Duration;

use fbc_core::{
    ConfigError, DecodeError, Effect, Handshake, Header, HttpFailure, HttpMethod, HttpResponse,
    LoginRefusal, OpKind, PlanError, PlanStep, RateCharge, Secret, Secrets, TrafficClass,
    VenueConfig, VenueFactory, WallNs, dispatch_market_data,
};
use fbc_venue_grvt::auth::{
    API_KEY, Credentials, EDGE_URL, FIELDS, LOGIN_HEADERS, LOGIN_TAG, SIGNING_KEY, SUB_ACCOUNT_ID,
};
use fbc_venue_grvt::sign::PRODUCTION_CHAIN_ID;
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};
use serde_json::{Value, json};
use signing_vectors::{header, order, orders};

const EDGE: &str = "https://edge.example.com";
const KEY: &str = "made-up-key/+=1";
const SUB_ACCOUNT: &str = "1234567890123456";

fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(EDGE_URL, EDGE);
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg
}

fn secrets() -> Secrets {
    let mut creds = Secrets::new();
    creds.insert(API_KEY, Secret::new(KEY.to_owned()));
    creds.insert(SIGNING_KEY, Secret::new(header("private_key")));
    creds.insert(SUB_ACCOUNT_ID, Secret::new(SUB_ACCOUNT.to_owned()));
    creds
}

fn read(cfg: &VenueConfig, creds: Secrets) -> Result<Credentials, ConfigError> {
    Credentials::read(cfg, creds, PRODUCTION_CHAIN_ID)
}

type Outcome = Result<Result<Vec<(&'static str, String)>, LoginRefusal>, PlanError>;

/// What the login makes of an answer, or of none, its values out of their `Secret`s.
fn outcome(answer: Result<HttpResponse<'_>, HttpFailure>) -> Outcome {
    let plan = read(&config(), secrets()).unwrap().login.plan().unwrap();
    let mut market_data = VenueConfig::new();
    for (key, value) in [
        (KEY_DATA_REST_URL, "https://md.example.com"),
        (KEY_REST_TIMEOUT, "5000ms"),
        (KEY_DATA_WS_URL, "wss://md.example.com"),
        (KEY_RESUBSCRIBE_WAIT, "2000ms"),
    ] {
        market_data.insert(key, value);
    }
    let caps = Grvt.caps(&market_data).unwrap();
    let step = dispatch_market_data(&caps, |scope| {
        plan.parse_any_status(&[(LOGIN_TAG, answer)], scope)
    });
    step.map(|step| match step {
        PlanStep::Done(done) => done.map(|values| {
            let shown = |(name, value): (_, Secret)| (name, value.expose().to_owned());
            values.into_iter().map(shown).collect()
        }),
        PlanStep::Next(_) => panic!("a login is one round"),
    })
}

fn answered(status: u16, headers: &[(&str, &str)], body: &str) -> Outcome {
    outcome(Ok(HttpResponse {
        status,
        headers,
        body: body.as_bytes(),
    }))
}

/// GRVT's body of a login that succeeded, its identifiers made up.
fn success() -> Value {
    json!({
        "status": "success",
        "location": "",
        "funding_account_address": header("address"),
        "sub_account_id": SUB_ACCOUNT,
    })
}

const GOOD: [(&str, &str); 2] = [
    (
        "Set-Cookie",
        "gravity=made-up=cookie; Path=/; Secure; HttpOnly",
    ),
    ("X-Grvt-Account-Id", "made-up-account"),
];

/// An answer of 200 with GRVT's body and these headers.
fn with_headers(headers: &[(&str, &str)]) -> Outcome {
    answered(200, headers, &success().to_string())
}

fn logged_in(cookie: &str, account: &str) -> Outcome {
    Ok(Ok(vec![
        ("Cookie", cookie.to_owned()),
        ("X-Grvt-Account-Id", account.to_owned()),
    ]))
}

fn malformed(what: &'static str) -> Outcome {
    Err(PlanError::Decode(DecodeError::Malformed(what)))
}

#[test]
fn the_login_is_one_post_of_the_key_with_the_key_redacted() {
    let plan = read(&config(), secrets()).unwrap().login.plan().unwrap();
    let [
        Effect::Http {
            tag,
            req,
            rpc,
            timeout,
            class,
            charge,
        },
    ] = plan.requests()
    else {
        panic!("one request");
    };
    assert_eq!(*tag, LOGIN_TAG);
    assert_eq!(*rpc, None);
    assert_eq!(*timeout, Duration::from_secs(5));
    assert_eq!(*class, TrafficClass::Normal);
    assert_eq!(*charge, RateCharge::one(OpKind::Rest, None));
    assert_eq!(req.method, HttpMethod::Post);
    assert_eq!(
        req.url.as_str(),
        "https://edge.example.com/auth/api_key/login"
    );
    let shown = |name, value: &str| Header {
        name,
        value: value.to_owned(),
        redact: false,
    };
    let headers = [
        shown("Content-Type", "application/json"),
        shown("Cookie", "rm=true;"),
    ];
    assert_eq!(req.headers, headers);
    let body = req.body.bytes();
    assert_eq!(body, br#"{"api_key":"made-up-key/+=1"}"#);
    let [span] = req.body.redactions() else {
        panic!("one span");
    };
    assert_eq!(
        &body[span.start as usize..span.end as usize],
        KEY.as_bytes()
    );
}

#[test]
fn a_success_gives_the_cookie_and_the_account_id_for_the_handshake() {
    assert_eq!(LOGIN_HEADERS, ["Cookie", "X-Grvt-Account-Id"]);
    let _: Handshake = Handshake::Login(LOGIN_HEADERS.to_vec());
    let good = logged_in("gravity=made-up=cookie", "made-up-account");
    assert_eq!(with_headers(&GOOD), good);

    // Names in any case, any order, and among others; a cookie with no attribute.
    let other = [
        ("x-grvt-account-id", "made-up-account"),
        ("set-cookie", "other=gravity=no; Path=/"),
        ("SET-COOKIE", " gravity=made-up=cookie"),
        ("set-cookie", "gravity2=no"),
        ("set-cookie", "no-pair"),
        ("Date", "gravity=no"),
    ];
    assert_eq!(with_headers(&other), good);

    // The body's identifiers are not read, whatever they are, nor is a member added later.
    let mut body = success();
    body["sub_account_id"] = json!(7);
    body["added_later"] = json!({});
    assert_eq!(answered(200, &GOOD, &body.to_string()), good);
    assert_eq!(answered(200, &GOOD, r#"{"status":"success"}"#), good);
}

#[test]
fn each_refusal_has_its_class() {
    // Whatever else the answer holds, the headers of a login that succeeded among them.
    for body in [
        success().to_string(),
        String::new(),
        "blocked in your region".to_owned(),
    ] {
        for (status, class) in [
            (451, LoginRefusal::Region),
            (401, LoginRefusal::Credential),
            (403, LoginRefusal::Credential),
            (201, LoginRefusal::Other),
            (204, LoginRefusal::Other),
            (302, LoginRefusal::Other),
            (400, LoginRefusal::Other),
            (404, LoginRefusal::Other),
            (429, LoginRefusal::Other),
            (450, LoginRefusal::Other),
            (452, LoginRefusal::Other),
            (500, LoginRefusal::Other),
            (503, LoginRefusal::Other),
        ] {
            assert_eq!(answered(status, &GOOD, &body), Ok(Err(class)), "{status}");
        }
    }
    // A 200 that says it is none, a region named in its text included.
    for status in ["failure", "Success", "", "451", "restricted region"] {
        let mut body = success();
        body["status"] = json!(status);
        let refused = Ok(Err(LoginRefusal::Other));
        assert_eq!(answered(200, &GOOD, &body.to_string()), refused, "{status}");
    }
}

/// FBC-069l, decision 0201 item 6: GRVT's edge refuses a caller's location with a 403 and one error,
/// and that alone is by region; any other 403 is a refused credential.
#[test]
fn a_403_for_the_caller_s_location_is_by_region() {
    let error = "Access from this location is not allowed.";
    let region = json!({ "error": error });
    let mut more = region.clone();
    more["added_later"] = json!({ "error": "another" });
    for body in [&region, &more] {
        let refused = Ok(Err(LoginRefusal::Region));
        assert_eq!(answered(403, &GOOD, &body.to_string()), refused, "{body}");
        // The error says so with that status alone.
        for (status, class) in [
            (400, LoginRefusal::Other),
            (401, LoginRefusal::Credential),
            (429, LoginRefusal::Other),
            (500, LoginRefusal::Other),
        ] {
            let refused = Ok(Err(class));
            assert_eq!(answered(status, &GOOD, &body.to_string()), refused);
        }
    }
    for body in [
        json!({ "error": "Invalid Credentials" }),
        json!({ "error": "" }),
        json!({ "error": null }),
        json!({ "error": 403 }),
        json!({ "error": [error] }),
        json!({ "error": { "error": error } }),
        json!({ "error": format!("{error} ") }),
        json!({ "error": error.to_lowercase() }),
        json!({ "message": error }),
        json!({}),
        json!([region]),
        json!(error),
    ]
    .map(|body| body.to_string())
    .into_iter()
    .chain([error.to_owned(), region.to_string() + "x", String::new()])
    {
        let refused = Ok(Err(LoginRefusal::Credential));
        assert_eq!(answered(403, &GOOD, &body), refused, "{body}");
    }
    // A login that succeeded is not undone by it.
    let mut body = success();
    body["error"] = json!(error);
    let good = logged_in("gravity=made-up=cookie", "made-up-account");
    assert_eq!(answered(200, &GOOD, &body.to_string()), good);
}

#[test]
fn a_200_that_is_not_as_documented_is_no_login() {
    let body = |body: &str| answered(200, &GOOD, body);
    for bad in ["", "ok", "[]", "null", "{", r#""success""#] {
        assert_eq!(body(bad), malformed("login answer"), "{bad:?}");
    }
    assert_eq!(body("{}"), Err(PlanError::Missing("status")));
    for bad in [json!(null), json!(true), json!(["success"])] {
        let text = json!({ "status": bad }).to_string();
        assert_eq!(body(&text), malformed("status"), "{text}");
    }

    let [cookie, account] = GOOD;
    assert_eq!(
        with_headers(&[account]),
        Err(PlanError::Missing("gravity cookie"))
    );
    let other = ("Set-Cookie", "Gravity=made-up");
    let missing = Err(PlanError::Missing("gravity cookie"));
    assert_eq!(with_headers(&[other, account]), missing);
    assert_eq!(
        with_headers(&[cookie]),
        Err(PlanError::Missing("X-Grvt-Account-Id"))
    );

    // Empty, holding what no header or cookie value can, or stated twice.
    for bad in ["", " ", "a b", "a\tb", "a\u{7f}", "a\u{fffd}", "a\nb"] {
        let line = format!("gravity={bad}; Path=/");
        let got = with_headers(&[("Set-Cookie", &line), account]);
        assert_eq!(got, malformed("gravity cookie"), "{bad:?}");
        let got = with_headers(&[cookie, ("X-Grvt-Account-Id", bad)]);
        assert_eq!(got, malformed("X-Grvt-Account-Id"), "{bad:?}");
    }
    assert_eq!(
        with_headers(&[cookie, cookie, account]),
        malformed("gravity cookie")
    );
    assert_eq!(
        with_headers(&[cookie, account, account]),
        malformed("X-Grvt-Account-Id")
    );
}

#[test]
fn a_login_never_answered_says_so() {
    let lost = PlanError::Http {
        tag: LOGIN_TAG,
        failure: HttpFailure::TimedOut,
    };
    assert_eq!(outcome(Err(HttpFailure::TimedOut)), Err(lost));
}

#[test]
fn the_credentials_give_the_signer_and_the_sub_account() {
    let creds = read(&config(), secrets()).unwrap();
    assert_eq!(creds.sub_account.get().to_string(), SUB_ACCOUNT);
    assert_eq!(creds.signer.address().as_str(), header("address"));
    // The signer signs for the chain it was given.
    let row = &orders()[0];
    let order = order(row);
    let wall = WallNs(order.expires.0 - 1);
    assert_eq!(creds.signer.sign(&order, wall).unwrap().r_hex(), row["r"]);
    let other = Credentials::read(&config(), secrets(), 326).unwrap();
    assert_ne!(other.signer.sign(&order, wall).unwrap().r_hex(), row["r"]);
}

#[test]
fn a_missing_or_bad_credential_is_refused_by_its_key_alone() {
    let refused = |creds| read(&config(), creds).map(|_| ()).unwrap_err();
    for key in [API_KEY, SIGNING_KEY, SUB_ACCOUNT_ID] {
        let mut creds = secrets();
        drop(creds.take(key));
        assert_eq!(refused(creds), ConfigError::Missing(key));
    }
    let id = "not a 64-bit number above zero, in digits alone";
    for (key, value, reason) in [
        (
            API_KEY,
            "",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (
            API_KEY,
            "a\"b",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (
            API_KEY,
            "a\\b",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (
            API_KEY,
            "a b",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (
            API_KEY,
            "a\n",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (
            API_KEY,
            "\u{e9}",
            "empty, or not visible ASCII without quotes or backslashes",
        ),
        (SIGNING_KEY, "made up", "not 64 hex digits"),
        (SIGNING_KEY, &"0".repeat(64), "not a secp256k1 key in range"),
        (SUB_ACCOUNT_ID, "", id),
        (SUB_ACCOUNT_ID, "0", id),
        (SUB_ACCOUNT_ID, "made up", id),
    ] {
        let mut creds = secrets();
        creds.insert(key, Secret::new(value.to_owned()));
        assert_eq!(
            refused(creds),
            ConfigError::Invalid { key, reason },
            "{value:?}"
        );
    }
}

#[test]
fn the_edge_origin_and_the_timeout_are_required_and_checked() {
    let refused = |cfg: &VenueConfig| read(cfg, secrets()).map(|_| ()).unwrap_err();
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    assert_eq!(refused(&cfg), ConfigError::Missing(EDGE_URL));
    let reason = "not an https:// origin, or an http:// origin on a loopback host";
    for bad in [
        "",
        "edge.example.com",
        "http://edge.example.com",
        "wss://edge.example.com",
        "https://edge.example.com/auth",
        "https://user@edge.example.com",
    ] {
        cfg.insert(EDGE_URL, bad);
        assert_eq!(
            refused(&cfg),
            ConfigError::Invalid {
                key: EDGE_URL,
                reason
            },
            "{bad}"
        );
    }
    cfg.insert(EDGE_URL, "http://127.0.0.1:8080/");
    let plan = read(&cfg, secrets()).unwrap().login.plan().unwrap();
    let [Effect::Http { req, .. }] = plan.requests() else {
        panic!("one request");
    };
    assert_eq!(req.url.as_str(), "http://127.0.0.1:8080/auth/api_key/login");

    let mut cfg = VenueConfig::new();
    cfg.insert(EDGE_URL, EDGE);
    assert_eq!(refused(&cfg), ConfigError::Missing(KEY_REST_TIMEOUT));
}

/// The factory asks for each. With no order entry it reads none of them.
#[test]
fn the_fields_name_each_key_and_the_factory_lists_them() {
    let keys: Vec<&str> = FIELDS.iter().map(|f| f.key).collect();
    assert_eq!(keys, [EDGE_URL, API_KEY, SIGNING_KEY, SUB_ACCOUNT_ID]);
    let listed: Vec<&str> = Grvt.config_schema().iter().map(|f| f.key).collect();
    assert!(keys.iter().all(|key| listed.contains(key)));
}
