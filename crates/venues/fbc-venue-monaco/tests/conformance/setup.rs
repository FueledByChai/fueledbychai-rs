//! What `fixtures/monaco/conformance` assumes: the spec table discovery reads from
//! `fixtures/monaco/rest/` (BTC/USDC, ETH/USDC and DOGE/USDC), the tests' configuration on
//! Monaco's testnet with order entry on, the synthetic credentials of `fixtures/monaco/signing/`,
//! and venue order ids in Monaco's UUID form.
//!
//! Its order entry, over the stub server: the sign-in's four rounds and the resync's three reads
//! over HTTP, the handshake and the three snapshots on the socket, then each place, cancel and
//! refresh of the timer over HTTP, a place's `OrderPlaced` sent on the socket before its answer.
//! Every answer is one of `fixtures/monaco/{auth,exec,private}/` with the values of the request it
//! answers. Shared by `tests/conformance.rs` and `tests/exec_codec.rs`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::suite::frames::ENCODE_WALL;
use fbc_conformance::suite::{
    Answer, BatchFailures, BootReply, Bootstrap, Carried, Golden, HttpAnswer, OrderEntryStub,
    RefusedItem, Replier, Setup, UnansweredItem,
};
use fbc_conformance::{
    Frame, HttpReply, HttpRequest, HttpRouter, PathPattern, Responder, StubServer,
};
use fbc_core::{
    EncodeCtx, MonoNs, NonceBlock, OrderKind, RpcId, Side, StreamId, Ticks, VenueCommand,
    VenueConfig, WallNs,
};
use fbc_runtime::DeadManSettings;
use fbc_runtime::http::Method;
use fbc_venue_monaco::exec::REFUSALS;
use fbc_venue_monaco::sign::{SessionRole, SessionSeed};
use fbc_venue_monaco::{KEY_REST_URL, KEY_WS_URL};
use serde_json::{Value, json};

use crate::orders::{self, both, order};
use crate::sign_in::{self, START};
use crate::signing_vectors::Derived;
use crate::wire::{self, change, event, flat, private};

/// The fixture directory, as the suite reads it.
pub const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/monaco/conformance"
);

/// The timer the checks run behind: its places are held ten seconds before it ends, longer than
/// Monaco's hold and the REST timeout together.
pub const DEAD_MAN: DeadManSettings = DeadManSettings {
    length: Duration::from_secs(60),
    interval: Duration::from_secs(20),
    margin: Duration::from_secs(10),
};

/// When everything the stub grants ends, in Unix seconds: the checks sign in at the machine's own
/// time. 2100-01-01.
const FAR: i64 = 4_102_444_800;

/// What the fixtures assume.
#[allow(dead_code)] // tests/exec_codec.rs takes only `behind`
pub fn assumed() -> Setup {
    behind(DEAD_MAN)
}

/// The same behind `dead_man`.
pub fn behind(dead_man: DeadManSettings) -> Setup {
    let derived = Derived::read();
    Setup {
        specs: super::common::specs(),
        cfg: wire::config(),
        creds: sign_in::secrets(&derived),
        goldens: goldens(),
        exec_stream: StreamId(0),
        order_entry: Some(order_entry(dead_man)),
        bootstrap: Some(bootstrap(&derived)),
        venue_order_ids,
    }
}

/// Order `i`'s venue id as Monaco writes one, a UUID, made up and patterned.
pub fn venue_order_ids(i: usize) -> String {
    format!("0bde0000-0000-4000-8000-{i:012}")
}

/// The commands `signing_golden/` holds the requests of, each signed at [`START`] by the session
/// the bootstrap signed in to.
fn goldens() -> Vec<Golden> {
    let reduce = fbc_core::NewOrder {
        side: Side::Sell,
        kind: OrderKind::Limit {
            px: Ticks(6_199_999),
        },
        reduce_only: true,
        reducing: true,
        ..orders::ioc()
    };
    let commands = [
        ("place", VenueCommand::Place(order())),
        ("place-reduce-only", VenueCommand::Place(reduce)),
        ("cancel", VenueCommand::Cancel(orders::cancel(both()))),
        ("query", VenueCommand::Query(orders::query(both()))),
        ("dead-man", orders::dead_man(super::common::BTC, 30_000)),
    ];
    let golden = |(i, (name, cmd))| Golden {
        name,
        rpc: RpcId(21 + i as u64),
        ctx: EncodeCtx {
            wall: WallNs(START),
            mono: MonoNs(1_000),
            nonces: NonceBlock::EMPTY,
        },
        cmd,
    };
    commands.into_iter().enumerate().map(golden).collect()
}

/// An answer of the sign-in, everything it grants ending at [`FAR`].
fn granted(name: &str) -> String {
    sign_in::changed(name, |answer| {
        if let Some(owners) = answer.get_mut("owners") {
            for owner in owners.as_array_mut().unwrap() {
                owner["expiresAt"] = "2100-01-01T00:00:00Z".into();
            }
        } else if answer["expiresAt"].is_string() {
            answer["expiresAt"] = FAR.to_string().into();
        } else {
            answer["expiresAt"] = FAR.into();
        }
    })
}

/// The challenge of a sign-in asked with the session key `key`, which the message to sign names.
fn challenge(derived: &Derived, key: &str) -> String {
    granted("challenge").replace(&derived.row("agent", START)["public_key"], key)
}

/// The replies that sign the suite's codec in at its fixed encode time and open its private
/// channels.
fn bootstrap(derived: &Derived) -> Bootstrap {
    let seed = SessionSeed::from_hex(derived.seed()).unwrap();
    let key = seed.derive(SessionRole::Agent, ENCODE_WALL);
    let answers = [
        challenge(derived, key.public_hex()),
        granted("verify"),
        granted("owners"),
        granted("session"),
    ];
    let http = answers.map(|body| BootReply::Http {
        tag: None,
        status: 200,
        headers: Vec::new(),
        body: body.into_bytes(),
    });
    let frames = [
        "authenticated",
        "orders_snapshot",
        "positions_snapshot",
        "account_snapshot",
    ];
    let frames = frames.map(|name| BootReply::Text(private(name).to_string()));
    Bootstrap {
        replies: http.into_iter().chain(frames).collect(),
    }
}

/// The orders the stub accepted, by id, each the body that placed it.
type Placed = Arc<Mutex<BTreeMap<String, Value>>>;

fn order_entry(dead_man: DeadManSettings) -> OrderEntryStub {
    let placed = Placed::default();
    let reply = Replier::new(|_, _| Err("Monaco takes no command in a frame".into()));
    let answering = Arc::clone(&placed);
    let reply = reply
        .over_http(carries, move |request, answers| {
            answer(&answering, request, answers)
        })
        .dead_man(dead_man);
    OrderEntryStub {
        point,
        http: router(placed),
        opening: opening(),
        reply,
        // Monaco takes no batch, so nothing is judged by these.
        batch: BatchFailures {
            refused: RefusedItem::Rejected,
            unanswered: UnansweredItem::InReply,
        },
    }
}

/// Points the sign-in, the reads, the orders and the socket at the stub.
fn point(cfg: &mut VenueConfig, stub: &StubServer) {
    cfg.insert(KEY_REST_URL, &stub.http_url(""));
    cfg.insert(KEY_WS_URL, &stub.ws_url(""));
}

/// What answers the handshake's two frames.
fn opening() -> Vec<Responder> {
    let answering = |kind: &'static str, names: &'static [&'static str]| {
        Responder::new(move |frame| {
            let asked: Value = match frame {
                Frame::Text(text) => serde_json::from_str(text).map_err(|e| e.to_string())?,
                Frame::Binary(_) => return Err("a binary frame".into()),
            };
            if asked["type"] != kind {
                return Err(format!("not a {kind}"));
            }
            let frames = names.iter().map(|name| private(name).to_string());
            Ok(frames.map(Frame::Text).collect())
        })
    };
    let snapshots = &["orders_snapshot", "positions_snapshot", "account_snapshot"];
    vec![
        answering("Authenticate", &["authenticated"]),
        answering("Subscribe", snapshots),
    ]
}

fn ok(body: impl ToString) -> HttpReply {
    HttpReply {
        status: 200,
        body: body.to_string().into_bytes(),
    }
}

fn json_body(request: &HttpRequest) -> Value {
    serde_json::from_slice(&request.body).unwrap_or_default()
}

/// The sign-in's rounds, the resync of a flat account, and each order read by its id, which the
/// timer cancelled when its connection ended.
fn router(placed: Placed) -> HttpRouter {
    let list = |request: &HttpRequest| {
        let query = request.query.as_deref().unwrap_or_default();
        ok(flat(&format!("{}?{query}", request.path)))
    };
    let mut router = HttpRouter::new()
        .route_fn(
            Method::POST,
            PathPattern::exact("/api/v1/auth/challenge"),
            |request| {
                let key = json_body(request)["sessionPublicKey"].clone();
                ok(challenge(
                    &Derived::read(),
                    key.as_str().unwrap_or_default(),
                ))
            },
        )
        .route_fn(
            Method::POST,
            PathPattern::exact("/api/v1/auth/verify"),
            |_| ok(granted("verify")),
        );
    for path in ["orders", "positions", "accounts/trades"] {
        let path = PathPattern::exact(&format!("/api/v1/{path}"));
        router = router.route_fn(Method::GET, path, list);
    }
    router
        .route_fn(
            Method::GET,
            PathPattern::template("/api/v1/orders/{id}").unwrap(),
            move |request| {
                let id = request.param("id").unwrap_or_default();
                let placed = placed.lock().unwrap();
                let Some(order) = placed.get(id) else {
                    return refusal(404, "NOT_FOUND", "ORDER_NOT_FOUND");
                };
                let mut row: Value = serde_json::from_str(&orders::reply("order_resting")).unwrap();
                let ended = json!({"id": id, "status": "CANCELLED", "version": 918_900,
                    "terminalReason": "USER_REQUESTED", "tradingPairId": order["tradingPairId"],
                    "side": order["side"], "price": order["price"],
                    "quantity": order["quantity"], "timeInForce": order["timeInForce"],
                    "clientOrderId": order["clientOrderId"], "postOnly": order["postOnly"],
                    "reduceOnly": order["reduceOnly"]});
                change(&mut row, ended);
                ok(row)
            },
        )
        .route_fn(
            Method::GET,
            PathPattern::exact("/api/v1/delegated-agents/owners"),
            |_| ok(granted("owners")),
        )
        .route_fn(
            Method::POST,
            PathPattern::exact("/api/v1/delegated-agents/sessions"),
            |_| ok(granted("session")),
        )
}

fn refusal(status: u16, class: &str, code: &str) -> HttpReply {
    let mut body: Value = serde_json::from_str(&orders::reply("refusal_code")).unwrap();
    let mut changes = json!({"statusCode": status, "error": class, "code": code});
    if class == code {
        changes["code"] = Value::Null;
    }
    change(&mut body, changes);
    HttpReply {
        status,
        body: body.to_string().into_bytes(),
    }
}

/// The status and class Monaco gives `code`, a class of its own where it carries none.
fn documented(code: &str) -> Result<HttpReply, String> {
    let named = |code| {
        REFUSALS
            .iter()
            .find(|row| row.code.unwrap_or(row.class) == code)
    };
    let row = named(code).ok_or_else(|| format!("Monaco documents no {code}"))?;
    Ok(refusal(row.status, row.class, code))
}

const PLACE: &str = "/api/v1/orders";
const CANCEL: &str = "/api/v1/orders/cancel";
const TIMER: &str = "/api/v1/orders/cancel-all-after";

fn carries(request: &HttpRequest) -> Option<Carried> {
    match (&request.method, request.path.as_str()) {
        (&Method::POST, PLACE | CANCEL) => Some(Carried::Command),
        (&Method::POST, TIMER) => Some(Carried::Refresh),
        _ => None,
    }
}

/// The answer to a place, a cancel or a refresh, its one item answered as `answers` says.
fn answer(
    placed: &Placed,
    request: &HttpRequest,
    answers: &[Answer],
) -> Result<HttpAnswer, String> {
    let [answer] = answers else {
        return Err(format!("{} answers to one item", answers.len()));
    };
    let bare = |reply| HttpAnswer {
        reply,
        push: Vec::new(),
    };
    match answer {
        Answer::Silent => return Ok(bare(None)),
        Answer::Reject => return documented("INVALID_ORDER").map(|reply| bare(Some(reply))),
        Answer::RejectCode(code) => return documented(code).map(|reply| bare(Some(reply))),
        Answer::Accept => {}
    }
    let asked = json_body(request);
    let fixture =
        |name: &str| -> Value { serde_json::from_str(&orders::reply(name)).expect("a fixture") };
    match request.path.as_str() {
        PLACE => {
            let mut placed = placed.lock().unwrap();
            let id = wire::oid(placed.len() + 1);
            let mut resting = fixture("place_resting");
            resting["orderId"] = id.as_str().into();
            resting["matchResult"]["remainingQuantity"] = asked["quantity"].clone();
            let post_only = asked["postOnly"] == true;
            let post_only = if post_only { true.into() } else { Value::Null };
            let opened = event(
                "order_placed",
                json!({"order_id": id, "trading_pair_id": asked["tradingPairId"],
                    "side": asked["side"], "price": asked["price"],
                    "quantity": asked["quantity"], "time_in_force": asked["timeInForce"],
                    "client_order_id": asked["clientOrderId"], "post_only": post_only,
                    "reduce_only": asked["reduceOnly"]}),
            );
            placed.insert(id, asked);
            Ok(HttpAnswer {
                reply: Some(ok(resting)),
                push: vec![Frame::Text(opened.to_string())],
            })
        }
        CANCEL => {
            let mut cancelled = fixture("cancel");
            cancelled["orderId"] = asked["orderId"].clone();
            Ok(bare(Some(ok(cancelled))))
        }
        TIMER => {
            let mut set = fixture("dead_man");
            set["timeoutMs"] = asked["timeoutMs"].clone();
            set["tradingPairId"] = asked["tradingPairId"].clone();
            Ok(bare(Some(ok(set))))
        }
        other => Err(format!("no command goes to {other}")),
    }
}
