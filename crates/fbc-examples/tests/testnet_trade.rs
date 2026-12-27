//! FBC-x69b's done line: testnet_trade's wiring, run against the conformance kit's stub server on
//! 127.0.0.1 standing in for Paradex, with synthetic credentials, goes through login, arm,
//! resync, start, place, ack, cancel, cancel ack and stop in that order, the session sending
//! exactly one place (`order.create`) and one cancel (`order.cancel`); a mainnet URL or chain id
//! is refused before any connection; no credential appears in what it prints; and an order that
//! does not fit the market's minimum notional is refused before the session connects.
//!
//! FBC-gkdz's: a place never acknowledged is asked about once, through the link's Unknown ladder,
//! before the session closes; its order is cancelled by its venue id and seen to end when the
//! answer shows it resting, and otherwise, unless shown ended, named possibly live for the owner.
//!
//! The stub answers, over HTTP, the login (`POST /v1/auth`, a made-up token), the order book the
//! order is priced from (the hand-built `fixtures/paradex/rest/orderbook-btc-2002.json`) and the
//! resync's open orders and positions (none: flat); over the order socket, the auth frame, the
//! four private subscriptions, the cancel-on-disconnect arm, the place (its order echoed under a
//! made-up venue id) and the cancel (queued, then the order event, an SBE `OrderEvent` at 1:2
//! built here from Paradex's schema, reporting it CLOSED by USER_CANCELED). The credentials are
//! the synthetic account and key of `fixtures/paradex/signing` (read from the vectors file's
//! header, so no key-shaped value sits in this crate). The run is on real time, bounded at 60 s.

#[path = "../examples/testnet_trade/args.rs"]
mod args;
#[path = "../src/auth.rs"]
mod auth;
// The position check's REST reads (a review path, used unchanged): it uses a part of it.
#[allow(dead_code)]
#[path = "../src/auth_rest.rs"]
mod auth_rest;
// The ExecHandler-to-Registry glue, in fbc-live (decision 0155).
use fbc_live::link;
// Shared by the samples that can fill: each uses a part of it.
#[allow(dead_code)]
#[path = "../src/positions.rs"]
mod positions;
// Shared by the samples that trade: each uses a part of it.
#[allow(dead_code)]
#[path = "../src/testnet.rs"]
mod testnet;
#[path = "../examples/testnet_trade/trade.rs"]
mod trade;

use std::cell::RefCell;
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use args::{Options, OrderSide, Parsed, TESTNET_CHAIN, USAGE};
use fbc_conformance::{
    ConnectionsView, Frame, HttpReply, HttpRouter, PathPattern, Pusher, Responder, Step,
    StubServer, WsScript,
};
use fbc_core::{Envelope, ExecEvent, Secret, Secrets};
use fbc_runtime::http::Method;
use fbc_runtime::{DrainBound, ExecControl, ExecCounters, ExecHandler, ExecSession, ProxyConfig};
use fbc_venue_paradex::auth::{ACCOUNT_ADDRESS, SIGNING_KEY};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The session token the stub's login gives: made-up text that never looks like a JWT.
const TOKEN: &str = "SYNTHETIC.session-token.testnet-trade";
/// The venue id the stub gives the order.
const VID: &str = "1759500000000000777";
const MARKET: &str = "BTC-USD-PERP";

fn fixture(rel: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures")
        .join(rel)
}

/// The synthetic account and key from the signing vectors' header.
fn synthetic() -> (String, String) {
    let text = fs::read_to_string(fixture("paradex/signing/paradex-vectors.tsv")).unwrap();
    let mut header = HashMap::new();
    for line in text.lines().filter_map(|l| l.strip_prefix("# ")) {
        for pair in line.split(' ') {
            if let Some((k, v)) = pair.split_once('=') {
                header.insert(k.to_owned(), v.to_owned());
            }
        }
    }
    (header["account"].clone(), header["key"].clone())
}

/// The synthetic credentials twice: the session's and the position check's own login.
fn creds() -> (Secrets, Secrets) {
    (secrets(), secrets())
}

fn secrets() -> Secrets {
    let (account, key) = synthetic();
    let mut creds = Secrets::new();
    creds.insert(ACCOUNT_ADDRESS, Secret::new(account));
    creds.insert(SIGNING_KEY, Secret::new(key));
    creds
}

/// A directory removed when it is dropped.
struct Removed(PathBuf);

impl Drop for Removed {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

thread_local! {
    /// The lease directories the test on this thread made: removed when the test's thread
    /// ends, so no run leaves its lease files and high-water mark behind.
    static MADE: RefCell<Vec<Removed>> = const { RefCell::new(Vec::new()) };
}

/// A lease directory of the test's own, removed when the test's thread ends.
fn lease_dir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("fbc-testnet-trade-test-{}-{n}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    MADE.with(|made| made.borrow_mut().push(Removed(dir.clone())));
    dir
}

fn options(stub: &StubServer, min_notional: &str) -> Options {
    Options {
        market: MARKET.to_owned(),
        tick: Decimal::from_str("0.1").unwrap(),
        step: Decimal::from_str("0.00001").unwrap(),
        min_notional: Decimal::from_str(min_notional).unwrap(),
        // A resting cap above the order: the order's size is --order-usd's, never the cap's.
        resting_cap_usd: Decimal::from(20),
        inventory_cap_usd: Decimal::from(50),
        order_usd: Decimal::from(11),
        namespace: 1,
        side: OrderSide::Buy,
        away_bps: 300,
        hold_secs: 0,
        step_timeout_secs: 10,
        rest_url: stub.http_url("/v1"),
        ws_url: stub.ws_url("/v1"),
        proxy: ProxyConfig::Direct,
        lease_dir: lease_dir(),
        sole_trader: true,
    }
}

fn reply(status: u16, body: impl Into<Vec<u8>>) -> HttpReply {
    HttpReply {
        status,
        body: body.into(),
    }
}

/// The stub's HTTP answers: the login, the order book and the resync's two reads (no open
/// order, no position).
fn routes() -> HttpRouter {
    routes_with(r#"{"results":[]}"#.to_owned())
}

/// As [`routes`], `GET /orders` answering `orders`.
fn routes_with(orders: String) -> HttpRouter {
    let book = fs::read(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let empty = r#"{"results":[]}"#;
    HttpRouter::new()
        .route(
            Method::POST,
            PathPattern::exact("/v1/auth"),
            reply(200, format!(r#"{{"jwt_token":"{TOKEN}"}}"#)),
        )
        .route(
            Method::GET,
            PathPattern::exact(&format!("/v1/orderbook/{MARKET}")),
            reply(200, book),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/orders"),
            reply(200, orders),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/positions"),
            reply(200, empty),
        )
}

/// As [`routes`], the reads of `GET /positions` after the first (the resync's) answered `later`
/// in turn, the last of them again after: each a long of that size, or flat for `""`.
fn routes_positions(later: Vec<&'static str>) -> HttpRouter {
    routes_probed(later, None)
}

/// Whether a market lease in `dir` is held, by this process or another: each `market+` lock
/// file tried without waiting (an advisory lock, as fbc-core's leases take it).
fn market_lease_held(dir: &std::path::Path) -> bool {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("market+"))
        .any(|e| {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(e.path())
                .unwrap();
            matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock))
        })
}

/// The leases a [`routes_probed`] stub found at each `GET /positions` read.
type Probed = Arc<Mutex<Vec<bool>>>;

/// As [`routes_positions`], and with `probe` (a lease directory and a list) whether the market
/// lease in that directory was held at each `GET /positions` read (Codex r4305979062 on PR
/// #157).
fn routes_probed(later: Vec<&'static str>, probe: Option<(PathBuf, Probed)>) -> HttpRouter {
    let book = fs::read(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let reads = Arc::new(AtomicU64::new(0));
    HttpRouter::new()
        .route(
            Method::POST,
            PathPattern::exact("/v1/auth"),
            reply(200, format!(r#"{{"jwt_token":"{TOKEN}"}}"#)),
        )
        .route(
            Method::GET,
            PathPattern::exact(&format!("/v1/orderbook/{MARKET}")),
            reply(200, book),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/orders"),
            reply(200, r#"{"results":[]}"#),
        )
        .route_fn(
            Method::GET,
            PathPattern::exact("/v1/positions"),
            move |_| {
                let n = reads.fetch_add(1, Ordering::SeqCst);
                if let Some((dir, held)) = &probe {
                    held.lock().unwrap().push(market_lease_held(dir));
                }
                let size = match n {
                    0 => "",
                    n => later[usize::try_from(n - 1).unwrap().min(later.len() - 1)],
                };
                reply(200, position_answer(size))
            },
        )
}

/// A `GET /positions` answer: a long of `size` on the market, Paradex-shaped (as
/// `fixtures/paradex/rest` records it), or none for `""` (flat).
fn position_answer(size: &str) -> String {
    if size.is_empty() {
        return r#"{"results":[]}"#.to_owned();
    }
    json!({ "results": [{
        "account": "0xa0a1", "average_entry_price": "62000", "average_entry_price_usd": "62000",
        "average_exit_price": "0", "cached_funding_index": "0", "closed_at": 0, "cost": "0",
        "cost_usd": "0", "created_at": 1_759_622_300_000_i64, "id": "BTC-USD-PERP-position",
        "last_fill_id": "fill-BTC-USD-PERP", "last_updated_at": 1_759_622_390_000_i64,
        "leverage": "", "liquidation_price": "", "market": MARKET,
        "realized_positional_funding_pnl": "0", "realized_positional_pnl": "0", "seq_no": 7,
        "side": "LONG", "size": size, "status": "OPEN", "unrealized_funding_pnl": "0",
        "unrealized_pnl": "0",
    }]})
    .to_string()
}

/// A decimal string as Paradex's SBE 10^-8 mantissa.
fn e8(text: &str) -> i64 {
    let d = Decimal::from_str(text).unwrap() * Decimal::from(100_000_000);
    i64::try_from(d.mantissa() / 10i128.pow(d.scale())).unwrap()
}

/// An `OrderEvent` (template 20) at schema 1:2 in its 128-byte block layout, as
/// `fixtures/paradex/exec/README.md` describes it: our post-only limit order `cid` on `side`
/// (1 BUY, 2 SELL) of `size` at `price`, venue id `vid`, CLOSED by USER_CANCELED with nothing
/// filled. The account is 32 made-up bytes.
fn order_closed_on(side: u8, seq: i64, vid: &str, cid: &str, price: &str, size: &str) -> Vec<u8> {
    order_event(side, seq, vid, cid, price, size, size, "USER_CANCELED")
}

/// An `OrderEvent` CLOSED with `open` of `size` still open and the cancel reason `reason`
/// (empty and nothing open: filled).
#[allow(clippy::too_many_arguments)]
fn order_event(
    side: u8,
    seq: i64,
    vid: &str,
    cid: &str,
    price: &str,
    size: &str,
    open: &str,
    reason: &str,
) -> Vec<u8> {
    let null = i64::MIN;
    let ts = 1_759_500_000_205_011i64;
    let mut f = Vec::new();
    for v in [128u16, 20, 1, 2] {
        f.extend(v.to_le_bytes());
    }
    f.extend(ts.to_le_bytes());
    f.extend(seq.to_le_bytes());
    f.extend([4u8, side, 1, 3]); // CLOSED, the side, LIMIT, POST_ONLY
    f.extend(e8(price).to_le_bytes());
    f.extend(null.to_le_bytes()); // triggerPrice
    f.extend(e8(size).to_le_bytes()); // size
    f.extend(e8(open).to_le_bytes()); // sizeOpen
    f.extend(null.to_le_bytes()); // avgFillPrice
    f.extend(ts.to_le_bytes()); // createdAt
    f.extend(ts.to_le_bytes()); // updatedAt
    f.extend(0xa0u8..=0xbf); // account, made up
    f.extend(ts.to_le_bytes()); // receivedAt
    f.extend(ts.to_le_bytes()); // publishedAt
    f.extend([0u8, 0, 0, 0]); // stp, flags, requestStatus, requestType
    assert_eq!(f.len(), 8 + 128);
    for s in [vid, cid, MARKET, reason, "", ""] {
        f.push(u8::try_from(s.len()).unwrap());
        f.extend(s.as_bytes());
    }
    f
}

/// A `FillEvent` (template 21) at version 1 in its 107-byte block layout, as
/// `fixtures/paradex/exec/README.md` describes it: our buy `cid` (venue id `vid`) made one step
/// (0.00001) at `price` for no fee. The account is 32 made-up bytes.
fn fill_event(seq: i64, vid: &str, cid: &str, price: &str) -> Vec<u8> {
    let ts = 1_759_500_000_204_011i64;
    let mut f = Vec::new();
    for v in [107u16, 21, 1, 1] {
        f.extend(v.to_le_bytes());
    }
    f.extend(ts.to_le_bytes());
    f.extend(seq.to_le_bytes());
    f.extend([1u8, 1, 1]); // FILL, BUY, MAKER
    f.extend(e8(price).to_le_bytes());
    f.extend(e8("0.00001").to_le_bytes()); // size
    f.extend(0i64.to_le_bytes()); // fee
    f.extend(i64::MIN.to_le_bytes()); // realizedPnl: null
    f.extend(ts.to_le_bytes()); // createdAt
    f.extend(0xa0u8..=0xbf); // account, made up
    f.extend(e8(price).to_le_bytes()); // underlyingPrice
    f.extend(0i64.to_le_bytes()); // realizedFunding
    assert_eq!(f.len(), 8 + 107);
    for s in [
        "8615262148007719001",
        vid,
        cid,
        "9615262148007719001",
        MARKET,
    ] {
        f.push(u8::try_from(s.len()).unwrap());
        f.extend(s.as_bytes());
    }
    f
}

/// What the stub saw of the place, for the cancel's order event.
#[derive(Default)]
struct Placed {
    cid: String,
    price: String,
    size: String,
}

/// Answers each JSON-RPC frame the session sends by its method: the auth frame and the
/// subscriptions with an empty result, the arm with `enabled: true`, the place with its order
/// under [`VID`], the cancel queued and then the order event closing the order.
fn responder(placed: Arc<Mutex<Placed>>) -> Responder {
    responder_with(placed, Arc::new(Vec::new()), End::Canceled, End::Canceled)
}

/// As [`responder`], the placed order's cancel answered with `extra` frames before the order
/// event closing it.
fn responder_extra(placed: Arc<Mutex<Placed>>, extra: Vec<Vec<u8>>) -> Responder {
    responder_full(
        placed,
        Arc::new(Vec::new()),
        End::Canceled,
        End::Canceled,
        Arc::new(extra),
        Arc::new(Vec::new()),
    )
}

/// As [`responder`], the cancel-on-disconnect arm answered with `extra` frames after its
/// reply: they reach the run before its resync ends, so before the place.
fn responder_arm_extra(placed: Arc<Mutex<Placed>>, extra: Vec<Vec<u8>>) -> Responder {
    responder_full(
        placed,
        Arc::new(Vec::new()),
        End::Canceled,
        End::Canceled,
        Arc::new(Vec::new()),
        Arc::new(extra),
    )
}

/// How the stub ends an order it is asked to cancel, in the order event after the cancel's
/// reply.
#[derive(Clone, Copy)]
enum End {
    /// CLOSED by USER_CANCELED with nothing filled.
    Canceled,
    /// CLOSED by USER_CANCELED with one step (0.00001) of it filled first; for the placed
    /// order the fill's own event comes before the order event.
    PartlyFilled,
    /// CLOSED with nothing open and no cancel reason: a fill raced the cancel.
    Filled,
    /// A batch's restored orders only: the second item `ALREADY_CLOSED` and no order event.
    Refused,
}

/// The order event ending an order of `size` at `price` as `end` says.
#[allow(clippy::too_many_arguments)]
fn order_ended(
    end: End,
    side: u8,
    seq: i64,
    vid: &str,
    cid: &str,
    price: &str,
    size: &str,
) -> Vec<u8> {
    match end {
        End::Canceled | End::Refused => order_closed_on(side, seq, vid, cid, price, size),
        End::PartlyFilled => {
            let open = Decimal::from_str(size).unwrap() - Decimal::from_str("0.00001").unwrap();
            let open = open.to_string();
            order_event(side, seq, vid, cid, price, size, &open, "USER_CANCELED")
        }
        End::Filled => order_event(side, seq, vid, cid, price, size, "0", ""),
    }
}

/// An open order of ours an earlier run left: its venue id and wire client id, a post-only
/// limit order (a sell at 70000 unless said otherwise).
struct Restored {
    vid: String,
    cid: String,
    /// Its side (1 BUY, 2 SELL) and limit price.
    side: u8,
    price: &'static str,
    /// Its size and what of it is open (less when it filled in part before the run).
    size: &'static str,
    open: &'static str,
}

/// As [`responder`], answering a batch cancel of `restored` too: every item queued and then
/// each order's event ending it as `restored_end` says, or, for [`End::Refused`], the second
/// item `ALREADY_CLOSED` and no order event. The placed order's cancel is answered by an order
/// event ending it as `placed_end` says.
fn responder_with(
    placed: Arc<Mutex<Placed>>,
    restored: Arc<Vec<Restored>>,
    placed_end: End,
    restored_end: End,
) -> Responder {
    responder_full(
        placed,
        restored,
        placed_end,
        restored_end,
        Arc::new(Vec::new()),
        Arc::new(Vec::new()),
    )
}

/// As [`responder_with`], with `extra` frames sent with the placed order's cancel, before the
/// order event closing it, and `arm_extra` frames after the arm's reply.
fn responder_full(
    placed: Arc<Mutex<Placed>>,
    restored: Arc<Vec<Restored>>,
    placed_end: End,
    restored_end: End,
    extra: Arc<Vec<Vec<u8>>>,
    arm_extra: Arc<Vec<Vec<u8>>>,
) -> Responder {
    Responder::new(respond_full(
        placed,
        restored,
        placed_end,
        restored_end,
        extra,
        arm_extra,
    ))
}

/// [`responder_full`]'s answers, for a test that wraps them.
fn respond_full(
    placed: Arc<Mutex<Placed>>,
    restored: Arc<Vec<Restored>>,
    placed_end: End,
    restored_end: End,
    extra: Arc<Vec<Vec<u8>>>,
    arm_extra: Arc<Vec<Vec<u8>>>,
) -> impl Fn(&Frame) -> Result<Vec<Frame>, String> + Send + Sync + 'static {
    let close = !matches!(restored_end, End::Refused);
    move |frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame from the client".to_owned());
        };
        let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let id = req["id"].clone();
        let params = &req["params"];
        let ok = |result: Value| {
            Frame::text(json!({"jsonrpc": "2.0", "result": result, "id": id}).to_string())
        };
        match req["method"].as_str().unwrap_or("") {
            "auth" | "subscribe" => Ok(vec![ok(json!({}))]),
            "order.cancel_on_disconnect" => {
                let mut frames = vec![ok(json!({"enabled": true}))];
                frames.extend(arm_extra.iter().cloned().map(Frame::Binary));
                Ok(frames)
            }
            "order.create" => {
                let mut p = placed.lock().unwrap();
                p.cid = params["client_id"].as_str().unwrap_or("").to_owned();
                p.price = params["price"].as_str().unwrap_or("").to_owned();
                p.size = params["size"].as_str().unwrap_or("").to_owned();
                let order = json!({
                    "id": VID, "client_id": p.cid, "market": MARKET, "side": "BUY",
                    "type": "LIMIT", "instruction": "POST_ONLY", "price": p.price,
                    "size": p.size, "remaining_size": p.size, "status": "NEW",
                });
                Ok(vec![ok(json!({"order": order}))])
            }
            "order.cancel" => {
                let p = placed.lock().unwrap();
                let queued = ok(json!({"order_id": VID, "status": "QUEUED_FOR_CANCELLATION"}));
                let closed = order_ended(placed_end, 1, 5_001, VID, &p.cid, &p.price, &p.size);
                let mut frames = vec![queued];
                if matches!(placed_end, End::PartlyFilled) {
                    frames.push(Frame::Binary(fill_event(5_000, VID, &p.cid, &p.price)));
                }
                frames.extend(extra.iter().cloned().map(Frame::Binary));
                frames.push(Frame::Binary(closed));
                Ok(frames)
            }
            "order.cancel_batch" => {
                let ids = params["order_ids"].as_array().cloned().unwrap_or_default();
                let mut results = Vec::new();
                let mut events = Vec::new();
                for (i, id) in ids.iter().enumerate() {
                    let vid = id.as_str().unwrap_or("");
                    if vid == VID {
                        // The placed order, Safety-cancelled after a reconnect (decision 0080).
                        let p = placed.lock().unwrap();
                        let status = "QUEUED_FOR_CANCELLATION";
                        results.push(json!({"id": vid, "market": MARKET, "status": status}));
                        let closed =
                            order_ended(placed_end, 1, 5_001, VID, &p.cid, &p.price, &p.size);
                        events.push(Frame::Binary(closed));
                        continue;
                    }
                    let ours = restored
                        .iter()
                        .find(|r| r.vid == vid)
                        .ok_or("not restored")?;
                    let status = if close || i == 0 {
                        "QUEUED_FOR_CANCELLATION"
                    } else {
                        "ALREADY_CLOSED"
                    };
                    results.push(json!({"id": vid, "market": MARKET, "status": status}));
                    if close {
                        let seq = 6_000 + i64::try_from(i).unwrap();
                        // Cancelled with what was open: an earlier fill stays filled.
                        let ev = match restored_end {
                            End::Canceled => order_event(
                                ours.side,
                                seq,
                                vid,
                                &ours.cid,
                                ours.price,
                                ours.size,
                                ours.open,
                                "USER_CANCELED",
                            ),
                            _ => order_ended(
                                restored_end,
                                ours.side,
                                seq,
                                vid,
                                &ours.cid,
                                ours.price,
                                "0.00001",
                            ),
                        };
                        events.push(Frame::Binary(ev));
                    }
                }
                let mut frames = vec![ok(json!({"results": results}))];
                frames.extend(events);
                Ok(frames)
            }
            // An instrument cancel-all among them: no resync the session asks views the
            // account's open orders on Paradex's 6 s lag bound, so fbc-oms builds none (decision
            // 0165).
            other => Err(format!("an unexpected method {other}")),
        }
    }
}

/// Two open orders of ours an earlier run left on the market, their client ids minted in our
/// namespace (account 1, namespace 1) under a lease of their own, and the `GET /orders`
/// answer that shows them.
fn restored() -> (Vec<Restored>, String) {
    restored_sized("0.00001", "0.00001")
}

/// As [`restored`], each order of `size` with `open` of it open.
fn restored_sized(size: &'static str, open: &'static str) -> (Vec<Restored>, String) {
    restored_as(2, "70000", size, open)
}

/// As [`restored`], each order on `side` (1 BUY, 2 SELL) at `price`, of `size` with `open` of
/// it open.
fn restored_as(
    side: u8,
    price: &'static str,
    size: &'static str,
    open: &'static str,
) -> (Vec<Restored>, String) {
    use fbc_core::{AccountKey, CidMint, Namespace, NamespaceLease, WallNs, encode_cid};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(1_000_000_000),
    );
    let fmt = fbc_venue_paradex::exec::exec_caps().order.client_id;
    let orders: Vec<Restored> = ["1759500000000000901", "1759500000000000902"]
        .into_iter()
        .map(|vid| Restored {
            vid: vid.to_owned(),
            cid: encode_cid(&fmt, mint.mint().unwrap()).unwrap().to_string(),
            side,
            price,
            size,
            open,
        })
        .collect();
    let results: Vec<Value> = orders
        .iter()
        .map(|o| {
            json!({
                "id": o.vid, "client_id": o.cid, "market": MARKET,
                "side": if o.side == 1 { "BUY" } else { "SELL" },
                "type": "LIMIT", "instruction": "POST_ONLY", "price": o.price,
                "size": o.size, "remaining_size": o.open, "status": "OPEN", "flags": [],
            })
        })
        .collect();
    (orders, json!({ "results": results }).to_string())
}

/// The script of a run that finds orders of ours an earlier run left on the market: the
/// opening (auth, four subscriptions, the arm), then the Safety batch cancel of the restored
/// orders sent as the connection opens (decision 0080), ended as `end` says. Nothing is placed
/// beside them. Stop's cancel everything is explicit, since no resync the session asks views
/// the account's open orders on Paradex's 6 s lag bound (decision 0165): with [`End::Refused`]
/// the restored orders are never shown ended, so Stop cancels them again by name, in a batch
/// answered as the first; otherwise they ended, and Stop sends nothing.
fn restored_script(placed: Arc<Mutex<Placed>>, restored: Vec<Restored>, end: End) -> WsScript {
    let with = responder_with(placed, Arc::new(restored), End::Canceled, end);
    let frames = match end {
        End::Refused => 8,
        End::Canceled | End::PartlyFilled | End::Filled => 7,
    };
    let mut steps = vec![Step::Accept];
    steps.extend((0..frames).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    WsScript::new(steps)
}

/// The order socket's script: one connection, eight frames answered (auth, four
/// subscriptions, the arm, the place and the cancel). Stop sends nothing more: the order has
/// ended, and no resync the session asks views the account's open orders on Paradex's 6 s lag
/// bound, so fbc-oms builds no instrument cancel-all (decision 0165).
fn script(placed: Arc<Mutex<Placed>>) -> WsScript {
    let with = responder(placed);
    let mut steps = vec![Step::Accept];
    steps.extend((0..8).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    WsScript::new(steps)
}

/// Runs testnet_trade against `stub` with `opts`, bounded at 60 s: its report and what it
/// printed.
async fn run_against(opts: &Options) -> (trade::Report, String) {
    let buf = Rc::new(RefCell::new(Vec::<u8>::new()));
    let out: testnet::Out = buf.clone();
    let run = trade::run(opts, None, creds(), out);
    let ran = tokio::time::timeout(Duration::from_secs(60), run).await;
    let printed = String::from_utf8(buf.borrow().clone()).unwrap();
    let report = ran
        .unwrap_or_else(|_| panic!("testnet_trade did not finish in 60 s; it printed:\n{printed}"))
        .unwrap_or_else(|e| panic!("refused: {e}; it printed:\n{printed}"));
    (report, printed)
}

/// The JSON-RPC methods the session sent on the socket, in order.
fn methods(stub: &StubServer) -> Vec<String> {
    stub.connections()
        .iter()
        .flat_map(|c| c.received.iter())
        .filter_map(|f| match f {
            Frame::Text(t) => serde_json::from_str::<Value>(t).ok(),
            Frame::Binary(_) => None,
        })
        .map(|v| v["method"].as_str().unwrap_or("").to_owned())
        .collect()
}

/// The first word after `STEP ` of each step line, in order.
fn steps(printed: &str) -> Vec<String> {
    printed
        .lines()
        .filter_map(|l| l.strip_prefix("STEP "))
        .map(|l| l.split_whitespace().next().unwrap().to_owned())
        .collect()
}

/// Where the `DRAIN` line (decision 0169 item 9) starts in `printed`.
fn drain_line(printed: &str) -> usize {
    printed
        .find("\nDRAIN ")
        .map(|at| at + 1)
        .unwrap_or_else(|| panic!("no DRAIN line:\n{printed}"))
}

#[tokio::test]
async fn testnet_trade_places_one_post_only_order_and_cancels_it_against_the_stub() {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(script(Arc::clone(&placed)), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();

    assert!(report.ok, "{printed}");
    assert_eq!(
        steps(&printed),
        [
            "login",
            "arm",
            "resync",
            "start",
            "place",
            "ack",
            "cancel",
            "cancel-ack",
            "closed",
            "stop"
        ],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
    // Exactly one place and one cancel reached the venue, and nothing else order-affecting:
    // Stop's cancel everything is explicit (decision 0165) and names nothing, the order having
    // ended.
    let sent = methods(&stub);
    let count = |m: &str| sent.iter().filter(|s| s.as_str() == m).count();
    assert_eq!(count("order.create"), 1, "{sent:?}");
    assert_eq!(count("order.cancel"), 1, "{sent:?}");
    assert_eq!(sent.last().map(String::as_str), Some("order.cancel"));
    assert_eq!(
        count("order.cancel_all") + count("order.cancel_batch") + count("order.modify"),
        0,
        "{sent:?}"
    );
    assert_eq!(count("order.cancel_on_disconnect"), 1, "{sent:?}");
    assert_eq!(stub.connections().len(), 1);
    // The order: post-only, priced 3% under the fixture's best bid of 62000.2 on the 0.1 tick
    // (60140.1 after the floor), sized to the test's $11 --order-usd on the 0.00001 step: 18
    // lots (the $20 resting cap would admit 33).
    let create = stub.connections()[0]
        .received
        .iter()
        .find_map(|f| match f {
            Frame::Text(t) if t.contains("order.create") => serde_json::from_str::<Value>(t).ok(),
            _ => None,
        })
        .unwrap();
    assert_eq!(create["params"]["instruction"], "POST_ONLY");
    assert_eq!(create["params"]["side"], "BUY");
    assert_eq!(create["params"]["price"], "60140.1");
    assert_eq!(create["params"]["size"], "0.00018");
    // The resting cap is in lots at the order's price ($20 at 60140.1: 33 lots), where it
    // rests; the inventory cap at the highest of that price, the bid and the ask ($50 at 62000.5: 80
    // lots, not the 83 at the order's price), so a position is never worth more than the cap
    // at the market.
    assert!(
        printed.contains("caps: resting 33 lots per side, inventory 80 lots"),
        "{printed}"
    );
    // The steps print what the owner needs.
    assert!(
        printed.contains("TESTNET a loopback test stub"),
        "{printed}"
    );
    assert!(printed.contains("OWNER-ASSISTED testnet run"), "{printed}");
    assert!(
        printed.contains("SEED position 0 lots seeded by the trustworthy resync (decision 0094)"),
        "{printed}"
    );
    assert!(
        printed.contains(
            "cancel all: 0 cancels sent (explicit cancels of our orders, no instrument \
             cancel-all: no trustworthy resync requested at least the venue's snapshot lag bound"
        ),
        "{printed}"
    );
    assert!(
        printed.contains("DONE ok places sent 1 cancels sent 1"),
        "{printed}"
    );
    // At Stop, once its cancels were answered, GET /positions is compared with the registry's
    // position on every run, fills or not (FBC-hpg6), before the stop line (the market still leased).
    let stop_line = printed.find("STEP stop").unwrap();
    let check = printed
        .find("POSITION at Stop: +")
        .unwrap_or_else(|| panic!("no Stop comparison:\n{printed}"));
    assert!(check < stop_line, "{printed}");
    assert!(
        printed[check..]
            .lines()
            .next()
            .unwrap()
            .contains("GET /positions 0 lots, the registry 0 lots (0 fills applied): they agree"),
        "{printed}"
    );
    assert_eq!(printed.matches("POSITION ").count(), 1, "{printed}");
    // After Stop the session drains then stops (decision 0169 item 9): its DRAIN line follows
    // STEP stop and comes before DONE, and the drain's own close is told as no reconnect.
    let drain_at = drain_line(&printed);
    let done_at = printed.find("DONE ok").unwrap();
    assert!(stop_line < drain_at && drain_at < done_at, "{printed}");
    assert!(
        printed[drain_at..]
            .lines()
            .next()
            .unwrap()
            .ends_with(" frames and HTTP answers handed on after Stop"),
        "{printed}"
    );
    assert!(
        !printed[stop_line..].contains("reconnects, logs in and arms again"),
        "{printed}"
    );
    // The touch was read twice: to price the order, and just before the place.
    assert!(printed.contains("BBO again bid 62000.2"), "{printed}");
    let book = format!("GET /v1/orderbook/{MARKET}?depth=15");
    assert_eq!(
        stub.http_requests().iter().filter(|r| **r == book).count(),
        2
    );
    // No credential, and not the session token, appears in what it printed.
    let (account, key) = synthetic();
    let lower = printed.to_ascii_lowercase();
    for secret in [&account, &key, &TOKEN.to_owned()] {
        let bare = secret.trim_start_matches("0x").to_ascii_lowercase();
        assert!(
            !lower.contains(&bare),
            "a credential was printed:\n{printed}"
        );
    }
}

#[tokio::test]
async fn a_mark_write_slower_than_the_step_timeout_fails_no_test() {
    // FBC-pr6l: a loaded machine's write of the client-id high-water mark can outlast the step
    // timeout, the wait a run gives it. In a test build only a write a test holds is bounded by
    // that wait. Here, at a one-second step timeout, the write takes a second and a half: the
    // order is placed and cancelled as at full speed.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(script(Arc::clone(&placed)), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 1;
    let wait = Duration::from_secs(opts.step_timeout_secs);
    testnet::held_writes::slow(&opts.lease_dir, wait + wait / 2);
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(report.ok, "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
    assert!(
        printed.contains("MARK client-id high-water mark"),
        "{printed}"
    );
    assert_eq!(testnet::held_writes::started(&opts.lease_dir), 1);
}

#[tokio::test]
async fn a_mark_write_past_the_step_timeout_places_nothing() {
    // FBC-pr6l: the rule a run keeps, in the run's own configuration. The write of the mark is
    // held past the step timeout, the wait the run gives it: nothing is placed, and the run is
    // not ok.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(script(Arc::clone(&placed)), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 1;
    let held = testnet::held_writes::hold(&opts.lease_dir);
    let (report, printed) = run_against(&opts).await;
    held.release();
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the high-water mark's write did not finish in time; nothing placed"),
        "{printed}"
    );
    assert_eq!(report.places_sent, 0, "{printed}");
    let sent = methods(&stub);
    assert!(!sent.iter().any(|m| m == "order.create"), "{sent:?}");
    assert!(!printed.contains("MARK client-id"), "{printed}");
}

#[tokio::test]
async fn an_unanswered_auth_frame_times_out_the_login_and_stops_with_nothing_placed() {
    // The login answers over HTTP, but the auth frame is never acknowledged.
    let script = WsScript::new(vec![Step::Accept, Step::Read { conn: 0 }]);
    let stub = StubServer::start(script, routes()).await.unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 1;
    let (report, printed) = run_against(&opts).await;
    assert!(!report.ok, "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
    assert!(printed.contains("TIMEOUT login"), "{printed}");
    assert_eq!(steps(&printed), ["stop"], "{printed}");
    // No resync showed the account's open orders: no cancel-all, nothing to cancel.
    assert!(printed.contains("cancel all: 0 cancels sent"), "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
    // Reviewer B's RB114-16: whether the auth frame went out before the one-second step
    // timeout depends on the machine's load (the HTTP login and the connect come first), so
    // the test holds either way: nothing but the auth frame was sent, never more than once.
    let sent = methods(&stub);
    assert!(
        sent.len() <= 1 && sent.iter().all(|m| m == "auth"),
        "{sent:?}"
    );
}

/// What the venue answers an order query (`GET /orders-history`) about the placed order.
#[derive(Clone, Copy, Debug, PartialEq)]
enum History {
    /// One row: the order under [`VID`], OPEN, nothing of it filled.
    Resting,
    /// One row: the order under [`VID`], CLOSED by USER_CANCELED with nothing filled.
    Ended,
    /// No row.
    Absent,
    /// HTTP 500.
    Error,
}

/// The one row, in the shape of `fixtures/paradex/exec/rest-orders-history-*.json`, of the order
/// the stub saw placed under [`VID`], `status` and ended for `reason`, nothing of it filled.
fn history_row(status: &str, reason: &str, placed: &Placed) -> String {
    let row = json!({
        "id": VID, "client_id": placed.cid, "market": MARKET, "side": "BUY", "type": "LIMIT",
        "instruction": "POST_ONLY", "price": placed.price, "size": placed.size,
        "remaining_size": placed.size, "status": status, "cancel_reason": reason, "flags": [],
        "avg_fill_price": "", "seq_no": 45, "stp": "EXPIRE_TAKER", "trigger_price": "0",
    });
    json!({"next": null, "prev": null, "results": [row]}).to_string()
}

/// `GET /orders-history`'s answer about the order the stub saw placed, as `history` says.
fn history_answer(history: History, placed: &Placed) -> HttpReply {
    match history {
        History::Resting => reply(200, history_row("OPEN", "", placed)),
        History::Ended => reply(200, history_row("CLOSED", "USER_CANCELED", placed)),
        History::Absent => reply(200, r#"{"next":null,"prev":null,"results":[]}"#),
        History::Error => reply(500, r#"{"error":"INTERNAL_ERROR","message":"a stub"}"#),
    }
}

/// Each order query the stub answered: its query string, and whether the order socket's latest
/// connection was still open then, with no close frame from the session ([`socket_open`]).
type Asked = Arc<Mutex<Vec<(String, bool)>>>;

/// Whether the latest connection of `view` is open, with no close frame from the session.
fn socket_open(view: &ConnectionsView) -> bool {
    view.connections()
        .last()
        .is_some_and(|conn| conn.open && !conn.client_closed)
}

/// [`routes`] with `GET /orders-history` answering `history` about the order `placed`, each
/// query recorded in `asked` against the stub's connections `conns`.
fn routes_asked(
    history: History,
    placed: Arc<Mutex<Placed>>,
    asked: Asked,
    conns: Arc<OnceLock<ConnectionsView>>,
) -> HttpRouter {
    routes().route_fn(
        Method::GET,
        PathPattern::exact("/v1/orders-history"),
        move |req| {
            let open = conns.get().is_some_and(socket_open);
            let query = req.query.clone().unwrap_or_default();
            asked.lock().unwrap().push((query, open));
            history_answer(history, &placed.lock().unwrap())
        },
    )
}

/// [`responder`]'s answers, the place taken and never answered.
fn respond_unacked(
    placed: Arc<Mutex<Placed>>,
) -> impl Fn(&Frame) -> Result<Vec<Frame>, String> + Send + Sync + 'static {
    let answer = respond_full(
        placed,
        Arc::new(Vec::new()),
        End::Canceled,
        End::Canceled,
        Arc::new(Vec::new()),
        Arc::new(Vec::new()),
    );
    move |frame| {
        let frames = answer(frame)?;
        let placed = matches!(frame, Frame::Text(t) if t.contains(r#""order.create""#));
        Ok(if placed { Vec::new() } else { frames })
    }
}

/// What a run whose place is never acknowledged did.
struct Unacked {
    report: trade::Report,
    printed: String,
    /// The order frames the session sent on the socket, in order: every `order.` method but the
    /// cancel-on-disconnect arm, with its params.
    sent: Vec<(String, Value)>,
    /// Each order query the stub answered ([`Asked`]).
    asked: Vec<(String, bool)>,
    placed: Placed,
}

/// The order frames `stub` received: every `order.` method but the cancel-on-disconnect arm,
/// with its params, in order.
fn order_frames(stub: &StubServer) -> Vec<(String, Value)> {
    stub.connections()
        .iter()
        .flat_map(|c| c.received.iter())
        .filter_map(|f| match f {
            Frame::Text(t) => serde_json::from_str::<Value>(t).ok(),
            Frame::Binary(_) => None,
        })
        .map(|v| {
            (
                v["method"].as_str().unwrap_or("").to_owned(),
                v["params"].clone(),
            )
        })
        .filter(|(m, _)| m.starts_with("order.") && m != "order.cancel_on_disconnect")
        .collect()
}

/// Runs testnet_trade against a stub that never acknowledges the place and answers an order
/// query as `history` says, with a step timeout of `timeout` seconds; `frames` frames come in on
/// the socket.
async fn run_unacked(history: History, timeout: u64, frames: usize) -> Unacked {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = Responder::new(respond_unacked(Arc::clone(&placed)));
    let mut script = vec![Step::Accept];
    script.extend((0..frames).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    run_unacked_on(script, placed, history, timeout).await
}

/// A stub on a thread and a runtime of its own, so a responder that waits holds nothing of the
/// run: both end once the sender handed back with it is dropped.
async fn stub_apart(
    script: WsScript,
    routes: HttpRouter,
) -> (StubServer, tokio::sync::oneshot::Sender<()>) {
    let (hand, started) = tokio::sync::oneshot::channel();
    let (running, done) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let _ = hand.send(StubServer::start(script, routes).await.unwrap());
            let _ = done.await;
        });
    });
    (started.await.unwrap(), running)
}

/// Runs testnet_trade against a stub playing `script`, whose responders keep the order placed in
/// `placed`, and answering an order query as `history` says, with a step timeout of `timeout`
/// seconds.
async fn run_unacked_on(
    script: Vec<Step>,
    placed: Arc<Mutex<Placed>>,
    history: History,
    timeout: u64,
) -> Unacked {
    let asked: Asked = Arc::default();
    let conns = Arc::new(OnceLock::new());
    let routes = routes_asked(
        history,
        Arc::clone(&placed),
        Arc::clone(&asked),
        Arc::clone(&conns),
    );
    let (stub, _running) = stub_apart(WsScript::new(script), routes).await;
    let _ = conns.set(stub.connections_view());
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = timeout;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    let sent = order_frames(&stub);
    let asked = asked.lock().unwrap().clone();
    let placed = std::mem::take(&mut *placed.lock().unwrap());
    Unacked {
        report,
        printed,
        sent,
        asked,
        placed,
    }
}

/// The order the stub saw placed, as the run names one possibly live on the venue.
fn possibly_live(placed: &Placed) -> String {
    format!(
        "possibly live on Paradex: BUY {} at {} on {MARKET}, client id {}; check Paradex and \
         cancel it by hand",
        placed.size, placed.price, placed.cid
    )
}

/// Asserts what every run whose place was never acknowledged holds to: it fails, it goes on to
/// Stop from the place, it places once and never again (decision 0005), and it asks Paradex
/// about the order once, by its client id, while the order socket is open.
fn asked_once_and_never_placed_again(run: &Unacked) {
    let Unacked { printed, .. } = run;
    assert!(!run.report.ok, "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
    assert_eq!(
        steps(printed),
        ["login", "arm", "resync", "start", "place", "stop"],
        "{printed}"
    );
    let creates = run.sent.iter().filter(|(m, _)| m == "order.create").count();
    assert_eq!(creates, 1, "{:?}", run.sent);
    assert_eq!(run.report.places_sent, 1, "{printed}");
    assert_eq!(run.asked.len(), 1, "{:?}:\n{printed}", run.asked);
    let (query, open) = &run.asked[0];
    assert!(
        query
            .split('&')
            .any(|p| p == format!("client_id={}", run.placed.cid)),
        "{query}"
    );
    assert!(open, "the query came after the close:\n{printed}");
    assert!(
        printed.contains("NOTE asking Paradex about our order (client id sequence "),
        "{printed}"
    );
    assert!(!printed.contains("FBC-m8vm"), "{printed}");
}

/// Asserts the run ended naming the order possibly live on the venue, with why it may rest, and
/// that nothing but the place went out on the socket.
fn named_possibly_live(run: &Unacked) {
    let Unacked { printed, .. } = run;
    assert_eq!(run.sent.len(), 1, "{:?}", run.sent);
    assert_eq!(run.report.cancels_sent, 0, "{printed}");
    let stop = printed.find("STEP stop").unwrap();
    let why = printed
        .find(
            "NOTE 1 orders still unacknowledged: each may rest on Paradex, since the session's \
             stop closes its connection with a close frame, which a venue may read as a graceful \
             close that cancels nothing (decisions 0160, 0169); check Paradex and cancel it by \
             hand",
        )
        .unwrap_or_else(|| panic!("why the order may rest is not said:\n{printed}"));
    assert!(why < stop, "{printed}");
    let named = format!(
        "NOTE an order of ours did not end cancelled: venue order none is Unknown; {}",
        possibly_live(&run.placed)
    );
    let named = printed
        .find(&named)
        .unwrap_or_else(|| panic!("no line {named:?}:\n{printed}"));
    assert!(
        drain_line(printed) < named && named < printed.find("DONE failed").unwrap(),
        "{printed}"
    );
}

#[tokio::test]
async fn an_unacknowledged_place_shown_resting_is_cancelled_by_its_venue_id_before_the_close() {
    // Nothing answers the place. With the step timeout at 10 s the session's own request
    // deadline (5 s) reports it Unknown, which ends the ack's wait; at 2 s the wait ends first,
    // and the ladder's intent timeout, no longer than the step timeout, moves the order to
    // Unknown. Either way Stop's pass of the ladder asks Paradex about it, the answer shows it
    // resting under its venue id, and Stop's cancel of it is built, sent, acknowledged and seen
    // to end it, all before the session closes. The run still fails: the place was never
    // acknowledged.
    for timeout in [10, 2] {
        let run = run_unacked(History::Resting, timeout, 8).await;
        let Unacked { printed, sent, .. } = &run;
        asked_once_and_never_placed_again(&run);
        let how = if timeout == 10 {
            "the place came back Unknown"
        } else {
            "TIMEOUT ack"
        };
        assert!(printed.contains(how), "{how}:\n{printed}");
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert_eq!(sent[1].0, "order.cancel", "{sent:?}");
        assert_eq!(sent[1].1["id"], VID, "{sent:?}");
        assert_eq!(run.report.cancels_sent, 1, "{printed}");
        assert!(printed.contains("shows it resting"), "{printed}");
        assert!(printed.contains("cancel all: 1 cancels sent"), "{printed}");
        // Nothing is left to check by hand (that Stop waits for the cancel's answer and the
        // order's end: `stop_waits_for_its_cancels_answer_and_the_orders_end_before_the_close`).
        for left in [
            "orders still unacknowledged",
            "possibly live",
            "did not end cancelled",
        ] {
            assert!(!printed.contains(left), "{left}:\n{printed}");
        }
    }
}

#[tokio::test]
async fn an_unacknowledged_place_shown_ended_is_said_ended_and_nothing_cancels_it() {
    let run = run_unacked(History::Ended, 2, 7).await;
    let Unacked { printed, sent, .. } = &run;
    asked_once_and_never_placed_again(&run);
    assert!(
        printed.contains("shows it ended: cancelled (Requested)"),
        "{printed}"
    );
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(run.report.cancels_sent, 0, "{printed}");
    for left in [
        "orders still unacknowledged",
        "possibly live",
        "did not end cancelled",
    ] {
        assert!(!printed.contains(left), "{left}:\n{printed}");
    }
}

#[tokio::test]
async fn an_unacknowledged_place_the_history_does_not_list_is_named_possibly_live() {
    // fbc-oms ends no order on one answer that does not list it: the history may lag the order
    // (decisions 0005, 0109), so the run says so and names it.
    let run = run_unacked(History::Absent, 2, 7).await;
    asked_once_and_never_placed_again(&run);
    assert!(
        run.printed
            .contains("does not list it: it never arrived, or the history lags it"),
        "{}",
        run.printed
    );
    named_possibly_live(&run);
}

#[tokio::test]
async fn an_unanswered_place_whose_query_fails_is_named_possibly_live_for_the_owner_to_cancel() {
    // Everything is answered but the place, and the order query fails (HTTP 500): the ack step
    // times out, no cancel can name the order, since Paradex takes none by client id before the
    // acknowledgement, and nothing shows how it stands. It may rest: the session's stop closes
    // its connection with a close frame, which a venue may read as a graceful close that cancels
    // nothing (decisions 0160, 0169), so no line leaves it to cancel-on-disconnect.
    let run = run_unacked(History::Error, 2, 7).await;
    let printed = &run.printed;
    asked_once_and_never_placed_again(&run);
    assert!(printed.contains("TIMEOUT ack"), "{printed}");
    assert!(
        printed.contains(
            "NOTE the order's fate is not known: Stop asks Paradex about it by its client id \
             before the session closes and cancels it if it rests, and nothing places it again \
             (decision 0005). One still unacknowledged then may rest, since the session's stop \
             closes its connection with a close frame, which a venue may read as a graceful close \
             that cancels nothing (decisions 0160, 0169); check Paradex and cancel it by hand"
        ),
        "{printed}"
    );
    assert!(
        printed.contains("1 orders not yet acknowledged"),
        "{printed}"
    );
    assert!(printed.contains("gave no answer: Unknown"), "{printed}");
    // No line but the arm's own names cancel-on-disconnect, which nothing is left to.
    let named: Vec<&str> = printed
        .lines()
        .filter(|l| l.contains("cancel-on-disconnect"))
        .collect();
    assert!(
        named.len() == 1 && named[0].starts_with("STEP arm"),
        "{named:?}"
    );
    assert!(
        printed.contains(
            "cancel all: 0 cancels sent (explicit cancels of our orders, no instrument cancel-all"
        ),
        "{printed}"
    );
    named_possibly_live(&run);
}

/// Runs testnet_trade as [`run_unacked_on`] does, its REST served apart from the order socket's
/// stub ([`rest_server`]), so an answer held back on one holds nothing of the other: each
/// request is answered by `rest`, given its path, which answers `/v1/orders-history` itself.
async fn run_apart<A, F>(
    script: Vec<Step>,
    placed: Arc<Mutex<Placed>>,
    timeout: u64,
    rest: A,
) -> Unacked
where
    A: Fn(String) -> F + Clone + Send + 'static,
    F: Future<Output = Vec<u8>> + Send + 'static,
{
    let (stub, _running) = stub_apart(WsScript::new(script), HttpRouter::new()).await;
    let asked: Asked = Arc::default();
    let (conns, heard) = (stub.connections_view(), Arc::clone(&asked));
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = timeout;
    opts.rest_url = rest_server(move |line: String| {
        let target = line.split(' ').nth(1).unwrap_or("");
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        if path == "/v1/orders-history" {
            let query = (query.to_owned(), socket_open(&conns));
            heard.lock().unwrap().push(query);
        }
        rest(path.to_owned())
    })
    .await;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    let asked = asked.lock().unwrap().clone();
    Unacked {
        report,
        printed,
        sent: order_frames(&stub),
        asked,
        placed: std::mem::take(&mut *placed.lock().unwrap()),
    }
}

/// `frames` steps answering connection `conn`'s frames with `with`.
fn answered(conn: usize, with: &Responder, frames: usize) -> impl Iterator<Item = Step> {
    let with = with.clone();
    (0..frames).map(move |_| Step::Respond {
        conn,
        with: with.clone(),
    })
}

/// The milliseconds since the start on the line of `printed` that starts with `said`.
fn line_ms(printed: &str, said: &str) -> u64 {
    let line = printed.lines().find(|l| l.starts_with(said));
    let line = line.unwrap_or_else(|| panic!("no line {said:?}:\n{printed}"));
    let at = line.split_whitespace().find_map(|w| w.strip_prefix('+'));
    at.unwrap().trim_end_matches("ms").parse().unwrap()
}

#[tokio::test]
async fn an_unanswered_place_and_query_end_within_the_step_timeout_named_possibly_live() {
    // Neither the place nor the order query is ever answered: Stop waits for either at most the
    // step timeout, then says the order may rest and ends.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = Responder::new(respond_unacked(Arc::clone(&placed)));
    let mut script = vec![Step::Accept];
    script.extend(answered(0, &with, 7));
    let run = run_apart(script, placed, 2, |path| async move {
        if path == "/v1/orders-history" {
            return std::future::pending().await;
        }
        flat_rest(&path)
    })
    .await;
    asked_once_and_never_placed_again(&run);
    assert!(!run.printed.contains("gave no answer"), "{}", run.printed);
    named_possibly_live(&run);
    // From the ack's timeout to the end of Stop: its one wait of 2 s, with room for a loaded
    // host, and never a second one.
    let waited = line_ms(&run.printed, "STEP stop") - line_ms(&run.printed, "TIMEOUT ack");
    assert!(
        (2_000..4_000).contains(&waited),
        "{waited}:\n{}",
        run.printed
    );
}

/// What the stub answers Stop's cancel of the order the query showed resting.
#[derive(Clone, Copy, Debug, PartialEq)]
enum StopCancel {
    /// Queued and then ended by it, 700 ms after it came in.
    Late,
    /// Nothing.
    Unanswered,
    /// An error of the venue's refusing it; the order stays.
    Refused,
    /// The order's fill, its end with nothing open, and then that error: a fill came first.
    FilledFirst,
}

/// Runs testnet_trade against a stub that never acknowledges the place, shows its order resting
/// when asked, and answers Stop's cancel of it as `cancel` says, with a step timeout of 2 s.
/// `GET /positions` shows what filled.
async fn run_shown_resting(cancel: StopCancel) -> Unacked {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let answer = respond_unacked(Arc::clone(&placed));
    let order = Arc::clone(&placed);
    let with = Responder::new(move |frame| {
        let frames = answer(frame)?;
        let req: Value = match frame {
            Frame::Text(text) => serde_json::from_str(text).map_err(|e| e.to_string())?,
            Frame::Binary(_) => return Ok(frames),
        };
        if req["method"] != "order.cancel" {
            return Ok(frames);
        }
        let refused = Frame::text(
            json!({"jsonrpc": "2.0", "error": {"code": 100, "message": "a stub"}, "id": req["id"]})
                .to_string(),
        );
        Ok(match cancel {
            StopCancel::Late => {
                // The stub has a thread of its own, so this holds nothing of the run.
                std::thread::sleep(Duration::from_millis(700));
                frames
            }
            StopCancel::Unanswered => Vec::new(),
            StopCancel::Refused => vec![refused],
            StopCancel::FilledFirst => {
                let p = order.lock().unwrap();
                let filled = order_ended(End::Filled, 1, 5_001, VID, &p.cid, &p.price, &p.size);
                vec![
                    Frame::Binary(fill_event(5_000, VID, &p.cid, &p.price)),
                    Frame::Binary(filled),
                    refused,
                ]
            }
        })
    });
    let mut script = vec![Step::Accept];
    script.extend(answered(0, &with, 8));
    let shown = Arc::clone(&placed);
    let asked = Arc::new(AtomicU64::new(0));
    let run = run_apart(script, placed, 2, move |path| {
        let body = match path.as_str() {
            "/v1/orders-history" => {
                asked.fetch_add(1, Ordering::SeqCst);
                history_row("OPEN", "", &shown.lock().unwrap()).into_bytes()
            }
            // Stop's own read, after the query.
            "/v1/positions"
                if cancel == StopCancel::FilledFirst && asked.load(Ordering::SeqCst) > 0 =>
            {
                position_answer("0.00001").into_bytes()
            }
            _ => flat_rest(&path),
        };
        async move { body }
    })
    .await;
    asked_once_and_never_placed_again(&run);
    let Unacked { printed, sent, .. } = &run;
    // One cancel, by the venue id the answer gave, never sent again.
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[1].0, "order.cancel", "{sent:?}");
    assert_eq!(sent[1].1["id"], VID, "{sent:?}");
    assert_eq!(run.report.cancels_sent, 1, "{printed}");
    run
}

#[tokio::test]
async fn stop_waits_for_its_cancels_answer_and_the_orders_end_before_the_close() {
    // Nothing of the cancel's answer is there when Stop asks for the positions, which are
    // answered at once: Stop waits for it, and for the order event ending the order, first.
    let run = run_shown_resting(StopCancel::Late).await;
    let printed = &run.printed;
    assert!(
        printed.contains("DRAIN 0 frames and HTTP answers handed on after Stop"),
        "{printed}"
    );
    for left in ["possibly live", "did not end cancelled", "TIMEOUT stop"] {
        assert!(!printed.contains(left), "{left}:\n{printed}");
    }
}

#[tokio::test]
async fn an_order_shown_resting_whose_cancel_is_refused_or_unanswered_is_named_possibly_live() {
    for cancel in [StopCancel::Refused, StopCancel::Unanswered] {
        let run = run_shown_resting(cancel).await;
        let printed = &run.printed;
        let said = match cancel {
            StopCancel::Refused => "came back Rejected",
            _ => "a Stop cancel's acknowledgement did not happen within 2 s",
        };
        assert!(printed.contains(said), "{cancel:?}:\n{printed}");
        let named = format!(
            "NOTE an order of ours did not end cancelled: venue order {VID} is Open; {}",
            possibly_live(&run.placed)
        );
        assert!(
            printed.contains(&named),
            "{cancel:?}: {named:?}:\n{printed}"
        );
    }
}

#[tokio::test]
async fn a_fill_that_comes_before_stops_cancel_fails_the_run_and_is_not_called_possibly_live() {
    let run = run_shown_resting(StopCancel::FilledFirst).await;
    let printed = &run.printed;
    for said in [
        "NOTE a fill: ",
        "NOTE an order of ours ended at Stop without being cancelled: Filled",
        "NOTE the inventory moved from 0 to 1 lots during the run: a fill happened",
    ] {
        assert!(printed.contains(said), "{said:?}:\n{printed}");
    }
    assert!(!printed.contains("possibly live"), "{printed}");
}

#[tokio::test]
async fn an_order_shown_resting_once_stops_wait_is_over_is_cancelled_before_the_close() {
    // The answer comes only once Stop, its wait over, reads the positions, whose answer waits
    // for it: the session is still open, so the order is cancelled then, once, and seen to end.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = Responder::new(respond_unacked(Arc::clone(&placed)));
    let mut script = vec![Step::Accept];
    script.extend(answered(0, &with, 8));
    let shown = Arc::clone(&placed);
    let (compares, answers) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let reads = Arc::new(AtomicU64::new(0));
    let run = run_apart(script, placed, 2, move |path| {
        let (shown, reads) = (Arc::clone(&shown), Arc::clone(&reads));
        let (compares, answers) = (Arc::clone(&compares), Arc::clone(&answers));
        async move {
            if path == "/v1/orders-history" {
                compares.notified().await;
                answers.notify_one();
                return history_row("OPEN", "", &shown.lock().unwrap()).into_bytes();
            }
            // The first read of the positions is the resync's, the second Stop's own.
            if path == "/v1/positions" && reads.fetch_add(1, Ordering::SeqCst) == 1 {
                compares.notify_one();
                answers.notified().await;
                // Time for the session to read the query's answer.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            flat_rest(&path)
        }
    })
    .await;
    asked_once_and_never_placed_again(&run);
    let Unacked { printed, sent, .. } = &run;
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[1].0, "order.cancel", "{sent:?}");
    assert_eq!(sent[1].1["id"], VID, "{sent:?}");
    assert_eq!(run.report.cancels_sent, 1, "{printed}");
    for said in [
        "NOTE 1 orders still unacknowledged: ",
        "shows it resting",
        "NOTE 1 of the orders left unacknowledged were shown resting since, and Stop's cancels \
         ended them: nothing of them is left to cancel by hand",
        "cancel all: 1 cancels sent",
    ] {
        assert!(printed.contains(said), "{said:?}:\n{printed}");
    }
    for left in ["possibly live", "did not end cancelled"] {
        assert!(!printed.contains(left), "{left}:\n{printed}");
    }
}

#[tokio::test]
async fn a_place_whose_connection_dropped_is_asked_about_once_the_session_places_again() {
    // The connection drops with the place unanswered, and the next one's login is answered only
    // after the ack's wait, so Stop begins with no connection to ask over. The ladder asks about
    // an order once (decision 0005), so Stop keeps that question until the session places again:
    // that connection's resync lists no open order, Paradex's answer shows the order resting,
    // and it is cancelled on that connection.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let answer = Arc::new(respond_unacked(Arc::clone(&placed)));
    let first = {
        let answer = Arc::clone(&answer);
        Responder::new(move |frame| answer(frame))
    };
    let next = Responder::new(move |frame| {
        if matches!(frame, Frame::Text(t) if t.contains(r#""method":"auth""#)) {
            // Past the ack's 3 s from the place, and well within Stop's after it. The stub has
            // a thread of its own, so this holds nothing of the run.
            std::thread::sleep(Duration::from_millis(3_300));
        }
        answer(frame)
    });
    let mut script = vec![Step::Accept];
    script.extend((0..7).map(|_| Step::Respond {
        conn: 0,
        with: first.clone(),
    }));
    script.extend([Step::Close { conn: 0 }, Step::Accept]);
    // auth, four subscriptions, the arm and the cancel.
    script.extend((0..7).map(|_| Step::Respond {
        conn: 1,
        with: next.clone(),
    }));
    let run = run_unacked_on(script, placed, History::Resting, 3).await;
    let Unacked { printed, sent, .. } = &run;
    asked_once_and_never_placed_again(&run);
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[1].0, "order.cancel", "{sent:?}");
    assert_eq!(sent[1].1["id"], VID, "{sent:?}");
    assert!(!printed.contains("possibly live"), "{printed}");
}

#[tokio::test]
async fn a_place_whose_connection_never_comes_back_is_named_possibly_live_and_said_not_asked_about()
{
    let placed = Arc::new(Mutex::new(Placed::default()));
    let answer = Responder::new(respond_unacked(Arc::clone(&placed)));
    let mut script = vec![Step::Accept];
    script.extend((0..7).map(|_| Step::Respond {
        conn: 0,
        with: answer.clone(),
    }));
    // Nothing completes another connection's upgrade.
    script.push(Step::Close { conn: 0 });
    let run = run_unacked_on(script, placed, History::Resting, 2).await;
    let Unacked { printed, sent, .. } = &run;
    assert!(!run.report.ok, "{printed}");
    assert!(run.asked.is_empty(), "{:?}:\n{printed}", run.asked);
    assert_eq!(sent.len(), 1, "{sent:?}");
    for said in [
        "NOTE 1 orders still unacknowledged: each may rest on Paradex, since no question about it \
         went out (the session had no connection that places to ask Paradex over, or did not send \
         it), and nothing shows how it stands; check Paradex and cancel it by hand",
        &possibly_live(&run.placed),
    ] {
        assert!(printed.contains(said), "{said:?}:\n{printed}");
    }
    assert!(printed.contains("DONE failed"), "{printed}");
}

/// Runs testnet_trade against a stub whose order event ends the placed order before any answer
/// to the place, and then drops the connection; the next one's resync still lists the order
/// resting, and an order query about it is answered as `history` says, `held` after it came in:
/// its report, what it printed, the order frames it sent, each query and the order.
async fn run_shown_resting_after_it_ended(history: History, held: Duration) -> Unacked {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    // The place, taken and answered by its order's end alone.
    let ends = {
        let placed = Arc::clone(&placed);
        let takes = respond_unacked(Arc::clone(&placed));
        Responder::new(move |frame| {
            takes(frame)?;
            let p = placed.lock().unwrap();
            let ended = order_closed_on(1, 5_001, VID, &p.cid, &p.price, &p.size);
            Ok(vec![Frame::Binary(ended)])
        })
    };
    let mut script = vec![Step::Accept];
    script.extend(answered(0, &with, 6));
    script.extend([
        Step::Respond {
            conn: 0,
            with: ends,
        },
        // The session has read the order's end before its connection drops.
        Step::Barrier { conn: 0 },
        Step::Close { conn: 0 },
        Step::Accept,
    ]);
    script.extend(answered(1, &with, 6));
    let shown = Arc::clone(&placed);
    run_apart(script, placed, 3, move |path| {
        let shown = Arc::clone(&shown);
        async move {
            let listed = |history| history_answer(history, &shown.lock().unwrap()).body;
            match path.as_str() {
                "/v1/orders-history" => {
                    tokio::time::sleep(held).await;
                    listed(history)
                }
                // The open orders lag: the placed order still rests there after its end.
                "/v1/orders" if !shown.lock().unwrap().cid.is_empty() => listed(History::Resting),
                _ => flat_rest(&path),
            }
        }
    })
    .await
}

/// The line naming the order `placed`, shown resting after it ended here, as one that may rest.
fn shown_resting_named(placed: &Placed) -> String {
    format!(
        "NOTE a resync showed an order of ours resting that had ended here, and no order query \
         has shown it ended: {}",
        possibly_live(placed)
    )
}

#[tokio::test]
async fn an_order_a_resync_shows_resting_after_it_ended_is_queried_and_named_unless_shown_ended() {
    // Decision 0080: the registry holds the order ended, so no cancel of it can be built; the
    // session tells it unprotected and the link asks about it, with no pass of the ladder. An
    // answer showing it ended settles it. One showing it resting, or not listing it, leaves it
    // possibly live, and the run names it, since Stop can send nothing for it.
    for history in [History::Ended, History::Resting, History::Absent] {
        let run = run_shown_resting_after_it_ended(history, Duration::ZERO).await;
        let Unacked { printed, sent, .. } = &run;
        assert!(!run.report.ok, "{history:?}:\n{printed}");
        assert_eq!(run.asked.len(), 1, "{history:?}: {:?}", run.asked);
        assert_eq!(sent.len(), 1, "{history:?}: {sent:?}");
        assert_eq!(sent[0].0, "order.create", "{history:?}: {sent:?}");
        assert!(
            printed.contains("the registry holds it ended or not at all"),
            "{history:?}:\n{printed}"
        );
        let answered = match history {
            History::Ended => "shows it ended: cancelled (Requested)",
            History::Resting => "shows it resting",
            _ => "does not list it, though a resync showed it resting: the history lags it",
        };
        assert!(printed.contains(answered), "{history:?}:\n{printed}");
        let named = shown_resting_named(&run.placed);
        assert_eq!(
            printed.contains(&named),
            history != History::Ended,
            "{history:?}: {named:?}:\n{printed}"
        );
        assert!(printed.contains("DONE failed"), "{history:?}:\n{printed}");
    }
}

#[tokio::test]
async fn stop_waits_for_the_answer_about_an_order_a_resync_showed_resting_after_it_ended() {
    // The query goes out within the ack's 3 s and is answered 3.7 s later: after Stop began and
    // before its own 3 s are over.
    let held = Duration::from_millis(3_700);
    let run = run_shown_resting_after_it_ended(History::Ended, held).await;
    let printed = &run.printed;
    let answer = "shows it ended: cancelled (Requested)";
    assert!(
        printed_before(printed, "TIMEOUT ack", answer)
            && printed_before(printed, answer, "STEP stop"),
        "{printed}"
    );
    assert!(!printed.contains("possibly live"), "{printed}");
}

#[tokio::test]
async fn a_clean_round_trip_whose_ended_order_a_reconnect_shows_resting_fails_and_names_it() {
    // Every step happened and the order ended cancelled. As Stop reads the positions, its
    // connection drops, and the next one's resync and the link's query both show the order
    // resting: that alone fails the run, which names the order.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let serves = Arc::clone(&placed);
    let (script, pusher) = WsScript::serving(move |_| responder(Arc::clone(&serves)));
    let stub = StubServer::start(script, HttpRouter::new()).await.unwrap();
    let mut opts = options(&stub, "10");
    let shown = Arc::clone(&placed);
    let asked = Arc::new(tokio::sync::Notify::new());
    let reads = Arc::new(AtomicU64::new(0));
    opts.rest_url = rest_server(move |line: String| {
        let (shown, pusher) = (Arc::clone(&shown), pusher.clone());
        let (asked, reads) = (Arc::clone(&asked), Arc::clone(&reads));
        async move {
            let target = line.split(' ').nth(1).unwrap_or("");
            let path = target.split('?').next().unwrap_or("");
            let resting = || history_row("OPEN", "", &shown.lock().unwrap()).into_bytes();
            match path {
                "/v1/orders-history" => {
                    asked.notify_one();
                    return resting();
                }
                "/v1/orders" if !shown.lock().unwrap().cid.is_empty() => return resting(),
                // The first read is the resync's, the second Stop's own.
                "/v1/positions" if reads.fetch_add(1, Ordering::SeqCst) == 1 => {
                    pusher.close(0).await.unwrap();
                    asked.notified().await;
                    // Time for the session to read the query's answer.
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                _ => {}
            }
            flat_rest(path)
        }
    })
    .await;
    let (report, printed) = run_against(&opts).await;
    assert!(stub.failures().is_empty(), "{:?}", stub.failures());
    assert_eq!(
        steps(&printed),
        [
            "login",
            "arm",
            "resync",
            "start",
            "place",
            "ack",
            "cancel",
            "cancel-ack",
            "closed",
            "stop"
        ],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
    let named = shown_resting_named(&placed.lock().unwrap());
    assert!(printed.contains(&named), "{named:?}:\n{printed}");
    assert!(!report.ok, "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
}

/// The client ids of the next `N` orders of account 1 in our namespace, under a lease of their
/// own.
fn minted<const N: usize>() -> [fbc_core::ClientOrderId; N] {
    use fbc_core::{AccountKey, CidMint, Namespace, NamespaceLease, WallNs};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    std::array::from_fn(|_| mint.mint().unwrap())
}

#[test]
fn a_question_counts_as_asked_unless_the_session_says_it_was_not_sent() {
    use fbc_core::{AckLevel, NotSentReason, RpcId, SubmitOutcome};
    use fbc_oms::LadderResolution;
    use link::{LadderCommand, LadderNote, Queried, QueryRead};
    let [cid, other] = minted();
    let query = |cid, rpc| LadderNote::Query {
        cid,
        rpc: RpcId(rpc),
        of: Queried::Ladder,
    };
    let answer = |rpc, read| LadderNote::QueryAnswer {
        cid,
        rpc: RpcId(rpc),
        of: Queried::Ladder,
        read,
        resolution: Some(LadderResolution::Inconclusive),
    };
    let not_sent = |rpc| {
        let why = SubmitOutcome::NotSent(NotSentReason::RateBudget);
        answer(rpc, QueryRead::Outcome(why))
    };
    let unsent = LadderNote::Unsent {
        cid,
        what: LadderCommand::Query,
        why: "Ended".to_owned(),
    };
    assert!(!trade::asked_about(&[], cid));
    assert!(!trade::asked_about(&[unsent], cid));
    assert!(!trade::asked_about(&[query(other, 1)], cid));
    assert!(!trade::asked_about(&[query(cid, 1), not_sent(1)], cid));
    // Waiting for its answer, or answered otherwise: it went out.
    assert!(trade::asked_about(&[query(cid, 1)], cid));
    assert!(trade::asked_about(
        &[query(cid, 1), query(other, 2), not_sent(2)],
        cid
    ));
    for read in [
        QueryRead::NotFound,
        QueryRead::Outcome(SubmitOutcome::Unknown),
        QueryRead::Outcome(SubmitOutcome::Accepted {
            ack: AckLevel::Provisional,
        }),
    ] {
        let notes = [query(cid, 1), answer(1, read)];
        assert!(trade::asked_about(&notes, cid), "{notes:?}");
    }
    // The run never says Paradex was asked when it was not.
    let said = trade::asked_text(&not_sent(1)).unwrap();
    assert_eq!(
        said,
        format!(
            "the question about our order (client id sequence {}) was not sent: RateBudget; it \
             stays in doubt, so it may rest",
            cid.seq()
        )
    );
}

#[test]
fn the_ladder_sends_no_cancel_by_client_id_within_the_longest_step_timeout() {
    // Stop runs the ladder for at most one step timeout: at the longest one the flag takes, an
    // order in doubt is asked about and named, as the module documentation says, and the
    // ladder's tombstone never comes due.
    let with = |secs: &str| {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&["--step-timeout", secs]));
        args::parse(argv)
    };
    let Ok(Parsed::Trade(longest)) = with("120") else {
        panic!("120 s is taken");
    };
    assert!(with("121").is_err());
    // With the session's own request deadline, which may come before Stop does.
    let longest = Duration::from_secs(longest.step_timeout_secs) + Duration::from_secs(5);
    assert!(trade::MAX_UNKNOWN > longest);
}

#[tokio::test]
async fn a_mainnet_chain_id_or_url_is_refused_before_any_connection() {
    let stub = StubServer::start(WsScript::new(vec![]), routes())
        .await
        .unwrap();
    // The stub's own URLs, but the mainnet chain id.
    let opts = options(&stub, "10");
    let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let refused = trade::run(&opts, Some("PRIVATE_SN_PARACLEAR_MAINNET"), creds(), out)
        .await
        .unwrap_err();
    assert!(refused.contains("not the testnet chain id"), "{refused}");
    // Mainnet URLs, testnet chain: refused naming the URL.
    for (rest, ws, named) in [
        (
            "https://api.prod.paradex.trade/v1",
            "wss://ws.api.prod.paradex.trade/v1",
            "--rest-url",
        ),
        (
            "https://api.testnet.paradex.trade/v1",
            "wss://ws.api.prod.paradex.trade/v1",
            "--ws-url",
        ),
        (
            "http://api.testnet.paradex.trade/v1",
            "wss://ws.api.testnet.paradex.trade/v1",
            "--rest-url",
        ),
    ] {
        let mut opts = options(&stub, "10");
        opts.rest_url = rest.to_owned();
        opts.ws_url = ws.to_owned();
        let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
        let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
        assert!(refused.starts_with(named), "{refused}");
        assert!(refused.contains("testnet only"), "{refused}");
    }
    // Nothing connected: no socket, no HTTP request.
    assert!(stub.connections().is_empty());
    assert!(stub.http_requests().is_empty());
}

#[tokio::test]
async fn an_order_below_the_minimum_notional_is_refused_before_the_session_connects() {
    let stub = StubServer::start(WsScript::new(vec![]), routes())
        .await
        .unwrap();
    let opts = options(&stub, "100");
    let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    assert!(
        refused.contains("below the market's minimum $100"),
        "{refused}"
    );
    // Only the order book was read; no socket was opened and no login made.
    assert_eq!(
        stub.http_requests(),
        [format!("GET /v1/orderbook/{MARKET}?depth=15")]
    );
    assert!(stub.connections().is_empty());
}

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| (*a).to_owned()).collect()
}

const MARKET_ARGS: [&str; 21] = [
    "--sole-trader",
    "--namespace",
    "1",
    "--order-usd",
    "11",
    "--side",
    "buy",
    "--away-bps",
    "300",
    "--resting-cap-usd",
    "11",
    "--inventory-cap-usd",
    "50",
    "--market",
    "BTC-USD-PERP",
    "--tick",
    "0.1",
    "--step",
    "0.00001",
    "--min-notional",
    "10",
];

#[test]
fn the_command_line_defaults_to_testnet_and_refuses_mainnet_urls() {
    let Ok(Parsed::Trade(opts)) = args::parse(strings(&MARKET_ARGS)) else {
        panic!("the market flags parse");
    };
    assert_eq!(opts.rest_url, "https://api.testnet.paradex.trade/v1");
    assert_eq!(opts.ws_url, "wss://ws.api.testnet.paradex.trade/v1");
    assert_eq!((opts.side, opts.away_bps), (OrderSide::Buy, 300));
    // The leases and the client-id high-water mark default to a directory that outlives a
    // reboot, never the temporary directory.
    assert!(
        opts.lease_dir.ends_with(".fueledbychai/testnet_trade"),
        "{opts:?}"
    );
    for (flag, url) in [
        ("--rest-url", "https://api.prod.paradex.trade/v1"),
        ("--ws-url", "wss://ws.api.prod.paradex.trade/v1"),
        ("--rest-url", "https://user@api.testnet.paradex.trade/v1"),
        (
            "--rest-url",
            "https://api.testnet.paradex.trade.evil.example/v1",
        ),
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&[flag, url]));
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with(flag), "{flag} {url}: {err}");
    }
    // A loopback stub on one side only is refused too.
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&["--rest-url", "http://127.0.0.1:9/v1"]));
    assert!(
        args::parse(argv)
            .unwrap_err()
            .contains("one is a loopback stub")
    );
    // Every market flag is required, and the bounds hold.
    let mut argv = strings(&MARKET_ARGS);
    argv.remove(0);
    assert!(
        args::parse(argv)
            .unwrap_err()
            .starts_with("--sole-trader is required")
    );
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&[
        "--rest-url",
        "http://127.0.0.1:9/v1",
        "--ws-url",
        "ws://127.0.0.1:9/v1",
        "--socks5",
        "proxy.example:1080",
    ]));
    assert!(
        args::parse(argv)
            .unwrap_err()
            .starts_with("--socks5 with loopback stub URLs")
    );
    // The caps and the order's side and distance, too: the consumer's own, with no default.
    for missing in [
        "--market",
        "--tick",
        "--step",
        "--min-notional",
        "--resting-cap-usd",
        "--inventory-cap-usd",
        "--side",
        "--away-bps",
        "--order-usd",
        "--namespace",
    ] {
        let i = MARKET_ARGS.iter().position(|a| *a == missing).unwrap();
        let mut argv = strings(&MARKET_ARGS);
        argv.drain(i..i + 2);
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with(missing), "{err}");
    }
    for (flag, bad) in [
        ("--away-bps", "99"),
        ("--hold", "61"),
        ("--side", "both"),
        ("--resting-cap-usd", "0"),
        ("--inventory-cap-usd", "-50"),
        ("--namespace", "0"),
        ("--namespace", "65536"),
        // Above the $11 resting cap: the cap bounds the order.
        ("--order-usd", "12"),
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&[flag, bad]));
        assert!(args::parse(argv).unwrap_err().starts_with(flag));
    }
}

#[test]
fn the_guard_admits_only_the_testnet_chain_id() {
    let (rest, ws) = (args::TESTNET_REST, args::TESTNET_WS);
    assert_eq!(
        args::testnet_guard(rest, ws, None),
        Ok(args::Target::Testnet)
    );
    assert_eq!(
        args::testnet_guard(rest, ws, Some(TESTNET_CHAIN)),
        Ok(args::Target::Testnet)
    );
    // The testnet's chain is the one its GET /v1/system/config reports (starknet_chain_id),
    // PRIVATE_SN_PARACLEAR_TESTNET: signing for any other fails every login with HTTP 401
    // STARKNET_SIGNATURE_VERIFICATION_FAILED (the owner's first runs, 2026-10-09).
    assert_eq!(TESTNET_CHAIN, "PRIVATE_SN_PARACLEAR_TESTNET");
    // The same chain id as the Java library writes it (the decimal felt) and in hex.
    for chain in [
        "8458834024819506728615521019831122032732688838300959446835911345492",
        "0x505249564154455f534e5f50415241434c4541525f544553544e4554",
        "0X505249564154455F534E5F50415241434C4541525F544553544E4554",
    ] {
        assert_eq!(
            args::testnet_guard(rest, ws, Some(chain)),
            Ok(args::Target::Testnet),
            "{chain}"
        );
    }
    // Mainnet's, by name, in decimal and in hex; and anything else.
    for chain in [
        "PRIVATE_SN_PARACLEAR_MAINNET",
        "8458834024819506728615521019831122032732688838300957472069977523540",
        "0x505249564154455f534e5f50415241434c4541525f4d41494e4e4554",
        "0x1",
        "8458834024819506728615521019831122032732688838300959446835911345493",
        // The Java library's stale testnet default, which Paradex's testnet no longer is.
        "PRIVATE_SN_POTC_SEPOLIA",
        "7693264728749915528729180568779831130134670232771119425",
        "0x505249564154455f534e5f504f54435f5345504f4c4941",
        "",
    ] {
        let err = args::testnet_guard(rest, ws, Some(chain)).unwrap_err();
        assert!(err.contains("not the testnet chain id"), "{chain}: {err}");
    }
}

#[test]
fn help_names_the_environment_the_flags_and_every_line() {
    let parsed = args::parse(strings(&["--help"])).unwrap();
    assert_eq!(parsed, Parsed::Help);
    for word in [
        auth::ACCOUNT_VAR,
        auth::KEY_VAR,
        args::CHAIN_VAR,
        "PRIVATE_SN_PARACLEAR_TESTNET",
        // A refused login: the line, and the usual causes (FBC-x69b, the owner's first runs).
        "NOTE login refused",
        "a mainnet key on testnet",
        "an Ethereum address",
        "not onboarded",
        "--market",
        "--tick",
        "--step",
        "--min-notional",
        "--resting-cap-usd",
        "--inventory-cap-usd",
        "--side",
        "--away-bps",
        "--hold",
        "--step-timeout",
        "--rest-url",
        "--ws-url",
        "--socks5",
        "--lease-dir",
        "--sole-trader",
        "--namespace",
        "--order-usd",
        "BBO again",
        "STEP login",
        "STEP arm",
        "STEP resync",
        "STEP start",
        "STEP place",
        "STEP ack",
        "STEP cancel ",
        "STEP cancel-ack",
        "STEP closed",
        "STEP stop",
        // The session's drain after Stop (decision 0169).
        "DRAIN",
        "TIMEOUT",
        "DONE",
        // The position check (FBC-hpg6).
        "POSITION after the first fill",
        "POSITION re-read",
        "POSITION at Stop",
        "check the position by hand",
        "HALT",
    ] {
        assert!(USAGE.contains(word), "--help does not mention {word}");
    }
}

#[test]
fn credentials_come_from_the_two_variables_and_a_missing_one_is_named_not_shown() {
    let (account, key) = synthetic();
    let env = |a: Option<&str>, k: Option<&str>| {
        let (a, k) = (a.map(str::to_owned), k.map(str::to_owned));
        move |var: &str| match var {
            "PARADEX_ACCOUNT_ADDRESS" => a.clone(),
            "PARADEX_PRIVATE_KEY" => k.clone(),
            _ => None,
        }
    };
    let creds = auth::paradex_secrets(env(Some(&account), Some(&key))).unwrap();
    assert_eq!(creds.get(ACCOUNT_ADDRESS).unwrap().expose(), account);
    assert_eq!(creds.get(SIGNING_KEY).unwrap().expose(), key);
    assert!(!format!("{creds:?}").contains(&account[2..]));
    let err = auth::paradex_secrets(env(Some(&account), None)).unwrap_err();
    assert!(err.starts_with("PARADEX_PRIVATE_KEY is not set"), "{err}");
    assert!(!err.contains(&account[2..]));
    let err = auth::paradex_secrets(env(Some(""), Some(&key))).unwrap_err();
    assert!(
        err.starts_with("PARADEX_ACCOUNT_ADDRESS is not set"),
        "{err}"
    );
    assert!(!err.contains(&key[2..]));
}

#[tokio::test]
async fn a_run_without_the_sole_trader_confirmation_or_through_a_proxy_to_a_stub_is_refused() {
    let stub = StubServer::start(WsScript::new(vec![]), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.sole_trader = false;
    let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    assert!(
        refused.starts_with("--sole-trader is required"),
        "{refused}"
    );
    // A SOCKS5 proxy would reach its own host's loopback, not the stub on this machine.
    let mut opts = options(&stub, "10");
    opts.proxy = ProxyConfig::Socks5 {
        host: "127.0.0.1".to_owned(),
        port: 9,
    };
    let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    assert!(
        refused.starts_with("--socks5 with loopback stub URLs"),
        "{refused}"
    );
    assert!(stub.connections().is_empty());
    assert!(stub.http_requests().is_empty());
}

#[tokio::test]
async fn the_client_id_high_water_mark_is_read_before_minting_and_kept_after() {
    // A mark far above the wall-clock floor, as an earlier run would leave after its clock ran
    // ahead: the run mints above it and keeps the new mark before the place goes out.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(script(Arc::clone(&placed)), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let hwm = testnet::HighWater::at(&opts.lease_dir, fbc_core::Namespace::new(1));
    let mark = 1u64 << 60;
    hwm.write(mark).unwrap();
    let (report, printed) = run_against(&opts).await;
    assert!(report.ok, "{printed}");
    assert_eq!(hwm.read().unwrap(), mark + 1);
    // A mark that is not a number is refused before anything is sent.
    fs::write(
        opts.lease_dir.join("cid-high-water-account-1-ns-1"),
        "not a number",
    )
    .unwrap();
    let dir = opts.lease_dir.clone();
    let stub = StubServer::start(WsScript::new(vec![]), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.lease_dir = dir;
    let out: testnet::Out = Rc::new(RefCell::new(Vec::<u8>::new()));
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    assert!(refused.contains("not a high-water mark"), "{refused}");
    assert!(stub.connections().is_empty());
}

#[test]
fn the_resync_the_run_seeds_from_is_the_latest() {
    use fbc_core::{InstrumentId, MonoNs, SignedLots, WallNs};
    use fbc_oms::{ResyncReport, ResyncSnapshot};
    let resynced = |pos: i64| link::Note::Resynced {
        report: ResyncReport::default(),
        snapshot: ResyncSnapshot {
            watermark: WallNs(pos),
            requested_at: MonoNs(0),
            orders: Vec::new(),
            positions: vec![(InstrumentId::new(1), SignedLots(pos))],
        },
    };
    assert!(testnet::latest_resync(&[]).is_none());
    // An earlier epoch's resync, a reconnect, then the current epoch's.
    let mut notes = vec![
        resynced(3),
        link::Note::EpochEnd {
            key: fbc_core::ConnKey { conn: 0, epoch: 1 },
            why: link::ENDED_UNSAID.to_owned(),
        },
        resynced(-2),
    ];
    let (_, snap) = testnet::latest_resync(&notes).unwrap().unwrap();
    assert_eq!(snap.positions, [(InstrumentId::new(1), SignedLots(-2))]);
    // A later resync the registry refused: the latest is that refusal, never the one before.
    notes.push(link::Note::EpochEnd {
        key: fbc_core::ConnKey { conn: 0, epoch: 2 },
        why: link::ENDED_UNSAID.to_owned(),
    });
    notes.push(link::Note::ResyncRefused("duplicate".to_owned()));
    assert_eq!(
        testnet::latest_resync(&notes).unwrap().unwrap_err(),
        "duplicate"
    );
    notes.push(resynced(4));
    let (_, snap) = testnet::latest_resync(&notes).unwrap().unwrap();
    assert_eq!(snap.positions, [(InstrumentId::new(1), SignedLots(4))]);
}

#[tokio::test]
async fn an_earlier_runs_orders_are_safety_cancelled_as_the_connection_opens_and_nothing_is_placed()
{
    // Two sells an earlier run left resting: this connection's cancel-on-disconnect may not
    // cover them, so the session tells them unprotected and takes no place on their market
    // until they end (decision 0080). Codex r4226246463: the run cancels both at once, a
    // Safety cancel built and authorized by fbc-oms, not at Stop; it places nothing beside
    // them, waits for them to end, and Stop finds nothing left to cancel. A run after that
    // places.
    let (orders, body) = restored();
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(
        restored_script(Arc::clone(&placed), orders, End::Canceled),
        routes_with(body),
    )
    .await
    .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("2 open orders (2 on the market)"),
        "{printed}"
    );
    assert!(
        printed.contains(
            "NOTE 2 orders of ours rest from an earlier connection or run, which this \
             connection's cancel-on-disconnect may not cover (decision 0080): Safety cancel \
             requests [2] sent for them at once\n"
        ),
        "{printed}"
    );
    assert!(
        printed.contains(
            "2 orders of ours an earlier run left rest on the market, where this connection's \
             cancel-on-disconnect may not cover them: Safety-cancelled as it opened (decision \
             0080), and shown ended; nothing placed, run again"
        ),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "start", "stop"],
        "{printed}"
    );
    // Stop found them ended: its explicit cancels name nothing, and no cancel-all is built
    // (decision 0165).
    assert!(
        printed.contains(
            "cancel all: 0 cancels sent (explicit cancels of our orders, no instrument cancel-all"
        ),
        "{printed}"
    );
    assert!(!printed.contains("did not end cancelled"), "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 1),
        "{printed}"
    );
    let sent = methods(&stub);
    assert_eq!(
        sent.iter().filter(|m| *m == "order.cancel_batch").count(),
        1
    );
    assert!(!sent.iter().any(|m| m == "order.create"), "{sent:?}");
}

#[tokio::test]
async fn a_batch_cancel_with_an_item_refused_and_no_order_event_fails_the_stop() {
    let (orders, body) = restored();
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(
        restored_script(Arc::clone(&placed), orders, End::Refused),
        routes_with(body),
    )
    .await
    .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 1;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    // The Safety batch cancel's second item is refused and no order event reports either
    // ended, so the market stays held (decision 0080): nothing was placed, and Stop cancels
    // them again, by name in a batch, no cancel-all being built (decision 0165). No order event
    // reports them ended after it either, so the Stop fails.
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("not shown ended within the step timeout, so Stop cancels them"),
        "{printed}"
    );
    assert!(
        printed.contains(
            "cancel all: 1 cancels sent (explicit cancels of our orders, no instrument cancel-all"
        ),
        "{printed}"
    );
    let sent = methods(&stub);
    assert_eq!(
        sent.iter().filter(|m| *m == "order.cancel_batch").count(),
        2,
        "{sent:?}"
    );
    assert!(!sent.iter().any(|m| m == "order.cancel_all"), "{sent:?}");
    assert!(
        printed.contains("an order of ours did not end cancelled"),
        "{printed}"
    );
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[tokio::test]
async fn the_runs_order_resting_after_a_reconnect_is_safety_cancelled_at_once_as_its_round_trips_cancel()
 {
    // Codex r4226246463: the connection drops after the place's ack, and the next one's resync
    // shows the order resting, where that connection's cancel-on-disconnect may not cover it
    // (decision 0080). The link Safety-cancels it as the connection opens, not when the
    // 30 s hold ends, and the run takes that cancel as the round trip's: one place, one
    // cancel.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    // Auth, four subscriptions, the arm and the place; then, on the next connection, auth,
    // four subscriptions, the arm and the Safety batch cancel. Stop has nothing left to cancel
    // and builds no cancel-all (decision 0165).
    let mut script = vec![Step::Accept];
    script.extend((0..7).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    script.extend([Step::Close { conn: 0 }, Step::Accept]);
    script.extend((0..7).map(|_| Step::Respond {
        conn: 1,
        with: with.clone(),
    }));
    // `GET /orders`: none before the place; the placed order resting after it.
    let shown = Arc::clone(&placed);
    let book = fs::read(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let empty = r#"{"results":[]}"#;
    let routes = HttpRouter::new()
        .route(
            Method::POST,
            PathPattern::exact("/v1/auth"),
            reply(200, format!(r#"{{"jwt_token":"{TOKEN}"}}"#)),
        )
        .route(
            Method::GET,
            PathPattern::exact(&format!("/v1/orderbook/{MARKET}")),
            reply(200, book),
        )
        .route_fn(Method::GET, PathPattern::exact("/v1/orders"), move |_| {
            let p = shown.lock().unwrap();
            if p.cid.is_empty() {
                return reply(200, empty);
            }
            let row = json!({
                "id": VID, "client_id": p.cid, "market": MARKET, "side": "BUY",
                "type": "LIMIT", "instruction": "POST_ONLY", "price": p.price,
                "size": p.size, "remaining_size": p.size, "status": "OPEN", "flags": [],
            });
            reply(200, json!({ "results": [row] }).to_string())
        })
        .route(
            Method::GET,
            PathPattern::exact("/v1/positions"),
            reply(200, empty),
        );
    let stub = StubServer::start(WsScript::new(script), routes)
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.hold_secs = 30;
    let started = std::time::Instant::now();
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(report.ok, "{printed}");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the hold was not ended by the Safety cancel: {printed}"
    );
    assert!(
        printed.contains(
            "NOTE 1 orders of ours rest from an earlier connection or run, which this \
             connection's cancel-on-disconnect may not cover (decision 0080): Safety cancel \
             requests ["
        ),
        "{printed}"
    );
    assert!(
        printed.contains(
            "the Safety cancel sent when a reconnect's resync showed the order resting \
             (decision 0080)"
        ),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        [
            "login",
            "arm",
            "resync",
            "start",
            "place",
            "ack",
            "cancel",
            "cancel-ack",
            "closed",
            "stop"
        ],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
    let sent = methods(&stub);
    let count = |m: &str| sent.iter().filter(|s| s.as_str() == m).count();
    assert_eq!(count("order.create"), 1, "{sent:?}");
    assert_eq!(count("order.cancel_batch"), 1, "{sent:?}");
    assert_eq!(
        count("order.cancel") + count("order.cancel_all"),
        0,
        "{sent:?}"
    );
}

#[test]
fn the_snapshot_floor_is_the_highest_of_our_ids_it_shows() {
    use fbc_core::{
        AccountKey, CidMatch, CidMint, InstrumentId, Lots, MonoNs, Namespace, NamespaceLease, Side,
        VenueOrderSnapshot, VenueOrderState, WallNs,
    };
    use fbc_oms::ResyncSnapshot;
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        41,
        0,
        WallNs(0),
    );
    let (a, b) = (mint.mint().unwrap(), mint.mint().unwrap());
    let vid = |v: &str| {
        let caps = fbc_venue_paradex::factory::caps();
        fbc_core::dispatch(&caps, Namespace::new(1), |scope| scope.venue_order_id(v)).unwrap()
    };
    let open = |cid, v: &str| VenueOrderSnapshot {
        cid,
        vid: vid(v),
        inst: InstrumentId::new(1),
        side: Side::Sell,
        state: VenueOrderState::Open,
        px: None,
        qty: Lots::new(1).unwrap(),
        cum_filled: Lots::new(0).unwrap(),
        post_only: None,
        reduce_only: None,
    };
    let mut snap = ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders: vec![],
        positions: vec![],
    };
    assert_eq!(testnet::snapshot_max(&snap), 0);
    snap.orders = vec![
        open(Some(CidMatch::Ours(b)), "V-2"),
        open(Some(CidMatch::Foreign(Namespace::new(9))), "V-3"),
        open(Some(CidMatch::Ours(a)), "V-1"),
        open(None, "V-4"),
    ];
    assert_eq!(testnet::snapshot_max(&snap), 43);
}

/// Runs testnet_trade against a stub whose cancel of the placed order ends it as `end`, with
/// no open order or position on the market: its report and what it printed.
async fn run_with_placed_end(end: End) -> (trade::Report, String) {
    run_with_placed_end_on(end, routes(), 10, 8).await
}

/// As [`run_with_placed_end`], the stub's HTTP answers `routes`, a step timeout of `timeout`
/// seconds, and `frames` frames answered on the socket.
async fn run_with_placed_end_on(
    end: End,
    routes: HttpRouter,
    timeout: u64,
    frames: usize,
) -> (trade::Report, String) {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder_with(
        Arc::clone(&placed),
        Arc::new(Vec::new()),
        end,
        End::Canceled,
    );
    let mut script = vec![Step::Accept];
    script.extend((0..frames).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes)
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = timeout;
    let ran = run_against(&opts).await;
    tokio::time::timeout(Duration::from_secs(30), stub.finished())
        .await
        .unwrap_or_else(|_| panic!("the stub's script did not play to its end:\n{}", ran.1))
        .unwrap();
    ran
}

#[tokio::test]
async fn an_order_that_fills_instead_of_cancelling_fails_the_run() {
    let (report, printed) = run_with_placed_end(End::Filled).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the order ended without being cancelled: Filled"),
        "{printed}"
    );
    assert!(!printed.contains("STEP closed"), "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[tokio::test]
async fn an_order_cancelled_after_a_partial_fill_fails_the_run() {
    // Paradex ends a post-only order whose remainder was cancelled after a maker fill CLOSED
    // by USER_CANCELED with less than its size open: a trade happened, so the round trip did
    // not. GET /positions follows the fill (FBC-hpg6's check after it agrees).
    let (report, printed) = partial_fill_run(vec!["0.00001"], 10).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the order was cancelled after 1 lots of it filled; inventory now 1 lots"),
        "{printed}"
    );
    // The backstop sees the fill too.
    assert!(
        printed.contains("the inventory moved from 0 to 1 lots during the run"),
        "{printed}"
    );
    assert!(!printed.contains("STEP closed"), "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
}

/// The partial fill's run (the placed order's cancel answered queued, its fill of one lot, the
/// order CLOSED with the rest cancelled), GET /positions after the resync answering `later`
/// ([`routes_positions`]), the step timeout `timeout` s; eight frames answered (the opening six,
/// the place, the cancel): Stop's cancel everything is explicit (decision 0165) and names
/// nothing, the order having ended.
async fn partial_fill_run(later: Vec<&'static str>, timeout: u64) -> (trade::Report, String) {
    run_with_placed_end_on(End::PartlyFilled, routes_positions(later), timeout, 8).await
}

#[tokio::test]
async fn after_the_first_fill_get_positions_is_compared_with_the_registry_and_agreeing_goes_on() {
    // GET /positions follows the fill (one lot long): the check after it agrees, and the round
    // trip goes on to its closed step, which the fill fails as before; Stop agrees again.
    let (report, printed) = partial_fill_run(vec!["0.00001"], 10).await;
    assert!(!report.ok, "{printed}");
    let agree = "GET /positions 1 lots, the registry 1 lots (1 fills applied): they agree";
    let after = printed
        .find("POSITION after the first fill: +")
        .unwrap_or_else(|| panic!("no check after the fill:\n{printed}"));
    assert!(
        printed[after..].lines().next().unwrap().contains(agree),
        "{printed}"
    );
    assert!(
        printed.find("NOTE a fill: ours").unwrap() < after,
        "{printed}"
    );
    // The run went on to the closed step.
    assert!(
        printed.contains("the order was cancelled after 1 lots of it filled; inventory now 1 lots"),
        "{printed}"
    );
    let at_stop = printed
        .find("POSITION at Stop: +")
        .unwrap_or_else(|| panic!("no Stop comparison:\n{printed}"));
    assert!(
        printed[at_stop..].lines().next().unwrap().contains(agree),
        "{printed}"
    );
    assert!(!printed.contains("DIFFER"), "{printed}");
    assert!(!printed.contains(positions::HAND_CHECK), "{printed}");
}

#[tokio::test]
async fn a_mismatch_after_the_first_fill_that_clears_on_the_re_read_is_printed_and_goes_on() {
    // The first read after the fill still shows the account flat (GET /positions lagging the
    // fill stream); the re-read, one step timeout later, shows the lot: both readings printed
    // with their times, and the round trip goes on to its closed step.
    let (report, printed) = partial_fill_run(vec!["", "0.00001"], 2).await;
    assert!(!report.ok, "{printed}");
    let first = printed
        .find("POSITION after the first fill: +")
        .unwrap_or_else(|| panic!("no check after the fill:\n{printed}"));
    assert!(
        printed[first..]
            .lines()
            .next()
            .unwrap()
            .contains("GET /positions 0 lots, the registry 1 lots (1 fills applied): they DIFFER"),
        "{printed}"
    );
    let again = printed
        .find("POSITION re-read after the first fill: +")
        .unwrap_or_else(|| panic!("no re-read:\n{printed}"));
    assert!(
        printed[again..].lines().next().unwrap().contains(
            "GET /positions 1 lots, the registry 1 lots (1 fills applied): they agree now"
        ),
        "{printed}"
    );
    assert!(
        printed[again..].contains("the order was cancelled after 1 lots of it filled"),
        "{printed}"
    );
    assert!(!printed.contains(positions::HAND_CHECK), "{printed}");
    assert!(!printed.contains("TIMEOUT"), "{printed}");
}

#[tokio::test]
async fn a_mismatch_after_the_first_fill_that_persists_stops_the_run_and_fails_it() {
    // GET /positions keeps showing the account flat after the one-lot fill: the re-read still
    // disagrees, so the run Stops at once (kill switch on, its explicit cancels built, no
    // instrument cancel-all, decision 0165, nothing placed after) and fails, saying to check
    // the position by hand.
    let (report, printed) = partial_fill_run(vec![""], 2).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("POSITION re-read after the first fill: +"),
        "{printed}"
    );
    assert!(printed.contains("they STILL DIFFER"), "{printed}");
    assert!(printed.contains(positions::HAND_CHECK), "{printed}");
    // The run did not go on to the closed step: it Stopped.
    assert!(
        !printed.contains("the order was cancelled after 1 lots of it filled"),
        "{printed}"
    );
    let halted = printed.find("they STILL DIFFER").unwrap();
    let stop = printed.find("STEP stop").unwrap();
    assert!(halted < stop, "{printed}");
    assert!(printed[stop..].contains("kill switch on"), "{printed}");
    assert!(
        printed[stop..].contains("no instrument cancel-all"),
        "{printed}"
    );
    assert!(!printed[halted..].contains("STEP place"), "{printed}");
    assert!(!printed.contains("TIMEOUT"), "{printed}");
    assert!(printed.contains("DONE failed places sent 1"), "{printed}");
}

#[tokio::test]
async fn the_stop_comparison_runs_before_the_market_lease_is_released() {
    // Codex r4305979062 on PR #157: Stop's comparison (here a mismatch the re-read clears, so
    // two reads a step timeout apart) runs while the run still holds the market's lease, after
    // Stop's cancels are answered and before the market is disarmed and its leases released.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let dir = lease_dir();
    let held: Probed = Arc::default();
    let stub = StubServer::start(
        script(Arc::clone(&placed)),
        routes_probed(vec!["0.00001", ""], Some((dir.clone(), Arc::clone(&held)))),
    )
    .await
    .unwrap();
    let mut opts = options(&stub, "10");
    opts.lease_dir = dir;
    opts.step_timeout_secs = 2;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(report.ok, "{printed}");
    // The resync's read, Stop's read and its re-read: the lease held at each.
    assert_eq!(*held.lock().unwrap(), vec![true; 3], "{printed}");
    let first = printed.find("POSITION at Stop: +").unwrap();
    let again = printed.find("POSITION re-read at Stop: +").unwrap();
    let stop = printed.find("STEP stop").unwrap();
    assert!(first < again && again < stop, "{printed}");
    assert!(printed[stop..].contains("leases released"), "{printed}");
}

#[tokio::test]
async fn the_stop_comparison_fails_a_round_trip_whose_mismatch_persists() {
    // Every step happens and nothing fills, but GET /positions at Stop shows a lot long the
    // registry (flat) does not hold, again on the re-read: the run fails with both readings.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(
        script(Arc::clone(&placed)),
        routes_positions(vec!["0.00001"]),
    )
    .await
    .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 2;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(printed.contains("STEP closed"), "{printed}");
    let stop = printed.find("STEP stop").unwrap();
    let first = printed
        .find("POSITION at Stop: +")
        .unwrap_or_else(|| panic!("no Stop comparison:\n{printed}"));
    assert!(first < stop, "{printed}");
    assert!(
        printed[first..]
            .lines()
            .next()
            .unwrap()
            .contains("GET /positions 1 lots, the registry 0 lots (0 fills applied): they DIFFER"),
        "{printed}"
    );
    assert!(printed.contains("POSITION re-read at Stop: +"), "{printed}");
    assert!(printed.contains("they STILL DIFFER"), "{printed}");
    // The reason names both readings and what to do.
    let reason = printed
        .lines()
        .find(|l| l.starts_with("NOTE GET /positions disagreed"))
        .unwrap_or_else(|| panic!("no reason:\n{printed}"));
    assert_eq!(
        reason.matches("GET /positions 1 lots").count(),
        2,
        "{reason}"
    );
    assert!(reason.contains(positions::HAND_CHECK), "{reason}");
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn the_market_position_is_read_from_get_positions_exactly_in_lots() {
    // Through the Paradex adapter's own resync decoder: a LONG size positive, a SHORT one
    // negative, a CLOSED position and an empty list flat, another market's ignored, and an
    // answer the decoder refuses named, never shown.
    let opts = Options {
        market: MARKET.to_owned(),
        tick: Decimal::from_str("0.1").unwrap(),
        step: Decimal::from_str("0.00001").unwrap(),
        min_notional: Decimal::from(10),
        resting_cap_usd: Decimal::from(20),
        inventory_cap_usd: Decimal::from(50),
        order_usd: Decimal::from(11),
        namespace: 1,
        side: OrderSide::Buy,
        away_bps: 300,
        hold_secs: 0,
        step_timeout_secs: 10,
        rest_url: "http://127.0.0.1:9/v1".to_owned(),
        ws_url: "ws://127.0.0.1:9/v1".to_owned(),
        proxy: ProxyConfig::Direct,
        lease_dir: std::env::temp_dir(),
        sole_trader: true,
    };
    let cfg = trade::config(&opts);
    let specs = trade::specs(&fbc_venue_paradex::ParadexFactory, &cfg, &opts).unwrap();
    let caps = fbc_core::VenueFactory::caps(&fbc_venue_paradex::ParadexFactory, &cfg).unwrap();
    let read = |body: &str| positions::market_position(body.as_bytes(), &caps, &specs);
    let row = |market: &str, side: &str, size: &str, status: &str| {
        json!({ "results": [{
            "market": market, "side": side, "size": size, "status": status,
            "average_entry_price": "62000",
        }]})
        .to_string()
    };
    use fbc_core::SignedLots;
    assert_eq!(read(&position_answer("0.00013")), Ok(SignedLots(13)));
    assert_eq!(
        read(&row(MARKET, "LONG", "0.00013", "OPEN")),
        Ok(SignedLots(13))
    );
    assert_eq!(
        read(&row(MARKET, "SHORT", "-0.00013", "OPEN")),
        Ok(SignedLots(-13))
    );
    assert_eq!(
        read(&row(MARKET, "SHORT", "0", "CLOSED")),
        Ok(SignedLots(0))
    );
    assert_eq!(read(r#"{"results":[]}"#), Ok(SignedLots(0)));
    // A position on a market the run does not trade is not this market's.
    let other = read(&row("ETH-USD-PERP", "LONG", "0.01", "OPEN"));
    assert!(other.is_err() || other == Ok(SignedLots(0)), "{other:?}");
    let refused = read(&row(MARKET, "LONG", "-0.00013", "OPEN")).unwrap_err();
    assert!(refused.contains("position side"), "{refused}");
    assert!(!refused.contains("0.00013"), "{refused}");
}

#[tokio::test]
async fn an_earlier_runs_orders_that_fill_instead_of_cancelling_fail_the_run() {
    for (end, said) in [
        (End::Filled, "Terminal(Filled)"),
        (End::PartlyFilled, "an order of ours traded during the run"),
    ] {
        let (orders, body) = restored();
        let placed = Arc::new(Mutex::new(Placed::default()));
        let stub = StubServer::start(
            restored_script(Arc::clone(&placed), orders, end),
            routes_with(body),
        )
        .await
        .unwrap();
        let opts = options(&stub, "10");
        let (report, printed) = run_against(&opts).await;
        stub.finished().await.unwrap();
        // Nothing was placed (they held the market), and both restored orders ended, but not
        // by their Safety cancel alone: a fill came first.
        assert!(printed.contains("nothing placed"), "{printed}");
        assert!(!report.ok, "{printed}");
        assert_eq!(printed.matches(said).count(), 2, "{printed}");
        assert!(printed.contains("DONE failed"), "{printed}");
    }
}

#[tokio::test]
async fn an_order_on_the_market_that_is_not_ours_refuses_the_run_before_start() {
    // A random UUID client id: another system's order (the Java brokers, the venue's UI). The
    // registry would neither cancel it nor count its fills.
    let foreign = json!({ "results": [{
        "id": "1759500000000000903", "client_id": "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
        "market": MARKET, "side": "SELL", "type": "LIMIT", "instruction": "POST_ONLY",
        "price": "70000", "size": "0.00001", "remaining_size": "0.00001", "status": "OPEN",
        "flags": [],
    }]});
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    // Auth, four subscriptions and the arm: nothing after them.
    let mut script = vec![Step::Accept];
    script.extend((0..6).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes_with(foreign.to_string()))
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("1 open orders on the market are not ours"),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "stop"],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
    assert!(
        !methods(&stub)
            .iter()
            .any(|m| m.starts_with("order.c") && m != "order.cancel_on_disconnect")
    );
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn an_order_of_ours_not_cancelled_when_the_run_ends_fails_it() {
    // Stop's cancel of an order can go unsent (the session ended before it took it, say), with
    // no acknowledgement or order event left to wait for: the run's end judges every order of
    // ours on the market by its state, so one still open fails the run.
    use fbc_core::{
        AccountKey, CancelReason, CidMatch, CidMint, InstrumentId, Lots, MonoNs, Namespace,
        NamespaceLease, Side, VenueOrderSnapshot, VenueOrderState, WallNs,
    };
    use fbc_oms::{LadderConfig, OrdState, OrderKey, Registry, ResyncSnapshot};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let (a, b) = (mint.mint().unwrap(), mint.mint().unwrap());
    let caps = fbc_venue_paradex::factory::caps();
    let vid = |v: &str| {
        fbc_core::dispatch(&caps, Namespace::new(1), |scope| scope.venue_order_id(v)).unwrap()
    };
    let shown = |cid, v: &str, state| VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid)),
        vid: vid(v),
        inst: InstrumentId::new(1),
        side: Side::Sell,
        state,
        px: None,
        qty: Lots::new(1).unwrap(),
        cum_filled: Lots::new(0).unwrap(),
        post_only: None,
        reduce_only: None,
    };
    let order_caps = caps.exec.clone().unwrap().order;
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let mut reg = Registry::new();
    let snapshot = |orders| ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders,
        positions: vec![],
    };
    let key = |n| OrderKey {
        venue: Some(n),
        ingest: n,
    };
    reg.resync(
        &ladder,
        &order_caps,
        &snapshot(vec![
            shown(a, "V-1", VenueOrderState::Open),
            shown(b, "V-2", VenueOrderState::Open),
        ]),
        key(1),
    )
    .unwrap();
    let owned = [(a, Lots::ZERO), (b, Lots::ZERO)];
    let left = trade::not_cancelled(&reg, &owned);
    assert_eq!(left.iter().map(|(cid, _)| *cid).collect::<Vec<_>>(), [a, b]);
    assert!(
        left.iter().all(|(_, s)| *s == Some(OrdState::Open)),
        "{left:?}"
    );
    // `a` cancelled, `b` still open: only `b` is left.
    reg.resync(
        &ladder,
        &order_caps,
        &snapshot(vec![
            shown(a, "V-1", VenueOrderState::Canceled(CancelReason::Requested)),
            shown(b, "V-2", VenueOrderState::Open),
        ]),
        key(2),
    )
    .unwrap();
    let left = trade::not_cancelled(&reg, &owned);
    assert_eq!(left.iter().map(|(cid, _)| *cid).collect::<Vec<_>>(), [b]);
    // An order the registry holds no record of is not known to be cancelled either.
    let c = mint.mint().unwrap();
    assert_eq!(trade::not_cancelled(&reg, &[(c, Lots::ZERO)]), [(c, None)]);
}

#[tokio::test]
async fn orders_under_another_namespace_than_the_one_allocated_refuse_the_run_before_start() {
    // The earlier run's orders were minted under namespace 1; this run is allocated 2, so they
    // are another consumer's: never registered, never cancelled as ours.
    let (_, body) = restored();
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    let mut script = vec![Step::Accept];
    script.extend((0..6).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes_with(body))
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.namespace = 2;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("2 open orders on the market are not ours"),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "stop"],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
}

/// Runs testnet_trade against a stub whose second `GET /orderbook` answers `second` (the first
/// answers the fixture) and whose socket answers nothing after the arm: its report, what it
/// printed and the methods it sent.
async fn run_with_second_book(second: String) -> (trade::Report, String, Vec<String>) {
    let book = fs::read_to_string(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    run_with_books(book, second).await
}

/// As [`run_with_second_book`], the first read answering `book`.
async fn run_with_books(book: String, second: String) -> (trade::Report, String, Vec<String>) {
    let reads = Arc::new(AtomicU64::new(0));
    let empty = r#"{"results":[]}"#;
    let routes = HttpRouter::new()
        .route(
            Method::POST,
            PathPattern::exact("/v1/auth"),
            reply(200, format!(r#"{{"jwt_token":"{TOKEN}"}}"#)),
        )
        .route_fn(
            Method::GET,
            PathPattern::exact(&format!("/v1/orderbook/{MARKET}")),
            move |_| {
                if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                    reply(200, book.clone())
                } else {
                    reply(200, second.clone())
                }
            },
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/orders"),
            reply(200, empty),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/positions"),
            reply(200, empty),
        );
    let with = responder(Arc::new(Mutex::new(Placed::default())));
    // Auth, four subscriptions and the arm, and nothing after: nothing of ours rests, and Stop
    // builds no instrument cancel-all (decision 0165).
    let mut script = vec![Step::Accept];
    script.extend((0..6).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes)
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    let sent = methods(&stub);
    (report, printed, sent)
}

#[tokio::test]
async fn a_bid_that_rose_past_the_inventory_cap_on_a_book_with_no_asks_stops_the_run() {
    // Codex r4226246459: with no ask resting, the inventory cap is at the bid, not at the buy's
    // own price below it. The first read gives $50 as 80 lots at the bid of 62000.2; by the
    // second the bid rose to 63000.2 (the buy at 60140.1 is still more than 300 bps behind
    // it), and $50 is now 79 lots there, fewer than the caps hold.
    let first = String::from_utf8(one_sided("asks")).unwrap();
    let mut rose: Value = serde_json::from_str(&first).unwrap();
    rose["bids"] = json!([["63000.2", "0.333"]]);
    rose["best_bid_api"] = json!(["63000.2", "0.333"]);
    rose["best_bid_interactive"] = json!(["63000.2", "0.333"]);
    rose["seq_no"] = json!(2003);
    let (report, printed, sent) = run_with_books(first, rose.to_string()).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("caps: resting 33 lots per side, inventory 80 lots"),
        "{printed}"
    );
    assert!(
        printed.contains("the inventory cap of $50 is now 79 lots at 63000.2"),
        "{printed}"
    );
    assert!(printed.contains("nothing placed"), "{printed}");
    assert!(!sent.iter().any(|m| m == "order.create"));
}

#[tokio::test]
async fn a_touch_that_moved_toward_the_order_before_the_place_stops_the_run_with_nothing_placed() {
    // The first read prices the order at 60140.1, 3% under 62000.2; by the second the bid is
    // 61000.2, so the order would rest only about 1.4% behind it.
    let book = fs::read_to_string(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let mut moved: Value = serde_json::from_str(&book).unwrap();
    moved["bids"] = json!([["61000.2", "0.333"]]);
    moved["asks"] = json!([["61000.5", "0.1"]]);
    moved["best_bid_api"] = json!(["61000.2", "0.333"]);
    moved["best_bid_interactive"] = json!(["61000.2", "0.333"]);
    moved["best_ask_api"] = json!(["61000.5", "0.1"]);
    moved["best_ask_interactive"] = json!(["61000.5", "0.1"]);
    moved["seq_no"] = json!(2003);
    let (report, printed, sent) = run_with_second_book(moved.to_string()).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the touch moved toward the order (bid 61000.2, ask 61000.5)"),
        "{printed}"
    );
    // The client-id mark was kept before the touch's second read, not between it and the place.
    assert!(
        printed_before(&printed, "MARK ", "the touch moved"),
        "{printed}"
    );
    assert!(printed.contains("nothing placed"), "{printed}");
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "start", "stop"],
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
    assert!(!sent.iter().any(|m| m == "order.create"));
}

/// A frame of `fixtures/paradex/exec`: whitespace-separated hex bytes, `#` to the end of a
/// line a comment.
fn sbe_fixture(name: &str) -> Vec<u8> {
    let text = fs::read_to_string(fixture(&format!("paradex/exec/{name}"))).unwrap();
    text.lines()
        .map(|l| l.split('#').next().unwrap())
        .flat_map(str::split_whitespace)
        .map(|b| u8::from_str_radix(b, 16).unwrap())
        .collect()
}

/// A loopback HTTP/1.1 server standing in for the stub's REST endpoint in one test: each request
/// is handed to `answer` by its request line and answered 200 with the body that gives, or not at
/// all while that never ends. Its base URL, at `/v1`.
async fn rest_server<A, F>(answer: A) -> String
where
    A: Fn(String) -> F + Clone + Send + 'static,
    F: Future<Output = Vec<u8>> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let answer = answer.clone();
            tokio::spawn(async move {
                let (mut socket, line) = read_request(socket).await;
                let body = answer(line).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                socket.write_all(&body).await.unwrap();
                socket.shutdown().await.unwrap();
            });
        }
    });
    format!("http://{addr}/v1")
}

/// What [`rest_server`] answers on `path` as [`routes`] does: the login, the order book, and no
/// open order or position.
fn flat_rest(path: &str) -> Vec<u8> {
    match path {
        "/v1/auth" => format!(r#"{{"jwt_token":"{TOKEN}"}}"#).into_bytes(),
        "/v1/orders" | "/v1/positions" => br#"{"results":[]}"#.to_vec(),
        _ if path == format!("/v1/orderbook/{MARKET}") => {
            fs::read(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap()
        }
        _ => panic!("an unexpected request of {path}"),
    }
}

/// A [`rest_server`] answering as [`flat_rest`] says; as the second read of the positions
/// (Stop's, the resync's being the first) comes in, it first pushes `position` on the order
/// socket through `pusher` and waits for the session's pong to a ping sent after it, so the
/// session has read it, then answers.
async fn stop_read_server(pusher: Pusher, position: Vec<u8>) -> String {
    let reads = Arc::new(AtomicU64::new(0));
    rest_server(move |line: String| {
        let (pusher, position, reads) = (pusher.clone(), position.clone(), Arc::clone(&reads));
        async move {
            let target = line.split(' ').nth(1).unwrap_or("");
            let path = target.split('?').next().unwrap_or("");
            if path == "/v1/positions" && reads.fetch_add(1, Ordering::SeqCst) == 1 {
                pusher.push(0, Frame::Binary(position)).await.unwrap();
                assert!(pusher.barrier(0).await, "the session read the position");
            }
            flat_rest(path)
        }
    })
    .await
}

/// Reads one HTTP/1.1 request off `socket` whole, its head and then its body by its
/// `Content-Length`: the socket, and the request line.
async fn read_request(mut socket: tokio::net::TcpStream) -> (tokio::net::TcpStream, String) {
    let mut got = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(at) = got.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let n = socket.read(&mut chunk).await.unwrap();
        assert!(n > 0, "the request ended before its head");
        got.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&got[..head_end]).into_owned();
    let length = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map_or(0, |(_, v)| v.trim().parse::<usize>().unwrap());
    while got.len() < head_end + length {
        let n = socket.read(&mut chunk).await.unwrap();
        assert!(n > 0, "the request ended before its body");
        got.extend_from_slice(&chunk[..n]);
    }
    let line = head.lines().next().unwrap_or("").to_owned();
    (socket, line)
}

/// A note that comes in during Stop after its last wait, here the venue's position pushed while
/// Stop's own `GET /positions` waits for its answer, is printed with Stop's lines, before the
/// session drains: the `DRAIN` line follows it (decision 0169 item 9).
#[tokio::test]
async fn a_note_that_comes_in_during_stop_is_printed_before_the_drain_line() {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let serves = Arc::clone(&placed);
    let (script, pusher) = WsScript::serving(move |_| responder(Arc::clone(&serves)));
    let stub = StubServer::start(script, HttpRouter::new()).await.unwrap();
    let position = sbe_fixture("position-long-v2.sbe.txt");
    let mut opts = options(&stub, "10");
    opts.rest_url = stop_read_server(pusher, position).await;
    let (report, printed) = run_against(&opts).await;
    assert!(stub.failures().is_empty(), "{:?}", stub.failures());
    assert!(!report.ok, "{printed}");
    let stop_at = printed.find("STEP stop").unwrap();
    let said = "NOTE the account's position in instrument 1 is 15000 lots";
    let said_at = printed
        .find(said)
        .unwrap_or_else(|| panic!("{said:?} not said:\n{printed}"));
    let drain_at = drain_line(&printed);
    assert!(stop_at < said_at && said_at < drain_at, "{printed}");
}

#[tokio::test]
async fn a_fill_not_of_our_orders_or_a_moved_position_fails_the_run() {
    // Each comes in while the placed order's cancel is answered, the round trip otherwise
    // whole: another system's fill on the account (a random UUID client id, an order the
    // registry does not hold), then the venue reporting the account long 0.15 when the run
    // seeded it flat.
    let foreign = fill_event(
        4_000,
        "1759500000000000999",
        "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
        "62000",
    );
    let position = sbe_fixture("position-long-v2.sbe.txt");
    for (extra, said) in [
        (foreign, "a fill not of our orders came in"),
        (
            position,
            "the venue reported the account's position in instrument 1 as 15000 lots, not the 0",
        ),
    ] {
        let placed = Arc::new(Mutex::new(Placed::default()));
        let with = responder_extra(Arc::clone(&placed), vec![extra]);
        let mut script = vec![Step::Accept];
        script.extend((0..8).map(|_| Step::Respond {
            conn: 0,
            with: with.clone(),
        }));
        let stub = StubServer::start(WsScript::new(script), routes())
            .await
            .unwrap();
        let opts = options(&stub, "10");
        let (report, printed) = run_against(&opts).await;
        stub.finished().await.unwrap();
        assert!(printed.contains("STEP closed"), "{printed}");
        assert!(!report.ok, "{printed}");
        // The run audits once its session has drained after Stop (decision 0169 item 9): what
        // it says comes after STEP stop and the DRAIN line, before DONE.
        let stop_at = printed.find("STEP stop").unwrap();
        let drain_at = drain_line(&printed);
        let done_at = printed.find("DONE failed").unwrap();
        let said_at = printed[drain_at..]
            .find(said)
            .map(|at| drain_at + at)
            .unwrap_or_else(|| panic!("{said:?} not said after the drain:\n{printed}"));
        assert!(stop_at < drain_at && said_at < done_at, "{printed}");
    }
}

#[test]
fn the_output_writer_never_waits_for_a_stalled_sink() {
    use std::io::Write;
    use std::sync::mpsc;
    /// A sink whose first write waits until the test releases it.
    struct Stalled {
        release: mpsc::Receiver<()>,
        held: bool,
        got: Arc<Mutex<Vec<u8>>>,
    }
    impl Write for Stalled {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if !self.held {
                self.held = true;
                self.release.recv().unwrap();
            }
            self.got.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let (release, rx) = mpsc::channel();
    let got = Arc::new(Mutex::new(Vec::new()));
    let sink = Stalled {
        release: rx,
        held: false,
        got: Arc::clone(&got),
    };
    let (mut writer, printing) = testnet::detached(sink);
    // Every line is handed over while the sink is stalled on the first: none waits for it.
    let (done, wrote) = mpsc::channel();
    let lines = std::thread::spawn(move || {
        for i in 0..1_000 {
            writeln!(writer, "line {i}").unwrap();
        }
        done.send(()).unwrap();
        writer
    });
    wrote
        .recv_timeout(Duration::from_secs(30))
        .expect("a write waited for the stalled sink");
    let writer = lines.join().unwrap();
    assert!(got.lock().unwrap().is_empty());
    // Released, the sink gets every line in order; the thread ends once the writer is dropped.
    release.send(()).unwrap();
    drop(writer);
    printing.join().unwrap();
    let expected: String = (0..1_000).map(|i| format!("line {i}\n")).collect();
    assert_eq!(
        String::from_utf8(got.lock().unwrap().clone()).unwrap(),
        expected
    );
}

#[tokio::test]
async fn an_earlier_runs_order_filled_in_part_before_the_run_and_safety_cancelled_is_not_this_runs_fill()
 {
    // Each restored order is 2 lots with 1 filled before this run: its Safety cancel (decision
    // 0080) cancels the open lot, and the fill from before is not this run's. The run itself
    // places nothing beside them, so it fails for that alone.
    let (orders, body) = restored_sized("0.00002", "0.00001");
    let placed = Arc::new(Mutex::new(Placed::default()));
    let stub = StubServer::start(
        restored_script(Arc::clone(&placed), orders, End::Canceled),
        routes_with(body),
    )
    .await
    .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(printed.contains("(decision 0080)"), "{printed}");
    assert!(
        printed.contains(
            "cancel all: 0 cancels sent (explicit cancels of our orders, no instrument cancel-all"
        ),
        "{printed}"
    );
    assert!(!printed.contains("filled during the run"), "{printed}");
    assert!(!printed.contains("traded during the run"), "{printed}");
    assert!(!printed.contains("did not end cancelled"), "{printed}");
    assert!(!printed.contains("inventory moved"), "{printed}");
    assert!(!printed.contains("TIMEOUT"), "{printed}");
}

#[test]
fn a_resync_after_the_seed_that_disagrees_with_the_inventory_is_reported() {
    use fbc_core::{InstrumentId, MonoNs, SignedLots, WallNs};
    use fbc_oms::{PositionCheck, ResyncReport, ResyncSnapshot};
    let inst = InstrumentId::new(1);
    let resynced = |checks| link::Note::Resynced {
        report: ResyncReport {
            checks,
            ..ResyncReport::default()
        },
        snapshot: ResyncSnapshot {
            watermark: WallNs(0),
            requested_at: MonoNs(0),
            orders: Vec::new(),
            positions: Vec::new(),
        },
    };
    // The first resync (nothing seeded, nothing compared), then a reconnect's that agrees.
    let agrees = PositionCheck::Agrees {
        inst,
        position: SignedLots(0),
    };
    let mut notes = vec![resynced(vec![]), resynced(vec![agrees])];
    assert!(testnet::resync_disagreements(&notes).is_empty());
    // A reconnect's resync showing the account long 5 lots where the registry holds 0.
    notes.push(resynced(vec![PositionCheck::Desync {
        inst,
        venue: SignedLots(5),
        ledger: Some(SignedLots(0)),
    }]));
    notes.push(resynced(vec![PositionCheck::Unsettled(inst)]));
    let found = testnet::resync_disagreements(&notes);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found[0].starts_with("Desync"), "{found:?}");
    assert!(found[1].starts_with("Unsettled"), "{found:?}");
}

#[tokio::test]
async fn a_second_order_book_older_than_the_first_stops_the_run_with_nothing_placed() {
    // The same touch, but seq 2001 after the first read's 2002: a stale answer.
    let book = fs::read_to_string(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let mut stale: Value = serde_json::from_str(&book).unwrap();
    stale["seq_no"] = json!(2001);
    let (report, printed, sent) = run_with_second_book(stale.to_string()).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the second order book (seq 2001) is older than the first (seq 2002)"),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "start", "stop"],
        "{printed}"
    );
    assert!(!sent.iter().any(|m| m == "order.create"));
}

#[tokio::test]
async fn a_moved_position_or_an_order_not_ours_seen_before_the_place_stops_the_run_with_nothing_placed()
 {
    // Each arrives with the arm's reply, before the place: the venue reporting the account
    // long 0.15 when the REST position seeded it flat, and an order event showing another
    // system's order (a random UUID client id) open on the market.
    // Stop's cancel everything: explicit after either, nothing of ours to cancel. After the
    // moved position no resync the session asks views the account's open orders on Paradex's
    // 6 s lag bound (decision 0165); after the order not ours, it is in view too (0005's I7).
    for (frame, said, why) in [
        (
            sbe_fixture("position-long-v2.sbe.txt"),
            "the venue reported the account's position in instrument 1 as 15000 lots",
            "no trustworthy resync requested at least the venue's snapshot lag bound",
        ),
        (
            sbe_fixture("order-foreign-cid-v1.sbe.txt"),
            "an order not ours is in view on the market",
            "no trustworthy resync requested at least the venue's snapshot lag bound",
        ),
    ] {
        let with = responder_arm_extra(Arc::new(Mutex::new(Placed::default())), vec![frame]);
        // Auth, four subscriptions and the arm, and nothing after.
        let mut script = vec![Step::Accept];
        script.extend((0..6).map(|_| Step::Respond {
            conn: 0,
            with: with.clone(),
        }));
        let stub = StubServer::start(WsScript::new(script), routes())
            .await
            .unwrap();
        let opts = options(&stub, "10");
        let (report, printed) = run_against(&opts).await;
        stub.finished().await.unwrap();
        assert!(!report.ok, "{printed}");
        assert!(
            printed.contains("the account changed since the seed, an order of ours traded, or an order not ours is in view; nothing placed"),
            "{printed}"
        );
        assert!(printed.contains(said), "{printed}");
        assert_eq!(
            steps(&printed),
            ["login", "arm", "resync", "start", "stop"],
            "{printed}"
        );
        assert_eq!(
            (report.places_sent, report.cancels_sent),
            (0, 0),
            "{printed}"
        );
        let stop = printed.find("STEP stop").unwrap();
        assert!(printed[stop..].contains(why), "{printed}");
        assert!(!methods(&stub).iter().any(|m| m == "order.create"));
    }
}

/// An `OrderEvent` reporting order `vid` (client id `cid`), a post-only sell of 0.00001 at
/// 70000, OPEN with all of it open.
fn order_open(seq: i64, vid: &str, cid: &str) -> Vec<u8> {
    let mut f = order_event(2, seq, vid, cid, "70000", "0.00001", "0.00001", "");
    f[8 + 16] = 3; // OPEN
    f
}

/// Whether line `first` is printed before line `then`.
fn printed_before(printed: &str, first: &str, then: &str) -> bool {
    match (printed.find(first), printed.find(then)) {
        (Some(a), Some(b)) => a < b,
        _ => false,
    }
}

#[tokio::test]
async fn an_order_of_ours_the_registry_does_not_hold_refuses_the_place_or_fails_the_run() {
    // An earlier run's order in our namespace that the resync did not show (a lagging snapshot),
    // reported open by an order event: the registry holds no record of it, so Stop would not
    // cancel it nor the run count its fills.
    let (orphans, _) = restored();
    let orphan = || order_open(5_200, &orphans[0].vid, &orphans[0].cid);
    let said = "an order in our namespace that the registry does not hold";

    // Before the place: it comes with the arm's reply.
    let with = responder_arm_extra(Arc::new(Mutex::new(Placed::default())), vec![orphan()]);
    let mut script = vec![Step::Accept];
    script.extend((0..6).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(printed.contains(said), "{printed}");
    assert!(
        printed.contains(
            "the account changed since the seed, an order of ours traded, or an order not ours is in view; nothing placed"
        ),
        "{printed}"
    );
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "start", "stop"],
        "{printed}"
    );
    assert!(!methods(&stub).iter().any(|m| m == "order.create"));
    // The client-id mark was kept before the last checks, so nothing waits between them and
    // the place.
    assert!(printed_before(&printed, "MARK ", "BBO again"), "{printed}");

    // During the round trip: it comes with the placed order's cancel.
    let with = responder_extra(Arc::new(Mutex::new(Placed::default())), vec![orphan()]);
    let mut script = vec![Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(printed.contains("STEP closed"), "{printed}");
    assert!(!report.ok, "{printed}");
    assert!(printed.contains(said), "{printed}");
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[tokio::test]
async fn a_resync_the_registry_refuses_stops_the_run_with_nothing_placed() {
    // `GET /orders` lists the same order of ours twice: the registry refuses the snapshot, so
    // the gate the session opened at its end has no resync applied behind it.
    let (orders, _) = restored();
    let row = json!({
        "id": orders[0].vid, "client_id": orders[0].cid, "market": MARKET, "side": "SELL",
        "type": "LIMIT", "instruction": "POST_ONLY", "price": "70000", "size": "0.00001",
        "remaining_size": "0.00001", "status": "OPEN", "flags": [],
    });
    let twice = json!({ "results": [row.clone(), row] }).to_string();
    let with = responder(Arc::new(Mutex::new(Placed::default())));
    let mut script = vec![Step::Accept];
    script.extend((0..6).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes_with(twice))
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(printed.contains("the resync was refused"), "{printed}");
    assert!(!printed.contains("TIMEOUT"), "{printed}");
    assert_eq!(steps(&printed), ["login", "arm", "stop"], "{printed}");
    assert!(!methods(&stub).iter().any(|m| m == "order.create"));
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn the_account_audit_counts_a_refused_resync_and_orders_of_ours_the_registry_does_not_hold() {
    use fbc_core::{AccountKey, CidMint, MonoNs, Namespace, NamespaceLease, SignedLots, WallNs};
    use fbc_oms::{Registry, ResyncReport, ResyncSnapshot};
    let resynced = |report| link::Note::Resynced {
        report,
        snapshot: ResyncSnapshot {
            watermark: WallNs(0),
            requested_at: MonoNs(0),
            orders: Vec::new(),
            positions: Vec::new(),
        },
    };
    let reg = Registry::new();
    let start = Some(SignedLots(0));
    assert!(
        trade::account_changes(&[resynced(ResyncReport::default())], &reg, start, &[]).is_empty()
    );

    // A reconnect's resync the registry refused: what it holds may no longer be the account's.
    let refused = [
        resynced(ResyncReport::default()),
        link::Note::ResyncRefused("the resync lists the order twice".to_owned()),
    ];
    let found = trade::account_changes(&refused, &reg, start, &[]);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("a resync was refused"), "{found:?}");

    // A reconnect's resync showing an open order of ours the registry does not hold, and an
    // order event of another.
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let (a, b) = (mint.mint().unwrap(), mint.mint().unwrap());
    let caps = fbc_venue_paradex::factory::caps();
    let vid = fbc_core::dispatch(&caps, Namespace::new(1), |s| s.venue_order_id("V-9")).unwrap();
    let untracked = [
        resynced(ResyncReport {
            untracked: vec![(a, vid.clone())],
            ..ResyncReport::default()
        }),
        link::Note::Orphan {
            cid: b,
            vid: Some(vid),
        },
    ];
    let found = trade::account_changes(&untracked, &reg, start, &[]);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(
        found
            .iter()
            .all(|f| f.contains("an order in our namespace that the registry does not hold")),
        "{found:?}"
    );
}

#[test]
fn the_account_audit_counts_a_resync_that_disagrees_with_the_inventory() {
    // Decision 0094's stop rule: GET /positions disagreeing with the position the stream's fills
    // gave the inventory is a change of the account, which Stops the run (kill switch + cancel
    // all) before anything else is placed. Paradex's resync now seeds the market, so this is the
    // comparison a reconnect's resync makes in the first mainnet sessions with fills.
    use fbc_core::{InstrumentId, MonoNs, SignedLots, WallNs};
    use fbc_oms::{PositionCheck, Registry, ResyncReport, ResyncSnapshot};
    let inst = InstrumentId::new(1);
    let resynced = |checks| link::Note::Resynced {
        report: ResyncReport {
            checks,
            ..ResyncReport::default()
        },
        snapshot: ResyncSnapshot {
            watermark: WallNs(0),
            requested_at: MonoNs(0),
            orders: Vec::new(),
            positions: Vec::new(),
        },
    };
    let reg = Registry::new();
    let start = Some(SignedLots(0));
    let agrees = PositionCheck::Agrees {
        inst,
        position: SignedLots(0),
    };
    assert!(trade::account_changes(&[resynced(vec![agrees])], &reg, start, &[]).is_empty());
    for check in [
        PositionCheck::Desync {
            inst,
            venue: SignedLots(-3),
            ledger: Some(SignedLots(0)),
        },
        PositionCheck::Unsettled(inst),
        PositionCheck::Stale(inst),
    ] {
        let found = trade::account_changes(&[resynced(vec![check])], &reg, start, &[]);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].starts_with("a resync found the position other than the registry's"),
            "{found:?}"
        );
    }
}

#[test]
fn a_lagging_snapshot_never_ends_an_order_the_samples_hold() {
    // Decision 0094: Paradex's GET /orders lagged the stream by up to 3480 ms in FBC-8xr's runs;
    // the samples' ladder counts an absence only from a snapshot 10 s after the order was sent.
    let settle = testnet::SNAPSHOT_SETTLE;
    assert!(settle.as_millis() > 3_480, "{settle:?}");
    assert_eq!(settle, std::time::Duration::from_secs(10));
}

#[test]
fn a_blocking_write_that_outlives_its_timeout_does_not_hold_up_the_runtimes_end() {
    use std::sync::mpsc;
    // Work blocked until the test releases it, as a `sync_all` on a stalled disk would be.
    let (release, held) = mpsc::channel::<()>();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let got = runtime.block_on(testnet::off_thread(Duration::from_millis(50), move || {
        held.recv().is_ok()
    }));
    assert_eq!(got, None);
    // The runtime ends although the work is still blocked: the sample's exit never waits on it.
    let (ended, ending) = mpsc::channel();
    std::thread::spawn(move || {
        drop(runtime);
        let _ = ended.send(());
    });
    let dropped = ending.recv_timeout(Duration::from_secs(10));
    let _ = release.send(());
    assert!(
        dropped.is_ok(),
        "the runtime's end waited for the blocked work"
    );
    // Work that ends in time hands back its result.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    assert_eq!(
        runtime.block_on(testnet::off_thread(Duration::from_secs(10), || 7)),
        Some(7)
    );
}

#[test]
fn a_tests_lease_directories_are_removed_when_its_thread_ends() {
    let dir = std::thread::spawn(lease_dir).join().unwrap();
    assert!(!dir.exists(), "{}", dir.display());
}

#[test]
fn a_timed_out_write_keeps_what_it_holds_until_it_ends() {
    // The mint's namespace lease stays held while a mark's write runs past its timeout, so no
    // other run can take the namespace and keep a newer mark that the late write would replace.
    use fbc_core::{AccountKey, Namespace, NamespaceLease};
    use std::sync::mpsc;
    let dir = lease_dir();
    let (acct, ns) = (AccountKey::new(1), Namespace::new(1));
    let lease = NamespaceLease::acquire(&dir, acct, ns).unwrap();
    let (release, held) = mpsc::channel::<()>();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let got = runtime.block_on(testnet::off_thread_holding(
        Duration::from_millis(50),
        lease,
        move || held.recv().is_ok(),
    ));
    assert!(got.is_none());
    // Timed out, but the write still runs: the namespace is still leased.
    assert!(NamespaceLease::acquire(&dir, acct, ns).is_err());
    release.send(()).unwrap();
    // Once it ends, the lease is released.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if NamespaceLease::acquire(&dir, acct, ns).is_ok() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the lease was never released"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // Work that ends in time hands back its result and what it held (RB114-7: the caller
    // keeps the lease for the rest of its run); dropping that releases it.
    let lease = NamespaceLease::acquire(&dir, acct, ns).unwrap();
    let (got, kept) = runtime
        .block_on(testnet::off_thread_holding(
            Duration::from_secs(10),
            lease,
            || 7,
        ))
        .expect("in time");
    assert_eq!(got, 7);
    assert!(NamespaceLease::acquire(&dir, acct, ns).is_err());
    drop(kept);
    assert!(NamespaceLease::acquire(&dir, acct, ns).is_ok());
}

#[tokio::test]
async fn an_ask_that_rose_past_the_inventory_cap_before_the_place_stops_the_run_with_nothing_placed()
 {
    // The first read gives the inventory cap of $50 as 80 lots at the ask of 62000.5. By the
    // second the touch rose (bid 63000.2, ask 63000.5): the buy at 60140.1 is still more than
    // 300 bps behind it, but $50 is now 79 lots at the ask, fewer than the caps hold.
    let book = fs::read_to_string(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap();
    let mut rose: Value = serde_json::from_str(&book).unwrap();
    rose["bids"] = json!([["63000.2", "0.333"]]);
    rose["asks"] = json!([["63000.5", "0.1"]]);
    rose["best_bid_api"] = json!(["63000.2", "0.333"]);
    rose["best_bid_interactive"] = json!(["63000.2", "0.333"]);
    rose["best_ask_api"] = json!(["63000.5", "0.1"]);
    rose["best_ask_interactive"] = json!(["63000.5", "0.1"]);
    rose["seq_no"] = json!(2003);
    let (report, printed, sent) = run_with_second_book(rose.to_string()).await;
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("the inventory cap of $50 is now 79 lots at 63000.5"),
        "{printed}"
    );
    assert!(printed.contains("nothing placed"), "{printed}");
    assert_eq!(
        steps(&printed),
        ["login", "arm", "resync", "start", "stop"],
        "{printed}"
    );
    assert!(!sent.iter().any(|m| m == "order.create"));
}

#[test]
fn an_order_of_ours_that_filled_since_the_run_took_it_on_is_reported_traded() {
    // An earlier run's order the resync restored, one lot of two filled before the run: only a
    // fill beyond that, reported after the run took it on, counts as traded. The run checks it
    // before the place as well as after Stop.
    use fbc_core::{
        AccountKey, CidMatch, CidMint, InstrumentId, Lots, MonoNs, Namespace, NamespaceLease, Side,
        VenueOrderSnapshot, VenueOrderState, WallNs,
    };
    use fbc_oms::{LadderConfig, OrderKey, Registry, ResyncSnapshot};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let a = mint.mint().unwrap();
    let caps = fbc_venue_paradex::factory::caps();
    let vid = fbc_core::dispatch(&caps, Namespace::new(1), |s| s.venue_order_id("V-1")).unwrap();
    let shown = |filled| VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(a)),
        vid: vid.clone(),
        inst: InstrumentId::new(1),
        side: Side::Sell,
        state: VenueOrderState::Open,
        px: None,
        qty: Lots::new(2).unwrap(),
        cum_filled: Lots::new(filled).unwrap(),
        post_only: None,
        reduce_only: None,
    };
    let order_caps = caps.exec.clone().unwrap().order;
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let mut reg = Registry::new();
    let resync = |reg: &mut Registry, filled, n| {
        let snap = ResyncSnapshot {
            watermark: WallNs(0),
            requested_at: MonoNs(0),
            orders: vec![shown(filled)],
            positions: vec![],
        };
        let key = OrderKey {
            venue: Some(n),
            ingest: n,
        };
        reg.resync(&ladder, &order_caps, &snap, key).unwrap();
    };
    resync(&mut reg, 1, 1);
    let owned = [(a, Lots::new(1).unwrap())];
    assert!(trade::traded(&reg, &owned).is_empty());
    assert!(trade::account_changes(&[], &reg, None, &owned).is_empty());
    resync(&mut reg, 2, 2);
    assert_eq!(trade::traded(&reg, &owned), [(a, Lots::new(2).unwrap())]);
    assert_eq!(
        trade::account_changes(&[], &reg, None, &owned),
        ["an order of ours traded during the run: venue order V-1 has 2 lots filled"]
    );
}

#[tokio::test]
async fn an_order_of_ours_resting_on_the_orders_side_refuses_the_place() {
    // Codex r4215880971: the registry sums resting lots, and the run converts --resting-cap-usd
    // to lots at the new order's price only. Two restored buys of 9 lots each at 62000, near
    // the touch, and the new buy of 22 lots at 49600.1 (2000 bps behind the bid of 62000.2)
    // make 40 lots, the $20 cap's 40 at 49600.1, so the registry admits them, yet $22.07 would
    // rest. The restored ones are Safety-cancelled as the connection opens (decision 0080) and
    // the run places nothing beside them; were one still resting at the place, the same-side
    // refusal would hold it back (`place_refusal`, tested on its own).
    let (orders, body) = restored_as(1, "62000", "0.00009", "0.00009");
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder_with(
        Arc::clone(&placed),
        Arc::new(orders),
        End::Canceled,
        End::Canceled,
    );
    // Auth, four subscriptions, the arm and the Safety batch cancel of the restored orders:
    // Stop has nothing left to cancel and builds no instrument cancel-all (decision 0165).
    let mut script = vec![Step::Accept];
    script.extend((0..7).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes_with(body))
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.away_bps = 2000;
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("Safety-cancelled as it opened (decision 0080), and shown ended"),
        "{printed}"
    );
    assert!(printed.contains("nothing placed"), "{printed}");
    // The one Safety batch cancel ended both restored orders; Stop sent none.
    assert!(
        printed.contains(
            "cancel all: 0 cancels sent (explicit cancels of our orders, no instrument cancel-all"
        ),
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 1),
        "{printed}"
    );
    assert!(!printed.contains("did not end cancelled"), "{printed}");
    assert!(!methods(&stub).iter().any(|m| m == "order.create"));
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn the_orders_of_ours_resting_on_a_side_are_those_open_on_it() {
    // A restored buy of 3 lots with 1 filled, a restored sell of 4, and an id the registry does
    // not hold: on each side, the restored order there with what of it rests.
    use fbc_core::{
        AccountKey, CidMatch, CidMint, InstrumentId, Lots, MonoNs, Namespace, NamespaceLease, Side,
        VenueOrderSnapshot, VenueOrderState, WallNs,
    };
    use fbc_oms::{LadderConfig, OrderKey, Registry, ResyncSnapshot};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let (buy, sell, unheld) = (
        mint.mint().unwrap(),
        mint.mint().unwrap(),
        mint.mint().unwrap(),
    );
    let caps = fbc_venue_paradex::factory::caps();
    let shown = |cid, vid: &str, side, qty, filled| VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid)),
        vid: fbc_core::dispatch(&caps, Namespace::new(1), |s| s.venue_order_id(vid)).unwrap(),
        inst: InstrumentId::new(1),
        side,
        state: VenueOrderState::Open,
        px: None,
        qty: Lots::new(qty).unwrap(),
        cum_filled: Lots::new(filled).unwrap(),
        post_only: None,
        reduce_only: None,
    };
    let order_caps = caps.exec.clone().unwrap().order;
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let mut reg = Registry::new();
    let snap = ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders: vec![
            shown(buy, "V-1", Side::Buy, 3, 1),
            shown(sell, "V-2", Side::Sell, 4, 0),
        ],
        positions: vec![],
    };
    let key = OrderKey {
        venue: Some(1),
        ingest: 1,
    };
    reg.resync(&ladder, &order_caps, &snap, key).unwrap();
    let owned = [(buy, Lots::ZERO), (sell, Lots::ZERO), (unheld, Lots::ZERO)];
    assert_eq!(
        trade::resting_on_side(&reg, &owned, Side::Buy),
        [(buy, Lots::new(2).unwrap())]
    );
    assert_eq!(
        trade::resting_on_side(&reg, &owned, Side::Sell),
        [(sell, Lots::new(4).unwrap())]
    );
}

#[tokio::test]
async fn an_order_not_ours_that_opened_and_ended_during_the_run_fails_it() {
    // Codex r4216297514: another system's order (a random UUID client id) opens and is cancelled
    // while the placed order's cancel is answered, after the audit before the place: by the
    // run's end it is no longer in view, but it was there, so the run fails.
    let uuid = "3f2504e0-4f89-41d3-9a0c-0305e82c3301";
    let vid = "1759500000000000998";
    let opened = order_open(4_000, vid, uuid);
    let closed = order_closed_on(2, 4_001, vid, uuid, "70000", "0.00001");
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder_extra(Arc::clone(&placed), vec![opened, closed]);
    let mut script = vec![Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(printed.contains("STEP closed"), "{printed}");
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("an order not ours was reported during the run"),
        "{printed}"
    );
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn the_account_audit_counts_every_order_not_ours_reported_not_only_those_in_view() {
    use fbc_core::Namespace;
    use fbc_oms::{Registry, Routed};
    let reg = Registry::new();
    for routed in [
        Routed::Foreign(Namespace::new(2)),
        Routed::NotCanonical,
        Routed::Untracked,
    ] {
        let changes = trade::account_changes(&[link::Note::Order(routed)], &reg, None, &[]);
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert!(
            changes[0].starts_with("an order not ours was reported during the run"),
            "{changes:?}"
        );
    }
}

#[test]
fn the_account_audit_counts_an_amend_of_ours_and_every_problem_the_link_noted() {
    // Codex r4226570452: the sample never amends, so an amend of one of our orders was another
    // process's (the sole-trader assumption broke). Codex r4226570456: a venue error after
    // login, an asynchronous reject, or an event the registry could not apply leaves the run
    // uncertain, as an undecodable frame does. Each fails the run.
    use fbc_core::{AccountKey, CidMint, Namespace, NamespaceLease, WallNs};
    use fbc_oms::{Applied, Registry, Routed};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let cid = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    )
    .mint()
    .unwrap();
    let reg = Registry::new();
    let amended = link::Note::Order(Routed::Ours(cid, Applied::Amended));
    let changes = trade::account_changes(&[amended], &reg, None, &[]);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(
        changes[0].starts_with("an order of ours was amended during the run"),
        "{changes:?}"
    );
    let problem = link::Note::Problem("venue error naming no request".to_owned());
    let changes = trade::account_changes(&[problem], &reg, None, &[]);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(
        changes[0].starts_with("the run noted a problem: venue error naming no request"),
        "{changes:?}"
    );
    // Every asynchronous reject, a post-only one's too: the sample's one order was refused
    // after its accept (testnet_quote alone takes POST_ONLY_WOULD_CROSS as a quote's end).
    let reject = link::Note::AsyncReject {
        target: fbc_core::OrderRef::Client(cid),
        op: fbc_core::OpKind::Place,
        reject: fbc_core::Reject {
            kind: fbc_core::RejectKind::PostOnlyWouldCross,
            venue_code: None,
            raw: "POST_ONLY_WOULD_CROSS".into(),
        },
    };
    let changes = trade::account_changes(&[reject], &reg, None, &[]);
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(
        changes[0],
        "the run noted a problem: asynchronous reject of a Place: PostOnlyWouldCross \
         (POST_ONLY_WOULD_CROSS)",
        "{changes:?}"
    );
    // An ordinary update of ours is not a change.
    let advanced = link::Note::Order(Routed::Ours(cid, Applied::Advanced));
    assert!(trade::account_changes(&[advanced], &reg, None, &[]).is_empty());
}

#[test]
fn a_refused_url_or_proxy_is_never_echoed() {
    // Codex r4216452827: a URL or proxy that carries a secret (a user and password, a token in
    // the query or the fragment) is refused naming its flag, never with what was typed. A
    // testnet URL with a query or a fragment is refused too, so none is printed later.
    let secret = "hunter2";
    for (flag, value) in [
        (
            "--rest-url",
            "https://user:hunter2@api.testnet.paradex.trade/v1",
        ),
        (
            "--ws-url",
            "wss://user:hunter2@ws.api.testnet.paradex.trade/v1",
        ),
        (
            "--rest-url",
            "https://api.prod.paradex.trade/v1?token=hunter2",
        ),
        ("--ws-url", "wss://ws.api.prod.paradex.trade/v1#hunter2"),
        (
            "--rest-url",
            "https://api.testnet.paradex.trade/v1?token=hunter2",
        ),
        ("--ws-url", "wss://ws.api.testnet.paradex.trade/v1#hunter2"),
        (
            "--rest-url",
            "ftp://user:hunter2@api.testnet.paradex.trade/v1",
        ),
        ("--rest-url", "https://[hunter2/v1"),
        ("--socks5", "user:hunter2@proxy.example:x"),
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&[flag, value]));
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with(flag), "{flag} {value}: {err}");
        assert!(!err.contains(secret), "{flag} {value}: {err}");
    }
}

#[test]
fn the_fill_baseline_of_an_order_the_resync_restored_is_the_snapshots() {
    // Codex r4216452822: an order event can raise a restored order's fill in the registry
    // before the run takes the order on; the baseline is what the snapshot showed, so that
    // fill still counts as traded.
    use fbc_core::{
        AccountKey, CidMatch, CidMint, InstrumentId, Lots, MonoNs, Namespace, NamespaceLease, Side,
        VenueOrderSnapshot, VenueOrderState, WallNs,
    };
    use fbc_oms::{LadderConfig, OrderKey, Registry, ResyncSnapshot};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let (a, other) = (mint.mint().unwrap(), mint.mint().unwrap());
    let caps = fbc_venue_paradex::factory::caps();
    let shown = |cid, vid: &str, inst, filled| VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid)),
        vid: fbc_core::dispatch(&caps, Namespace::new(1), |s| s.venue_order_id(vid)).unwrap(),
        inst: InstrumentId::new(inst),
        side: Side::Sell,
        state: VenueOrderState::Open,
        px: None,
        qty: Lots::new(3).unwrap(),
        cum_filled: Lots::new(filled).unwrap(),
        post_only: None,
        reduce_only: None,
    };
    let snapshot = |filled| ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders: vec![shown(a, "V-1", 1, filled), shown(other, "V-2", 2, 0)],
        positions: vec![],
    };
    // Only the market's orders: the other instrument's is not taken on.
    let first = snapshot(1);
    assert_eq!(
        trade::restored_baseline(&first),
        [(a, Lots::new(1).unwrap())]
    );
    // The registry has since seen 2 filled: the snapshot's 1 stays the baseline.
    let order_caps = caps.exec.clone().unwrap().order;
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let mut reg = Registry::new();
    let key = OrderKey {
        venue: Some(1),
        ingest: 1,
    };
    reg.resync(&ladder, &order_caps, &snapshot(2), key).unwrap();
    let owned = trade::restored_baseline(&first);
    assert_eq!(trade::traded(&reg, &owned), [(a, Lots::new(2).unwrap())]);
}

#[test]
fn nothing_is_placed_while_the_current_connections_gate_is_closed() {
    // Codex r4216636810: a reconnect after the resync step leaves the new connection's gate
    // closed until its resync ends, and that resync has left no note for the account audit to
    // judge yet; the place is refused, not queued to go out when the gate opens.
    use fbc_core::{AccountKey, CidMint, Lots, Namespace, NamespaceLease, WallNs};
    let lease =
        NamespaceLease::acquire(&lease_dir(), AccountKey::new(1), Namespace::new(1)).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        WallNs(0),
    );
    let resting = [(mint.mint().unwrap(), Lots::new(9).unwrap())];
    let changed = ["a fill not of our orders came in".to_owned()];
    // The gate closed: refused whatever the audit and the side show.
    let closed = trade::place_refusal(false, 0, &[], &[]).expect("a closed gate refuses");
    assert!(
        closed.starts_with("the order socket's current connection takes no place yet"),
        "{closed}"
    );
    assert_eq!(
        trade::place_refusal(false, 2, &changed, &resting).as_deref(),
        Some(closed.as_str())
    );
    // Open: the audit, then an order of ours resting on the side, refuse it; nothing else.
    assert!(
        trade::place_refusal(true, 2, &changed, &resting)
            .unwrap()
            .starts_with("the account changed since the seed")
    );
    assert!(
        trade::place_refusal(true, 2, &[], &resting)
            .unwrap()
            .starts_with("1 orders of ours (9 lots) rest on the order's side")
    );
    // Orders of ours an earlier run left on the market hold it (decision 0080).
    assert!(
        trade::place_refusal(true, 2, &[], &[])
            .unwrap()
            .starts_with("2 orders of ours rest on the market from an earlier connection")
    );
    assert_eq!(trade::place_refusal(true, 0, &[], &[]), None);
}

#[tokio::test]
async fn the_testnet_line_names_the_hosts_never_the_urls() {
    // Codex r4216636821: an accepted URL may still carry a token in its path; the TESTNET line
    // names each host only.
    let stub = StubServer::start(WsScript::new(vec![]), routes())
        .await
        .unwrap();
    // A path other than /v1 is refused before anything is printed or connects (Codex
    // r4217231772): no token in a path is ever sent or shown.
    let mut opts = options(&stub, "100");
    opts.ws_url = stub.ws_url("/v1/SYNTHETIC-path-token-hunter2");
    let buf = Rc::new(RefCell::new(Vec::<u8>::new()));
    let out: testnet::Out = buf.clone();
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    assert!(refused.starts_with("--ws-url"), "{refused}");
    assert!(!refused.contains("hunter2"), "{refused}");
    assert!(buf.borrow().is_empty());
    assert!(stub.http_requests().is_empty());
    let opts = options(&stub, "100");
    let buf = Rc::new(RefCell::new(Vec::<u8>::new()));
    let out: testnet::Out = buf.clone();
    // Refused before the session connects (below the minimum notional), after the line.
    let refused = trade::run(&opts, None, creds(), out).await.unwrap_err();
    let printed = String::from_utf8(buf.borrow().clone()).unwrap();
    assert!(
        printed.contains(&format!(
            "TESTNET a loopback test stub, not Paradex: REST host 127.0.0.1 WS host 127.0.0.1 \
             chain {TESTNET_CHAIN}"
        )),
        "{printed}"
    );
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(!refused.contains("hunter2"), "{refused}");
}

#[test]
fn a_refused_chain_id_or_argument_is_never_echoed() {
    // Codex r4216636829 and Reviewer B's RB114-10: a private key pasted into PARADEX_CHAIN_ID,
    // as a stray argument or as a flag's value is refused naming the variable, the position
    // or the flag, never with what was typed.
    let key = "0xSYNTHETIC-pasted-secret-hunter2";
    let (rest, ws) = (args::TESTNET_REST, args::TESTNET_WS);
    let err = args::testnet_guard(rest, ws, Some(key)).unwrap_err();
    assert!(err.starts_with("PARADEX_CHAIN_ID"), "{err}");
    assert!(err.contains("not the testnet chain id"), "{err}");
    assert!(!err.contains(key), "{err}");
    let mut argv = strings(&MARKET_ARGS);
    argv.push(key.to_owned());
    let err = args::parse(argv).unwrap_err();
    assert!(err.starts_with("argument 22"), "{err}");
    assert!(!err.contains(key), "{err}");
    for flag in [
        "--tick",
        "--min-notional",
        "--resting-cap-usd",
        "--away-bps",
        "--namespace",
        "--side",
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&[flag, key]));
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with(flag), "{flag}: {err}");
        assert!(!err.contains(key), "{flag}: {err}");
    }
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&["--market", "0x0123/not-a-market"]));
    let err = args::parse(argv).unwrap_err();
    assert!(err.starts_with("--market"), "{err}");
    assert!(!err.contains("0x0123"), "{err}");
    // An unknown flag is still named: it starts with '-', so it is a flag, not a value.
    let mut argv = strings(&MARKET_ARGS);
    argv.push("--no-such-flag".to_owned());
    assert!(
        args::parse(argv)
            .unwrap_err()
            .starts_with("unknown argument --no-such-flag")
    );
    // Reviewer B's RB114-15: a flag typed with its value after '=' is named by the flag part
    // only; an argument that starts with '-' but is not shaped like a flag by its position.
    for (typed, flag) in [
        (
            "--socks5=SYNTHETIC-user:hunter2@proxy.example:1080",
            "--socks5",
        ),
        (
            "--private-key=0xSYNTHETIC-pasted-secret-hunter2",
            "--private-key",
        ),
        (
            "--rest-url=https://api.testnet.paradex.trade/hunter2",
            "--rest-url",
        ),
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.push(typed.to_owned());
        let err = args::parse(argv).unwrap_err();
        assert!(
            err.starts_with(&format!("unknown argument {flag} ")),
            "{typed}: {err}"
        );
        assert!(!err.contains("hunter2"), "{typed}: {err}");
    }
    for typed in ["-0xSYNTHETIC-hunter2", "--SYNTHETIC0hunter2", "--x/hunter2"] {
        let mut argv = strings(&MARKET_ARGS);
        argv.push(typed.to_owned());
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with("argument 22"), "{typed}: {err}");
        assert!(!err.contains("hunter2"), "{typed}: {err}");
    }
}

#[test]
fn a_market_not_shaped_like_a_paradex_market_is_refused_before_any_request() {
    // Codex r4216890750: a private key pasted as --market would be sent in GET /orderbook's
    // path; only a Paradex perpetual's shape (BASE-QUOTE-PERP, letters and digits, at most 32
    // long) is taken, and a refusal never echoes the value.
    // Reviewer B's RB114-14: some Paradex markets carry a lower-case prefix (kBONK-USD-PERP);
    // the letters are md_watch's Paradex spelling, either case.
    for good in [
        "BTC-USD-PERP",
        "ETH-USD-PERP",
        "kBONK-USD-PERP",
        "kPEPE-USD-PERP",
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&["--market", good]));
        let Ok(Parsed::Trade(opts)) = args::parse(argv) else {
            panic!("{good} is a market");
        };
        assert_eq!(opts.market, good);
    }
    for bad in [
        "0xSYNTHETIC0hunter2",
        "0X0123456789ABCDEF0123456789ABCDEF",
        "0123456789ABCDEF0123456789ABCDEF",
        "ETH-USD",
        "BTC-USD-PERP/",
        "BTC_USD-PERP",
        "BTC--PERP",
        "-BTC-USD-PERP",
        "BTC-USD-0123456789ABCDEF0123456789ABCDEF",
        // Codex r4226495325: a credential split into parts of at most 12 is still refused, by
        // the count of parts (at most 5) and the whole length (at most 32).
        "0123456789AB-CDEF01234567-89ABCDEF0123-456789ABCDEF",
        "0123-4567-89AB-CDEF-0123-4567-89AB-CDEF-0123-4567-89AB-CDEF-0123-4567-89AB-CDEF",
        "BTC-USD-PERP-A-B-C",
        // Codex r4226570445: the spec is built as a perpetual's, so an option, a future or a
        // spot market is refused.
        "BTC-USD-27JUN25-100000-C",
        "BTC-USD-27JUN25",
        "ETH-USD-SPOT",
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&["--market", bad]));
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with("--market"), "{bad}: {err}");
        assert!(!err.contains(bad), "{bad}: {err}");
    }
}

#[tokio::test]
async fn a_frame_the_codec_could_not_decode_fails_the_run() {
    // Codex r4217056359: a frame the codec could not decode may have held a fill, a position
    // or an order event the run never saw; the round trip otherwise whole, the run fails.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder_extra(Arc::clone(&placed), vec![vec![0xff, 0x00, 0x13]]);
    let mut script = vec![Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(printed.contains("STEP closed"), "{printed}");
    assert!(!report.ok, "{printed}");
    assert!(
        printed.contains("NOTE 1 frames or HTTP answers could not be decoded"),
        "{printed}"
    );
    assert!(printed.contains("DONE failed"), "{printed}");
}

#[test]
fn a_secret_shaped_proxy_host_or_a_relative_lease_directory_is_refused_unshown() {
    // Codex r4217056333 and r4217056342: a key pasted as the --socks5 host would be resolved
    // through DNS, and one pasted as --lease-dir would become a directory in the checkout and
    // appear in errors; neither is taken, and the refusal never shows it.
    // Built at run time: no key-shaped literal sits in this crate.
    let hex64 = "0123456789abcdef".repeat(4);
    for value in [
        format!("0x{hex64}:1080"),
        format!("{hex64}:1080"),
        "proxy_host!:1080".to_owned(),
        "-proxy.example:1080".to_owned(),
        "proxy..example:1080".to_owned(),
    ] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(["--socks5".to_owned(), value.clone()]);
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with("--socks5"), "{value}: {err}");
        assert!(!err.contains(&value[..8]), "{value}: {err}");
    }
    for good in ["proxy.example:1080", "10.0.0.1:1080", "[::1]:1080"] {
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(strings(&["--socks5", good]));
        assert!(args::parse(argv).is_ok(), "{good}");
    }
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&[
        "--lease-dir",
        "0xSYNTHETIC-pasted-secret-hunter2",
    ]));
    let err = args::parse(argv).unwrap_err();
    assert!(err.starts_with("--lease-dir"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&["--lease-dir", "/var/tmp/testnet_trade"]));
    let Ok(Parsed::Trade(opts)) = args::parse(argv) else {
        panic!("an absolute --lease-dir is taken");
    };
    assert_eq!(opts.lease_dir, PathBuf::from("/var/tmp/testnet_trade"));
}

#[test]
fn a_testnet_url_is_exactly_the_testnet_base_and_a_stub_path_exactly_v1() {
    // Codex r4217231772 and Reviewer B's RB114-13: whatever sits in a URL's path is sent to the
    // venue (in the REST requests' paths and the WebSocket upgrade), so a testnet URL must be
    // exactly Paradex's and a loopback stub's path exactly /v1, on both flags; the refusal
    // names the flag and never shows the URL.
    let secret = "0xSYNTHETIC-pasted-secret-hunter2";
    let (rest, ws) = (args::TESTNET_REST, args::TESTNET_WS);
    let (stub_rest, stub_ws) = ("http://127.0.0.1:9/v1", "ws://127.0.0.1:9/v1");
    assert_eq!(
        args::testnet_guard(rest, ws, None),
        Ok(args::Target::Testnet)
    );
    for (r, w) in [
        (stub_rest, stub_ws),
        ("https://[::1]:9/v1", "wss://[::1]:9/v1"),
        ("http://127.0.0.2/v1", "ws://127.255.255.254/v1"),
    ] {
        assert_eq!(
            args::testnet_guard(r, w, None),
            Ok(args::Target::LoopbackStub),
            "{r} {w}"
        );
    }
    for (flag, r, w) in [
        (
            "--rest-url",
            format!("https://api.testnet.paradex.trade/{secret}/v1"),
            ws.to_owned(),
        ),
        (
            "--rest-url",
            format!("https://api.testnet.paradex.trade/v1/{secret}"),
            ws.to_owned(),
        ),
        (
            "--rest-url",
            "https://api.testnet.paradex.trade/v1/".to_owned(),
            ws.to_owned(),
        ),
        (
            "--rest-url",
            "https://api.testnet.paradex.trade:443/v1".to_owned(),
            ws.to_owned(),
        ),
        (
            "--rest-url",
            "https://api.testnet.paradex.trade".to_owned(),
            ws.to_owned(),
        ),
        (
            "--ws-url",
            rest.to_owned(),
            format!("wss://ws.api.testnet.paradex.trade/{secret}"),
        ),
        (
            "--ws-url",
            rest.to_owned(),
            format!("wss://ws.api.testnet.paradex.trade/v1/{secret}"),
        ),
        (
            "--ws-url",
            rest.to_owned(),
            "wss://ws.api.testnet.paradex.trade".to_owned(),
        ),
        (
            "--rest-url",
            format!("http://127.0.0.1:9/{secret}/v1"),
            stub_ws.to_owned(),
        ),
        (
            "--rest-url",
            "http://127.0.0.1:9/".to_owned(),
            stub_ws.to_owned(),
        ),
        (
            "--rest-url",
            "http://127.0.0.1:9x/v1".to_owned(),
            stub_ws.to_owned(),
        ),
        (
            "--ws-url",
            stub_rest.to_owned(),
            format!("ws://127.0.0.1:9/v1/{secret}"),
        ),
        (
            "--ws-url",
            stub_rest.to_owned(),
            "ws://127.0.0.1:9".to_owned(),
        ),
    ] {
        let err = args::testnet_guard(&r, &w, None).unwrap_err();
        assert!(err.starts_with(flag), "{r} {w}: {err}");
        assert!(!err.contains("hunter2"), "{r} {w}: {err}");
        let mut argv = strings(&MARKET_ARGS);
        argv.extend(["--rest-url".to_owned(), r.clone(), "--ws-url".to_owned(), w]);
        let err = args::parse(argv).unwrap_err();
        assert!(err.starts_with(flag), "{r}: {err}");
        assert!(!err.contains("hunter2"), "{r}: {err}");
    }
}

#[test]
fn a_refused_url_never_names_its_host() {
    // Codex r4217231780 and Reviewer B's RB114-12: a key pasted as a URL's host (with or
    // without 0x; a Stark key without 0x fits in one DNS label) is refused naming the flag and
    // the expected URL only, never the host typed.
    // Built at run time: no key-shaped literal sits in this crate.
    let hex64 = "0123456789abcdef".repeat(4);
    let shown = &hex64[1..9];
    for host in [
        format!("0x{hex64}"),
        hex64[1..].to_owned(),
        format!("{}.example", &hex64[1..]),
        format!("{}:9", &hex64[1..]),
    ] {
        for (flag, r, w) in [
            (
                "--rest-url",
                format!("https://{host}/v1"),
                args::TESTNET_WS.to_owned(),
            ),
            (
                "--ws-url",
                args::TESTNET_REST.to_owned(),
                format!("wss://{host}/v1"),
            ),
        ] {
            let err = args::testnet_guard(&r, &w, None).unwrap_err();
            assert!(err.starts_with(flag), "{r} {w}: {err}");
            assert!(!err.contains(shown), "{r} {w}: {err}");
        }
    }
}

#[tokio::test]
async fn the_namespace_lease_is_held_until_the_run_ends() {
    // Reviewer B's RB114-7: the namespace lease stays held for the whole run, not only until
    // the client-id mark is kept, so another testnet_trade with the same --namespace and
    // --lease-dir on another market is refused while this one trades.
    use fbc_core::{AccountKey, Namespace, NamespaceLease};
    let placed = Arc::new(Mutex::new(Placed::default()));
    let dir = lease_dir();
    let probed = Arc::new(Mutex::new(None::<bool>));
    let inner = respond_full(
        Arc::clone(&placed),
        Arc::new(Vec::new()),
        End::Canceled,
        End::Canceled,
        Arc::new(Vec::new()),
        Arc::new(Vec::new()),
    );
    let (at, seen) = (dir.clone(), Arc::clone(&probed));
    let with = Responder::new(move |frame| {
        if let Frame::Text(text) = frame
            && text.contains("\"order.cancel\"")
        {
            // Long after the mark was kept: another run's take of the namespace.
            let free = NamespaceLease::acquire(&at, AccountKey::new(1), Namespace::new(1)).is_ok();
            *seen.lock().unwrap() = Some(free);
        }
        inner(frame)
    });
    // The opening six, the place and the cancel: Stop has nothing left to cancel and builds no
    // instrument cancel-all (decision 0165).
    let mut script = vec![Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 0,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.lease_dir = dir.clone();
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(report.ok, "{printed}");
    assert_eq!(*probed.lock().unwrap(), Some(false), "{printed}");
    // Released once the run ended.
    assert!(NamespaceLease::acquire(&dir, AccountKey::new(1), Namespace::new(1)).is_ok());
}

/// As [`routes`], the login answered with `login` and the order book with `book`.
fn routes_answering(login: HttpReply, book: Vec<u8>) -> HttpRouter {
    let empty = r#"{"results":[]}"#;
    HttpRouter::new()
        .route(Method::POST, PathPattern::exact("/v1/auth"), login)
        .route(
            Method::GET,
            PathPattern::exact(&format!("/v1/orderbook/{MARKET}")),
            reply(200, book),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/orders"),
            reply(200, empty),
        )
        .route(
            Method::GET,
            PathPattern::exact("/v1/positions"),
            reply(200, empty),
        )
}

/// The fixture's order book.
fn book() -> Vec<u8> {
    fs::read(fixture("paradex/rest/orderbook-btc-2002.json")).unwrap()
}

/// No credential, and not the session token, in `printed`.
fn no_credential_in(printed: &str) {
    let (account, key) = synthetic();
    let lower = printed.to_ascii_lowercase();
    for secret in [&account, &key, &TOKEN.to_owned()] {
        let bare = secret.trim_start_matches("0x").to_ascii_lowercase();
        assert!(
            !lower.contains(&bare),
            "a credential was printed:\n{printed}"
        );
    }
}

#[tokio::test]
async fn three_refused_logins_stop_the_run_at_once_naming_the_status_code_and_message() {
    // The owner's first testnet runs (2026-10-09): every login was refused (HTTP 401,
    // STARKNET_SIGNATURE_VERIFICATION_FAILED: the sample signed for a stale chain id), the
    // socket reconnected five times, and the run stopped on 'TIMEOUT login' saying nothing of
    // why. Now each connection's end names the refusal, and the third refusal in a row stops
    // the run at once, long before the step timeout. The refusal echoes the account, as some
    // of Paradex's do: it is withheld.
    let (account, _) = synthetic();
    let body = json!({
        "error": "STARKNET_SIGNATURE_VERIFICATION_FAILED",
        "message": format!("verification failed on Curve for account {account}"),
    });
    let routes = routes_answering(reply(401, body.to_string()), book());
    let script = WsScript::new(vec![Step::Accept, Step::Accept, Step::Accept]);
    let stub = StubServer::start(script, routes).await.unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 40;
    let started = std::time::Instant::now();
    let (report, printed) = run_against(&opts).await;
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "the run waited for its step timeout:\n{printed}"
    );
    assert!(!report.ok, "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
    assert!(!printed.contains("TIMEOUT"), "{printed}");
    assert_eq!(steps(&printed), ["stop"], "{printed}");
    let refused = "the Paradex login was refused: HTTP 401, \
                   STARKNET_SIGNATURE_VERIFICATION_FAILED: verification failed on Curve for \
                   account <withheld>";
    assert!(
        printed.contains(&format!("NOTE login refused 3 times: {refused}")),
        "{printed}"
    );
    // The usual causes are named with it.
    for cause in [
        "a mainnet key on testnet",
        "an Ethereum address",
        "not onboarded",
    ] {
        assert!(printed.contains(cause), "{cause}:\n{printed}");
    }
    // Each connection that ended before the stop says why.
    for epoch in 0..2 {
        let ended = format!("connection ConnKey {{ conn: 0, epoch: {epoch} }} ended: {refused}");
        assert!(printed.contains(&ended), "{ended}:\n{printed}");
    }
    // Nothing was written on any socket: no login gave a token for the auth frame.
    assert!(methods(&stub).is_empty(), "{:?}", methods(&stub));
    no_credential_in(&printed);
}

#[tokio::test]
async fn a_refused_auth_frame_is_shown_with_its_code_and_never_the_token_it_echoes() {
    // Reviewer B's RB-3 on PR #135: the auth frame's refusal is the venue's JSON-RPC message
    // as received, and that frame carries the bearer token, which a refusal may echo. The run
    // shows the refusal's code and words, never a word that could hold the token.
    let refuse = Responder::new(|frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame".to_owned());
        };
        let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let error = json!({"code": 40110, "message": format!("invalid bearer {TOKEN}")});
        let refused = json!({"jsonrpc": "2.0", "error": error, "id": req["id"]});
        Ok(vec![Frame::text(refused.to_string())])
    });
    let mut script = Vec::new();
    for conn in 0..3 {
        script.push(Step::Accept);
        script.push(Step::Respond {
            conn,
            with: refuse.clone(),
        });
    }
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let mut opts = options(&stub, "10");
    opts.step_timeout_secs = 40;
    let (report, printed) = run_against(&opts).await;
    assert!(!report.ok, "{printed}");
    assert!(!printed.contains("TIMEOUT"), "{printed}");
    assert!(
        printed.contains("NOTE login refused 3 times: 40110: invalid bearer <withheld>"),
        "{printed}"
    );
    assert_eq!(methods(&stub), ["auth", "auth", "auth"]);
    no_credential_in(&printed);
}

#[tokio::test]
async fn a_connection_the_venue_closed_is_named_and_the_run_goes_on_on_the_next() {
    // The venue closes the first connection as it opens: the session reconnects, and the
    // round trip completes on the second. The run says the first ended, and that the venue
    // closed it (FBC-dmlw).
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    let mut script = vec![Step::Accept, Step::Close { conn: 0 }, Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 1,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(
        printed.contains(
            "NOTE the order socket's connection ConnKey { conn: 0, epoch: 0 } ended: the venue \
             closed it, giving no code; the session reconnects, logs in and arms again"
        ),
        "{printed}"
    );
    assert!(report.ok, "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
}

#[tokio::test]
async fn a_close_frames_code_and_reason_are_printed_and_never_the_token_the_reason_echoes() {
    // FBC-dmlw: the venue closes the first connection with a code and a reason, free text of its
    // own that here echoes the session token. The line says why the connection ended, the code
    // and the reason's words, the token withheld as a refused login's is.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    let close = Step::CloseWith {
        conn: 0,
        code: 1008,
        reason: format!("bearer {TOKEN} expired"),
    };
    let mut script = vec![Step::Accept, close, Step::Accept];
    script.extend((0..8).map(|_| Step::Respond {
        conn: 1,
        with: with.clone(),
    }));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(
        printed.contains(
            "NOTE the order socket's connection ConnKey { conn: 0, epoch: 0 } ended: the venue \
             closed it (code 1008: bearer <withheld> expired); the session reconnects, logs in \
             and arms again"
        ),
        "{printed}"
    );
    no_credential_in(&printed);
    assert!(report.ok, "{printed}");
}

#[tokio::test]
async fn a_connections_end_names_a_venue_error_only_when_the_codec_closed_on_it() {
    // FBC-mecp: three connections, each authenticated. On the first the venue refuses the first
    // private channel, on which the codec closes the connection, so its end names the refusal.
    // On the second the venue sends an error frame with no id, which the codec reports with the
    // connection kept open, and then closes the socket: the error is told as it comes, and the
    // end says that the venue closed it (FBC-dmlw). On the third the run arms and resyncs, and
    // places nothing, since a venue error after the login leaves it uncertain.
    let placed = Arc::new(Mutex::new(Placed::default()));
    let with = responder(Arc::clone(&placed));
    let refuse = Responder::new(|frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame".to_owned());
        };
        let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        if req["method"] != "subscribe" {
            return Err(format!("{} where a subscribe was due", req["method"]));
        }
        let error = json!({"code": -32602, "message": "no such channel"});
        let refused = json!({"jsonrpc": "2.0", "error": error, "id": req["id"]});
        Ok(vec![Frame::text(refused.to_string())])
    });
    let error = json!({"code": -32700, "message": "Parse error"});
    let unasked = json!({"jsonrpc": "2.0", "error": error}).to_string();
    let answer = |conn| Step::Respond {
        conn,
        with: with.clone(),
    };
    let mut script = vec![
        Step::Accept,
        answer(0),
        Step::Respond {
            conn: 0,
            with: refuse,
        },
        Step::Accept,
        answer(1),
        Step::Push {
            conn: 1,
            frame: Frame::text(unasked),
        },
        Step::Close { conn: 1 },
        Step::Accept,
    ];
    // The auth, the four subscriptions and the arm.
    script.extend((0..6).map(|_| answer(2)));
    let stub = StubServer::start(WsScript::new(script), routes())
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    let ended = |epoch: u32| {
        let line = format!("connection ConnKey {{ conn: 0, epoch: {epoch} }} ended: ");
        let at = printed
            .find(&line)
            .unwrap_or_else(|| panic!("no {line}:\n{printed}"));
        let why = &printed[at + line.len()..];
        (at, &why[..why.find("; the session").unwrap()])
    };
    assert_eq!(ended(0).1, "-32602: no such channel", "{printed}");
    let (end, why) = ended(1);
    assert_eq!(why, "the venue closed it, giving no code", "{printed}");
    let told = "venue error naming no request: Other, -32700: Parse error\n";
    assert!(printed[..end].contains(told), "{printed}");
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (0, 0),
        "{printed}"
    );
}

/// The fixture's order book with `side` (`bids` or `asks`) emptied, as Paradex's testnet
/// answers a market where nobody rests on that side (`"asks":[]`).
fn one_sided(side: &str) -> Vec<u8> {
    let mut book: Value = serde_json::from_slice(&book()).unwrap();
    book[side] = json!([]);
    for key in [
        "best_ask_api",
        "best_ask_interactive",
        "best_bid_api",
        "best_bid_interactive",
    ] {
        if key.contains(&side[..3]) {
            book.as_object_mut().unwrap().remove(key);
        }
    }
    book.to_string().into_bytes()
}

#[test]
fn a_buy_needs_only_the_bid_side_and_a_sell_only_the_ask_side() {
    // The owner's testnet BTC and ETH books have bids but no asks (2026-10-09). A buy rests
    // behind the best bid and a sell behind the best ask: the other side is not needed, and
    // the inventory cap is then at the higher of the order's price and the bid (Codex
    // r4226246459: a buy's own price is below the bid, so a position would be worth more than
    // the cap at the market).
    let opts_on = |side: OrderSide| {
        let Ok(Parsed::Trade(mut opts)) = args::parse(strings(&MARKET_ARGS)) else {
            panic!("the market flags parse");
        };
        opts.side = side;
        *opts
    };
    let book_of = |bytes: Vec<u8>, opts: &Options| {
        let specs = trade::specs(
            &fbc_venue_paradex::ParadexFactory,
            &trade::config(opts),
            opts,
        )
        .unwrap();
        fbc_venue_paradex::md::rest::decode_orderbook(&bytes, &specs).unwrap()
    };
    let buy = opts_on(OrderSide::Buy);
    let priced = trade::price(&buy, &book_of(one_sided("asks"), &buy)).unwrap();
    // 3% under the best bid of 62000.2, floored onto the tick; $50 at the bid is 80 lots, not
    // the 83 it is at the order's price.
    assert_eq!(priced.px, Decimal::from_str("60140.1").unwrap());
    assert_eq!(
        (priced.bid, priced.ask),
        (Some(Decimal::from_str("62000.2").unwrap()), None)
    );
    assert_eq!(priced.inventory.get(), 80);
    let sell = opts_on(OrderSide::Sell);
    let priced = trade::price(&sell, &book_of(one_sided("bids"), &sell)).unwrap();
    // 3% over the best ask of 62000.5, ceiled onto the tick.
    assert_eq!(priced.px, Decimal::from_str("63860.6").unwrap());
    assert_eq!(
        (priced.bid, priced.ask),
        (None, Some(Decimal::from_str("62000.5").unwrap()))
    );
    // The side the order rests behind is needed.
    let err = trade::price(&buy, &book_of(one_sided("bids"), &buy))
        .err()
        .unwrap();
    assert!(err.contains("no bid"), "{err}");
    let err = trade::price(&sell, &book_of(one_sided("asks"), &sell))
        .err()
        .unwrap();
    assert!(err.contains("no ask"), "{err}");
}

#[test]
fn at_mark_judges_the_minimum_at_the_mark_alone() {
    // FBC-6r81's review: `at_mark` judges the order's notional at the mark only, as before it
    // called fbc-live's sizing; `price` judged it at the order's own price. 16 lots on the
    // 0.00001 step are $9.92 at 62000, below the $10 minimum, and $11.20 at a mark of 70000.
    let Ok(Parsed::Trade(opts)) = args::parse(strings(&MARKET_ARGS)) else {
        panic!("the market flags parse");
    };
    let order = || trade::Priced {
        bid: Some(Decimal::from(62_001)),
        ask: None,
        ticks: fbc_core::Ticks(620_000),
        px: Decimal::from(62_000),
        qty: fbc_core::Lots::new(16).unwrap(),
        size: Decimal::from_str("0.00016").unwrap(),
        notional: Decimal::from_str("9.92").unwrap(),
        mark_notional: None,
        resting: fbc_core::Lots::new(17).unwrap(),
        inventory: fbc_core::Lots::new(80).unwrap(),
    };
    let high = trade::at_mark(&opts, order(), Some(Decimal::from(70_000))).unwrap();
    assert_eq!(high.mark_notional, Some(Decimal::from_str("11.2").unwrap()));
    // At a mark of 60000 it is $9.60: refused at the mark.
    let err = trade::at_mark(&opts, order(), Some(Decimal::from(60_000)))
        .err()
        .unwrap();
    assert!(err.contains("at the mark price 60000 is $9.6"), "{err}");
}

#[tokio::test]
async fn a_buy_on_a_book_with_no_asks_places_and_cancels_as_on_a_full_book() {
    let placed = Arc::new(Mutex::new(Placed::default()));
    let routes = routes_answering(
        reply(200, format!(r#"{{"jwt_token":"{TOKEN}"}}"#)),
        one_sided("asks"),
    );
    let stub = StubServer::start(script(Arc::clone(&placed)), routes)
        .await
        .unwrap();
    let opts = options(&stub, "10");
    let (report, printed) = run_against(&opts).await;
    stub.finished().await.unwrap();
    assert!(report.ok, "{printed}");
    assert!(printed.contains("BBO bid 62000.2 ask none"), "{printed}");
    assert!(
        printed.contains("BBO again bid 62000.2 ask none"),
        "{printed}"
    );
    // The inventory cap at the bid, above the order's price: $50 at 62000.2 is 80 lots.
    assert!(
        printed.contains("caps: resting 33 lots per side, inventory 80 lots"),
        "{printed}"
    );
    assert_eq!(
        (report.places_sent, report.cancels_sent),
        (1, 1),
        "{printed}"
    );
}

#[test]
fn the_default_lease_directory_is_under_an_absolute_home_only() {
    // Codex r4226246468: a relative HOME would put the leases and the client-id mark under
    // the directory the run starts in, so two runs started in different directories would
    // not exclude each other. It is refused, as a relative --lease-dir is.
    assert_eq!(
        testnet::lease_dir_under(Some("/home/trader".into())),
        Ok(PathBuf::from("/home/trader/.fueledbychai/testnet_trade"))
    );
    for home in [Some("home/trader".into()), Some("".into()), None] {
        let err = testnet::lease_dir_under(home).unwrap_err();
        assert!(err.contains("give --lease-dir"), "{err}");
    }
    let err = testnet::lease_dir_under(Some("trader".into())).unwrap_err();
    assert!(err.contains("not an absolute path"), "{err}");
    // The value itself is never shown.
    assert!(!err.contains("trader"), "{err}");
}

#[test]
fn a_stub_host_is_a_numeric_loopback_address_never_a_name() {
    // Codex r4217903067: 'localhost' is a name a resolver may map anywhere, so it is not
    // taken as a stub on this machine: only 127.0.0.0/8 and [::1] are.
    for (r, w) in [
        ("http://localhost:9/v1", "ws://localhost:9/v1"),
        ("http://LOCALHOST:9/v1", "ws://127.0.0.1:9/v1"),
        ("http://127.0.0.1:9/v1", "ws://localhost:9/v1"),
    ] {
        assert!(args::testnet_guard(r, w, None).is_err(), "{r} {w}");
    }
    assert_eq!(
        args::testnet_guard("http://127.1.2.3:9/v1", "ws://[::1]:9/v1", None),
        Ok(args::Target::LoopbackStub)
    );
}

#[test]
fn a_bracketed_ipv6_proxy_is_kept_without_its_brackets() {
    // Codex r4217903060: the connector resolves (host, port), which takes ::1 but not [::1].
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&["--socks5", "[::1]:1080"]));
    let Ok(Parsed::Trade(opts)) = args::parse(argv) else {
        panic!("a bracketed IPv6 proxy is taken");
    };
    assert_eq!(
        opts.proxy,
        ProxyConfig::Socks5 {
            host: "::1".to_owned(),
            port: 1080
        }
    );
    let mut argv = strings(&MARKET_ARGS);
    argv.extend(strings(&["--socks5", "proxy.example:1080"]));
    let Ok(Parsed::Trade(opts)) = args::parse(argv) else {
        panic!("a named proxy is taken");
    };
    assert_eq!(
        opts.proxy,
        ProxyConfig::Socks5 {
            host: "proxy.example".to_owned(),
            port: 1080
        }
    );
}

#[test]
fn drain_notes_name_a_cut_drain_and_a_run_that_did_not_end() {
    let clean = ExecCounters::default();
    assert!(trade::drain_notes(&Ok(()), &clean).is_empty());
    // The bound passed before the drain had read everything: what it left was never read.
    let cut = ExecCounters {
        drains_cut: 1,
        ..ExecCounters::default()
    };
    let notes = trade::drain_notes(&Ok(()), &cut);
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("cut at its 1 s bound"), "{notes:?}");
    // The run did not end within the wait, or ended in an error: said with why.
    let late: Result<(), String> = Err("it did not end within 5 s".to_owned());
    let notes = trade::drain_notes(&late, &clean);
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(notes[0].contains("it did not end within 5 s"), "{notes:?}");
    assert_eq!(trade::drain_notes(&late, &cut).len(), 2);
}

#[test]
fn a_session_that_ended_before_the_run_names_each_order_that_may_rest() {
    // Of four orders of ours: `open` rests, `unknown`'s place was never answered, `shown` ended
    // here and a reconnect's resync showed it resting, and `ended` ended. All but the last may
    // rest once the session is gone.
    use fbc_core::{
        CancelReason, Channel, CidMatch, ItemRef, MonoNs, Namespace, NewOrder, OrderKind, Side,
        SubmitOutcome, Ticks, Tif, VenueOrderSnapshot, VenueOrderState, WallNs, encode_cid,
    };
    use fbc_core::{InstrumentId, Lots};
    use fbc_oms::{
        FillLedger, LadderConfig, LedgerConfig, OrderKey, OrderOp, Registry, ResyncSnapshot,
    };
    let [open, unknown, shown, ended] = minted();
    let caps = fbc_venue_paradex::factory::caps();
    let order_caps = caps.exec.clone().unwrap().order;
    let (inst, qty) = (InstrumentId::new(1), Lots::new(3).unwrap());
    let row = |cid, vid: &str, state| VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid)),
        vid: fbc_core::dispatch(&caps, Namespace::new(1), |s| s.venue_order_id(vid)).unwrap(),
        inst,
        side: Side::Sell,
        state,
        px: Some(Ticks(620_000)),
        qty,
        cum_filled: Lots::ZERO,
        post_only: None,
        reduce_only: None,
    };
    let ladder = LadderConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    )
    .unwrap();
    let snapshot = |orders| ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders,
        positions: vec![],
    };
    let key = |n| OrderKey {
        venue: Some(n),
        ingest: n,
    };
    let rests = |cid, vid| row(cid, vid, VenueOrderState::Open);
    let mut reg = Registry::new();
    let first = vec![rests(open, "V-1"), rests(shown, "V-3"), rests(ended, "V-4")];
    reg.resync(&ladder, &order_caps, &snapshot(first), key(1))
        .unwrap();
    reg.insert(NewOrder {
        cid: unknown,
        inst,
        side: Side::Buy,
        qty,
        kind: OrderKind::Limit { px: Ticks(610_000) },
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    })
    .unwrap();
    let item = ItemRef {
        idx: 0,
        cid: Some(unknown),
        vid: None,
    };
    reg.on_outcome(
        unknown,
        OrderOp::Place,
        &item,
        &SubmitOutcome::Unknown,
        MonoNs(1),
    )
    .unwrap();
    let ledger = FillLedger::new(
        LedgerConfig {
            max_age: Duration::from_secs(60),
            max_entries: 10,
        },
        WallNs(0),
    )
    .unwrap();
    let mut link = link::Link::new(reg, ledger, order_caps.clone(), ladder);
    // The link learns each order from what the session tells it; no session is attached, so it
    // sends nothing.
    link.on_unprotected(&[
        rests(open, "V-1"),
        rests(unknown, "V-2"),
        rests(shown, "V-3"),
        rests(ended, "V-4"),
    ]);
    let gone = |cid, vid| row(cid, vid, VenueOrderState::Canceled(CancelReason::Requested));
    let second = vec![rests(open, "V-1"), gone(shown, "V-3"), gone(ended, "V-4")];
    link.reg()
        .resync(&ladder, &order_caps, &snapshot(second), key(2))
        .unwrap();
    let Ok(Parsed::Trade(opts)) = args::parse(strings(&MARKET_ARGS)) else {
        panic!("the market flags parse");
    };
    let left = trade::may_rest(&opts, &link, &[rests(shown, "V-3")]);
    let named = |cid, of: &str| {
        format!(
            "possibly live on Paradex: {of} on {MARKET}, client id {}; check Paradex and cancel it \
             by hand",
            encode_cid(&order_caps.client_id, cid).unwrap()
        )
    };
    assert_eq!(
        left,
        [
            named(open, "SELL 0.00003 at 62000.0"),
            named(unknown, "BUY 0.00003 at 61000.0"),
            named(shown, "SELL 0.00003 at 62000.0"),
        ]
    );
    // The session is gone with its connection, dropped with no close frame: that is the reason.
    let notes = trade::ended_first("it failed", &left[..1]);
    assert_eq!(
        notes,
        [
            "the session ended before the run did: it failed; nothing more can be sent".to_owned(),
            format!(
                "an order of ours may rest: the session ended with its connection, and nothing \
                 shows that Paradex cancelled it: {}",
                left[0]
            ),
        ]
    );
    assert_eq!(trade::ended_first("it failed", &[]), notes[..1]);
}

#[test]
fn a_run_passes_after_its_drain_only_when_the_audit_passed_and_the_drain_left_no_note() {
    let clean = ExecCounters::default();
    let cut = ExecCounters {
        drains_cut: 1,
        ..ExecCounters::default()
    };
    let late: Result<(), String> = Err("it did not end within 5 s".to_owned());
    assert!(trade::passes_after_drain(
        true,
        &trade::drain_notes(&Ok(()), &clean)
    ));
    assert!(!trade::passes_after_drain(
        false,
        &trade::drain_notes(&Ok(()), &clean)
    ));
    // A drain the bound cut, or a run that did not end as a drain ends, fails a run whose
    // audit passed.
    for notes in [
        trade::drain_notes(&Ok(()), &cut),
        trade::drain_notes(&late, &clean),
    ] {
        assert!(!trade::passes_after_drain(true, &notes), "{notes:?}");
    }
}

/// A handler that keeps nothing: the sessions below are never run.
struct Nothing;

impl ExecHandler for Nothing {
    fn on_exec(&mut self, _env: Envelope<ExecEvent>) {}
}

/// A Paradex session on loopback URLs nothing listens on, and its control: built, never run
/// against anything.
fn never_run_session() -> (ExecSession<Nothing>, ExecControl) {
    let factory: &'static fbc_venue_paradex::ParadexFactory = &fbc_venue_paradex::ParadexFactory;
    let cfg = testnet::config("http://127.0.0.1:9/v1", "ws://127.0.0.1:9/v1");
    let specs = testnet::specs(
        factory,
        &cfg,
        MARKET,
        Decimal::from_str("0.1").unwrap(),
        Decimal::from_str("0.00001").unwrap(),
    )
    .unwrap();
    let session_cfg =
        testnet::session_config(factory, cfg, secrets(), specs, &ProxyConfig::Direct, 1).unwrap();
    ExecSession::new(session_cfg, Nothing).unwrap()
}

#[tokio::test(start_paused = true)]
async fn drive_then_drain_reports_a_session_that_ended_first_and_a_run_not_ended_within_the_wait() {
    let bound = DrainBound::new(trade::DRAIN_BOUND).unwrap();
    let wait = trade::DRAIN_WAIT;
    let never = || std::future::pending::<((), ExecControl)>();
    // The session's end before the driver's is an error naming it.
    let refused =
        testnet::drive_then_drain(async { Err::<(), _>("refused") }, never(), bound, wait);
    assert_eq!(refused.await.unwrap_err(), "refused");
    let stopped = testnet::drive_then_drain(async { Ok::<(), String>(()) }, never(), bound, wait);
    assert_eq!(stopped.await.unwrap_err(), "stopped");
    // The driver done, the drain asked: a run that ends then (here, one asked before it
    // connects anything, decision 0169 item 2) ended, the driver's output handed back.
    let (mut session, control) = never_run_session();
    let drained =
        testnet::drive_then_drain(session.run(), async { (7, control) }, bound, wait).await;
    assert_eq!(drained.unwrap(), (7, Ok(())));
    assert_eq!(session.counters().drained, 0);
    // One that ends in an error after the drain was asked did not end as a drain ends.
    let (_session, control) = never_run_session();
    let broken = testnet::drive_then_drain(
        async { Err::<(), _>("broken") },
        async { (8, control) },
        bound,
        wait,
    );
    let (out, ended) = broken.await.unwrap();
    assert_eq!(out, 8);
    assert!(ended.unwrap_err().contains("broken"));
    // One still running at the end of the wait did not end within it.
    let (_session, control) = never_run_session();
    let start = tokio::time::Instant::now();
    let late = testnet::drive_then_drain(
        std::future::pending::<Result<(), String>>(),
        async { (9, control) },
        bound,
        wait,
    );
    let (out, ended) = late.await.unwrap();
    assert_eq!(out, 9);
    assert!(ended.unwrap_err().contains("did not end within 5 s"));
    assert_eq!(start.elapsed(), wait);
}
