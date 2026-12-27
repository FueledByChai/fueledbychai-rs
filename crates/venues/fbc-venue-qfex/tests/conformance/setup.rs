//! What QFEX's conformance fixtures (`fixtures/qfex/conformance`) assume (FBC-jdj7): the probe on
//! QFEX's pre-production origins (decision 0132 item 6; nothing connects unless an order-entry
//! check points it at the stub), bound to the suite's account key; one made-up instrument,
//! `XMPL-USD`, listing every v1 shape (decision 0136) on a 0.01 price grid and a 0.01 size step;
//! synthetic credentials; the golden commands, unsigned ([`goldens`]); the AsyncAPI's
//! authentication reply and subscription confirmations as the bootstrap; venue order ids written
//! as UUIDs (`suite::uuid_venue_order_id`, FBC-6rfe), the only form QFEX's encoder names an order
//! by; and how QFEX's order entry answers over the stub server ([`order_entry`]), its frames in
//! the shapes the place stages captured on QFEX production
//! (`fixtures/qfex/exec-recorded/places-production/`), every value made up.
//!
//! The order-entry checks place the harness's plainest shape, a limit GTC, which the stub
//! answers as QFEX answered the run's places: an `order_response` `ACK` echoing the client id and
//! symbol, then a `position_response` of the symbol, which gives the place its final phase
//! (decision 0162, the one exception to decision 0132 item 8's rule that nothing is matched by
//! arrival order: the codec's module documentation), and a cancel's `CANCELLED`, then a
//! `position_response`, as QFEX answered stage three's. A refused place is an `order_response`
//! with the reject status, from the table the codec maps from QFEX's enums page.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use fbc_conformance::suite::{
    self, Answer, BatchFailures, BootReply, Bootstrap, Golden, OrderEntryStub, RefusedItem,
    Replier, Setup, UnansweredItem,
};
use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Responded, Responder, StubServer,
};
use fbc_core::{
    AccountKey, AssetSym, CancelOrder, Channel, CidMint, ClientIdFormat, ClientOrderId, EncodeCtx,
    FundingSpec, InstrumentId, InstrumentKind, InstrumentSpec, Lots, MonoNs, Namespace,
    NamespaceLease, NewOrder, NonceBlock, OrderKind, OrderKindTag, OrderRef, OrderShapes,
    PriceGrid, QueryOrder, RpcId, Secret, Secrets, Side, SizeStep, SpecTable, TagSet, Ticks, Tif,
    TradingStatus, UnderlyingId, VenueCommand, VenueConfig, VenueFactory, VenueId, VenueOrderId,
    WallNs, dispatch, dispatch_market_data, encode_cid,
};
use fbc_runtime::http::Method;
use fbc_venue_qfex::exec::{CHANNELS, TRADE};
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PAGE_SIZE, KEY_RESYNC_TIMEOUT, KEY_RPC_TIMEOUT, PREPROD_MDS, PREPROD_PROBE,
    PREPROD_REST, PREPROD_TRADE,
};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL, Qfex, auth};
use serde_json::{Value, json};

/// QFEX's conformance fixture directory.
pub const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/qfex/conformance"
);
/// A made-up public key, in the alphabet QFEX's examples show.
pub const PUBLIC: &str = "qfex_pub_SYNTHETIC_0001";
/// A made-up secret.
pub const SECRET: &str = "synthetic-qfex-secret-0001";
/// The made-up instrument every check trades: `XMPL-USD`.
pub const XMPL: InstrumentId = InstrumentId::new(7);
pub const SYMBOL: &str = "XMPL-USD";

/// The probe on QFEX's pre-production origins, for the primary account, bound to the suite's
/// account key, 1, which its order-entry checks run their session for (decision 0122).
pub fn cfg() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_EXEC_MODE, PREPROD_PROBE);
    cfg.insert(auth::TRADE_URL, PREPROD_TRADE);
    cfg.insert(KEY_REST_URL, PREPROD_REST);
    cfg.insert(KEY_MDS_URL, PREPROD_MDS);
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_PAGE_SIZE, "1000");
    cfg.insert(KEY_RESYNC_TIMEOUT, "30s");
    cfg.insert(KEY_RPC_TIMEOUT, "2500ms");
    cfg.insert(auth::ACCOUNT_ID, "primary");
    cfg.insert(auth::ACCOUNT_KEY, "1");
    cfg.insert(auth::PUBLIC_KEY, PUBLIC);
    cfg
}

pub fn secrets() -> Secrets {
    let mut secrets = Secrets::new();
    secrets.insert(auth::PUBLIC_KEY, Secret::new(PUBLIC.to_owned()));
    secrets.insert(auth::SECRET_KEY, Secret::new(SECRET.to_owned()));
    secrets
}

/// `XMPL-USD`, listing every v1 shape: LIMIT and ALO, GTC and IOC (decision 0136), with a
/// made-up largest order, as discovery reads one from refdata.
pub fn spec() -> InstrumentSpec {
    let caps = Qfex.caps(&cfg()).unwrap();
    let venue_symbol = dispatch_market_data(&caps, |scope| scope.venue_symbol(SYMBOL)).unwrap();
    let usd = AssetSym::new("USD").unwrap();
    InstrumentSpec {
        id: XMPL,
        venue: VenueId::new(4),
        venue_symbol,
        native_id: None,
        underlying: UnderlyingId::new(XMPL.get()),
        kind: InstrumentKind::Perpetual,
        price_grid: PriceGrid::fixed("0.01".parse().unwrap()).unwrap(),
        quote_grid: None,
        size_step: SizeStep::new("0.01".parse().unwrap()).unwrap(),
        min_size: Lots::new(1).unwrap(),
        min_notional: None,
        max_order_size: Some(Lots::new(100_000).unwrap()),
        position_limit: None,
        price_band: None,
        max_open_orders: None,
        multiplier: rust_decimal::Decimal::ONE,
        quote_ccy: usd,
        settle_ccy: usd,
        funding: FundingSpec::Unknown,
        public_fees: None,
        status: TradingStatus::Trading,
        sessions: None,
        signing: None,
        order_shapes: Some(OrderShapes {
            kinds: TagSet::of(&[OrderKindTag::Limit]),
            post_only: true,
            tifs: TagSet::of(&[Tif::Gtc, Tif::Ioc]),
        }),
        version: 1,
        fetched_at: WallNs(0),
    }
}

pub fn specs() -> SpecTable {
    let mut specs = SpecTable::new();
    specs.insert(spec());
    specs
}

/// What the fixtures assume (the module documentation).
pub fn probe() -> Setup {
    Setup {
        specs: specs(),
        cfg: cfg(),
        creds: secrets(),
        goldens: goldens(),
        exec_stream: TRADE,
        order_entry: Some(order_entry()),
        bootstrap: Some(bootstrap()),
        venue_order_ids: suite::uuid_venue_order_id,
    }
}

/// The AsyncAPI's `{"authenticated":true}`, then a `subscribed` confirmation of each private
/// channel, after which the codec reports its stream authenticated (FBC-bsou).
pub fn bootstrap() -> Bootstrap {
    let mut replies = vec![BootReply::Text(AUTHENTICATED.to_owned())];
    replies.extend(CHANNELS.iter().map(|c| BootReply::Text(subscribed(c))));
    Bootstrap { replies }
}

const AUTHENTICATED: &str = r#"{"authenticated":true}"#;

fn subscribed(channel: &str) -> String {
    format!(r#"{{"subscribed":"{channel}"}}"#)
}

// ----- The stub's answers -----

/// An empty `get_user_orders` page, as every resync the place stages ran read one.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;
/// The AsyncAPI's trades page, listing nothing.
const NO_TRADES: &str = r#"{"user_trades_response":[]}"#;
/// `GET /user/positions`: the account flat.
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;

/// How QFEX's order entry answers over the stub server (module documentation): the positions
/// read flat over HTTP; the opening's six frames (authentication, three subscriptions, the
/// arm and the resync's first page) each answered by its `type`; and each place and cancel.
pub fn order_entry() -> OrderEntryStub {
    let http =
        HttpRouter::new().route_fn(Method::GET, PathPattern::exact("/user/positions"), |_| {
            HttpReply {
                status: 200,
                body: FLAT.as_bytes().to_vec(),
            }
        });
    OrderEntryStub {
        point,
        http,
        opening: (0..6).map(|_| opener()).collect(),
        reply: replier(),
        // QFEX takes no batch (its caps declare none), so mixed_batch never asks; an item
        // would be refused with its own reject status and answered on its own.
        batch: BatchFailures {
            refused: RefusedItem::Rejected,
            unanswered: UnansweredItem::AtDeadline,
        },
    }
}

/// Every QFEX origin at the stub's loopback ports: the probe's guard admits loopback only when
/// every origin is loopback (decision 0132 item 6).
pub fn point(cfg: &mut VenueConfig, stub: &StubServer) {
    let ws = stub.ws_url("");
    cfg.insert(auth::TRADE_URL, &ws);
    cfg.insert(KEY_MDS_URL, &ws);
    cfg.insert(KEY_REST_URL, &stub.http_url(""));
}

fn request(frame: &Frame) -> Result<(String, Value), String> {
    let Frame::Text(text) = frame else {
        return Err("a binary frame from the client".into());
    };
    let v = serde_json::from_str(text).map_err(|e| e.to_string())?;
    Ok((text.clone(), v))
}

/// One frame of an opening, answered by its `type`: the authentication, a subscription's
/// confirmation, the arm's ack echoing it as QFEX production's did (`fixtures/qfex/
/// exec-recorded/arm-production/`), and the resync's page empty. The page's answer also brings
/// an empty trades page: a reconnect's resync, with our place not seen to end, asks for one once
/// it has the orders' page (decision 0132 item 5), and the opening answers a fixed number of
/// frames; on a first epoch the codec reads it as a page no read asked for.
fn opener() -> Responder {
    Responder::new(|frame| {
        let (text, req) = request(frame)?;
        match req["type"].as_str().unwrap_or("") {
            "auth" => Ok(vec![Frame::text(AUTHENTICATED)]),
            "subscribe" => {
                let channel = req["params"]["channels"][0].as_str().ok_or("no channel")?;
                Ok(vec![Frame::text(subscribed(channel))])
            }
            "cancel_on_disconnect" => Ok(vec![Frame::text(format!(
                r#"{{"ack":{{"incoming_message":{text}}}}}"#
            ))]),
            "get_user_orders" => Ok(vec![Frame::text(EMPTY_PAGE), Frame::text(NO_TRADES)]),
            other => Err(format!("an opening frame of type {other}")),
        }
    })
}

/// One order the stub's venue accepted: what its replies restate.
#[derive(Clone, Debug)]
struct Order {
    params: Value,
}

/// What the stub's venue remembers between requests: each order it accepted by its venue id,
/// the last id it gave, and how many requests it heard, since QFEX gives each a `request_id` of
/// its own (decision 0177).
#[derive(Default)]
struct Book {
    orders: HashMap<String, Order>,
    last: u64,
    requests: u64,
}

impl Book {
    fn accept(&mut self, params: &Value) -> String {
        self.last += 1;
        let vid = format!("{:08x}-5eed-4000-8000-{:012x}", self.last, self.last);
        let order = Order {
            params: params.clone(),
        };
        self.orders.insert(vid.clone(), order);
        vid
    }
}

pub fn replier() -> Replier {
    let book = Arc::new(Mutex::new(Book::default()));
    Replier::new(move |frame, answers| {
        let mut book = book.lock().unwrap_or_else(|e| e.into_inner());
        answer(&mut book, frame, answers)
    })
}

/// An `order_response` of `params`, an `add_order`'s, under the venue id `vid` and `status`,
/// answering the venue's `request`th request, in the members and their order of the place
/// stages' captured `ACK`s (`fixtures/qfex/exec-recorded/places-production/`), every value made
/// up: written by hand, since `serde_json`'s map orders members by name.
fn order_response(params: &Value, vid: &str, status: &str, request: u64) -> String {
    format!(
        concat!(
            r#"{{"order_response":{{"request_id":"0000ffff-0000-4000-8000-{request:012x}","#,
            r#""order_margin":0,"account_order_margin":0,"order_id":"{vid}","symbol":{symbol},"#,
            r#""status":"{status}","quantity":{quantity},"price":{price},"take_profit":0,"#,
            r#""stop_loss":0,"side":{side},"type":{kind},"time_in_force":{tif},"#,
            r#""user_id":"0000ffff-0000-4000-8000-00000000a11c","client_order_id":{cid},"#,
            r#""quantity_remaining":{quantity},"update_time":1760000000.5,"trade_id":null,"#,
            r#""reduce_only":false,"order_origin":"PORT"}}}}"#,
        ),
        request = request,
        vid = vid,
        symbol = params["symbol"],
        status = status,
        quantity = params["quantity"],
        price = params["price"],
        side = params["side"],
        kind = params["order_type"],
        tif = params["order_time_in_force"],
        cid = params["client_order_id"],
    )
}

/// The `position_response` QFEX sent after each `ACK` and `CANCELLED` the place stages
/// captured, flat, of `symbol` with `open` orders open, in the captured members and their order.
fn position_response(symbol: &Value, open: u32) -> String {
    format!(
        concat!(
            r#"{{"position_response":{{"id":"0000ffff-0000-4000-8000-0000000000d1","#,
            r#""symbol":{symbol},"position":0,"margin_alloc":0,"realised_pnl":0,"#,
            r#""unrealised_pnl":0,"net_funding":0,"open_orders":{open},"open_quantity":0,"#,
            r#""leverage":0,"margin":0,"maintenance_margin":0,"average_price":0,"#,
            r#""margin_mode":"cross"}}}}"#,
        ),
        symbol = symbol,
        open = open,
    )
}

fn answer(book: &mut Book, frame: &Frame, answers: &[Answer]) -> Responded {
    let (_, req) = request(frame)?;
    let p = &req["params"];
    let [only] = answers else {
        return Err(format!("{} answers for a single request", answers.len()));
    };
    book.requests += 1;
    let id = book.requests;
    match req["type"].as_str().unwrap_or("") {
        "add_order" => match only {
            Answer::Accept => {
                let vid = book.accept(p);
                Ok(vec![
                    Frame::text(order_response(p, &vid, "ACK", id)),
                    Frame::text(position_response(&p["symbol"], 1)),
                ])
            }
            Answer::Reject => Ok(vec![Frame::text(order_response(
                p,
                "00000000-0000-4000-8000-000000000000",
                "REJECTED",
                id,
            ))]),
            Answer::RejectCode(code) => Ok(vec![Frame::text(order_response(
                p,
                "00000000-0000-4000-8000-000000000000",
                code,
                id,
            ))]),
            Answer::Silent => Ok(Vec::new()),
        },
        "cancel_order" => {
            let vid = p["order_id"].as_str().ok_or("no order_id")?;
            let order = book.orders.get(vid).ok_or(format!("no order {vid}"))?;
            match only {
                Answer::Accept => Ok(vec![
                    Frame::text(order_response(&order.params, vid, "CANCELLED", id)),
                    Frame::text(position_response(&order.params["symbol"], 0)),
                ]),
                Answer::Reject | Answer::RejectCode(_) => {
                    let refused = json!({"order_response": {
                        "request_id": format!("0000ffff-0000-4000-8000-{id:012x}"),
                        "order_id": vid,
                        "status": "NO_SUCH_ORDER",
                    }});
                    Ok(vec![Frame::text(refused.to_string())])
                }
                Answer::Silent => Ok(Vec::new()),
            }
        }
        other => Err(format!("not a request the stub answers: {other}")),
    }
}

// ----- The golden commands -----

/// The namespace the golden commands' client ids are minted in.
pub const GOLDEN_NS: Namespace = Namespace::new(1);

/// The made-up venue order UUID the golden cancel and query name.
pub const GOLDEN_ORDER: &str = "00000000-0000-4000-8000-0000000000c1";

/// Each golden command: its name, its rpc and its command. QFEX signs no order frame, so
/// none carries a signature.
pub fn golden_table() -> Vec<(&'static str, u64, VenueCommand)> {
    vec![
        // A limit GTC buy of 0.01 at 200.50.
        (
            "place",
            21,
            VenueCommand::Place(limit(0, Side::Buy, 1, 20_050, Tif::Gtc, false)),
        ),
        // A post-only GTC sell of 0.02 at 201.00, written as 201.
        (
            "place-post-only",
            22,
            VenueCommand::Place(limit(1, Side::Sell, 2, 20_100, Tif::Gtc, true)),
        ),
        // A limit IOC buy of 0.01 at 199.99.
        (
            "place-ioc",
            23,
            VenueCommand::Place(limit(2, Side::Buy, 1, 19_999, Tif::Ioc, false)),
        ),
        (
            "cancel",
            24,
            VenueCommand::Cancel(CancelOrder {
                target: OrderRef::Venue(vid(GOLDEN_ORDER)),
                inst: XMPL,
                side: Side::Buy,
                placement_nonce: None,
            }),
        ),
        (
            "query",
            25,
            VenueCommand::Query(QueryOrder {
                target: OrderRef::Venue(vid(GOLDEN_ORDER)),
                inst: XMPL,
                placement_nonce: None,
            }),
        ),
    ]
}

/// The golden commands, each encoded at one fixed time with no nonce.
pub fn goldens() -> Vec<Golden> {
    golden_table()
        .into_iter()
        .map(|(name, rpc, cmd)| Golden {
            name,
            rpc: RpcId(rpc),
            ctx: EncodeCtx {
                wall: WallNs(1_759_400_000_200_000_000),
                mono: MonoNs(1),
                nonces: NonceBlock::EMPTY,
            },
            cmd,
        })
        .collect()
}

fn limit(n: usize, side: Side, lots: i64, px: i64, tif: Tif, post_only: bool) -> NewOrder {
    NewOrder {
        cid: cid(n),
        inst: XMPL,
        side,
        qty: Lots::new(lots).unwrap(),
        kind: OrderKind::Limit { px: Ticks(px) },
        tif,
        channel: Channel::Public,
        post_only,
        reduce_only: false,
        reducing: false,
    }
}

pub fn vid(wire: &str) -> VenueOrderId {
    let caps = Qfex.caps(&cfg()).unwrap();
    dispatch(&caps, GOLDEN_NS, |scope| scope.venue_order_id(wire)).unwrap()
}

/// Our `n`th golden client id, minted once per test binary under a lease in a fresh directory
/// at a fixed time, so every run mints the same ids.
pub fn cid(n: usize) -> ClientOrderId {
    static CIDS: OnceLock<Vec<ClientOrderId>> = OnceLock::new();
    let cids = CIDS.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!(
            "fbc-qfex-conformance-goldens-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(1), GOLDEN_NS).unwrap();
        let mut mint = CidMint::new(
            lease,
            fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_759_400_000_000_000_000),
        );
        let cids = (0..3).map(|_| mint.mint().unwrap()).collect();
        drop(mint);
        let _ = std::fs::remove_dir_all(&dir);
        cids
    });
    cids[n]
}

/// Golden client id `n` as `client_order_id` writes it.
pub fn uuid(n: usize) -> String {
    encode_cid(&ClientIdFormat::Uuid, cid(n))
        .unwrap()
        .as_str()
        .to_owned()
}
