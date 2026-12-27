//! FBC-xf9y: decision 0156's crossing intent on QFEX's order-entry codec with no probe mode
//! (`QfexExec::unprobed`, FBC-aecm), end to end. fbc-oms's `ExecutionPlanner` plans each order and
//! cancel on QFEX's caps (`probe_exec_caps`: GTC and IOC limits, no reduce-only flag, cancels by
//! venue id, a two-phase acknowledgement with a 1.5 s risk-reject window), and an `ExecSession`
//! runs the codec through the test's factory against `fbc-conformance`'s stub on 127.0.0.1, its
//! serving script (decision 0150) answering as a QFEX venue model of the test's own:
//!
//! - **The order** (0156 item 2, 0110): one limit IOC at the intent's cap without `reduce_only`,
//!   classified reducing, reported `Downgrade::NoReduceOnly`, written as an `add_order` of
//!   `LIMIT` and `IOC` naming no member QFEX's `AddOrderCommand` does not define.
//! - **Its remainder** (0156 item 5): cancelled by venue id at the first pass after a `FILLED`
//!   states a part filled, inside the risk-reject window; with nothing filled, only once the
//!   window has passed since its `ACK`, never before.
//! - **Its end frees the next attempt** (0156 item 4, 0110 point 5): our cancel's `CANCELLED`,
//!   or QFEX's own `CANCELLED` after a partial `FILLED`, QFEX's documented IOC remainder (0164
//!   item 2; 0166 item 10, rule (c)), ends it, and the consumer's next attempt is planned for
//!   what is left.
//! - **The path still held**: an `IOC_PARTIALLY_FILLED` with a remainder and nothing after it
//!   stays Open, as 0132 item 8 reads an `IOC_*` status by the quantities it states, in every
//!   mode alike (0163 item 2); its remainder cancel meets `NO_SUCH_ORDER`, which ends nothing,
//!   and the next attempt is held. 0156 item 8 and its Consequences, as 0151 item 8, expected
//!   FBC-jdj7 to end it; FBC-jdj7's captures did not show that status, so it is unchanged until
//!   FBC-89z4's capture and a record decide it (FBC-bd9y).
//!
//! What a live `CANCELLED`'s `quantity_remaining` states is unmeasured (decision 0166 item 16,
//! FBC-89z4): no QFEX page says it is what was left, and the codec with no probe mode reads the
//! filled part as `quantity` less it (fence (c) is `production_supervised`'s alone). The stub
//! here states the true remainder, so these tests prove the path, not that reading.
//!
//! Each test runs on a paused clock that only the test moves: a blocking task held until the
//! test ends keeps tokio from moving it while socket I/O is under way. Every wait is for the
//! stub's answer to a place or a cancel to have reached the handler whole (each ends with a
//! `position_response`, but a `NO_SUCH_ORDER`, which the handler hears as the cancel's outcome),
//! bounded by wall-clock time so a regression fails rather than hangs, and each plan is timed on
//! the session's own clock (`ExecOrders::now`), on which the handler's events are stamped. Before
//! it stops the session, each test has the stub ping its connection (`Pusher::barrier`): the
//! answer shows the session read every frame the stub wrote and still holds its one epoch open.
//!
//! As in `tests/unprobed.rs`, the sessions open the test factory's plan, a loopback stub alone
//! (decision 0163 item 4). Every key, account, id and frame here is synthetic, built from the
//! shapes QFEX's pages show; `XMPL-USD` is made up.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
#[path = "clustered_move/glue.rs"]
mod glue;

#[allow(dead_code)]
mod unprobed_venue;

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Pusher, Responded, Responder, StubServer, WsScript,
};
use fbc_core::{
    AccountKey, AckLevel, AckModel, Bps, CancelReason, Channel, CidMint, ClientOrderId, ConnKey,
    Decimal, Envelope, ExecEvent, ItemRef, Lots, NamespaceLease, NewOrder, OrderKind, RejectKind,
    RpcId, Side, SignedLots, SubmitHandle, SubmitOutcome, Ticks, Tif, TradingStatus, VenueCommand,
    VenueFactory, VenueMode, VenueOrderId, WallNs, encode_cid,
};
use fbc_oms::{
    Admission, Batching, CROSSING_LEVEL, CrossingIntent, DesiredBook, Downgrade, ExecutionPlanner,
    FillLedger, HeldReason, LedgerConfig, OrdState, Plan, PlanVenue, Planned, PlannerConfig,
    RateView, Stage, TerminalKind,
};
use fbc_runtime::http::Method;
use fbc_runtime::{ExecControl, ExecHandler, ExecOrders, ExecSession};
use fbc_venue_qfex::exec::{CLIENT_ID_FORMAT, RISK_REJECT_WINDOW};
use serde_json::Value;

use glue::{Glue, GlueHandler};
use probe_harness::{AUTHENTICATED, NS, fill_frame, order_frame, position_frame, quoted};
use unprobed_venue::{Dir, UnprobedVenue, ladder, registry_at, session_config, setup_cfg};

/// The crossing intent's cap, a sell's lowest price: 199.99 on the instrument's 0.01 grid.
const CAP: Ticks = Ticks(19_999);
/// The cap as `add_order` writes it.
const CAP_WIRE: &str = "199.99";
/// The account's position, long 5 lots of 0.01: the registry's seed, and the venue's.
const LONG: i64 = 5;
/// What a partial `FILLED` or `IOC_PARTIALLY_FILLED` states filled of the first IOC, in lots.
const PART: i64 = 2;
/// The opening's six frames, sorted: the authentication, the three subscriptions, the arm and
/// the resync's page.
const OPENING: [&str; 6] = [
    "auth",
    "cancel_on_disconnect",
    "get_user_orders",
    "subscribe",
    "subscribe",
    "subscribe",
];
/// An empty `get_user_orders` page.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;
/// `GET /user/positions`: long 0.05 `XMPL-USD`, no order open, as the registry is seeded.
const POSITIONS: &str =
    r#"{"balance":{},"positions":[{"symbol":"XMPL-USD","position":0.05,"open_orders":0}]}"#;

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

/// `n` lots of 0.01 as QFEX writes a quantity.
fn wire(n: i64) -> String {
    Decimal::new(n, 2).to_string()
}

// ----- The stub's venue -----

/// How the stub's venue answers the run's first `add_order`, the crossing IOC; every later one
/// fills whole at once.
#[derive(Copy, Clone, Debug)]
enum Ioc {
    /// Filled whole: a `fill_response`, then a `FILLED` stating nothing left.
    Whole,
    /// [`PART`] filled: a `fill_response`, then a `FILLED` stating the rest left, and nothing
    /// more until a cancel names it.
    PartLeftOpen,
    /// [`PART`] filled, a `FILLED` stating the rest left, then QFEX's own `CANCELLED` of the
    /// remainder (decision 0164 item 2), under the `request_id` of the IOC's `ACK`: no capture
    /// shows which it carries, and this one would refuse the IOC were nothing filled (decision
    /// 0177 item 1).
    PartThenVenueEnd,
    /// [`PART`] filled, an `IOC_PARTIALLY_FILLED` stating the rest left, and nothing after it:
    /// the venue holds the order ended, so a cancel meets `NO_SUCH_ORDER`.
    PartiallyFilledAlone,
    /// Acknowledged, and nothing more until a cancel names it.
    AckedOnly,
}

/// An order the stub's venue accepted: its `add_order` params, what is left of it, and whether
/// it is open.
struct Order {
    params: Value,
    left: i64,
    open: bool,
}

/// What the stub's venue holds: the account's position in lots, the orders by venue id, how
/// many places and trades it has made and `request_id`s it has given, and, for the test's waits, how many places and cancels it
/// has answered and how many `position_response`s it has sent in those answers.
struct Book {
    ioc: Ioc,
    position: i64,
    orders: HashMap<String, Order>,
    adds: u64,
    trades: u64,
    requests: u64,
    answers: usize,
    positions: usize,
}

impl Book {
    fn new(ioc: Ioc) -> Book {
        Book {
            ioc,
            position: LONG,
            orders: HashMap::new(),
            adds: 0,
            trades: 0,
            requests: 0,
            answers: 0,
            positions: 0,
        }
    }

    /// A `request_id` no frame carried yet, as JSON.
    fn request(&mut self) -> String {
        self.requests += 1;
        quoted(&format!("0000ffff-0000-4000-8000-{:012x}", self.requests))
    }

    /// An `order_response` of the order `vid` in `status` under the `request_id` `request`,
    /// stating what is left of it, in the members of
    /// `fixtures/qfex/private/order_response.json`.
    fn order_response(&self, vid: &str, status: &str, request: &str) -> String {
        let o = &self.orders[vid];
        let p = &o.params;
        let (vid, status, left) = (quoted(vid), quoted(status), wire(o.left));
        let (symbol, qty, px) = (p["symbol"].to_string(), p["quantity"].to_string(), price(p));
        let (side, kind) = (p["side"].to_string(), p["order_type"].to_string());
        let (tif, cid) = (
            p["order_time_in_force"].to_string(),
            p["client_order_id"].to_string(),
        );
        order_frame(&[
            ("request_id", Some(request)),
            ("order_id", Some(&vid)),
            ("symbol", Some(&symbol)),
            ("status", Some(&status)),
            ("quantity", Some(&qty)),
            ("price", Some(&px)),
            ("side", Some(&side)),
            ("type", Some(&kind)),
            ("time_in_force", Some(&tif)),
            ("client_order_id", Some(&cid)),
            ("quantity_remaining", Some(&left)),
        ])
    }

    /// A `fill_response` of `n` lots of the order `vid` at its price, under a trade id of its
    /// own, as a taker's: what is left of the order and the account's position move with it.
    fn fill(&mut self, vid: &str, n: i64) -> String {
        self.trades += 1;
        let trade = quoted(&format!("55555555-5555-4555-8555-{:012x}", self.trades));
        let o = self.orders.get_mut(vid).unwrap();
        o.left -= n;
        let p = &o.params;
        self.position += if p["side"] == "SELL" { -n } else { n };
        let (vid, qty, left, px) = (quoted(vid), wire(n), wire(o.left), price(p));
        let (symbol, side) = (p["symbol"].to_string(), p["side"].to_string());
        let (kind, tif) = (
            p["order_type"].to_string(),
            p["order_time_in_force"].to_string(),
        );
        let cid = p["client_order_id"].to_string();
        fill_frame(&[
            ("trade_id", Some(&trade)),
            ("symbol", Some(&symbol)),
            ("price", Some(&px)),
            ("quantity", Some(&qty)),
            ("side", Some(&side)),
            ("aggressor_side", Some(&side)),
            ("order_id", Some(&vid)),
            ("order_type", Some(&kind)),
            ("tif", Some(&tif)),
            ("order_price", Some(&px)),
            ("client_order_id", Some(&cid)),
            ("remaining_quantity", Some(&left)),
        ])
    }

    /// A `position_response` of `XMPL-USD`: the account's position and its orders open.
    fn position_response(&mut self) -> String {
        self.positions += 1;
        let open = self.orders.values().filter(|o| o.open).count().to_string();
        let (symbol, position) = (quoted(setup::SYMBOL), wire(self.position));
        position_frame(&[
            ("symbol", Some(&symbol)),
            ("position", Some(&position)),
            ("open_orders", Some(&open)),
        ])
    }

    /// Ends the order `vid` in `status` under the `request_id` `request`, with the position update
    /// QFEX sent after each order's end in the place stages' captures.
    fn end(&mut self, vid: &str, status: &str, request: &str) -> [String; 2] {
        self.orders.get_mut(vid).unwrap().open = false;
        [
            self.order_response(vid, status, request),
            self.position_response(),
        ]
    }

    /// An `add_order`: acknowledged with the position, then answered as [`Ioc`] says for the
    /// first, filled whole for any later one.
    fn add(&mut self, params: &Value) -> Responded {
        self.answers += 1;
        self.adds += 1;
        let vid = format!("{:08x}-5eed-4000-8000-{:012x}", self.adds, self.adds);
        let qty: Decimal = params["quantity"]
            .to_string()
            .parse()
            .map_err(|_| "a quantity")?;
        let qty = i64::try_from(qty * Decimal::ONE_HUNDRED).map_err(|_| "a quantity")?;
        let order = Order {
            params: params.clone(),
            left: qty,
            open: true,
        };
        self.orders.insert(vid.clone(), order);
        let (id, traded) = (self.request(), self.request());
        let mut frames = vec![
            self.order_response(&vid, "ACK", &id),
            self.position_response(),
        ];
        let ioc = if self.adds == 1 { self.ioc } else { Ioc::Whole };
        match ioc {
            Ioc::Whole => {
                frames.push(self.fill(&vid, qty));
                frames.extend(self.end(&vid, "FILLED", &traded));
            }
            Ioc::PartLeftOpen => {
                frames.push(self.fill(&vid, PART));
                frames.extend([
                    self.order_response(&vid, "FILLED", &traded),
                    self.position_response(),
                ]);
            }
            Ioc::PartThenVenueEnd => {
                frames.push(self.fill(&vid, PART));
                frames.extend([
                    self.order_response(&vid, "FILLED", &traded),
                    self.position_response(),
                ]);
                frames.extend(self.end(&vid, "CANCELLED", &id));
            }
            Ioc::PartiallyFilledAlone => {
                frames.push(self.fill(&vid, PART));
                frames.extend(self.end(&vid, "IOC_PARTIALLY_FILLED", &traded));
            }
            Ioc::AckedOnly => {}
        }
        Ok(frames.into_iter().map(Frame::text).collect())
    }

    /// A `cancel_order` by venue id: an open order cancelled with what is left of it stated, and
    /// `NO_SUCH_ORDER`, its ids and status alone, for one the venue holds ended, each under a
    /// `request_id` of the cancel's own.
    fn cancel(&mut self, params: &Value) -> Responded {
        self.answers += 1;
        let vid = params["order_id"].as_str().ok_or("no order_id")?;
        let open = self.orders.get(vid).ok_or(format!("no order {vid}"))?.open;
        let id = self.request();
        let frames = if open {
            self.end(vid, "CANCELLED", &id).to_vec()
        } else {
            vec![format!(
                r#"{{"order_response":{{"request_id":{id},"order_id":{},"status":"NO_SUCH_ORDER"}}}}"#,
                quoted(vid)
            )]
        };
        Ok(frames.into_iter().map(Frame::text).collect())
    }
}

/// An `add_order`'s price as QFEX echoes it.
fn price(params: &Value) -> String {
    params["price"].to_string()
}

/// One connection's answers, by each frame's `type`: the authentication, each subscription's
/// confirmation, the arm's ack echoing it, an empty page for every `get_user_orders`, and each
/// place and cancel as the [`Book`] answers it.
fn responder(book: Arc<Mutex<Book>>) -> Responder {
    Responder::new(move |frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame from the client".into());
        };
        let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut book = book.lock().unwrap_or_else(|e| e.into_inner());
        match req["type"].as_str().unwrap_or("") {
            "auth" => Ok(vec![Frame::text(AUTHENTICATED)]),
            "subscribe" => {
                let channel = req["params"]["channels"][0].as_str().ok_or("no channel")?;
                Ok(vec![Frame::text(format!(
                    r#"{{"subscribed":"{channel}"}}"#
                ))])
            }
            "cancel_on_disconnect" => Ok(vec![Frame::text(format!(
                r#"{{"ack":{{"incoming_message":{text}}}}}"#
            ))]),
            "get_user_orders" => Ok(vec![Frame::text(EMPTY_PAGE)]),
            "add_order" => book.add(&req["params"]),
            "cancel_order" => book.cancel(&req["params"]),
            other => Err(format!("not a request the stub answers: {other}")),
        }
    })
}

// ----- The session, its handler and the planner -----

/// What the session's handler heard, in order.
#[derive(Clone, Default)]
struct Heard(Rc<RefCell<Vec<ExecEvent>>>);

impl Heard {
    fn events(&self) -> Vec<ExecEvent> {
        self.0.borrow().clone()
    }

    fn any(&self, pick: impl Fn(&ExecEvent) -> bool) -> bool {
        self.0.borrow().iter().any(pick)
    }
}

/// The session's handler: what it heard, each fill through the account's fill ledger into the
/// registry, as a consumer routes one, and every other event through the glue
/// (`tests/supervised_session.rs`'s).
struct Handler {
    heard: Heard,
    glue: GlueHandler,
    ledger: FillLedger,
    ended: Rc<RefCell<Vec<ConnKey>>>,
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.0.borrow_mut().push(env.body.clone());
        let ExecEvent::Fill(fill) = &env.body else {
            return self.glue.on_exec(env);
        };
        let mut glue = self.glue.0.borrow_mut();
        let routed = match self.ledger.admit(fill, None, env.stamp.recv_mono) {
            Admission::Apply(fill) => glue.reg.apply_fill(fill).map(|_| ()),
            other => {
                let why = format!("a fill not admitted: {other:?}");
                return glue.problems.push(why);
            }
        };
        if let Err(e) = routed {
            glue.problems.push(format!("a fill refused: {e:?}"));
        }
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.ended.borrow_mut().push(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.glue.submitted(handle);
    }
}

/// A run: the stub, what the session showed, and the planner with the registry's caps, account
/// and client-id mint.
struct Run {
    server: StubServer,
    pusher: Pusher,
    book: Arc<Mutex<Book>>,
    heard: Heard,
    glue: Rc<RefCell<Glue>>,
    ended: Rc<RefCell<Vec<ConnKey>>>,
    planner: ExecutionPlanner,
    mint: CidMint,
    acct: AccountKey,
    caps: fbc_core::OrderCaps,
    _dir: Dir,
    /// Keeps tokio from moving the paused clock on its own while it lives ([`freeze`]).
    _frozen: std::sync::mpsc::Sender<()>,
}

/// Keeps a paused clock where the test leaves it: tokio moves a paused clock to its next timer
/// only while no blocking task runs, and this one runs until the sender is dropped.
fn freeze() -> std::sync::mpsc::Sender<()> {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    thaw
}

/// Opens a session against a stub whose venue answers the crossing IOC as `ioc` says, its
/// registry seeded long [`LONG`] and Quoting, in a directory of the test's own named `name`.
/// The clock is paused, and moved on a second past the session clock's origin before anything
/// is stamped, so every input is stamped after the registry's seed was requested.
async fn open(ioc: Ioc, name: &str) -> (ExecSession<Handler>, ExecControl, ExecOrders, Run) {
    let frozen = freeze();
    let book = Arc::new(Mutex::new(Book::new(ioc)));
    let served = Arc::clone(&book);
    let (script, pusher) = WsScript::serving(move |_conn| responder(Arc::clone(&served)));
    let router =
        HttpRouter::new().route_fn(Method::GET, PathPattern::exact("/user/positions"), |_| {
            HttpReply {
                status: 200,
                body: POSITIONS.as_bytes().to_vec(),
            }
        });
    let server = StubServer::start(script, router).await.unwrap();
    let ws = server.ws_url("");
    let cfg = setup_cfg(&ws, &server.http_url(""), &ws);
    let pid = std::process::id();
    let dir = Dir(std::env::temp_dir().join(format!("fbc-qfex-xf9y-{name}-{pid}")));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();

    let config = session_config(&UnprobedVenue, &cfg);
    let acct = config.acct;
    let caps = UnprobedVenue.caps(&cfg).unwrap().exec.unwrap().order;
    let reg = registry_at(&caps, acct, &dir.0, SignedLots(LONG));
    let glue = Rc::new(RefCell::new(Glue::new(reg, caps.clone(), ladder())));
    let ledger = LedgerConfig {
        max_age: Duration::from_secs(3_600),
        max_entries: 1_000,
    };
    let heard = Heard::default();
    let ended = Rc::new(RefCell::new(Vec::new()));
    let handler = Handler {
        heard: heard.clone(),
        glue: GlueHandler(Rc::clone(&glue)),
        ledger: FillLedger::new(ledger, glue::wall_now()).unwrap(),
        ended: Rc::clone(&ended),
    };
    let (session, control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    tokio::time::advance(Duration::from_secs(1)).await;
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let config = PlannerConfig::new(Bps(1.0), lots(1), Duration::ZERO).unwrap();
    let run = Run {
        server,
        pusher,
        book,
        heard,
        glue,
        ended,
        planner: ExecutionPlanner::new(config),
        mint: CidMint::new(
            ns,
            CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_760_000_000_000_000_000),
        ),
        acct,
        caps,
        _dir: dir,
        _frozen: frozen,
    };
    (session, control, orders, run)
}

impl Run {
    /// One pass of the planner at `orders`' now, for the consumer's crossing intent on the sell
    /// side of [`LONG`] lots at [`CAP`], under `attempt`.
    fn plan(&mut self, orders: &ExecOrders, attempt: u64) -> Plan {
        let intent = CrossingIntent {
            cap: CAP,
            qty: lots(LONG),
            tag: 0,
            attempt,
        };
        let desired = DesiredBook::new(setup::XMPL).with_crossing(Side::Sell, intent);
        let venue = PlanVenue {
            caps: &self.caps,
            account_mode: VenueMode::Normal,
            market_mode: VenueMode::Normal,
            status: TradingStatus::Trading,
            rates: RateView::new(Vec::new()),
            batching: Batching::One,
        };
        let now = orders.now().0;
        let mut glue = self.glue.borrow_mut();
        let (reg, mint) = (&mut glue.reg, &mut self.mint);
        (self
            .planner
            .plan(&desired, reg, &venue, self.acct, mint, now))
        .unwrap()
    }

    /// Submits `planned` through the session, as the glue records it.
    fn submit(&self, orders: &ExecOrders, planned: Planned) -> RpcId {
        self.glue.borrow_mut().submit(orders, planned.auth)
    }

    /// Lets the session run, the paused clock unmoved, until `done`; fails at once on an answer
    /// the stub could not give, and after 60 s of wall-clock time, with everything the handler
    /// heard.
    async fn until(&self, what: &str, done: impl Fn(&Run) -> bool) {
        let end = std::time::Instant::now() + Duration::from_secs(60);
        while !done(self) {
            let failures = self.server.failures();
            let late = std::time::Instant::now() >= end;
            if late || !failures.is_empty() {
                let heard = self.heard.events();
                panic!("{what}: stub failures {failures:?}, late {late}\nheard: {heard:#?}");
            }
            tokio::task::yield_now().await;
        }
    }

    /// Whether the stub's venue has answered `n` places and cancels, and the handler has heard
    /// every `position_response` it sent: each answer here but `NO_SUCH_ORDER` ends with one, so
    /// the handler has heard the whole of each such answer.
    fn heard_answers(&self, n: usize) -> bool {
        let book = self.book.lock().unwrap_or_else(|e| e.into_inner());
        let heard = self.heard.0.borrow();
        let positions = heard
            .iter()
            .filter(|e| matches!(e, ExecEvent::Position { .. }));
        book.answers >= n && positions.count() == book.positions
    }

    /// Where the registry holds the order `cid`.
    fn state(&self, cid: ClientOrderId) -> OrdState {
        self.glue.borrow().reg.get(cid).unwrap().state()
    }

    /// What the registry holds filled of `cid`.
    fn filled(&self, cid: ClientOrderId) -> Lots {
        self.glue.borrow().reg.get(cid).unwrap().filled()
    }

    /// The registry's position on `XMPL-USD`.
    fn position(&self) -> Option<SignedLots> {
        self.glue.borrow().reg.position(setup::XMPL)
    }

    /// Every frame the stub received on its one connection, as JSON.
    fn received(&self) -> Vec<Value> {
        let conns = self.server.connections();
        assert_eq!(conns.len(), 1, "one connection");
        (conns[0].received.iter())
            .map(|f| match f {
                Frame::Text(t) => serde_json::from_str(t).unwrap(),
                Frame::Binary(_) => panic!("a binary frame"),
            })
            .collect()
    }

    /// The `type` of each frame the stub received after the opening's six, which are asserted
    /// to be the opening's.
    fn after_opening(&self) -> Vec<String> {
        let kinds: Vec<String> = (self.received().iter())
            .map(|f| f["type"].as_str().unwrap().to_owned())
            .collect();
        let mut opening = kinds[..OPENING.len()].to_vec();
        opening.sort_unstable();
        assert_eq!(opening, OPENING);
        kinds[OPENING.len()..].to_vec()
    }

    /// The params of every frame of `kind` the stub received, in order.
    fn params_of(&self, kind: &str) -> Vec<Value> {
        (self.received().into_iter())
            .filter(|f| f["type"] == kind)
            .map(|f| f["params"].clone())
            .collect()
    }

    /// Asserts, as the test is about to stop the session, that its one epoch is still open: the
    /// stub's ping, written after every frame it wrote on the connection, is answered
    /// ([`Pusher::barrier`]), so the session read each of them and dropped none, and no epoch
    /// ended. A codec that ended its epoch on any of those frames, the last included, fails it.
    /// Bounded by wall-clock time, as [`Run::until`] is.
    async fn assert_open(&self) {
        let late = async {
            let end = std::time::Instant::now() + Duration::from_secs(60);
            while std::time::Instant::now() < end {
                tokio::task::yield_now().await;
            }
        };
        let read = tokio::select! {
            read = self.pusher.barrier(0) => read,
            () = late => panic!("the stub's ping unanswered after 60 s"),
        };
        assert!(
            read,
            "the session's connection ended before the test stopped it"
        );
        assert!(self.ended.borrow().is_empty(), "{:?}", self.ended.borrow());
    }

    /// What every run ends holding: no answer the stub could not give, one epoch ended, the
    /// test's stop of it alone (each test asserts it open just before, [`Run::assert_open`]),
    /// and nothing the glue could not apply.
    fn assert_clean(&self) {
        assert!(
            self.server.failures().is_empty(),
            "{:?}",
            self.server.failures()
        );
        assert_eq!(self.ended.borrow().len(), 1, "{:?}", self.ended.borrow());
        let glue = self.glue.borrow();
        assert!(glue.problems.is_empty(), "{:?}", glue.problems);
    }
}

/// The one command `plan` built, with nothing held or refused.
fn only(plan: Plan) -> Planned {
    assert!(plan.held.is_empty() && plan.refused.is_empty(), "{plan:?}");
    let [planned] = <[Planned; 1]>::try_from(plan.commands).unwrap_or_else(|c| panic!("{c:?}"));
    planned
}

/// Asserts `planned` is the crossing intent's unflagged IOC of `n` lots at the cap (decision
/// 0156 item 2): one limit at the cap on the public book, without the venue's reduce-only flag,
/// classified reducing, never post-only, reported `NoReduceOnly`.
fn assert_crossing_ioc(planned: &Planned, n: i64) {
    let at = (planned.stage, planned.side, planned.level, planned.crossing);
    assert_eq!(at, (Stage::Reducing, Side::Sell, CROSSING_LEVEL, true));
    assert_eq!(planned.downgrades, vec![Downgrade::NoReduceOnly]);
    assert_eq!(planned.removal, None);
    let VenueCommand::Place(o) = planned.auth.command() else {
        panic!("not a place: {planned:?}");
    };
    let want = NewOrder {
        cid: planned.cid,
        inst: setup::XMPL,
        side: Side::Sell,
        qty: lots(n),
        kind: OrderKind::Limit { px: CAP },
        tif: Tif::Ioc,
        channel: Channel::Public,
        post_only: false,
        reduce_only: false,
        reducing: true,
    };
    assert_eq!(*o, want);
}

/// Asserts `planned` is the crossing IOC `cid`'s remainder cancel, naming the order by its venue
/// id `vid` (fbc-oms names its client id beside it; the codec writes the venue id alone, which
/// each test reads off the stub), with no removal reason, its level still wanted (decision 0156
/// item 5, 0098).
fn assert_remainder_cancel(planned: &Planned, cid: ClientOrderId, vid: &VenueOrderId) {
    let at = (planned.stage, planned.side, planned.level, planned.crossing);
    assert_eq!(at, (Stage::Cancel, Side::Sell, CROSSING_LEVEL, true));
    assert_eq!((planned.cid, planned.removal), (cid, None));
    let VenueCommand::Cancel(c) = planned.auth.command() else {
        panic!("not a cancel: {planned:?}");
    };
    assert_eq!(
        (c.inst, c.side, c.target.venue()),
        (setup::XMPL, Side::Sell, Some(vid))
    );
}

/// Asserts `cancel` is a `cancel_order`'s params naming the order `vid` by its venue id, and
/// no client id.
fn assert_cancel_order(cancel: &Value, vid: &VenueOrderId) {
    let keys: BTreeSet<&str> = cancel
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let want = ["cancel_order_id_type", "order_id", "symbol"];
    assert_eq!(keys, BTreeSet::from(want), "{cancel}");
    assert_eq!(cancel["order_id"], vid.as_str());
    assert_eq!(cancel["cancel_order_id_type"], "order_id");
    assert_eq!(cancel["symbol"], setup::SYMBOL);
}

/// Asserts `add` is an `add_order`'s params for the crossing IOC `cid` of `n` lots: a `LIMIT`
/// `IOC` sell at the cap, under our client id, naming no other member (no `reduce_only`,
/// `take_profit` or `stop_loss`).
fn assert_add_order(add: &Value, cid: ClientOrderId, n: i64) {
    let keys: BTreeSet<&str> = add
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let want = [
        "client_order_id",
        "order_time_in_force",
        "order_type",
        "price",
        "quantity",
        "side",
        "symbol",
    ];
    assert_eq!(keys, BTreeSet::from(want), "{add}");
    assert_eq!(add["symbol"], setup::SYMBOL);
    assert_eq!(add["side"], "SELL");
    assert_eq!(add["order_type"], "LIMIT");
    assert_eq!(add["order_time_in_force"], "IOC");
    assert_eq!(add["price"].to_string(), CAP_WIRE);
    assert_eq!(add["quantity"].to_string(), wire(n));
    let ours = encode_cid(&CLIENT_ID_FORMAT, cid).unwrap();
    assert_eq!(add["client_order_id"], ours.as_str());
}

/// The venue id the place `rpc`'s first accepted outcome named.
fn acked_vid(run: &Run, rpc: RpcId) -> VenueOrderId {
    (run.heard.events().into_iter())
        .find_map(|e| match e {
            ExecEvent::Outcome {
                rpc: r,
                item: Some(item),
                outcome: SubmitOutcome::Accepted { .. },
            } if r == rpc => item.vid,
            _ => None,
        })
        .expect("the place's ACK naming its venue id")
}

/// Decision 0156 item 2 (0110) on the wire: the crossing intent is planned as one IOC of the
/// whole position at its cap without the venue's flag, classified reducing and reported
/// `NoReduceOnly`, and the codec with no probe mode writes it as an `add_order` of `LIMIT` and
/// `IOC` at the cap under our client id, with no `reduce_only` (which QFEX's `AddOrderCommand`
/// does not define), `take_profit` or `stop_loss`. Filled whole, it ends, the position flat.
#[tokio::test(start_paused = true)]
async fn an_unprobed_crossing_ioc_is_sent_as_a_limit_ioc_at_its_cap_with_no_reduce_only() {
    let (mut session, control, orders, mut run) = open(Ioc::Whole, "whole").await;
    let mut control = Some(control);
    let mut ioc = None;
    let script = async {
        run.until("the session may place", |_| orders.may_place())
            .await;
        let planned = only(run.plan(&orders, 1));
        assert_crossing_ioc(&planned, LONG);
        let cid = planned.cid;
        run.submit(&orders, planned);
        run.until("the IOC's answer", |r| r.heard_answers(1)).await;
        ioc = Some(cid);
        run.assert_open().await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let cid = ioc.expect("the script did not finish");

    assert_eq!(run.after_opening(), ["add_order"]);
    assert_add_order(&run.params_of("add_order")[0], cid, LONG);
    assert_eq!(run.state(cid), OrdState::Terminal(TerminalKind::Filled));
    assert_eq!(run.filled(cid), lots(LONG));
    assert_eq!(run.position(), Some(SignedLots(0)));
    run.assert_clean();
}

/// Decision 0156 item 5 and 0110 point 5 on the wire: once a `FILLED` states part of the IOC
/// filled, its `fill_response` read, the next pass, still inside the risk-reject window since its
/// `ACK`, cancels the remainder by the `ACK`'s venue id alone, with no removal reason; the stub
/// receives a `cancel_order` naming that `order_id` and no client id. Its `CANCELLED` accepts the
/// cancel at Final and ends the IOC with the part filled kept; the spent attempt plans nothing
/// more, and the consumer's next attempt crosses what is left, 3 lots, as another IOC at the cap.
#[tokio::test(start_paused = true)]
async fn an_unprobed_crossing_iocs_remainder_is_cancelled_by_venue_id_after_a_partial_fill() {
    let (mut session, control, orders, mut run) = open(Ioc::PartLeftOpen, "part").await;
    let left = LONG - PART;
    let mut control = Some(control);
    let mut done = None;
    let script = async {
        run.until("the session may place", |_| orders.may_place())
            .await;
        let planned = only(run.plan(&orders, 1));
        let cid = planned.cid;
        let placed = run.submit(&orders, planned);
        // The place's answer, up to its last frame, the position after the partial FILLED.
        run.until("the IOC's answer", |r| r.heard_answers(1)).await;
        assert_eq!(run.state(cid), OrdState::PartiallyFilled);
        assert_eq!(run.filled(cid), lots(PART));
        assert_eq!(run.position(), Some(SignedLots(left)));
        // The fill, not the window, is what makes the cancel due.
        let acked = run.glue.borrow().reg.get(cid).unwrap().acked_at().unwrap();
        let since = Duration::from_nanos(orders.now().0.0 - acked.0);
        assert!(since < RISK_REJECT_WINDOW, "{since:?}");
        let vid = acked_vid(&run, placed);

        let cancel = only(run.plan(&orders, 1));
        assert_remainder_cancel(&cancel, cid, &vid);
        let cancelled = run.submit(&orders, cancel);
        run.until("the cancel's answer", |r| r.heard_answers(2))
            .await;
        assert!(run.state(cid).is_terminal(), "{:?}", run.state(cid));
        assert!(run.plan(&orders, 1).commands.is_empty());

        let next = only(run.plan(&orders, 2));
        assert_crossing_ioc(&next, left);
        let next_cid = next.cid;
        run.submit(&orders, next);
        run.until("the next IOC's answer", |r| r.heard_answers(3))
            .await;
        done = Some((cid, vid, cancelled, next_cid));
        run.assert_open().await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let (cid, vid, cancelled, next_cid) = done.expect("the script did not finish");

    // The stub: the IOC, its remainder's cancel by venue id alone, then the next attempt's IOC.
    assert_eq!(
        run.after_opening(),
        ["add_order", "cancel_order", "add_order"]
    );
    let adds = run.params_of("add_order");
    assert_add_order(&adds[0], cid, LONG);
    assert_add_order(&adds[1], next_cid, left);
    assert_cancel_order(&run.params_of("cancel_order")[0], &vid);

    // The cancel accepted at Final, naming the order by its venue id; the IOC ended cancelled
    // with its part filled, the next one filled whole, the position flat.
    let by_vid = ItemRef {
        idx: 0,
        cid: None,
        vid: Some(vid),
    };
    let final_ = SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    };
    assert!(run.heard.any(|e| *e
        == ExecEvent::Outcome {
            rpc: cancelled,
            item: Some(by_vid.clone()),
            outcome: final_.clone(),
        }));
    let venue_end = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));
    assert_eq!(run.state(cid), venue_end);
    assert_eq!(run.filled(cid), lots(PART));
    assert_eq!(
        run.state(next_cid),
        OrdState::Terminal(TerminalKind::Filled)
    );
    assert_eq!(run.filled(next_cid), lots(left));
    assert_eq!(run.position(), Some(SignedLots(0)));
    run.assert_clean();
}

/// QFEX's documented IOC remainder (decision 0164 item 2; 0166 item 10, rule (c)): a `FILLED`
/// stating a part, then QFEX's own `CANCELLED` of the rest, ends the IOC before any cancel of
/// ours, its part filled kept on the order and in the inventory. The spent attempt plans nothing,
/// and the next attempt crosses what is left at once; no `cancel_order` is ever written. Under
/// `production_supervised` a consumer stops on this path (rule (c), rule (m)'s unmeasured partial
/// fill): this shows the codec with no probe mode and the planner, not a supervised run.
#[tokio::test(start_paused = true)]
async fn a_partial_fill_the_venue_then_ends_frees_the_unprobed_crossings_next_attempt() {
    let (mut session, control, orders, mut run) = open(Ioc::PartThenVenueEnd, "venue-end").await;
    let left = LONG - PART;
    let mut control = Some(control);
    let mut done = None;
    let script = async {
        run.until("the session may place", |_| orders.may_place())
            .await;
        let planned = only(run.plan(&orders, 1));
        let cid = planned.cid;
        run.submit(&orders, planned);
        run.until("the IOC's answer", |r| r.heard_answers(1)).await;
        let venue_end = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));
        assert_eq!(run.state(cid), venue_end);
        assert_eq!(run.filled(cid), lots(PART));
        // The inventory holds the part filled: the order's exposure, once terminal, would not
        // show a fill the inventory missed (fbc-oms keeps cum_venue less cum_fills).
        assert_eq!(run.position(), Some(SignedLots(left)));
        let plan = run.plan(&orders, 1);
        assert!(plan.commands.is_empty() && plan.held.is_empty(), "{plan:?}");

        let next = only(run.plan(&orders, 2));
        assert_crossing_ioc(&next, left);
        let next_cid = next.cid;
        run.submit(&orders, next);
        run.until("the next IOC's answer", |r| r.heard_answers(2))
            .await;
        done = Some((cid, next_cid));
        run.assert_open().await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let (cid, next_cid) = done.expect("the script did not finish");

    // The `CANCELLED` carried its `ACK`'s `request_id` and refused nothing, a part having filled.
    let refusal = |e: &ExecEvent| matches!(e, ExecEvent::AsyncReject { .. });
    assert!(!run.heard.any(refusal), "{:#?}", run.heard.events());
    assert_eq!(run.after_opening(), ["add_order", "add_order"]);
    let adds = run.params_of("add_order");
    assert_add_order(&adds[0], cid, LONG);
    assert_add_order(&adds[1], next_cid, left);
    assert_eq!(run.position(), Some(SignedLots(0)));
    run.assert_clean();
}

/// The path still held: an `IOC_PARTIALLY_FILLED` stating a remainder, with nothing after it,
/// leaves the IOC Open with its part filled, as decision 0132 item 8 reads an `IOC_*` status by
/// the quantities it states, in every mode alike (0163 item 2). Its remainder cancel by venue id
/// meets `NO_SUCH_ORDER`, rejected `NotFound`, which ends nothing: the IOC goes on the Unknown
/// ladder, and neither the spent attempt nor the next is planned, so no second `add_order` is
/// written. This changes only with FBC-89z4's capture of that status and the record FBC-bd9y
/// asks for; until then a consumer meets it as a held cross, which 0156's Consequences, as 0151
/// item 8, expected FBC-jdj7 to end.
#[tokio::test(start_paused = true)]
async fn an_ioc_partially_filled_with_a_remainder_alone_still_holds_the_next_attempt() {
    let ioc = Ioc::PartiallyFilledAlone;
    let (mut session, control, orders, mut run) = open(ioc, "partially-filled").await;
    let left = LONG - PART;
    let mut control = Some(control);
    let mut done = None;
    let script = async {
        run.until("the session may place", |_| orders.may_place())
            .await;
        let planned = only(run.plan(&orders, 1));
        let cid = planned.cid;
        let placed = run.submit(&orders, planned);
        run.until("the IOC's answer", |r| r.heard_answers(1)).await;
        assert_eq!(run.state(cid), OrdState::PartiallyFilled);
        assert_eq!(run.filled(cid), lots(PART));
        let vid = acked_vid(&run, placed);

        let cancel = only(run.plan(&orders, 1));
        assert_remainder_cancel(&cancel, cid, &vid);
        let cancelled = run.submit(&orders, cancel);
        let answered = |r: &Run| {
            (r.heard).any(|e| matches!(e, ExecEvent::Outcome { rpc, .. } if *rpc == cancelled))
        };
        run.until("the cancel's answer", answered).await;
        let refused = (run.heard.events().into_iter()).find_map(|e| match e {
            ExecEvent::Outcome {
                rpc,
                outcome: SubmitOutcome::Rejected(r),
                ..
            } if rpc == cancelled => Some(r),
            _ => None,
        });
        let refused = refused.expect("the cancel refused");
        assert_eq!(refused.kind, RejectKind::NotFound);
        assert_eq!(refused.venue_code.as_deref(), Some("NO_SUCH_ORDER"));
        {
            let glue = run.glue.borrow();
            let rec = glue.reg.get(cid).unwrap();
            assert!(!rec.state().is_terminal(), "{:?}", rec.state());
            assert!(rec.unknown_since().is_some());
        }
        // The refusal ends nothing: the planner builds no second cancel, and no order for the
        // spent attempt or the next.
        for attempt in [1, 2] {
            let plan = run.plan(&orders, attempt);
            assert!(
                plan.commands.is_empty() && plan.refused.is_empty(),
                "attempt {attempt}: {plan:?}"
            );
        }
        done = Some((cid, vid));
        run.assert_open().await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let (cid, vid) = done.expect("the script did not finish");

    assert_eq!(run.after_opening(), ["add_order", "cancel_order"]);
    assert_add_order(&run.params_of("add_order")[0], cid, LONG);
    assert_cancel_order(&run.params_of("cancel_order")[0], &vid);
    assert_eq!(run.position(), Some(SignedLots(left)));
    run.assert_clean();
}

/// Decision 0156 item 5's window, and its falsifier "an IOC cancelled before either": an IOC
/// acknowledged with nothing filled is held while less than the caps' risk-reject window has
/// passed on the session's clock since its `ACK` arrived, to the nanosecond, since an `ACK` may
/// precede a speed bump's match, and its cancel by venue id is built at the first pass at the
/// window's end. Its `CANCELLED` ends it with nothing filled, and the next attempt crosses the
/// whole position again.
#[tokio::test(start_paused = true)]
async fn an_unprobed_crossing_ioc_with_no_fill_is_cancelled_only_once_its_window_passed() {
    let (mut session, control, orders, mut run) = open(Ioc::AckedOnly, "window").await;
    let AckModel::TwoPhase { risk_reject_window } = run.caps.ack else {
        panic!("QFEX's caps declare a two-phase acknowledgement");
    };
    assert_eq!(risk_reject_window, RISK_REJECT_WINDOW);
    let nano = Duration::from_nanos(1);
    let mut control = Some(control);
    let mut done = None;
    let script = async {
        run.until("the session may place", |_| orders.may_place())
            .await;
        let planned = only(run.plan(&orders, 1));
        let cid = planned.cid;
        let placed = run.submit(&orders, planned);
        run.until("the IOC's answer", |r| r.heard_answers(1)).await;
        assert_eq!(run.state(cid), OrdState::Open);
        let acked = run.glue.borrow().reg.get(cid).unwrap().acked_at().unwrap();
        assert_eq!(acked, orders.now().0);
        let vid = acked_vid(&run, placed);

        // At its ACK and a nanosecond before the window's end: held, nothing built.
        let crossing = |plan: &Plan| {
            assert!(plan.commands.is_empty(), "{plan:?}");
            let held: Vec<_> = plan.held.iter().map(|h| (h.cid, h.why)).collect();
            assert_eq!(held, [(cid, HeldReason::Crossing)], "{plan:?}");
        };
        crossing(&run.plan(&orders, 1));
        tokio::time::advance(risk_reject_window - nano).await;
        crossing(&run.plan(&orders, 1));
        // At the window's end: the cancel by venue id.
        tokio::time::advance(nano).await;
        let since = u128::from(orders.now().0.0 - acked.0);
        assert_eq!(since, risk_reject_window.as_nanos());
        let cancel = only(run.plan(&orders, 1));
        assert_remainder_cancel(&cancel, cid, &vid);
        run.submit(&orders, cancel);
        run.until("the cancel's answer", |r| r.heard_answers(2))
            .await;
        assert!(run.state(cid).is_terminal(), "{:?}", run.state(cid));
        assert_eq!(run.filled(cid), Lots::ZERO);

        let next = only(run.plan(&orders, 2));
        assert_crossing_ioc(&next, LONG);
        let next_cid = next.cid;
        run.submit(&orders, next);
        run.until("the next IOC's answer", |r| r.heard_answers(3))
            .await;
        done = Some((cid, vid, next_cid));
        run.assert_open().await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let (cid, vid, next_cid) = done.expect("the script did not finish");

    assert_eq!(
        run.after_opening(),
        ["add_order", "cancel_order", "add_order"]
    );
    let adds = run.params_of("add_order");
    assert_add_order(&adds[0], cid, LONG);
    assert_add_order(&adds[1], next_cid, LONG);
    assert_cancel_order(&run.params_of("cancel_order")[0], &vid);
    let venue_end = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));
    assert_eq!(run.state(cid), venue_end);
    assert_eq!(run.position(), Some(SignedLots(0)));
    run.assert_clean();
}
