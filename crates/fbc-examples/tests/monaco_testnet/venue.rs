//! A model of Monaco's order entry on the conformance kit's stub server, on 127.0.0.1: the
//! sign-in's rounds, the pair list, the order book, places, cancels, the dead-man timer on the
//! real clock, the account's lists and the private socket. Every answer is a fixture of
//! `fixtures/monaco/` with the values of what it answers. [`Knobs`] says what it does wrong.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fbc_conformance::{
    Frame, HttpReply, HttpRequest, HttpRouter, PathPattern, Responder, StubServer, WsScript,
};
use fbc_runtime::http::Method;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub const BTC: &str = "5f0e0000-0000-4000-8000-000000000001";
/// The market's touch.
const BID: &str = "62000.00";
const ASK: &str = "62000.50";
/// How long everything the stub grants lasts.
const GRANTED: Duration = Duration::from_secs(24 * 3_600);

/// What the model does that Monaco should not, or may.
#[derive(Clone, Debug, Default)]
pub struct Knobs {
    /// How long the order, position and trade lists lag.
    pub orders_lag: Duration,
    pub lists_lag: Duration,
    /// The same of the position list alone, when longer.
    pub positions_lag: Duration,
    /// The place, counted from 1, whose order rests and whose answer never comes.
    pub silent_place: Option<usize>,
    /// The timer is accepted and cancels nothing.
    pub no_timer: bool,
    /// The timer's cancels reach no socket.
    pub quiet_timer: bool,
    /// The socket shows nothing of that order either: only the lists do.
    pub unheard_place: bool,
    /// That order is in no list either: only the timer ends it.
    pub hidden_place: bool,
    /// A post-only order that would cross is taken, and trades.
    pub cross_trades: bool,
    /// The socket sends an order event that cannot be read as the first order rests.
    pub garbled: bool,
    /// A socket of the orders channel alone closes a moment after it opened.
    pub watch_closes: bool,
    /// How much sooner than it should the timer fires.
    pub early_timer: Duration,
    /// The timer leaves an order placed by hand.
    pub hand_survives: bool,
    /// The reason given for the timer's cancels, when not Monaco's.
    pub timer_reason: Option<&'static str>,
    /// Each new socket is sent the ends of the orders before it.
    pub replays: bool,
    /// The position and trade lists show nothing until this long after the timer's time came.
    pub lists_wait_the_timer: Option<Duration>,
    /// No order is in the list, ever.
    pub hidden_orders: bool,
    /// The list is refused once the timer has ended an order.
    pub orders_fail: bool,
    /// The order list says that its count is capped.
    pub capped_orders: bool,
    /// Once the run has placed the first, this many reads of the order book are refused.
    pub books_fail: Option<(usize, usize)>,
    /// The position list has a row that names no market.
    pub unnamed_position: bool,
    /// The reason given for the end of an order placed by hand, when not the timer's.
    pub hand_reason: Option<&'static str>,
    /// A refresh grants less than the run wants left, and once the run has placed the first, this
    /// many are refused.
    pub refreshes_fail: Option<(usize, usize)>,
    /// An order placed by hand fills in part at once.
    pub hand_fills: bool,
    /// A flatten is over three trades too.
    pub flatten_of_three: bool,
    /// How long the end of an order placed by hand is behind when read by its id.
    pub hand_end_lag: Duration,
    /// The order of this place, while it rests, fills in part as the next connection signs in, so
    /// that only that connection's readings tell it.
    pub fills_resting: Option<usize>,
    /// The orders the timer cancels had filled in part, which no socket said.
    pub fills_unheard: bool,
    /// An order read by its id and the order book have members added.
    pub added_members: bool,
    /// How long the order list shows an order placed by hand after its end.
    pub hand_listed: Duration,
    /// The order placed by hand fills in part before it is listed at all.
    pub hand_never_listed: bool,
    /// How long the order list shows an order of the run's after the timer ended it.
    pub timer_listed: Duration,
    /// An order fills in part as its cancel arrives.
    pub fills_at_cancel: bool,
    /// What a socket of the orders channel alone is sent as it opens, in a binary frame when it is
    /// empty.
    pub watch_sent: Option<&'static str>,
    /// For this long after the timer first fired, the position list as the sample itself asks it is
    /// refused, or shows a position there is not.
    pub positions_wrong: Option<(Duration, bool)>,
    /// From the third place on, how long after a cancel's answer the socket tells the order's end;
    /// the order list shows the order for twice that.
    pub cancels_late: Duration,
    /// How far behind the trade list alone is.
    pub trades_lag: Duration,
    /// The first challenge is answered 500.
    pub first_challenge_fails: bool,
    /// The order list says that there is one more order than it lists.
    pub short_orders: bool,
    /// The position list has a second list beside it with something in it.
    pub second_positions: bool,
    /// The best ask once the run has placed this many.
    pub ask_after: Option<(usize, &'static str)>,
    /// Every cancel is accepted and shown on the socket, and the order rests on.
    pub false_ends: bool,
    /// A session key asked for a second time is refused.
    pub same_keys_refused: bool,
    /// The text to sign names the key in capitals.
    pub shouted_key: bool,
    /// An order is on the market before the run.
    pub order_before: bool,
    /// The place, counted from 1, from which each is refused for where it came from.
    pub region_from: Option<usize>,
    /// The timer is refused so once the run has placed this many.
    pub region_timer: Option<usize>,
    /// Once the run has placed this many, the timer is refused for this long after the last.
    pub timer_fails: Option<(usize, Duration)>,
    /// Once this holds, the position list as the sample itself asks it shows a position.
    pub position_once: Option<fn(&State) -> bool>,
    /// An order placed by hand appears once the run has placed this many.
    pub hand_after: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct Order {
    pub id: String,
    pub cid: Option<String>,
    pub side: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub filled: Decimal,
    pub tif: String,
    pub post_only: bool,
    pub reduce_only: bool,
    pub status: &'static str,
    pub reason: Option<&'static str>,
    pub placed: Instant,
    pub ended: Option<Instant>,
}

struct Trade {
    order: String,
    side: String,
    price: Decimal,
    qty: Decimal,
    at: Instant,
    wall: String,
}

#[derive(Default)]
pub struct State {
    pub knobs: Knobs,
    pub orders: Vec<Order>,
    trades: Vec<Trade>,
    /// Each position the account had, and since when.
    positions: Vec<(Instant, Decimal)>,
    deadline: Option<Instant>,
    /// When the timer's time last came.
    due: Option<Instant>,
    /// How many places arrived.
    pub places: usize,
    /// How often the timer was set, and how often it fired with an order to cancel.
    pub set: usize,
    pub fired: usize,
    pub refreshes: usize,
    /// Every session key a challenge was asked with, and how often.
    pub keys: BTreeMap<String, usize>,
    challenges: usize,
    /// The channels each connection subscribed.
    channels: BTreeMap<usize, BTreeSet<String>>,
    version: u64,
    /// The frames the socket sends later, and when.
    later: Vec<(Instant, Value)>,
}

impl State {
    pub fn resting(&self) -> usize {
        self.orders.iter().filter(|o| o.ended.is_none()).count()
    }

    pub fn position(&self) -> Decimal {
        self.positions.last().map_or(Decimal::ZERO, |(_, p)| *p)
    }

    fn position_at(&self, at: Instant) -> Decimal {
        let mut then = self
            .positions
            .iter()
            .rev()
            .filter(|(since, _)| *since <= at);
        then.next().map_or(Decimal::ZERO, |(_, p)| *p)
    }

    /// Whether the position and trade lists are kept back now.
    fn kept_back(&self) -> bool {
        let after = self.knobs.lists_wait_the_timer;
        after.is_some_and(|after| self.due.is_none_or(|due| due.elapsed() < after))
    }

    fn ask(&self) -> &'static str {
        let moved = self.knobs.ask_after.filter(|(n, _)| self.places >= *n);
        moved.map_or(ASK, |(_, ask)| ask)
    }

    fn version(&mut self) -> u64 {
        self.version += 1;
        918_000 + self.version
    }

    /// Ends `id` and says so.
    fn end(&mut self, id: &str, reason: &'static str) -> Option<Value> {
        let version = self.version();
        let order = self.orders.iter_mut().find(|o| o.id == id)?;
        if order.ended.is_some() {
            return None;
        }
        order.ended = Some(Instant::now());
        order.status = "CANCELLED";
        order.reason = Some(reason);
        let (filled, left) = (order.filled, order.qty - order.filled);
        let event = event(
            "order_cancelled",
            order,
            version,
            json!({"terminal_reason": reason, "filled_quantity": filled.to_string(),
                "remaining_quantity": left.to_string(), "average_fill_price": null,
                "cancelled_at": now()}),
        );
        Some(event)
    }
}

/// A running model.
pub struct Venue {
    pub stub: StubServer,
    state: Arc<Mutex<State>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Venue {
    fn drop(&mut self) {
        self.tasks.iter().for_each(|task| task.abort());
    }
}

type Pushes = mpsc::UnboundedSender<(&'static str, Value)>;

impl Venue {
    pub async fn start(knobs: Knobs) -> Venue {
        let state = Arc::new(Mutex::new(State::default()));
        if knobs.order_before {
            state.lock().unwrap().orders.push(by_hand(1));
        }
        state.lock().unwrap().knobs = knobs;
        let (push, mut pushes) = mpsc::unbounded_channel::<(&'static str, Value)>();
        let (script, pusher) = {
            let (state, push) = (Arc::clone(&state), push.clone());
            WsScript::serving(move |conn| {
                let (state, push) = (Arc::clone(&state), push.clone());
                Responder::new(move |frame| greet(&mut state.lock().unwrap(), conn, frame, &push))
            })
        };
        let router = router(&state, &push);
        let stub = StubServer::start(script, router).await.expect("the stub");
        let pushing = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                while let Some((channel, frame)) = pushes.recv().await {
                    if let Some(conn) = frame["close"].as_u64() {
                        let _ = pusher.close(conn as usize).await;
                        continue;
                    }
                    let to: Vec<usize> = {
                        let state = state.lock().unwrap();
                        let subscribed = state.channels.iter();
                        let subscribed = subscribed.filter(|(_, of)| of.contains(channel));
                        subscribed.map(|(conn, _)| *conn).collect()
                    };
                    for conn in to {
                        // A closed connection takes no frame.
                        let _ = pusher.push(conn, Frame::Text(frame.to_string())).await;
                    }
                }
            }
        });
        let timing = tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let mut state = state.lock().unwrap();
                    let now = Instant::now();
                    for (_, event) in state.later.extract_if(.., |(at, _)| *at <= now) {
                        let _ = push.send(("orders", event));
                    }
                    fire(&mut state, &push);
                }
            }
        });
        Venue {
            stub,
            state,
            tasks: vec![pushing, timing],
        }
    }

    /// How many orders of the run's own rest, whenever it is asked.
    pub fn ours_resting(&self) -> impl Fn() -> usize + 'static {
        let state = Arc::clone(&self.state);
        move || {
            let state = state.lock().unwrap();
            let ours = state.orders.iter().filter(|o| o.cid.is_some());
            ours.filter(|o| o.ended.is_none()).count()
        }
    }

    pub fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
}

/// The part that trades of a resting order [`Knobs::fills_resting`] names.
fn trade_due(state: &mut State, push: &Pushes) {
    let id = state.knobs.fills_resting.map(order_id);
    let due = |o: &&Order| Some(&o.id) == id.as_ref() && o.filled.is_zero() && o.ended.is_none();
    if let Some(id) = state.orders.iter().find(due).map(|o| o.id.clone()) {
        trade(state, &id, push);
    }
}

/// A part of the order `id` trades.
fn trade(state: &mut State, id: &str, push: &Pushes) {
    let order = state.orders.iter_mut().find(|o| o.id == id);
    let order = order.expect("an order of the model's");
    // Less than the whole of a pair's smallest order too.
    let part = if order.qty > Decimal::new(4, 4) {
        Decimal::new(4, 4)
    } else {
        Decimal::new(4, 5)
    };
    order.filled = part;
    order.status = "PARTIALLY_FILLED";
    let order = order.clone();
    let price = order.price.to_string();
    state.trades.push(Trade {
        order: order.id.clone(),
        side: order.side.clone(),
        price: order.price,
        qty: part,
        at: Instant::now(),
        wall: now(),
    });
    let version = state.version();
    let filled = event(
        "order_maker_fill",
        &order,
        version,
        json!({"trade_id": trade_id(state.trades.len() - 1), "execution_price": price,
            "executed_at": now(), "filled_quantity": part.to_string(),
            "last_fill_quantity": part.to_string(),
            "remaining_quantity": (order.qty - part).to_string(), "average_fill_price": price}),
    );
    let _ = push.send(("orders", filled));
    let held = state.position() + part;
    state.positions.push((Instant::now(), held));
}

/// The timer, when its time has come: every order on the market ends, whoever placed it.
fn fire(state: &mut State, push: &Pushes) {
    let early = state.knobs.early_timer;
    if state.deadline.is_none_or(|at| Instant::now() + early < at) || state.knobs.no_timer {
        return;
    }
    state.deadline = None;
    state.due = Some(Instant::now());
    let left = |o: &&Order| o.cid.is_none() && state.knobs.hand_survives;
    let resting = state.orders.iter().filter(|o| o.ended.is_none());
    let resting = resting.filter(|o| !left(o));
    let (hand, ours) = (state.knobs.hand_reason, state.knobs.timer_reason);
    let ids = resting.map(|o| (o.id.clone(), if o.cid.is_none() { hand } else { ours }));
    let ids: Vec<(String, Option<&'static str>)> = ids.collect();
    state.fired += usize::from(!ids.is_empty());
    for (id, reason) in ids {
        if state.knobs.fills_unheard {
            let part: Decimal = "0.0004".parse().unwrap();
            let order = state.orders.iter_mut().find(|o| o.id == id);
            order.expect("listed above").filled = part;
            let held = state.position() + part;
            state.positions.push((Instant::now(), held));
        }
        let event = state.end(&id, reason.unwrap_or("CANCEL_ALL_AFTER"));
        if let (Some(event), false) = (event, state.knobs.quiet_timer) {
            let _ = push.send(("orders", event));
        }
    }
}

/// The private socket's answers to what it is sent.
fn greet(
    state: &mut State,
    conn: usize,
    frame: &Frame,
    push: &Pushes,
) -> Result<Vec<Frame>, String> {
    let Frame::Text(text) = frame else {
        return Err("a binary frame".to_owned());
    };
    let asked: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let text = |v: Value| Frame::Text(v.to_string());
    Ok(match asked["type"].as_str() {
        Some("Authenticate") => {
            trade_due(state, push);
            vec![text(private("authenticated"))]
        }
        Some("Subscribe") => {
            let channels = asked["channels"].as_array().ok_or("no channels")?;
            let names: Vec<String> = channels
                .iter()
                .filter_map(|c| c.as_str().map(str::to_owned))
                .collect();
            let of = state.channels.entry(conn).or_default();
            of.extend(names.iter().cloned());
            let snapshot = |name: &String| text(private(&format!("{name}_snapshot")));
            let mut frames: Vec<Frame> = names.iter().map(snapshot).collect();
            if names == ["orders"] && state.knobs.watch_closes {
                let _ = push.send(("", json!({"close": conn})));
            }
            if names == ["orders"]
                && let Some(sent) = state.knobs.watch_sent
            {
                frames.push(match sent {
                    "" => Frame::Binary(vec![1, 2]),
                    sent => Frame::Text(sent.to_owned()),
                });
            }
            if state.knobs.replays {
                let over: Vec<Order> = state
                    .orders
                    .iter()
                    .filter(|o| o.ended.is_some())
                    .cloned()
                    .collect();
                for order in over {
                    let version = state.version();
                    frames.push(text(event(
                        "order_cancelled",
                        &order,
                        version,
                        json!({
                        "filled_quantity": order.filled.to_string(),
                        "remaining_quantity": (order.qty - order.filled).to_string()}),
                    )));
                }
            }
            frames
        }
        Some("Ping") => vec![text(json!({"type": "Pong"}))],
        _ => return Err("not a frame Monaco takes".to_owned()),
    })
}

fn router(state: &Arc<Mutex<State>>, push: &Pushes) -> HttpRouter {
    let mut router = HttpRouter::new();
    let mut route = |method: Method, path: &str, reply: Reply| {
        let (state, push) = (Arc::clone(state), push.clone());
        let pattern = PathPattern::template(path).expect("a path");
        let taken = std::mem::take(&mut router);
        router = taken.route_fn(method, pattern, move |request| {
            // Decided before the lock is dropped, so that a request dropped unanswered poisons
            // nothing.
            let reply = reply(&mut state.lock().unwrap(), request, &push);
            reply.unwrap_or_else(|| panic!("the test's unanswered place"))
        });
    };
    route(Method::POST, "/api/v1/auth/challenge", challenge);
    route(Method::POST, "/api/v1/auth/verify", |_, _, _| {
        ok(granted("verify"))
    });
    route(Method::GET, "/api/v1/delegated-agents/owners", |_, _, _| {
        ok(granted("owners"))
    });
    route(
        Method::POST,
        "/api/v1/delegated-agents/sessions",
        |_, _, _| ok(granted("session")),
    );
    route(Method::POST, "/api/v1/auth/refresh", |state, _, _| {
        state.refreshes += 1;
        let places = state.places;
        let Some((from, left)) = &mut state.knobs.refreshes_fail else {
            return ok(granted("refresh"));
        };
        if places >= *from && *left > 0 {
            *left -= 1;
            return refused(500, "INTERNAL_ERROR", None);
        }
        ok(granted_for("refresh", Duration::from_secs(50)))
    });
    route(Method::GET, "/api/v1/market/pairs", |_, request, _| {
        let second = request.query.as_deref().unwrap_or("").contains("page=2");
        let page = if second {
            "pairs_page_2"
        } else {
            "pairs_page_1"
        };
        ok(fixture("rest", page))
    });
    route(Method::GET, "/api/v1/orderbook/{id}", |state, _, _| {
        let places = state.places;
        if let Some((from, left)) = &mut state.knobs.books_fail
            && places >= *from
            && *left > 0
        {
            *left -= 1;
            return refused(500, "INTERNAL_ERROR", None);
        }
        let ask = state.ask();
        let level = |price: &str| json!([{"price": price, "quantity": "1"}]);
        let mut book = json!({"data": {"bids": level(BID), "asks": level(ask), "bestBid": BID,
            "bestAsk": ask}, "bookSeq": 1});
        if state.knobs.added_members {
            change(&mut book, json!({"addedLater": 1}));
        }
        ok(book)
    });
    route(Method::POST, "/api/v1/orders", place);
    route(Method::POST, "/api/v1/orders/cancel", cancel);
    route(Method::POST, "/api/v1/orders/cancel-all-after", timer);
    route(Method::GET, "/api/v1/orders/{id}", |state, request, _| {
        let id = request.param("id").unwrap_or_default();
        match state.orders.iter().find(|o| o.id == id) {
            Some(order)
                if order.cid.is_none()
                    && order
                        .ended
                        .is_some_and(|at| at.elapsed() < state.knobs.hand_end_lag) =>
            {
                ok(row(order, "SUBMITTED", None))
            }
            Some(order) => {
                let mut row = row(order, order.status, order.reason);
                if state.knobs.added_members {
                    change(&mut row, json!({"addedLater": 1, "5a5a5a5a5a5a": 2}));
                }
                ok(row)
            }
            None => refused(404, "NOT_FOUND", Some("ORDER_NOT_FOUND")),
        }
    });
    route(Method::GET, "/api/v1/orders", |state, _, _| {
        let then = before(state.knobs.orders_lag);
        let hidden = state
            .knobs
            .silent_place
            .filter(|_| state.knobs.hidden_place);
        let hidden = hidden.map(order_id);
        if state.knobs.orders_fail && state.fired > 0 {
            return refused(500, "INTERNAL_ERROR", None);
        }
        let none = state.knobs.hidden_orders;
        let shown = |o: &&Order| {
            let listed = state.knobs.hand_listed;
            if o.cid.is_none() && state.knobs.hand_never_listed {
                return false;
            }
            let late = state.knobs.cancels_late * 2;
            if o.reason == Some("USER_REQUESTED")
                && o.id >= order_id(3)
                && o.ended.is_some_and(|at| at.elapsed() < late)
            {
                return true;
            }
            let timer = state.knobs.timer_listed;
            if o.reason == Some("CANCEL_ALL_AFTER")
                && o.cid.is_some()
                && o.ended.is_some_and(|at| at.elapsed() < timer)
            {
                return true;
            }
            if o.cid.is_none() && o.ended.is_some_and(|at| at.elapsed() < listed) {
                return true;
            }
            !none
                && o.placed <= then
                && o.ended.is_none_or(|at| at > then)
                && Some(&o.id) != hidden.as_ref()
        };
        let rows = state.orders.iter().filter(shown);
        let rows: Vec<Value> = rows.map(|o| row(o, "SUBMITTED", None)).collect();
        let total = rows.len() + usize::from(state.knobs.short_orders);
        let capped = state.knobs.capped_orders;
        ok(
            json!({"total": total, "totalCapped": capped, "orders": rows, "nextPageToken": "made-up/1=="}),
        )
    });
    route(Method::GET, "/api/v1/positions", |state, request, _| {
        // The adapter's own reading names a page.
        let query = request.query.as_deref().unwrap_or_default();
        let by_timer = |o: &&Order| o.reason == Some("CANCEL_ALL_AFTER");
        let fired = state.orders.iter().find(by_timer).and_then(|o| o.ended);
        if state.knobs.position_once.is_some_and(|once| once(state)) && !query.contains("pageToken")
        {
            return ok(private("positions_list"));
        }
        if let Some((within, refuses)) = state.knobs.positions_wrong
            && !query.contains("pageToken")
            && fired.is_some_and(|at| at.elapsed() < within)
        {
            if refuses {
                return refused(500, "INTERNAL_ERROR", None);
            }
            return ok(private("positions_list"));
        }
        let held = state.position_at(before(state.knobs.lists_lag.max(state.knobs.positions_lag)));
        if state.knobs.unnamed_position {
            let mut list = private("positions_list");
            let row = list["positions"][0].as_object_mut().expect("a row");
            row.remove("tradingPairId").expect("its market");
            return ok(list);
        }
        if state.knobs.second_positions {
            return ok(json!({"positions": [], "more": [{}]}));
        }
        if held.is_zero() || state.kept_back() {
            return ok(json!({"positions": []}));
        }
        let mut list = private("positions_list");
        let side = if held > Decimal::ZERO {
            "LONG"
        } else {
            "SHORT"
        };
        let version = state.version();
        change(
            &mut list["positions"][0],
            json!({"side": side, "size": held.abs().to_string(), "version": version}),
        );
        ok(list)
    });
    route(
        Method::GET,
        "/api/v1/accounts/trades",
        |state, request, _| {
            let query = request.query.as_deref().unwrap_or_default();
            let value = |name: &str| {
                let found = query.split('&').find_map(|p| p.strip_prefix(name));
                found.filter(|v| !v.is_empty())
            };
            // One page holds every trade; the next proves it by holding none.
            if value("pageToken=").is_some() || state.kept_back() {
                return ok(json!({"trades": []}));
            }
            let (then, order) = (
                before(state.knobs.lists_lag.max(state.knobs.trades_lag)),
                value("orderId="),
            );
            let template = private("trades_of_three")["trades"][0].clone();
            let shown = state.trades.iter().enumerate().rev();
            let shown =
                shown.filter(|(_, t)| t.at <= then && order.is_none_or(|order| t.order == order));
            let rows = shown.map(|(i, t)| {
                let mut row = template.clone();
                let side = if t.side == "BUY" { "Buy" } else { "Sell" };
                change(
                    &mut row,
                    json!({"tradeId": trade_id(i), "price": t.price.to_string(),
                    "quantity": t.qty.to_string(), "side": side, "executedAt": t.wall,
                    "makerOrderId": format!("0d0e0000-0000-4000-8000-{:012}", 900_000 + i),
                    "takerOrderId": t.order}),
                );
                row
            });
            let rows: Vec<Value> = rows.collect();
            ok(json!({"trades": rows, "nextPageToken": "made-up/2=="}))
        },
    );
    router
}

/// What a request is answered; `None`: nothing, its connection dropped.
type Reply = fn(&mut State, &HttpRequest, &Pushes) -> Option<HttpReply>;

fn challenge(state: &mut State, request: &HttpRequest, _: &Pushes) -> Option<HttpReply> {
    state.challenges += 1;
    if state.challenges == 1 && state.knobs.first_challenge_fails {
        return refused(500, "INTERNAL_ERROR", None);
    }
    let key = body(request)["sessionPublicKey"].clone();
    let key = key.as_str().unwrap_or_default().to_owned();
    let times = state.keys.entry(key.clone()).or_default();
    *times += 1;
    if *times > 1 && state.knobs.same_keys_refused {
        return refused(409, "CONFLICT", None);
    }
    let derived = granted("challenge").to_string();
    let named = if state.knobs.shouted_key {
        key.to_uppercase()
    } else {
        key
    };
    let answer = derived.replace(&crate::derived_key(), &named);
    ok(serde_json::from_str(&answer).expect("the challenge"))
}

fn place(state: &mut State, request: &HttpRequest, push: &Pushes) -> Option<HttpReply> {
    let asked = body(request);
    let text = |key: &str| asked[key].as_str().unwrap_or_default().to_owned();
    let number = |key: &str| text(key).parse::<Decimal>().expect("a decimal");
    state.places += 1;
    if state.knobs.region_from.is_some_and(|n| state.places >= n) {
        return region();
    }
    let mut order = Order {
        id: order_id(state.places),
        cid: Some(text("clientOrderId")),
        side: text("side"),
        price: number("price"),
        qty: number("quantity"),
        filled: Decimal::ZERO,
        tif: text("timeInForce"),
        post_only: asked["postOnly"] == true,
        reduce_only: asked["reduceOnly"] == true,
        status: "SUBMITTED",
        reason: None,
        placed: Instant::now(),
        ended: None,
    };
    let (bid, ask): (Decimal, Decimal) = (BID.parse().unwrap(), state.ask().parse().unwrap());
    let buys = order.side == "BUY";
    let crosses = if buys {
        order.price >= ask
    } else {
        order.price <= bid
    };
    let takes = order.tif == "IOC" || (order.post_only && crosses && state.knobs.cross_trades);
    if order.post_only && crosses && !takes {
        return refused(400, "BAD_REQUEST", Some("POST_ONLY_WOULD_CROSS"));
    }
    let version = state.version();
    let placed = event("order_placed", &order, version, json!({}));
    let silent = state.knobs.silent_place == Some(state.places);
    if !(silent && state.knobs.unheard_place) {
        let _ = push.send(("orders", placed));
    }
    let mut result = json!({"tradesCount": 0, "totalFilled": "0",
        "remainingQuantity": order.qty.to_string(), "status": "SUBMITTED"});
    if state.knobs.garbled && state.places == 1 {
        let mut frame = event("order_placed", &order, version, json!({}));
        frame["data"]["data"]["quantity"] = "none".into();
        let _ = push.send(("orders", frame));
    }
    if takes {
        assert!(crosses, "the sample's IOCs cross");
        // The size taken over three trades, each of its own; a reduce-only one over one.
        let one = order.reduce_only && !state.knobs.flatten_of_three;
        let parts = if one { 1 } else { 3 };
        let price = if buys { ask } else { bid };
        let step: Decimal = "0.00001".parse().unwrap();
        let part = ((order.qty / Decimal::from(parts) / step).floor()) * step;
        let first = state.trades.len();
        for i in 0..parts {
            let last = i + 1 == parts;
            let rest = order.qty - part * Decimal::from(parts - 1);
            state.trades.push(Trade {
                order: order.id.clone(),
                side: order.side.clone(),
                price,
                qty: if last { rest } else { part },
                at: Instant::now(),
                wall: now(),
            });
        }
        order.filled = order.qty;
        order.status = "FILLED";
        order.ended = Some(Instant::now());
        let version = state.version();
        let whole = order.qty.to_string();
        let filled = event(
            "order_taker_fill_of_three",
            &order,
            version,
            json!({"trade_id": trade_id(first), "execution_price": price.to_string(),
                "executed_at": now(), "filled_quantity": whole, "last_fill_quantity": whole,
                "remaining_quantity": "0", "trades_count": parts,
                "average_fill_price": price.to_string()}),
        );
        let heard = !(silent && state.knobs.unheard_place);
        if heard {
            let _ = push.send(("orders", filled));
        }
        let by = if buys { order.qty } else { -order.qty };
        let was = state.position();
        let held = was + by;
        state.positions.push((Instant::now(), held));
        let shown = if held.is_zero() { was } else { held };
        let name = if held.is_zero() {
            "position_closed"
        } else {
            "position_open"
        };
        let mut position = private(name);
        let version = state.version();
        change(
            &mut position["data"]["data"],
            json!({"side": if shown > Decimal::ZERO { "LONG" } else { "SHORT" },
                "size": shown.abs().to_string(), "version": version}),
        );
        if heard {
            let _ = push.send(("positions", position));
        }
        result = json!({"tradesCount": parts, "totalFilled": whole, "remainingQuantity": "0",
            "averageFillPrice": price.to_string(), "status": "FILLED"});
    }
    let id = order.id.clone();
    state.orders.push(order);
    if state.knobs.hand_after == Some(state.places) {
        let mut hand = by_hand(state.places);
        if state.knobs.hand_fills {
            hand.filled = "0.0004".parse().unwrap();
            hand.status = "PARTIALLY_FILLED";
            let held = state.position() + hand.filled;
            state.positions.push((Instant::now(), held));
        }
        let version = state.version();
        let shown = event("order_placed", &hand, version, json!({}));
        let _ = push.send(("orders", shown));
        state.orders.push(hand);
    }
    if silent {
        return None;
    }
    let mut answer = fixture("exec/replies", "place_resting");
    change(&mut answer, json!({"orderId": id, "matchResult": result}));
    ok(answer)
}

fn cancel(state: &mut State, request: &HttpRequest, push: &Pushes) -> Option<HttpReply> {
    let asked = body(request);
    let id = asked["orderId"].as_str().unwrap_or_default();
    if !state.orders.iter().any(|o| o.id == id) {
        return refused(404, "NOT_FOUND", Some("ORDER_NOT_FOUND"));
    }
    if state.knobs.fills_at_cancel {
        trade(state, id, push);
    }
    let Some(event) = state.end(id, "USER_REQUESTED") else {
        // As Monaco answers for an order that has ended: a plain refusal, no code.
        return refused(400, "BAD_REQUEST", None);
    };
    if state.places >= 3 {
        let at = Instant::now() + state.knobs.cancels_late;
        state.later.push((at, event));
    } else {
        let _ = push.send(("orders", event));
    }
    if state.knobs.false_ends {
        let order = state.orders.iter_mut().find(|o| o.id == id);
        let order = order.expect("found above");
        (order.ended, order.status, order.reason) = (None, "SUBMITTED", None);
    }
    let mut answer = fixture("exec/replies", "cancel");
    change(&mut answer, json!({"orderId": id}));
    ok(answer)
}

fn timer(state: &mut State, request: &HttpRequest, _: &Pushes) -> Option<HttpReply> {
    let asked = body(request);
    assert_eq!(asked["tradingPairId"], BTC);
    if state.knobs.region_timer.is_some_and(|n| state.places >= n) {
        return region();
    }
    let since = state.orders.last().map(|o| o.placed.elapsed());
    if let (Some((from, within)), Some(since)) = (state.knobs.timer_fails, since)
        && state.places >= from
        && since < within
    {
        return refused(500, "INTERNAL_ERROR", None);
    }
    let length = Duration::from_millis(asked["timeoutMs"].as_u64().expect("a length"));
    state.deadline = Some(Instant::now() + length);
    state.set += 1;
    ok(
        json!({"cancelAt": stamp(SystemTime::now() + length), "timeoutMs": asked["timeoutMs"],
        "tradingPairId": BTC}),
    )
}

fn before(lag: Duration) -> Instant {
    Instant::now().checked_sub(lag).expect("a time before")
}

fn order_id(n: usize) -> String {
    format!("0d0e0000-0000-4000-8000-{n:012}")
}

fn trade_id(n: usize) -> String {
    format!("7ade0000-0000-4000-8000-{:012}", n + 1)
}

/// An order placed in Monaco's app, beside the run's.
fn by_hand(n: usize) -> Order {
    Order {
        id: order_id(700_000 + n),
        cid: None,
        side: "BUY".to_owned(),
        price: "50000".parse().unwrap(),
        qty: "0.001".parse().unwrap(),
        filled: Decimal::ZERO,
        tif: "GTC".to_owned(),
        post_only: false,
        reduce_only: false,
        status: "SUBMITTED",
        reason: None,
        placed: Instant::now(),
        ended: None,
    }
}

/// `order` as a REST row with `status`.
fn row(order: &Order, status: &str, reason: Option<&str>) -> Value {
    let mut row = fixture("exec/replies", "order_resting");
    change(
        &mut row,
        json!({"id": order.id, "side": order.side, "price": order.price.to_string(),
            "quantity": order.qty.to_string(), "filledQuantity": order.filled.to_string(),
            "status": status, "timeInForce": order.tif, "reduceOnly": order.reduce_only,
            "postOnly": order.post_only, "clientOrderId": order.cid, "terminalReason": reason}),
    );
    row
}

/// The private frame `name` for `order`, with `changes` to its row.
fn event(name: &str, order: &Order, version: u64, changes: Value) -> Value {
    let mut frame = private(name);
    frame["data"]["order_id"] = order.id.clone().into();
    frame["data"]["timestamp"] = now().into();
    let row = &mut frame["data"]["data"];
    change(
        row,
        json!({"order_id": order.id, "side": order.side, "price": order.price.to_string(),
            "quantity": order.qty.to_string(), "time_in_force": order.tif,
            "client_order_id": order.cid, "version": version}),
    );
    if row.get("post_only").is_some() {
        change(
            row,
            json!({"post_only": order.post_only, "reduce_only": order.reduce_only}),
        );
    }
    change(row, changes);
    frame
}

fn change(of: &mut Value, changes: Value) {
    let Value::Object(changes) = changes else {
        panic!("changes are an object")
    };
    for (key, value) in changes {
        of[key.as_str()] = value;
    }
}

fn body(request: &HttpRequest) -> Value {
    serde_json::from_slice(&request.body).unwrap_or_default()
}

fn ok(body: Value) -> Option<HttpReply> {
    reply(200, body)
}

/// Monaco's refusal of a write from a place it does not serve.
fn region() -> Option<HttpReply> {
    reply(451, fixture("exec/replies", "refusal_region"))
}

fn refused(status: u16, class: &str, code: Option<&str>) -> Option<HttpReply> {
    let mut body = fixture("exec/replies", "refusal_code");
    change(
        &mut body,
        json!({"statusCode": status, "error": class, "code": code}),
    );
    reply(status, body)
}

fn reply(status: u16, body: Value) -> Option<HttpReply> {
    let body = body.to_string().into_bytes();
    Some(HttpReply { status, body })
}

/// An answer of the sign-in, everything it grants lasting [`GRANTED`] from now.
fn granted(name: &str) -> Value {
    granted_for(name, GRANTED)
}

fn granted_for(name: &str, within: Duration) -> Value {
    let ends = SystemTime::now() + within;
    let seconds = ends
        .duration_since(UNIX_EPOCH)
        .expect("after 1970")
        .as_secs();
    let mut answer = fixture("auth", name);
    if let Some(owners) = answer.get_mut("owners").and_then(Value::as_array_mut) {
        for owner in owners {
            owner["expiresAt"] = stamp(ends).into();
        }
    } else if answer["expiresAt"].is_string() {
        answer["expiresAt"] = seconds.to_string().into();
    } else {
        answer["expiresAt"] = seconds.into();
    }
    answer
}

fn private(name: &str) -> Value {
    fixture("private", name)
}

/// `fixtures/monaco/<of>/<name>.json`.
pub fn fixture(of: &str, name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/monaco")
        .join(of)
        .join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    serde_json::from_str(&text).expect("JSON")
}

fn now() -> String {
    stamp(SystemTime::now())
}

/// `at` as Monaco writes a time, to the microsecond.
fn stamp(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).expect("after 1970");
    let (secs, micros) = (since.as_secs(), since.subsec_micros());
    let (days, of_day) = ((secs / 86_400) as i64, secs % 86_400);
    // Days to a civil date, the year taken from March.
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (day, month) = (
        doy - (153 * mp + 2) / 5 + 1,
        if mp < 10 { mp + 3 } else { mp - 9 },
    );
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (h, m, s) = (of_day / 3_600, of_day / 60 % 60, of_day % 60);
    format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{micros:06}Z")
}
