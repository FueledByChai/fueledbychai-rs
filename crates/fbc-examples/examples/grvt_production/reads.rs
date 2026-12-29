//! What the sample reads for itself, beside the order-entry session: the touch, from GRVT's public mini
//! ticker, and the sub-account, on a socket of its own ([`Reader`]) that only reads.
//!
//! A [`Reader`] follows the sub-account's orders, trades and positions and asks for lists and single
//! orders. Every frame it writes is built by [`Door::frame`] (`src/auth_grvt.rs`) and charged to the run's
//! limits. Lists are asked [`LIST_PACE`] apart and single orders [`ORDER_PACE`] apart, so that the session's
//! own reads keep their room; those two are how fine any lag the report gives can be.
//!
//! What GRVT sends is read as a tolerant reader reads it (decision 0186): a member not used here is passed
//! over, one that is used and is missing or malformed makes the reading fail, and a list that may not be
//! whole is no reading. Nothing here prints a row.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use fbc_core::{ConnKey, InstrumentSpec, PxExact, Ticks};
use fbc_runtime::http::{Bytes, Method, Request};
use fbc_runtime::ws::{Message, WebSocket};
use fbc_runtime::{Connector, RateLimiter};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

use crate::auth_grvt::{Ask, Door, Refused, failed};

/// The reading socket's place in the run's limits: no session of the run's has this number.
pub const READER: ConnKey = ConnKey {
    conn: u16::MAX,
    epoch: 1,
};
/// The least time between two lists asked for.
pub const LIST_PACE: Duration = Duration::from_millis(1_250);
/// The least time between two single orders asked for.
pub const ORDER_PACE: Duration = Duration::from_millis(500);
/// How long an answer may take before the socket is taken for lost.
const ANSWER: Duration = Duration::from_secs(5);
/// The streams followed.
const STREAMS: [&str; 3] = ["v1.order", "v1.fill", "v1.position"];
/// The most bytes of the ticker's answer read.
const MAX_BODY: usize = 1 << 16;

/// The best bid and ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Touch {
    pub bid: Ticks,
    pub ask: Ticks,
}

/// Reads the touch now. An error says what was wrong and no price; a refusal by region or for
/// its rate is told apart, as any other request's is (decision 0200 item 9).
pub async fn touch(
    connector: &Connector,
    limiter: &RateLimiter,
    origin: &str,
    spec: &InstrumentSpec,
) -> Result<Touch, Refused> {
    let other = |why: &str| Refused::Other(why.to_owned());
    let request = fbc_runtime::Request {
        charge: fbc_core::RateCharge::one(fbc_core::OpKind::Rest, None),
        via: fbc_core::Via::Http,
        class: fbc_core::TrafficClass::Normal,
    };
    limiter
        .charge(Instant::now(), READER, &[request])
        .map_err(|_| other("no room for the ticker in the public limits"))?;
    let body = json!({"instrument": spec.venue_symbol.as_wire()}).to_string();
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("{origin}/full/v1/mini"))
        .header("Content-Type", "application/json")
        .body(Bytes::from(body))
        .map_err(|_| other("the ticker's request"))?;
    let answer = tokio::time::timeout(ANSWER, connector.http(request, MAX_BODY)).await;
    let answer = answer
        .map_err(|_| other("the ticker was not answered in time"))?
        .map_err(|e| Refused::Other(format!("the ticker: {}", failed(e.step(), e.cause()))))?;
    match answer.status().as_u16() {
        200..=299 => {}
        451 => return Err(Refused::Region),
        429 => return Err(Refused::Rate),
        status => return Err(Refused::Other(format!("the ticker: status {status}"))),
    }
    let body: Value =
        serde_json::from_slice(answer.body()).map_err(|_| other("the ticker is not JSON"))?;
    let best = |key: &str| -> Result<Ticks, Refused> {
        let price = body["result"][key].as_str();
        let price: Option<PxExact> = price.and_then(|px| px.parse().ok());
        let ticks = price.and_then(|px| spec.price_grid.ticks_exact(px));
        let ticks = ticks.filter(|px| px.0 > 0);
        let why = || {
            other(&format!(
                "the ticker's {key} is missing, zero or off the tick"
            ))
        };
        ticks.ok_or_else(why)
    };
    let (bid, ask) = (best("best_bid_price")?, best("best_ask_price")?);
    if bid >= ask {
        return Err(other("the ticker's touch is crossed"));
    }
    Ok(Touch { bid, ask })
}

/// Why an order is over, or that it is not, as GRVT writes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderRow {
    pub vid: Option<String>,
    cid: Value,
    pub inst: String,
    pub status: String,
    pub reason: String,
    pub traded: Decimal,
    /// When GRVT last changed it, by GRVT's clock, in nanoseconds.
    pub updated: Option<i64>,
}

impl OrderRow {
    pub fn read(row: &Value) -> Result<OrderRow, String> {
        let text = |value: &Value, what: &str| -> Result<String, String> {
            let text = value.as_str().map(str::to_owned);
            text.ok_or_else(|| format!("an order's {what} is missing or malformed"))
        };
        let state = &row["state"];
        let leg = &row["legs"][0];
        let vid = text(&row["order_id"], "id")?;
        // GRVT's id for an order its matching engine has not taken is all zeros.
        let known = vid.trim_start_matches("0x").bytes().any(|b| b != b'0');
        Ok(OrderRow {
            vid: known.then_some(vid),
            cid: row["metadata"]["client_order_id"].clone(),
            inst: text(&leg["instrument"], "market")?,
            status: text(&state["status"], "status")?,
            reason: text(&state["reject_reason"], "reason")?,
            traded: decimal(&state["traded_size"][0]).ok_or("an order's traded size")?,
            updated: instant(&state["update_time"]),
        })
    }

    /// Whether it carries our client id `cid`. A JSON number may have been rounded on the way (decision
    /// 0197), so it is compared as such a reader would hold both.
    pub fn is_of(&self, cid: &str) -> bool {
        same_client(&self.cid, cid)
    }

    /// Whether it is over: a status GRVT documents as an end.
    pub fn over(&self) -> bool {
        matches!(self.status.as_str(), "CANCELLED" | "FILLED" | "REJECTED")
    }

    /// Whether it rests.
    pub fn rests(&self) -> bool {
        self.status == "OPEN"
    }
}

/// A trade of the sub-account's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FillRow {
    pub id: String,
    pub vid: Option<String>,
    cid: Value,
    pub inst: String,
    pub buyer: bool,
    pub size: Decimal,
    pub fee: Option<Decimal>,
}

impl FillRow {
    pub fn read(row: &Value) -> Result<FillRow, String> {
        let bad = |what: &str| format!("a trade's {what} is missing or malformed");
        Ok(FillRow {
            id: row["trade_id"]
                .as_str()
                .ok_or_else(|| bad("id"))?
                .to_owned(),
            vid: row["order_id"].as_str().map(str::to_owned),
            cid: row["client_order_id"].clone(),
            inst: row["instrument"]
                .as_str()
                .ok_or_else(|| bad("market"))?
                .to_owned(),
            buyer: row["is_buyer"].as_bool().ok_or_else(|| bad("side"))?,
            size: decimal(&row["size"]).ok_or_else(|| bad("size"))?,
            fee: decimal(&row["fee"]),
        })
    }

    pub fn is_of(&self, cid: &str) -> bool {
        same_client(&self.cid, cid)
    }
}

/// A position of the sub-account's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionRow {
    pub inst: String,
    /// More than zero is long.
    pub size: Decimal,
}

impl PositionRow {
    pub fn read(row: &Value) -> Result<PositionRow, String> {
        let bad = |what: &str| format!("a position's {what} is missing or malformed");
        Ok(PositionRow {
            inst: row["instrument"]
                .as_str()
                .ok_or_else(|| bad("market"))?
                .to_owned(),
            size: decimal(&row["size"]).ok_or_else(|| bad("size"))?,
        })
    }
}

fn decimal(value: &Value) -> Option<Decimal> {
    value.as_str()?.parse().ok()
}

fn instant(value: &Value) -> Option<i64> {
    value.as_str()?.parse().ok()
}

fn same_client(value: &Value, ours: &str) -> bool {
    match value {
        Value::String(id) => id == ours,
        Value::Number(id) => {
            let (id, ours) = (id.as_f64(), ours.parse::<f64>().ok());
            id.is_some() && id == ours
        }
        _ => false,
    }
}

/// What a stream told, and when it arrived here.
#[derive(Clone, Debug)]
pub enum Heard {
    Order(OrderRow, Instant),
    Fill(FillRow, Instant),
    /// A frame that could not be read, or one that shows another was lost: the lists have to tell.
    Lost(String),
}

/// Why a reading was not made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Miss {
    /// The socket is not open.
    Down,
    /// The run's own limits had no room for it: it was not sent, and tells nothing of GRVT.
    NoRoom,
    /// Not answered in time. The socket is taken for lost.
    Unanswered,
    /// Refused, under GRVT's code.
    Refused(u64),
    /// Answered with something that is not the reading asked for.
    Odd(String),
}

impl std::fmt::Display for Miss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Miss::Down => f.write_str("the reading socket is down"),
            Miss::NoRoom => f.write_str("the run's own rate limits had no room for the reading"),
            Miss::Unanswered => f.write_str("a reading was not answered"),
            Miss::Refused(code) => write!(f, "a reading was refused under code {code}"),
            Miss::Odd(what) => write!(f, "a reading could not be used: {what}"),
        }
    }
}

/// GRVT's code for an order it does not find.
const NOT_FOUND: u64 = 1004;
/// GRVT's code for a request past its rate limits.
const TOO_MANY: u64 = 1006;

/// What a refusal says of everything after it, by its code and status.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Barred {
    /// GRVT takes nothing from where this runs.
    pub region: bool,
    /// GRVT refused a request for its rate.
    pub rate: bool,
}

impl Barred {
    /// What an answer's `error` says: its code and its status, as GRVT's page gives them.
    pub fn of(error: &Value) -> Barred {
        let is = |n: u64| error["code"] == n || error["status"] == n;
        Barred {
            region: is(451),
            rate: is(TOO_MANY) || is(429),
        }
    }

    pub fn or(self, other: Barred) -> Barred {
        Barred {
            region: self.region || other.region,
            rate: self.rate || other.rate,
        }
    }

    /// Why the steps end there, in words.
    pub fn why(self) -> Option<&'static str> {
        if self.region {
            Some("GRVT serves no one where this runs (451)")
        } else {
            self.rate.then_some("GRVT refused a request for its rate")
        }
    }
}

#[derive(Default)]
struct Shared {
    up: bool,
    lost_at: Option<Instant>,
    barred: Barred,
    answers: BTreeMap<u64, Value>,
    heard: Vec<Heard>,
    /// The last number each stream sent.
    seqs: [Option<u64>; 3],
}

/// The reading socket.
pub struct Reader {
    door: Door,
    wake: Rc<Notify>,
    shared: Rc<RefCell<Shared>>,
    out: Option<mpsc::UnboundedSender<String>>,
    task: Option<tokio::task::JoinHandle<()>>,
    next: u64,
    opens: u32,
    list_at: Option<Instant>,
    order_at: Option<Instant>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.shut();
    }
}

impl Reader {
    /// Not open yet. `wake` is woken by whatever arrives.
    pub fn new(door: Door, wake: Rc<Notify>) -> Reader {
        Reader {
            door,
            wake,
            shared: Rc::default(),
            out: None,
            task: None,
            next: 0,
            opens: 0,
            list_at: None,
            order_at: None,
        }
    }

    /// Logs in, opens the socket and follows the streams.
    pub async fn open(&mut self) -> Result<(), String> {
        self.shut();
        let ws = match self.door.open().await {
            Ok(ws) => ws,
            Err(refused) => {
                let mut shared = self.shared.borrow_mut();
                return Err(match refused {
                    Refused::Region => {
                        shared.barred.region = true;
                        "GRVT serves no one where this runs (451)".to_owned()
                    }
                    Refused::Rate => {
                        shared.barred.rate = true;
                        "the reading socket's login was refused for its rate".to_owned()
                    }
                    Refused::Other(why) => why,
                });
            }
        };
        self.opens += 1;
        {
            let mut shared = self.shared.borrow_mut();
            shared.up = true;
            shared.lost_at = None;
            shared.answers.clear();
            shared.seqs = [None; 3];
        }
        let (out, frames) = mpsc::unbounded_channel();
        self.out = Some(out);
        let listening = listen(ws, frames, Rc::clone(&self.shared), Rc::clone(&self.wake));
        self.task = Some(tokio::task::spawn_local(listening));
        for stream in STREAMS {
            let answer = self.ask(&Ask::Follow(stream)).await;
            answer.map_err(|miss| format!("the {stream} stream: {miss}"))?;
        }
        Ok(())
    }

    /// Drops the socket.
    fn shut(&mut self) {
        self.out = None;
        if let Some(task) = self.task.take() {
            task.abort();
        }
        let mut shared = self.shared.borrow_mut();
        if shared.up {
            shared.up = false;
            shared.lost_at = Some(Instant::now());
        }
    }

    pub fn up(&self) -> bool {
        self.shared.borrow().up
    }

    /// How many times it was opened.
    pub fn opens(&self) -> u32 {
        self.opens
    }

    /// How long it has been down; none while it is up or before its first opening.
    pub fn down_for(&self) -> Option<Duration> {
        self.shared.borrow().lost_at.map(|at| at.elapsed())
    }

    /// What GRVT's refusals here say of everything after them.
    pub fn barred(&self) -> Barred {
        self.shared.borrow().barred
    }

    /// What the streams told since the last call.
    pub fn heard(&self) -> Vec<Heard> {
        std::mem::take(&mut self.shared.borrow_mut().heard)
    }

    /// Asks and waits for the answer, paced.
    async fn ask(&mut self, ask: &Ask) -> Result<Value, Miss> {
        let (last, pace) = match ask {
            Ask::Follow(_) => (None, Duration::ZERO),
            ask if ask.is_list() => (self.list_at, LIST_PACE),
            _ => (self.order_at, ORDER_PACE),
        };
        if let Some(last) = last {
            tokio::time::sleep_until(last + pace).await;
        }
        if !self.up() {
            return Err(Miss::Down);
        }
        self.next += 1;
        let id = self.next;
        let frame = self.door.frame(id, ask).ok_or(Miss::NoRoom)?;
        let now = Instant::now();
        match ask {
            Ask::Follow(_) => {}
            ask if ask.is_list() => self.list_at = Some(now),
            _ => self.order_at = Some(now),
        }
        let sent = self.out.as_ref().is_some_and(|out| out.send(frame).is_ok());
        if !sent {
            return Err(Miss::Down);
        }
        let until = now + ANSWER;
        loop {
            let wake = Rc::clone(&self.wake);
            let woken = wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            let answer = self.shared.borrow_mut().answers.remove(&id);
            if let Some(answer) = answer {
                return self.taken(answer);
            }
            if !self.up() {
                return Err(Miss::Down);
            }
            tokio::select! {
                _ = woken => {}
                _ = tokio::time::sleep_until(until) => {
                    // A socket that no longer answers is as good as none.
                    self.shut();
                    return Err(Miss::Unanswered);
                }
            }
        }
    }

    fn taken(&self, answer: Value) -> Result<Value, Miss> {
        let error = &answer["error"];
        if error.is_null() {
            return Ok(answer);
        }
        let mut shared = self.shared.borrow_mut();
        shared.barred = shared.barred.or(Barred::of(error));
        Err(Miss::Refused(error["code"].as_u64().unwrap_or(0)))
    }

    /// Every open order of the sub-account.
    pub async fn open_orders(&mut self) -> Result<Vec<OrderRow>, Miss> {
        let answer = self.ask(&Ask::OpenOrders).await?;
        rows(&answer, OrderRow::read).map_err(Miss::Odd)
    }

    /// Every position of the sub-account that is not flat.
    pub async fn positions(&mut self) -> Result<Vec<PositionRow>, Miss> {
        let answer = self.ask(&Ask::Positions).await?;
        let mut held = rows(&answer, PositionRow::read).map_err(Miss::Odd)?;
        held.retain(|row| !row.size.is_zero());
        Ok(held)
    }

    /// The order named, by GRVT's id or by ours; none when GRVT finds nothing.
    pub async fn order(&mut self, named: &Ask) -> Result<Option<OrderRow>, Miss> {
        let answer = match self.ask(named).await {
            Err(Miss::Refused(NOT_FOUND)) => return Ok(None),
            answer => answer?,
        };
        let row = &answer["result"];
        // GRVT's own SDK records a second envelope within the first.
        let row = match row.get("result") {
            Some(within) => within,
            None => row,
        };
        OrderRow::read(row).map(Some).map_err(Miss::Odd)
    }

    /// The whole order history from `from`.
    pub async fn order_history(&mut self, from: i64) -> Result<Vec<OrderRow>, Miss> {
        self.history(|cursor| Ask::Orders(from, cursor), OrderRow::read)
            .await
    }

    /// The whole fill history from `from`.
    pub async fn fill_history(&mut self, from: i64) -> Result<Vec<FillRow>, Miss> {
        self.history(|cursor| Ask::Fills(from, cursor), FillRow::read)
            .await
    }

    async fn history<T>(
        &mut self,
        ask: impl Fn(String) -> Ask,
        read: impl Fn(&Value) -> Result<T, String>,
    ) -> Result<Vec<T>, Miss> {
        let (mut all, mut cursor) = (Vec::new(), String::new());
        // The run places a few orders: a history that goes on past this is not the run's alone.
        for _ in 0..10 {
            let answer = self.ask(&ask(cursor.clone())).await?;
            let list = answer["result"]
                .as_array()
                .ok_or(Miss::Odd("it holds no list".to_owned()))?;
            for row in list {
                all.push(read(row).map_err(Miss::Odd)?);
            }
            let next = answer["next"].as_str().unwrap_or_default();
            if next.is_empty() {
                return Ok(all);
            }
            if next == cursor {
                return Err(Miss::Odd("its next page is the same one".to_owned()));
            }
            cursor = next.to_owned();
        }
        Err(Miss::Odd("it goes on past ten pages".to_owned()))
    }
}

/// The rows of a whole list. One that says there is more, or holds another list beside it that may be part
/// of it, is not whole.
fn rows<T>(answer: &Value, read: impl Fn(&Value) -> Result<T, String>) -> Result<Vec<T>, String> {
    let more = |members: &Map<String, Value>| {
        members.iter().any(|(name, value)| {
            name != "result" && value.as_array().is_some_and(|rows| !rows.is_empty())
        })
    };
    let members = answer.as_object().ok_or("it is no object")?;
    let whole = answer["next"].as_str().unwrap_or_default().is_empty();
    if !whole || more(members) {
        return Err("the list may not be whole".to_owned());
    }
    let list = answer["result"].as_array().ok_or("it holds no list")?;
    list.iter().map(read).collect()
}

/// Reads the socket and writes what is asked, until either ends.
async fn listen(
    mut ws: WebSocket,
    mut frames: mpsc::UnboundedReceiver<String>,
    shared: Rc<RefCell<Shared>>,
    wake: Rc<Notify>,
) {
    loop {
        tokio::select! {
            frame = frames.recv() => {
                let Some(frame) = frame else { break };
                let written = tokio::time::timeout(ANSWER, ws.send(Message::text(frame))).await;
                if !matches!(written, Ok(Ok(()))) {
                    break;
                }
            }
            came = ws.next() => {
                let at = Instant::now();
                match came {
                    Some(Ok(Message::Text(text))) => {
                        shared.borrow_mut().take(text.as_str(), at);
                        wake.notify_waiters();
                    }
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(_) | Message::Frame(_))) => {
                        let why = "a binary frame".to_owned();
                        shared.borrow_mut().heard.push(Heard::Lost(why));
                        wake.notify_waiters();
                    }
                    Some(Ok(Message::Close(_)) | Err(_)) | None => break,
                }
            }
        }
    }
    let mut shared = shared.borrow_mut();
    shared.up = false;
    shared.lost_at = Some(Instant::now());
    wake.notify_waiters();
}

impl Shared {
    /// Takes one frame that arrived `at`.
    fn take(&mut self, text: &str, at: Instant) {
        let Ok(frame) = serde_json::from_str::<Value>(text) else {
            self.heard
                .push(Heard::Lost("a frame that is not JSON".to_owned()));
            return;
        };
        if let Some(id) = frame["id"].as_u64() {
            self.answers.insert(id, frame);
            return;
        }
        let Some(stream) = frame["stream"].as_str() else {
            // An error naming no request may still say that nothing more is taken.
            self.barred = self.barred.or(Barred::of(&frame["error"]));
            return;
        };
        let Some(n) = STREAMS.iter().position(|s| *s == stream) else {
            return;
        };
        let number = frame["sequence_number"].as_str();
        let number = number.and_then(|n| n.parse::<u64>().ok());
        // A snapshot is numbered 0.
        if let Some(number) = number.filter(|n| *n > 0) {
            let last = self.seqs[n].replace(number);
            if last == Some(number) {
                return;
            }
            if last.is_some_and(|last| number != last + 1) {
                self.heard
                    .push(Heard::Lost(format!("a gap in the {stream} stream")));
            }
        }
        let feed = &frame["feed"];
        let heard = match n {
            0 => OrderRow::read(feed).map(|row| Some(Heard::Order(row, at))),
            1 => FillRow::read(feed).map(|row| Some(Heard::Fill(row, at))),
            // Followed so that a position not the run's is heard of; the lists judge it.
            _ => PositionRow::read(feed).map(|_| None),
        };
        match heard {
            Ok(heard) => self.heard.extend(heard),
            Err(why) => self.heard.push(Heard::Lost(why)),
        }
    }
}
