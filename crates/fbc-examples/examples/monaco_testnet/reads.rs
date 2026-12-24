//! What the sample reads of the account over REST, apart from its order-entry session, and what it
//! watches of the `orders` channel while no session is open. A row is read for the members named
//! here and no other (decision 0186), and an id read is only ever compared, never printed.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use fbc_core::{InstrumentSpec, Lots, PxExact, SignedLots, Ticks, VenueNativeId};
use fbc_runtime::Connector;
use fbc_runtime::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;
use tokio::time::Instant;

use crate::auth_monaco::Reader;

/// The most rows a list gives at once.
const PAGE: usize = 1_000;

/// An open order on the market, by its two ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenOrder {
    pub vid: String,
    pub cid: Option<String>,
}

/// The best bid and ask.
#[derive(Copy, Clone, Debug)]
pub struct Touch {
    pub bid: Ticks,
    pub ask: Ticks,
}

/// How an order stands, read by its id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stands {
    /// What it filled, in lots: more than zero bought.
    pub filled: i64,
    pub status: String,
    pub reason: Option<String>,
}

/// The reason Monaco gives for an order its timer cancelled.
const BY_TIMER: &str = "CANCEL_ALL_AFTER";

impl Stands {
    /// Whether Monaco's timer cancelled it: nothing else that ended it is the timer's doing.
    pub fn by_timer(&self) -> bool {
        self.status == "CANCELLED" && self.reason.as_deref() == Some(BY_TIMER)
    }

    /// Whether it rests no more: only a status Monaco documents as an end says so.
    pub fn ended(&self) -> bool {
        matches!(
            self.status.as_str(),
            "FILLED" | "SETTLED" | "SETTLED_ON_CHAIN" | "CANCELLED" | "REJECTED" | "EXPIRED"
        )
    }
}

/// The market's reads.
pub struct Market<'a> {
    pub reader: &'a Reader,
    pub spec: &'a InstrumentSpec,
}

impl Market<'_> {
    fn pair(&self) -> &str {
        match &self.spec.native_id {
            Some(VenueNativeId::Text(id)) => id,
            _ => unreachable!("discovery gives every Monaco pair its id"),
        }
    }

    async fn json(&self, what: &str, path: &str) -> Result<Value, String> {
        let answer = self.reader.get(path).await;
        let answer = answer.map_err(|e| format!("the read of {what}: {e}"))?;
        if answer.status != 200 {
            return Err(format!("the read of {what}: HTTP {}", answer.status));
        }
        serde_json::from_slice(&answer.body).map_err(|_| format!("the read of {what}: not JSON"))
    }

    /// The rows of the list `name` in `path`'s answer that are on this market.
    async fn rows(&self, name: &str, path: &str) -> Result<Vec<Value>, String> {
        let mut answer = self.json(name, path).await?;
        if name != "trades" {
            whole(name, &answer)?;
        }
        let Some(Value::Array(rows)) = answer.get_mut(name).map(Value::take) else {
            return Err(format!("the read of {name}: no list of them"));
        };
        // The history is newest first, so a full page of it holds this run's trades.
        if rows.len() >= PAGE && name != "trades" {
            return Err(format!("the read of {name}: more than one page"));
        }
        // A row that names no market may be on this one.
        if rows.iter().any(|row| !row["tradingPairId"].is_string()) {
            return Err(format!("the read of {name}: a row names no market"));
        }
        let here = |row: &Value| row["tradingPairId"] == self.pair();
        Ok(rows.into_iter().filter(here).collect())
    }

    /// `row`'s decimal `name` in the market's size steps.
    fn lots(&self, row: &Value, name: &str) -> Result<i64, String> {
        let size = row[name].as_str().and_then(|s| s.parse::<Decimal>().ok());
        let lots = size.and_then(|size| size.checked_div(self.spec.size_step.get()));
        let whole = lots.filter(|lots| lots.is_integer());
        whole
            .and_then(|lots| lots.to_i64())
            .ok_or_else(|| format!("a row's {name} is not a whole number of size steps"))
    }

    pub async fn open_orders(&self) -> Result<Vec<OpenOrder>, String> {
        let path = format!(
            "/api/v1/orders?tradingMode=MARGIN&status=SUBMITTED,PARTIALLY_FILLED&pageSize={PAGE}"
        );
        let rows = self.rows("orders", &path).await?;
        let order = |row: &Value| {
            let vid = row["id"].as_str().ok_or("an order's row has no id")?;
            Ok(OpenOrder {
                vid: vid.to_owned(),
                cid: row["clientOrderId"].as_str().map(str::to_owned),
            })
        };
        rows.iter().map(order).collect()
    }

    /// The market's position, the sum of its open ones.
    pub async fn position(&self) -> Result<SignedLots, String> {
        let path = format!("/api/v1/positions?status=OPEN&pageSize={PAGE}");
        let mut sum = 0;
        for row in self.rows("positions", &path).await? {
            let size = self.lots(&row, "size")?;
            sum += match row["side"].as_str() {
                Some("LONG") => size,
                Some("SHORT") => -size,
                _ => return Err("a position's row has no side it documents".to_owned()),
            };
        }
        Ok(SignedLots(sum))
    }

    /// The trades of the orders `vids`: how many, and their sizes together.
    pub async fn traded(&self, vids: &BTreeSet<String>) -> Result<(usize, Lots), String> {
        let path = format!("/api/v1/accounts/trades?pageSize={PAGE}");
        let (mut count, mut sum) = (0, 0);
        for row in self.rows("trades", &path).await? {
            let ours = |name: &str| row[name].as_str().is_some_and(|id| vids.contains(id));
            if ours("makerOrderId") || ours("takerOrderId") {
                count += 1;
                sum += self.lots(&row, "quantity")?;
            }
        }
        let sum = Lots::new(sum).ok_or("the trades' sizes do not add up")?;
        Ok((count, sum))
    }

    /// The order `vid`, by its id; `None` while Monaco does not find it.
    pub async fn order(&self, vid: &str) -> Result<Option<Stands>, String> {
        let answer = self.reader.get(&format!("/api/v1/orders/{vid}")).await;
        let answer = answer.map_err(|e| format!("the read of an order: {e}"))?;
        if answer.status == 404 {
            return Ok(None);
        }
        let row: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
        if answer.status == 200 {
            name_others("an order read by its id", &row, &ORDER);
        }
        let status = row["status"].as_str().filter(|_| answer.status == 200);
        let status = status.ok_or_else(|| format!("the read of an order: {}", answer.status))?;
        let filled = self.lots(&row, "filledQuantity")?;
        let filled = match row["side"].as_str() {
            Some("BUY") => filled,
            Some("SELL") => -filled,
            _ => return Err("an order's row has no side it documents".to_owned()),
        };
        Ok(Some(Stands {
            filled,
            status: status.to_owned(),
            reason: row["terminalReason"].as_str().map(str::to_owned),
        }))
    }

    pub async fn touch(&self) -> Result<Touch, String> {
        let path = format!(
            "/api/v1/orderbook/{}?levels=1&tradingMode=MARGIN",
            self.pair()
        );
        let book = self.json("the order book", &path).await?;
        name_others("the order book", &book, &BOOK);
        let best = |side: &str| -> Result<Ticks, String> {
            let price = book["data"][side][0]["price"].as_str();
            let price = price.ok_or_else(|| format!("the order book has no {side}"))?;
            let price: Option<PxExact> = price.parse().ok();
            let ticks = price.and_then(|px| self.spec.price_grid.ticks_exact(px));
            ticks.ok_or_else(|| "the order book's price is off the pair's tick".to_owned())
        };
        let (bid, ask) = (best("bids")?, best("asks")?);
        if bid >= ask {
            return Err("the order book is crossed".to_owned());
        }
        Ok(Touch { bid, ask })
    }
}

/// The members Monaco documents of an order read by its id.
const ORDER: [&str; 50] = [
    "id",
    "tradingPairId",
    "orderType",
    "side",
    "price",
    "quantity",
    "filledQuantity",
    "averageFillPrice",
    "status",
    "tradingMode",
    "timeInForce",
    "createdAt",
    "updatedAt",
    "expirationDate",
    "applicationTakerFee",
    "monacoTakerFee",
    "monacoMakerRebate",
    "totalTakerFees",
    "takerTotalPayment",
    "makerTotalReceipt",
    "marginAccountId",
    "positionSide",
    "leverage",
    "reduceOnly",
    "positionId",
    "quantityRaw",
    "filledQuantityRaw",
    "remainingQuantity",
    "remainingQuantityRaw",
    "clientOrderId",
    "cancelledAt",
    "filledAt",
    "expiredAt",
    "submittedAt",
    "acknowledgedAt",
    "triggerPrice",
    "quoteVolume",
    "applicationId",
    "parentOrderId",
    "batchId",
    "terminalReason",
    "postOnly",
    "version",
    "selfTradePreventionMode",
    "conditionalOrderId",
    "origin",
    "placementTakerFeeBps",
    "placementMakerFeeBps",
    "rfqId",
    "rfqQuoteId",
];

/// The members Monaco documents of an order book's answer.
const BOOK: [&str; 12] = [
    "baseDecimals",
    "baseToken",
    "data",
    "eventType",
    "symbol",
    "tradingPairId",
    "quoteDecimals",
    "quoteToken",
    "sequenceNumber",
    "timestamp",
    "tradingMode",
    "bookSeq",
];

/// Names once at WARN each member of `answer`, what `place` says, that is not in `known`: it is
/// passed over (decision 0186). The adapter names those of the lists, which it reads too. A name
/// is written only when it is letters and underscores, since any other could be an id.
fn name_others(place: &'static str, answer: &Value, known: &[&str]) {
    static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());
    let members = answer.as_object().into_iter().flat_map(|all| all.keys());
    for name in members.filter(|name| !known.contains(&name.as_str())) {
        let plain = |b: u8| b.is_ascii_alphabetic() || b == b'_';
        let shown = match name.len() {
            1..=40 if name.bytes().all(plain) => name,
            _ => "<a name not shown>",
        };
        let mut seen = SEEN.lock().unwrap_or_else(PoisonError::into_inner);
        if seen.len() < 256 && seen.insert((place, shown.to_owned())) {
            log::warn!(
                "Monaco sent a member the sample does not read, `{shown}` in {place}; it is passed \
                 over (decision 0186)"
            );
        }
    }
}

/// Refuses `answer` as the account's whole list `name` when it says that it holds less than there
/// is, or holds another list with something in it (decision 0186). The adapter's own readings of
/// the same lists name any other member it does not know.
fn whole(name: &str, answer: &Value) -> Result<(), String> {
    let listed = answer[name].as_array().map_or(0, Vec::len) as u64;
    let more = match &answer["total"] {
        Value::Null => false,
        total => total.as_u64().is_none_or(|total| total > listed),
    };
    if more || !matches!(answer["totalCapped"], Value::Null | Value::Bool(false)) {
        return Err(format!("the read of {name}: it does not list them all"));
    }
    let other = |(key, value): (&String, &Value)| {
        key != name && value.as_array().is_some_and(|items| !items.is_empty())
    };
    if answer.as_object().is_some_and(|all| all.iter().any(other)) {
        return Err(format!("the read of {name}: a second list beside them"));
    }
    Ok(())
}

/// An order seen to end on the stream: when, its id and the reason Monaco gives.
#[derive(Clone, Debug)]
pub struct Ended {
    pub at: Instant,
    pub vid: String,
    pub reason: Option<String>,
}

/// An order event the watching socket heard.
#[derive(Clone, Debug)]
struct Heard {
    vid: String,
    /// Its kind, one of those Monaco documents; `None` for another.
    kind: Option<&'static str>,
    /// How many trades it covers, where it says.
    trades: Option<u64>,
}

/// What a watching socket heard.
#[derive(Default)]
struct Log {
    events: Vec<Heard>,
    ended: Vec<Ended>,
    /// The socket closed or failed: nothing after is known.
    cut: bool,
    /// A frame that may have named an order could not be read, or Monaco sent an error.
    unread: bool,
}

/// The kinds of order event Monaco documents, and whether each ends its order.
const KINDS: [(&str, bool); 8] = [
    ("OrderPlaced", false),
    ("OrderMatched", false),
    ("OrderPartiallyFilled", false),
    ("OrderPartiallyCancelled", false),
    ("OrderFilled", true),
    ("OrderCancelled", true),
    ("OrderExpired", true),
    ("OrderRejected", true),
];

impl Log {
    fn take(&mut self, frame: &Value) {
        let event = &frame["data"];
        let Some(vid) = event["order_id"].as_str() else {
            // A frame of another kind is passed over, unless it may be of an order (0186).
            let names = || {
                let text = frame.to_string();
                text.contains("order_id") || text.contains("orderId")
            };
            self.unread |= match frame["type"].as_str() {
                None | Some("Event" | "Error") => true,
                Some("Snapshot") => false,
                Some(_) => names(),
            };
            return;
        };
        let said = event["event_type"].as_str();
        let kind = KINDS.iter().find(|(kind, _)| Some(*kind) == said);
        self.events.push(Heard {
            vid: vid.to_owned(),
            kind: kind.map(|(kind, _)| *kind),
            trades: event["data"]["trades_count"].as_u64(),
        });
        if kind.is_some_and(|(_, ends)| *ends) {
            let reason = event["data"]["terminal_reason"].as_str();
            self.ended.push(Ended {
                at: Instant::now(),
                vid: vid.to_owned(),
                reason: reason.map(str::to_owned),
            });
        }
    }
}

/// The `orders` channel on a socket of the sample's own, which places nothing and sets no timer:
/// what Monaco sent live, which the order-entry session's events, made of the stream and of its
/// REST readings together, do not tell. It reads until it is dropped.
pub struct Watch {
    log: Rc<RefCell<Log>>,
    reading: tokio::task::JoinHandle<()>,
}

impl Watch {
    /// Opens it and waits, up to `within`, for the channel's snapshot.
    pub async fn open(
        connector: &Connector,
        ws: &str,
        reader: &Reader,
        within: Duration,
    ) -> Result<Watch, String> {
        let log = Rc::new(RefCell::new(Log::default()));
        let opening = async {
            let socket = connector.websocket(&format!("{ws}/ws")).await;
            let mut socket = socket.map_err(|e| e.to_string())?;
            let subscribe = r#"{"type":"Subscribe","channels":["orders"]}"#.to_owned();
            for (frame, answer) in [
                (reader.authenticate()?, "Authenticated"),
                (subscribe, "Snapshot"),
            ] {
                let sent = socket.send(Message::text(frame)).await;
                sent.map_err(|e| format!("{e}"))?;
                until(&mut socket, answer, &log).await?;
            }
            Ok(socket)
        };
        let opened = tokio::time::timeout(within, opening).await;
        let socket = opened
            .unwrap_or_else(|_| Err(format!("not open within {} s", within.as_secs())))
            .map_err(|e: String| format!("the watching socket: {e}"))?;
        let reading = tokio::task::spawn_local(read(socket, Rc::clone(&log)));
        Ok(Watch { log, reading })
    }

    /// The end of the order `vid`, once seen.
    pub fn end_of(&self, vid: &str) -> Option<Ended> {
        let log = self.log.borrow();
        log.ended.iter().find(|e| e.vid == vid).cloned()
    }

    /// Whether the socket closed or failed: what it did not show is then not known.
    pub fn cut(&self) -> bool {
        self.log.borrow().cut
    }

    /// Why what it told may not be all that Monaco sent, if so.
    pub fn missing(&self) -> Option<&'static str> {
        let log = self.log.borrow();
        match (log.cut, log.unread) {
            (true, _) => Some("closed"),
            (_, true) => Some("was sent an error, or a frame that could not be read"),
            _ => None,
        }
    }

    /// The events heard of the order `vid`, in order, by kind and the trades each covers.
    pub fn told(&self, vid: &str) -> String {
        let log = self.log.borrow();
        let ours = log.events.iter().filter(|e| e.vid == vid);
        let each = ours.map(|e| {
            let kind = e.kind.unwrap_or("a kind not documented");
            match e.trades {
                Some(trades) => format!("{kind} (trades: {trades})"),
                None => kind.to_owned(),
            }
        });
        let each: Vec<String> = each.collect();
        if each.is_empty() {
            "nothing".to_owned()
        } else {
            each.join(", ")
        }
    }

    /// How many order events were heard.
    pub fn heard(&self) -> usize {
        self.log.borrow().events.len()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

/// What a data frame holds, null when it is not JSON or not text; `None` for a control frame.
fn value(frame: &Message) -> Option<Value> {
    match frame {
        Message::Text(text) => Some(serde_json::from_str(text).unwrap_or_default()),
        Message::Binary(_) => Some(Value::Null),
        _ => None,
    }
}

/// Reads frames until one of type `wanted`, keeping each event that came before it.
async fn until(socket: &mut WebSocket, wanted: &str, log: &Rc<RefCell<Log>>) -> Result<(), String> {
    loop {
        let frame = socket.next().await.ok_or("closed as it opened")?;
        let frame = frame.map_err(|e| format!("{e}"))?;
        let Some(frame) = value(&frame) else { continue };
        match frame["type"].as_str() {
            Some(kind) if kind == wanted => return Ok(()),
            Some("Error") => return Err(format!("refused before its {wanted}")),
            _ => log.borrow_mut().take(&frame),
        }
    }
}

/// Keeps what the socket shows, and the socket alive, until it ends.
async fn read(mut socket: WebSocket, log: Rc<RefCell<Log>>) {
    let mut ping = tokio::time::interval(Duration::from_secs(10));
    loop {
        let frame = tokio::select! {
            frame = socket.next() => frame,
            _ = ping.tick() => {
                let _ = socket.send(Message::text(r#"{"type":"Ping"}"#)).await;
                continue;
            }
        };
        match frame {
            Some(Ok(frame)) => {
                if let Some(frame) = value(&frame) {
                    log.borrow_mut().take(&frame);
                }
            }
            _ => {
                log.borrow_mut().cut = true;
                return;
            }
        }
    }
}

/// `reason` when it is one word of capitals, as Monaco's codes are; nothing else is shown.
pub fn code(reason: Option<&str>) -> &str {
    let plain = |r: &&str| {
        (1..=32).contains(&r.len()) && r.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
    };
    match reason {
        None => "none",
        Some(reason) => Some(reason).filter(plain).unwrap_or("not a code"),
    }
}
