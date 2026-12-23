//! What the sample reads of the account over REST, apart from its order-entry session, and what it
//! watches of the `orders` channel while no session is open. A row is read for the members named
//! here and no other (decision 0186), and an id read is only ever compared, never printed.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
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
    pub status: String,
    pub reason: Option<String>,
}

impl Stands {
    /// Whether it rests no more.
    pub fn ended(&self) -> bool {
        !matches!(
            self.status.as_str(),
            "PENDING" | "SUBMITTED" | "PARTIALLY_FILLED"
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
        let Some(Value::Array(rows)) = answer.get_mut(name).map(Value::take) else {
            return Err(format!("the read of {name}: no list of them"));
        };
        // The history is newest first, so a full page of it holds this run's trades.
        if rows.len() >= PAGE && name != "trades" {
            return Err(format!("the read of {name}: more than one page"));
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
        let status = row["status"].as_str().filter(|_| answer.status == 200);
        let status = status.ok_or_else(|| format!("the read of an order: {}", answer.status))?;
        Ok(Some(Stands {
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

/// An order seen to end on the stream: when, its id and the reason Monaco gives.
#[derive(Clone, Debug)]
pub struct Ended {
    pub at: Instant,
    pub vid: String,
    pub reason: Option<String>,
}

/// The `orders` channel on a socket of the sample's own, which places nothing and sets no timer.
/// It reads until it is dropped.
pub struct Watch {
    ended: Rc<RefCell<Vec<Ended>>>,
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
                until(&mut socket, answer).await?;
            }
            Ok(socket)
        };
        let opened = tokio::time::timeout(within, opening).await;
        let socket = opened
            .unwrap_or_else(|_| Err(format!("not open within {} s", within.as_secs())))
            .map_err(|e: String| format!("the watching socket: {e}"))?;
        let ended = Rc::new(RefCell::new(Vec::new()));
        let reading = tokio::task::spawn_local(read(socket, Rc::clone(&ended)));
        Ok(Watch { ended, reading })
    }

    /// The end of the order `vid`, once seen.
    pub fn end_of(&self, vid: &str) -> Option<Ended> {
        let ended = self.ended.borrow();
        ended.iter().find(|e| e.vid == vid).cloned()
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.reading.abort();
    }
}

/// Reads frames until one of type `wanted`.
async fn until(socket: &mut WebSocket, wanted: &str) -> Result<(), String> {
    loop {
        let frame = socket.next().await.ok_or("closed as it opened")?;
        let frame = frame.map_err(|e| format!("{e}"))?;
        let Message::Text(text) = frame else { continue };
        let frame: Value = serde_json::from_str(&text).unwrap_or_default();
        match frame["type"].as_str() {
            Some(kind) if kind == wanted => return Ok(()),
            Some("Error") => return Err(format!("refused before its {wanted}")),
            _ => {}
        }
    }
}

/// Keeps each order the socket shows ended, and the socket alive.
async fn read(mut socket: WebSocket, ended: Rc<RefCell<Vec<Ended>>>) {
    let mut ping = tokio::time::interval(Duration::from_secs(10));
    loop {
        let frame = tokio::select! {
            frame = socket.next() => frame,
            _ = ping.tick() => {
                let _ = socket.send(Message::text(r#"{"type":"Ping"}"#)).await;
                continue;
            }
        };
        let text = match frame {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(_)) => continue,
            _ => return,
        };
        let frame: Value = serde_json::from_str(&text).unwrap_or_default();
        let event = &frame["data"];
        let over = matches!(
            event["event_type"].as_str(),
            Some("OrderCancelled" | "OrderFilled" | "OrderExpired" | "OrderRejected")
        );
        if let (true, Some(vid)) = (over, event["order_id"].as_str()) {
            let reason = event["data"]["terminal_reason"].as_str();
            ended.borrow_mut().push(Ended {
                at: Instant::now(),
                vid: vid.to_owned(),
                reason: reason.map(str::to_owned),
            });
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
