//! GRVT over the conformance stub (FBC-ry5q): what a frame of the session's asks, and GRVT's answer to it,
//! as plain functions, and [`Grvt`], the account behind them, for a test whose session runs through them.
//! Every shape is that of `fixtures/grvt/{private,exec}/`.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use fbc_conformance::suite::Answer;
use fbc_conformance::{Frame, HttpRouter, PathPattern, StubLogin};
use fbc_runtime::http::Method;
use serde_json::{Value, json};

use crate::orders::{self, START};
use crate::wire::{self, Account, Asked, cancelled, error, feed, state, with};

/// What a frame the session writes asks.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum Kind {
    /// An order command of the consumer's: a place or a cancel.
    Command,
    /// The refresh of the account's timer, on the session's own timer.
    Refresh,
    /// The codec's own subscription or read, and a query of one order: each is answered from what GRVT
    /// holds.
    Read,
}

/// What `frame` asks, told by its method alone.
pub fn kind(frame: &Value) -> Result<Kind, String> {
    match frame["method"].as_str() {
        Some("v1/create_order" | "v1/cancel_order") => Ok(Kind::Command),
        Some("v1/cancel_on_disconnect") => Ok(Kind::Refresh),
        Some(
            "subscribe" | "v1/open_orders" | "v1/positions" | "v1/order_history"
            | "v1/fill_history" | "v1/order" | "v1/account_summary",
        ) => Ok(Kind::Read),
        other => Err(format!("GRVT is asked nothing by {other:?}")),
    }
}

/// Whether `frame` places an order.
pub fn places(frame: &Value) -> bool {
    frame["method"] == "v1/create_order"
}

pub fn read(frame: &Frame) -> Result<Value, String> {
    match frame {
        Frame::Text(text) => serde_json::from_str(text).map_err(|e| e.to_string()),
        Frame::Binary(_) => Err("a binary frame".into()),
    }
}

/// `answer` as the one to `frame`: GRVT names a request by its JSON-RPC `id`, and by nothing else.
pub fn to(frame: &Value, mut answer: Value) -> Value {
    answer["id"] = frame["id"].clone();
    answer["method"] = frame["method"].clone();
    answer
}

/// The acceptance of a refresh or a cancel.
pub fn received(frame: &Value) -> Value {
    to(frame, orders::reply("dead_man"))
}

/// The refusal of `frame` under `code`.
pub fn refusal(frame: &Value, code: &str) -> Result<Value, String> {
    let code = code.parse().map_err(|_| format!("no code: {code}"))?;
    Ok(to(frame, error(code)))
}

/// The order `create` asks for, resting as `vid` since `at`.
pub fn resting(create: &Value, vid: &str, at: i64) -> Value {
    let asked = &create["params"]["order"];
    let mut row = with(
        wire::resting(),
        json!({
            "order_id": vid, "legs": asked["legs"], "time_in_force": asked["time_in_force"],
            "post_only": asked["post_only"], "reduce_only": asked["reduce_only"],
        }),
    );
    row["metadata"]["client_order_id"] = asked["metadata"]["client_order_id"].clone();
    row["metadata"]["create_time"] = at.to_string().into();
    row["state"]["update_time"] = at.to_string().into();
    row["state"]["book_size"] = json!([asked["legs"][0]["size"]]);
    row
}

/// GRVT's answer to the command `frame`, its one item answered as `answer` says; none when it is not
/// answered. An accepted place rests as `vid`.
pub fn command(
    frame: &Value,
    answer: &Answer,
    vid: &str,
    at: i64,
) -> Result<Option<Value>, String> {
    let create = places(frame);
    Ok(match answer {
        Answer::Silent => None,
        Answer::Reject => Some(refusal(frame, if create { "2064" } else { "2301" })?),
        Answer::RejectCode(code) => Some(refusal(frame, code)?),
        Answer::Accept if create => {
            let row = resting(frame, vid, at);
            Some(to(frame, json!({"jsonrpc": "2.0", "result": row})))
        }
        Answer::Accept => Some(received(frame)),
    })
}

pub fn vid(n: usize) -> String {
    format!("0x0d0e{n:028x}")
}

/// The edge's login, which gives what the opening of the socket carries. GRVT says in the body, too, that
/// it succeeded.
pub fn router() -> HttpRouter {
    let path = PathPattern::exact("/auth/api_key/login");
    HttpRouter::new().login(Method::POST, path, |_| StubLogin::AnswersBody {
        body: br#"{"status":"success"}"#.to_vec(),
        headers: vec![
            ("Set-Cookie".into(), "gravity=made-up=cookie; Path=/".into()),
            ("X-Grvt-Account-Id".into(), "made-up-account".into()),
        ],
    })
}

/// How a place goes.
#[derive(Clone, PartialEq, Debug)]
pub enum Place {
    /// As a check says, one accepted resting at once.
    As(Answer),
    /// It rests, and its answer is lost.
    RestsUnanswered,
    /// Answered `PENDING`; it rests once the test says so ([`Grvt::opens`]), or never does.
    Pending,
}

/// The account at GRVT, its socket and its timer.
pub struct Grvt {
    pub account: Account,
    /// This machine's wall clock, which GRVT's agrees with.
    pub wall: Arc<AtomicI64>,
    /// How the next places go; the rest are accepted.
    pub places: VecDeque<Place>,
    /// Every frame of each kind, as read.
    pub commands: Vec<Value>,
    pub refreshes: Vec<Value>,
    pub reads: Vec<Value>,
    /// The codes the next reads are refused under; the rest are answered.
    pub refusals: VecDeque<&'static str>,
    /// When the account's timer cancels every order.
    pub armed: Option<i64>,
    seqs: [u64; 3],
    trades: u64,
}

const STREAMS: [&str; 3] = ["v1.order", "v1.fill", "v1.position"];

impl Default for Grvt {
    fn default() -> Grvt {
        Grvt {
            account: Account::default(),
            wall: Arc::new(AtomicI64::new(START)),
            places: VecDeque::new(),
            commands: Vec::new(),
            refreshes: Vec::new(),
            reads: Vec::new(),
            refusals: VecDeque::new(),
            armed: None,
            seqs: [0; 3],
            trades: 0,
        }
    }
}

impl Grvt {
    pub fn now(&self) -> i64 {
        self.wall.load(Ordering::Relaxed)
    }

    /// What GRVT sends for `frame`, in order.
    pub fn take(&mut self, frame: &Value) -> Result<Vec<Value>, String> {
        self.tick();
        match kind(frame)? {
            Kind::Command => {
                self.commands.push(frame.clone());
                self.command(frame)
            }
            Kind::Refresh => {
                self.refreshes.push(frame.clone());
                let ms = frame["params"]["countdown_time"].as_str();
                let ms: i64 = ms.and_then(|ms| ms.parse().ok()).ok_or("no countdown")?;
                self.armed = Some(self.now() + ms * 1_000_000);
                Ok(vec![received(frame)])
            }
            Kind::Read => {
                self.reads.push(frame.clone());
                if let Some(code) = self.refusals.pop_front() {
                    return Ok(vec![refusal(frame, code)?]);
                }
                if frame["method"] == "subscribe" {
                    let at = STREAMS
                        .iter()
                        .position(|s| frame["params"]["stream"] == *s)
                        .ok_or("no such stream")?;
                    self.seqs[at] = 0;
                }
                let asked = Asked {
                    id: frame["id"].as_u64().ok_or("no id")?,
                    method: frame["method"].as_str().unwrap_or_default().to_owned(),
                    params: frame["params"].clone(),
                    charge: wire::list_charge(),
                };
                Ok(vec![self.account.answer(&asked, self.now())])
            }
        }
    }

    fn command(&mut self, frame: &Value) -> Result<Vec<Value>, String> {
        let at = self.now();
        if frame["method"] == "v1/cancel_order" {
            let answer = command(frame, &Answer::Accept, "", at)?;
            let params = &frame["params"];
            let named = |order: &Value| {
                order["order_id"] == params["order_id"]
                    || order["metadata"]["client_order_id"] == params["client_order_id"]
            };
            let found = self.account.open.iter().position(named);
            let end = found.map(|i| self.ends(i, "CLIENT_CANCEL"));
            return Ok(answer.into_iter().chain(end).collect());
        }
        let vid = vid(self.placed());
        let row = resting(frame, &vid, at);
        let place = self.places.pop_front();
        match place.unwrap_or(Place::As(Answer::Accept)) {
            Place::As(answer) => {
                let mut frames: Vec<_> = command(frame, &answer, &vid, at)?.into_iter().collect();
                if answer == Answer::Accept {
                    self.account.open.push(row.clone());
                    frames.push(self.tells(0, &row));
                }
                Ok(frames)
            }
            Place::RestsUnanswered => {
                self.account.open.push(row);
                Ok(Vec::new())
            }
            Place::Pending => {
                let row = pending(row);
                Ok(vec![to(frame, json!({"jsonrpc": "2.0", "result": row}))])
            }
        }
    }

    /// How many places it was sent.
    pub fn placed(&self) -> usize {
        self.commands.iter().filter(|frame| places(frame)).count()
    }

    /// The next frame of one of [`STREAMS`].
    fn tells(&mut self, stream: usize, row: &Value) -> Value {
        self.seqs[stream] += 1;
        feed(STREAMS[stream], self.seqs[stream], row)
    }

    /// The `n`th place, answered `PENDING`, rests: what the stream says of it.
    pub fn opens(&mut self, n: usize) -> Value {
        let row = resting(&self.commands[n - 1], &vid(n), self.now());
        self.account.open.push(row.clone());
        self.tells(0, &row)
    }

    /// The `n`th place, answered `PENDING`, is refused for `reason`.
    pub fn refuses(&mut self, n: usize, reason: &str) -> Value {
        let mut row = resting(&self.commands[n - 1], &vid(n), self.now());
        row["state"]["status"] = "REJECTED".into();
        row["state"]["reject_reason"] = reason.into();
        self.account.orders.insert(0, row.clone());
        self.tells(0, &row)
    }

    /// Open order `i` ends for `reason`.
    fn ends(&mut self, i: usize, reason: &str) -> Value {
        let order = self.account.open.remove(i);
        let traded = order["state"]["traded_size"][0]
            .as_str()
            .unwrap()
            .to_owned();
        let mut ended = cancelled(order, &traded, 0);
        ended["state"]["reject_reason"] = reason.into();
        ended["state"]["update_time"] = self.now().to_string().into();
        self.account.orders.insert(0, ended.clone());
        self.tells(0, &ended)
    }

    /// `size` of the `n`th place, which holds `done` once it is traded, trades: the order's event, the
    /// trade's and the position's.
    pub fn trades(&mut self, n: usize, size: &str, done: &str) -> Vec<Value> {
        self.trades += 1;
        let at = self.now();
        let order = self.account.open.iter_mut();
        let order = order.map(|row| (row["order_id"] == vid(n)).then_some(row));
        let order = order.flatten().next().expect("it rests");
        *order = state(order.clone(), "OPEN", "UNSPECIFIED", done, 0);
        order["state"]["update_time"] = at.to_string().into();
        let row = order.clone();
        let trade = with(
            wire::trade(&format!("20936{}-1", self.trades), size, 0),
            json!({
                "order_id": row["order_id"], "event_time": at.to_string(),
                "client_order_id": row["metadata"]["client_order_id"],
            }),
        );
        self.account.fills.insert(0, trade.clone());
        let position = wire::position("BTC_USDT_Perp", done);
        self.account.positions = vec![position.clone()];
        vec![
            self.tells(0, &row),
            self.tells(1, &trade),
            self.tells(2, &position),
        ]
    }

    /// Cancels every order once the timer has run out, saying nothing on the socket.
    fn tick(&mut self) {
        if self.armed.is_some_and(|at| at < self.now()) {
            self.armed = None;
            while !self.account.open.is_empty() {
                self.ends(0, "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED");
            }
        }
    }
}

/// `row` before GRVT's matching engine took it: it has no id yet.
fn pending(row: Value) -> Value {
    let row = state(row, "PENDING", "UNSPECIFIED", "0.0", 0);
    with(row, json!({"order_id": "0x00"}))
}
