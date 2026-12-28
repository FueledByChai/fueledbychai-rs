//! Driving a [`GrvtExec`] as fbc-runtime's session does (FBC-ry5q): one clock, its frames held until the
//! test answers them, each timer fired as it falls due, and every event kept.
//!
//! What it reads is answered from [`Account`], a small model of what GRVT holds. The shapes are those of
//! `fixtures/grvt/{private,exec}/`.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::path::PathBuf;
use std::time::Duration;

use fbc_core::{
    ConnKey, ConnState, DecodeError, DecodeScope, Effect, Effects, EncodeCtx, ExecCodec, ExecEvent,
    HttpFailure, HttpTag, MonoNs, NonceBlock, NotSentReason, OpKind, PathStamps, RateCharge,
    RawFrame, RpcId, Secret, Secrets, SpecTable, StreamId, TimerTag, TrafficClass, VenueCaps,
    VenueCommand, VenueConfig, VenueMeta, WallNs, dispatch,
};
use fbc_runtime::{RateLimiter, Request};
use fbc_venue_grvt::auth;
use fbc_venue_grvt::exec::{GrvtExec, KEY_ORDER_EXPIRY, KEY_RPC_TIMEOUT};
use fbc_venue_grvt::{
    KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_EXEC_MODE, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
    KEY_TRADE_WS_URL, MODE_ORDERS,
};
use serde_json::{Value, json};

use crate::orders::{self, NONCE, OWN, START, SUB_ACCOUNT, Sink};
use crate::signing_vectors::header;

pub const STREAM: StreamId = StreamId(0);
const CONN: ConnKey = ConnKey { conn: 0, epoch: 1 };
/// How far GRVT's reads are declared to lag, and how often the codec looks.
pub const LAG: Duration = Duration::from_secs(10);
/// A second and the lag bound, in nanoseconds.
pub const SEC: i64 = 1_000_000_000;

/// Everything order entry is configured with, every origin a loopback host's.
pub fn values() -> [(&'static str, &'static str); 9] {
    [
        (KEY_EXEC_MODE, MODE_ORDERS),
        (KEY_DATA_REST_URL, "http://127.0.0.1:1"),
        (KEY_REST_TIMEOUT, "5000ms"),
        (KEY_DATA_WS_URL, "ws://127.0.0.1:1"),
        (KEY_RESUBSCRIBE_WAIT, "2000ms"),
        (auth::EDGE_URL, "http://127.0.0.1:1"),
        (KEY_TRADE_WS_URL, "ws://127.0.0.1:1"),
        (KEY_ORDER_EXPIRY, "3600000ms"),
        (KEY_RPC_TIMEOUT, "5000ms"),
    ]
}

pub fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in values() {
        cfg.insert(key, value);
    }
    cfg
}

/// The synthetic account's credentials.
pub fn secrets() -> Secrets {
    let mut creds = Secrets::new();
    for (key, value) in [
        (auth::API_KEY, "synthetic-api-key"),
        (auth::SIGNING_KEY, &header("private_key")),
        (auth::SUB_ACCOUNT_ID, SUB_ACCOUNT),
    ] {
        creds.insert(key, Secret::new(value.to_owned()));
    }
    creds
}

/// `fixtures/grvt/private/<name>.json`.
pub fn private(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/grvt/private")
        .join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    serde_json::from_str(&text).unwrap()
}

/// Sets each member of `changes` on `row`; `null` leaves it out.
pub fn with(mut row: Value, changes: Value) -> Value {
    let object = row.as_object_mut().expect("an object");
    for (key, value) in changes.as_object().expect("an object").clone() {
        if value.is_null() {
            object.remove(&key);
        } else {
            object.insert(key, value);
        }
    }
    row
}

/// The order of `order.json`, resting, so [`orders::order`].
pub fn resting() -> Value {
    private("order")["feed"].clone()
}

/// [`orders::sale`] as GRVT holds it: a sell of 0.3 ETH, resting.
pub fn sale() -> Value {
    let sale = orders::of_sale(&json!({"result": resting()}));
    with(
        sale["result"].clone(),
        json!({"time_in_force": "IMMEDIATE_OR_CANCEL", "post_only": false}),
    )
}

/// `order` with `status`, for `reason`, with `traded` done, updated `at` seconds after
/// [`orders::START`].
pub fn state(mut order: Value, status: &str, reason: &str, traded: &str, at: i64) -> Value {
    let state = &mut order["state"];
    state["status"] = status.into();
    state["reject_reason"] = reason.into();
    state["traded_size"] = json!([traded]);
    state["update_time"] = instant(at).into();
    order
}

pub fn cancelled(order: Value, traded: &str, at: i64) -> Value {
    state(order, "CANCELLED", "CLIENT_CANCEL", traded, at)
}

/// The trade of `fill.json` under `id`, for `size`, `at` seconds after [`orders::START`].
pub fn trade(id: &str, size: &str, at: i64) -> Value {
    with(
        private("fill")["feed"].clone(),
        json!({"trade_id": id, "size": size, "event_time": instant(at)}),
    )
}

/// A trade of [`sale`]: 0.1 ETH sold, as taker.
pub fn sale_trade(id: &str, size: &str, at: i64) -> Value {
    let sale = sale();
    with(
        trade(id, size, at),
        json!({
            "instrument": "ETH_USDT_Perp", "is_buyer": false, "is_taker": true, "price": "2800.05",
            "fee": "0.5", "order_id": sale["order_id"],
            "client_order_id": sale["metadata"]["client_order_id"],
        }),
    )
}

pub fn position(inst: &str, size: &str) -> Value {
    with(
        private("position")["feed"].clone(),
        json!({"instrument": inst, "size": size}),
    )
}

/// `secs` after [`orders::START`], as GRVT writes an instant.
pub fn instant(secs: i64) -> String {
    (START + secs * SEC).to_string()
}

/// A request of the codec's own, not answered.
#[derive(Clone, Debug)]
pub struct Asked {
    pub id: u64,
    pub method: String,
    pub params: Value,
    pub charge: RateCharge,
}

/// What GRVT holds of the account, and how its reads go.
#[derive(Clone, Default)]
pub struct Account {
    pub open: Vec<Value>,
    pub positions: Vec<Value>,
    /// Newest first, as GRVT lists them.
    pub orders: Vec<Value>,
    pub fills: Vec<Value>,
    /// How far GRVT's clock is ahead of this machine's, in nanoseconds.
    pub ahead: i64,
    /// The rows of one page; all of them when zero.
    pub page: usize,
    /// `v1/order` finds only an order that is open.
    pub finds_open_only: bool,
    /// The order history is filtered by when each order was received, not by when it last changed.
    pub by_creation: bool,
}

impl Account {
    /// GRVT's answer to `asked` at `wall` by this machine's clock.
    pub fn answer(&self, asked: &Asked, wall: i64) -> Value {
        let result = |value: Value| json!({"jsonrpc": "2.0", "result": value});
        let mut answer = match asked.method.as_str() {
            "subscribe" => subscribed(asked, 1, 0),
            "v1/open_orders" => result(self.open.clone().into()),
            "v1/positions" => result(self.positions.clone().into()),
            "v1/order_history" => self.page(&self.orders, asked),
            "v1/fill_history" => self.page(&self.fills, asked),
            "v1/order" => {
                let vid = &asked.params["order_id"];
                let cid = &asked.params["client_order_id"];
                let named = |o: &&Value| {
                    (!vid.is_null() && o["order_id"] == *vid)
                        || (!cid.is_null() && o["metadata"]["client_order_id"] == *cid)
                };
                let ended = if self.finds_open_only {
                    &[]
                } else {
                    &self.orders[..]
                };
                match self.open.iter().chain(ended).find(named) {
                    Some(order) => result(order.clone()),
                    None => error(1004),
                }
            }
            "v1/account_summary" => {
                let summary = private("account_summary")["result"].clone();
                let at = (wall + self.ahead).to_string();
                result(with(summary, json!({"event_time": at})))
            }
            other => panic!("no read: {other}"),
        };
        answer["id"] = asked.id.into();
        answer["method"] = asked.method.clone().into();
        answer
    }

    fn page(&self, rows: &[Value], asked: &Asked) -> Value {
        assert_eq!(asked.params["limit"], 1000);
        let start: i64 = asked.params["start_time"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let time = |row: &Value| {
            let of_order = match self.by_creation {
                true => &row["metadata"]["create_time"],
                false => &row["state"]["update_time"],
            };
            let at = row.get("event_time").unwrap_or(of_order);
            at.as_str().unwrap().parse::<i64>().unwrap()
        };
        let rows: Vec<_> = rows.iter().filter(|row| time(row) >= start).collect();
        let from = match asked.params["cursor"].as_str().unwrap() {
            "" => 0,
            cursor => cursor.parse().unwrap(),
        };
        let size = if self.page == 0 { 1000 } else { self.page };
        let to = rows.len().min(from + size);
        let next = if to < rows.len() {
            to.to_string()
        } else {
            String::new()
        };
        json!({"jsonrpc": "2.0", "result": rows[from..to], "next": next})
    }
}

pub fn error(code: u64) -> Value {
    json!({"jsonrpc": "2.0", "error": {"code": code, "message": "made up"}})
}

/// The answer to the subscription `asked`: its first change numbered `first`, `snapshots` before it.
pub fn subscribed(asked: &Asked, first: u64, snapshots: u64) -> Value {
    let mut answer = private("subscribed");
    answer["id"] = asked.id.into();
    let result = &mut answer["result"];
    result["stream"] = asked.params["stream"].clone();
    result["num_snapshots"] = json!([snapshots]);
    result["first_sequence_number"] = json!([first.to_string()]);
    answer
}

/// A frame of `stream` numbered `seq`.
pub fn feed(stream: &str, seq: u64, row: &Value) -> Value {
    json!({
        "stream": stream, "selector": "BTC_USDT_Perp", "sequence_number": seq.to_string(),
        "feed": row, "prev_sequence_number": seq.saturating_sub(1).to_string(),
    })
}

/// The codec and its session.
pub struct Wire {
    pub exec: GrvtExec,
    pub specs: SpecTable,
    pub caps: VenueCaps,
    pub account: Account,
    pub wall: i64,
    pub mono: u64,
    /// The codec's own requests in flight, in the order asked.
    pub asked: VecDeque<Asked>,
    /// Every command's frame since the last [`Wire::written`].
    pub frames: Vec<Value>,
    /// Each timer set and not fired, with when it is due.
    pub timers: Vec<(TimerTag, u64)>,
    /// Why each connection was to be reopened.
    pub reconnects: Vec<&'static str>,
    /// Each budget held.
    pub limited: Vec<Effect>,
    /// The session's buckets, when a test gives it some. A frame they refuse is never written, and
    /// nothing says so.
    pub limiter: Option<RateLimiter>,
    /// How many frames they let through, and how many they refused.
    pub charged: [usize; 2],
    started: tokio::time::Instant,
    /// Every event since the last [`Wire::events`].
    pub events: Vec<(VenueMeta, ExecEvent)>,
    /// The last number each stream sent.
    seqs: [u64; 3],
}

const STREAMS: [&str; 3] = ["v1.order", "v1.fill", "v1.position"];

impl Wire {
    /// Before its first connection.
    pub fn new() -> Wire {
        Wire {
            exec: GrvtExec::new(&config(), secrets()).unwrap(),
            specs: crate::common::specs(),
            caps: orders::caps(),
            account: Account::default(),
            wall: START,
            mono: 77 * SEC as u64,
            asked: VecDeque::new(),
            frames: Vec::new(),
            timers: Vec::new(),
            reconnects: Vec::new(),
            limited: Vec::new(),
            limiter: None,
            charged: [0; 2],
            started: tokio::time::Instant::now(),
            events: Vec::new(),
            seqs: [0; 3],
        }
    }

    /// Live, its first resync and its first look ended, with `account` at GRVT.
    pub fn of(account: Account) -> Wire {
        let mut wire = Wire::new();
        wire.account = account;
        wire.again();
        wire.look();
        wire.events();
        wire
    }

    /// The same, on an account that holds nothing.
    pub fn ready() -> Wire {
        Wire::of(Account::default())
    }

    /// The next connection, up and through its resync.
    pub fn again(&mut self) {
        self.drop_connection();
        self.up();
        self.resync();
        self.answer_all();
    }

    pub fn ctx(&self) -> EncodeCtx {
        EncodeCtx {
            wall: WallNs(self.wall),
            mono: MonoNs(self.mono),
            nonces: NonceBlock::new(vec![NONCE]),
        }
    }

    /// Calls the codec, then takes what it asked for.
    fn call<R>(
        &mut self,
        f: impl FnOnce(&mut GrvtExec, &DecodeScope<'_>, &SpecTable, &mut Sink, &mut Effects) -> R,
    ) -> R {
        let (mut sink, mut fx) = (Sink::default(), Effects::new());
        let Wire {
            exec, specs, caps, ..
        } = self;
        let out = dispatch(caps, OWN, |scope| f(exec, scope, specs, &mut sink, &mut fx));
        self.events.append(&mut sink.0);
        self.take(fx);
        out
    }

    fn take(&mut self, mut fx: Effects) {
        let mut now = Vec::new();
        for effect in fx.take() {
            if let (Some(limiter), Some(request)) = (&self.limiter, Request::of(&effect)) {
                let at = self.started + Duration::from_nanos(self.mono);
                let written = limiter.charge(at, CONN, &[request]).is_ok();
                self.charged[usize::from(!written)] += 1;
                if !written {
                    continue;
                }
            }
            // tests/no_leak.rs reads the lines.
            log::debug!("{effect:?}");
            match effect {
                Effect::Send {
                    stream,
                    frame,
                    rpc,
                    class,
                    charge,
                } => {
                    assert_eq!(stream, STREAM);
                    let sent: Value = serde_json::from_slice(frame.bytes()).unwrap();
                    if rpc.is_some() {
                        self.frames.push(sent);
                        continue;
                    }
                    assert_eq!(class, TrafficClass::Normal);
                    self.asked.push_back(Asked {
                        id: sent["id"].as_u64().unwrap(),
                        method: sent["method"].as_str().unwrap().to_owned(),
                        params: sent["params"].clone(),
                        charge,
                    });
                }
                Effect::Timer { tag, after } if after.is_zero() => now.push(tag),
                Effect::Timer { tag, after } => {
                    let after = u64::try_from(after.as_nanos()).unwrap();
                    self.timers.push((tag, self.mono + after));
                }
                Effect::Reconnect { stream, reason } => {
                    assert_eq!(stream, STREAM);
                    self.reconnects.push(reason);
                    // The session closes it there: nothing after it is done, and no timer or answer
                    // of the epoch comes.
                    self.timers.clear();
                    self.asked.clear();
                    return;
                }
                limited @ Effect::RateLimited { .. } => self.limited.push(limited),
                Effect::Http { .. } => panic!("the codec asks for no HTTP request"),
            }
        }
        for tag in now {
            self.fire(tag);
        }
    }

    pub fn fire(&mut self, tag: TimerTag) {
        let ctx = self.ctx();
        assert_eq!(self.exec.nonces_for(fbc_core::CtxCall::Timer(tag)), 0);
        self.call(|exec, _, _, _, fx| exec.on_timer(tag, &ctx, fx));
    }

    /// Moves both clocks on, firing each timer as it falls due.
    pub fn advance(&mut self, by: Duration) {
        let end = self.mono + u64::try_from(by.as_nanos()).unwrap();
        loop {
            let due = self.timers.iter().enumerate();
            let first = due.min_by_key(|(_, (_, at))| *at);
            let Some((i, (tag, at))) = first.map(|(i, t)| (i, *t)).filter(|(_, t)| t.1 <= end)
            else {
                break;
            };
            self.timers.remove(i);
            self.until(at);
            self.fire(tag);
        }
        self.until(end);
    }

    fn until(&mut self, mono: u64) {
        self.wall += i64::try_from(mono - self.mono).unwrap();
        self.mono = mono;
        assert!(self.wall < START + 1_000_000 * SEC, "it never ends");
    }

    /// Moves both clocks on, answering the read of the open orders and the fill history the codec makes
    /// every five minutes. Nothing else may be read.
    pub fn idle(&mut self, by: Duration) {
        let end = self.mono + u64::try_from(by.as_nanos()).unwrap();
        while self.mono < end {
            self.advance(Duration::from_nanos((end - self.mono).min(SEC as u64)));
            while let Some(asked) = self.asked.front() {
                let sweeps = ["v1/open_orders", "v1/fill_history"];
                assert!(sweeps.contains(&asked.method.as_str()), "{asked:?}");
                self.answer(|_| {}).unwrap();
            }
        }
    }

    /// Moves on, answering each look, to the first whose first read is `method`, which is left in flight.
    pub fn look_for(&mut self, method: &str) {
        for _ in 0..1_000 {
            self.next_look();
            if self.methods() == [method] {
                return;
            }
            self.answer_all();
        }
        panic!("it never asks for {method}");
    }

    /// Moves on to the codec's next look, which comes every [`LAG`], and no further.
    pub fn next_look(&mut self) {
        let due = self.timers.iter().find(|(tag, _)| *tag == TimerTag(1));
        let (_, at) = due.expect("the codec looks every 10 s");
        self.advance(Duration::from_nanos(at - self.mono));
    }

    /// The same, everything it reads answered.
    pub fn look(&mut self) {
        self.next_look();
        self.answer_all();
    }

    /// Looks until `secs` after [`orders::START`], answering each.
    pub fn look_until(&mut self, secs: i64) {
        while self.wall < START + secs * SEC {
            self.look();
        }
    }

    /// The epoch's end: its timers and answers never come.
    pub fn drop_connection(&mut self) {
        self.asked.clear();
        self.timers.clear();
        self.frames.clear();
        self.seqs = [0; 3];
    }

    /// The epoch's opening: every subscription asked for, none answered.
    pub fn open(&mut self) {
        let ctx = self.ctx();
        assert_eq!(self.exec.nonces_for(fbc_core::CtxCall::Open(STREAM)), 0);
        self.call(|exec, _, _, _, fx| exec.on_open(STREAM, &ctx, fx));
    }

    /// Opens a connection and answers it until it is live.
    pub fn up(&mut self) {
        self.open();
        let subs: Vec<_> = self
            .asked
            .iter()
            .map(|a| a.params["stream"].clone())
            .collect();
        assert_eq!(subs, STREAMS);
        self.answer_all();
        assert!(self.is_live(), "{:?}", self.events);
    }

    /// Whether the codec has reported its connection authenticated since the last [`Wire::events`].
    pub fn is_live(&self) -> bool {
        let live = ExecEvent::Conn {
            stream: STREAM,
            state: ConnState::Authenticated,
        };
        self.events.iter().any(|(_, event)| *event == live)
    }

    pub fn resync(&mut self) {
        let ctx = self.ctx();
        assert_eq!(self.exec.nonces_for(fbc_core::CtxCall::Resync), 0);
        self.call(|exec, _, _, _, fx| exec.resync(&ctx, fx));
    }

    /// Hands the codec the answer to an HTTP request, which it never makes.
    pub fn http(&mut self, answer: HttpFailure) -> Result<(), DecodeError> {
        self.call(|exec, scope, specs, sink, fx| {
            exec.on_http(HttpTag(0), Err(answer), scope, specs, sink, fx)
        })
    }

    /// Hands the codec a binary frame.
    pub fn binary(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        self.call(|exec, scope, specs, sink, fx| {
            exec.on_frame(STREAM, RawFrame::Binary(bytes), scope, specs, sink, fx)
        })
    }

    pub fn try_text(&mut self, text: &str) -> Result<(), DecodeError> {
        self.call(|exec, scope, specs, sink, fx| {
            exec.on_frame(STREAM, RawFrame::Text(text), scope, specs, sink, fx)
        })
    }

    pub fn try_frame(&mut self, frame: &Value) -> Result<(), DecodeError> {
        self.try_text(&frame.to_string())
    }

    /// Hands the codec a frame it must take.
    pub fn frame(&mut self, frame: &Value) {
        self.try_frame(frame)
            .unwrap_or_else(|e| panic!("{frame}: {e}"));
    }

    /// The next frame of `stream`, holding `row`.
    pub fn next(&mut self, stream: &str, row: &Value) -> Value {
        let at = STREAMS.iter().position(|s| *s == stream).unwrap();
        self.seqs[at] += 1;
        feed(stream, self.seqs[at], row)
    }

    pub fn hears(&mut self, stream: &str, row: &Value) {
        let frame = self.next(stream, row);
        self.frame(&frame);
    }

    /// The next request in flight, taken out to be answered by the test.
    pub fn read(&mut self) -> Asked {
        self.asked.pop_front().expect("a request in flight")
    }

    /// Answers the next request in flight as [`Account`] does, `change`d first.
    pub fn answer(&mut self, change: impl FnOnce(&mut Value)) -> Result<(), DecodeError> {
        let asked = self.read();
        let mut answer = self.account.answer(&asked, self.wall);
        change(&mut answer);
        self.try_frame(&answer)
    }

    /// Answers each request in flight, and each that brings.
    pub fn answer_all(&mut self) {
        self.answer_until(|_| false);
    }

    /// The same, up to the first that `stop` names, which is left in flight.
    pub fn answer_until(&mut self, stop: impl Fn(&str) -> bool) {
        for _ in 0..200 {
            match self.asked.front() {
                Some(asked) if !stop(&asked.method) => self.answer(|_| {}).unwrap(),
                _ => return,
            }
        }
        panic!("it never stops asking: {:?}", self.asked);
    }

    /// The methods of the requests in flight.
    pub fn methods(&self) -> Vec<&str> {
        self.asked
            .iter()
            .map(|asked| asked.method.as_str())
            .collect()
    }

    pub fn try_send(&mut self, rpc: u64, cmd: &VenueCommand) -> Result<(), NotSentReason> {
        let ctx = self.ctx();
        self.call(|exec, _, specs, _, fx| {
            exec.encode(cmd, RpcId(rpc), specs, &ctx, &mut PathStamps::off(), fx)
                .map(drop)
        })
    }

    /// Sends `cmd` as request `rpc` and hands the codec `answer` to it.
    pub fn ask(&mut self, rpc: u64, cmd: &VenueCommand, answer: &Value) {
        self.try_send(rpc, cmd).unwrap();
        self.try_text(&orders::to(rpc, answer)).unwrap();
    }

    /// Request `rpc` timed out.
    pub fn expire(&mut self, rpc: u64) {
        self.call(|exec, _, _, sink, _| exec.on_rpc_timeout(RpcId(rpc), sink));
    }

    /// What was pushed since the last call.
    pub fn events(&mut self) -> Vec<ExecEvent> {
        self.metas().into_iter().map(|(_, event)| event).collect()
    }

    pub fn metas(&mut self) -> Vec<(VenueMeta, ExecEvent)> {
        std::mem::take(&mut self.events)
    }

    /// The commands written since the last call.
    pub fn written(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.frames)
    }
}

/// The budget a list read spends, and a read of one order.
pub fn list_charge() -> RateCharge {
    RateCharge::one(OpKind::Rest, None)
}

pub fn order_charge() -> RateCharge {
    RateCharge::one(OpKind::Query, None)
}
