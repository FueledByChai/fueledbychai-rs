//! Driving a [`MonacoExec`] as fbc-runtime's session does (FBC-rpu3): one clock, each zero-length
//! timer fired at once, the requests it asks for held until the test answers them, and every event
//! kept. Its answers come from `fixtures/monaco/{auth,exec,private}/`.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::path::PathBuf;
use std::time::Duration;

use fbc_core::{
    ConnState, DecodeError, DecodeScope, Effect, Effects, EncodeCtx, ExecCodec, ExecEvent,
    HttpFailure, HttpMethod, HttpRequest, HttpResponse, HttpTag, MonoNs, NonceBlock, NotSentReason,
    PathStamps, RateCharge, RawFrame, RpcId, SpecTable, StreamId, TimerTag, TrafficClass,
    VenueCaps, VenueCommand, VenueConfig, VenueMeta, WallNs, dispatch,
};
use fbc_venue_monaco::auth::Round;
use fbc_venue_monaco::exec::{KEY_EXEC_MODE, KEY_RECHECK_WAIT, MODE_ORDERS, MonacoExec};
use serde_json::{Value, json};

use crate::common;
use crate::orders::{self, OWN, Sink};
use crate::sign_in::{START, expected, field, secrets};
use crate::signing_vectors::Derived;

pub const STREAM: StreamId = StreamId(0);
/// [`config`]'s wait before a read is made again.
pub const RECHECK: Duration = Duration::from_secs(2);
/// How far Monaco's reads are declared to lag.
pub const LAG: Duration = Duration::from_secs(10);

/// Everything order entry is configured with, on Monaco's testnet.
pub fn config() -> VenueConfig {
    let mut cfg = orders::config();
    for (key, value) in common::CONFIG {
        cfg.insert(key, value);
    }
    cfg.insert(KEY_EXEC_MODE, MODE_ORDERS);
    cfg.insert(KEY_RECHECK_WAIT, "2000ms");
    cfg
}

/// `fixtures/monaco/private/<name>.json`.
pub fn private(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/monaco/private")
        .join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    serde_json::from_str(&text).unwrap()
}

/// The event `name`, some members of its nested object changed; one changed to `null` is left out.
pub fn event(name: &str, changes: Value) -> Value {
    let mut frame = private(name);
    change(&mut frame["data"]["data"], changes);
    if let Some(id) = frame["data"]["data"].get("order_id").cloned()
        && frame["data"].get("order_id").is_some()
    {
        frame["data"]["order_id"] = id;
    }
    frame
}

/// Sets each member of `changes` on `row`; `null` leaves it out.
pub fn change(row: &mut Value, changes: Value) {
    let row = row.as_object_mut().expect("an object");
    for (key, value) in changes.as_object().expect("an object").clone() {
        if value.is_null() {
            row.remove(&key);
        } else {
            row.insert(key, value);
        }
    }
}

/// Order `n`'s id, `1` the one the fixtures name.
pub fn oid(n: usize) -> String {
    format!("0d0e0000-0000-4000-8000-{n:012}")
}

/// The orders list with `rows`, each `order_resting.json` changed.
pub fn order_list(rows: impl IntoIterator<Item = Value>) -> Value {
    let row = |changes| {
        let mut row = serde_json::from_str(&orders::reply("order_resting")).unwrap();
        change(&mut row, changes);
        row
    };
    let rows: Vec<Value> = rows.into_iter().map(row).collect();
    json!({"orders": rows, "nextPageToken": "made-up-token/4==", "total": rows.len()})
}

/// The answers of a flat account: no order, no position, no trade.
pub fn flat(path: &str) -> Value {
    match path {
        p if p.contains("/orders?") => order_list([]),
        p if p.contains("/positions?") => json!({"positions": []}),
        p if p.contains("/accounts/trades?") => json!({"trades": []}),
        other => panic!("no list: {other}"),
    }
}

/// A request asked and not answered.
#[derive(Clone, Debug)]
pub struct Asked {
    pub tag: HttpTag,
    pub req: HttpRequest,
    pub rpc: Option<RpcId>,
    pub timeout: Duration,
    pub class: TrafficClass,
    pub charge: RateCharge,
}

impl Asked {
    /// Its path and query.
    pub fn path(&self) -> String {
        let url = self.req.url.as_str();
        let at = url.find("/api/").expect("a path");
        url[at..].to_owned()
    }
}

/// The codec and its session.
pub struct Wire {
    pub exec: MonacoExec,
    pub derived: Derived,
    pub specs: SpecTable,
    pub caps: VenueCaps,
    pub wall: i64,
    pub mono: u64,
    /// The requests in flight, in the order asked.
    pub asked: VecDeque<Asked>,
    /// Every frame written since the last [`Wire::written`].
    pub frames: Vec<Value>,
    /// Each timer set and not fired, with when it is due.
    pub timers: Vec<(TimerTag, u64)>,
    /// Why each connection was to be reopened.
    pub reconnects: Vec<&'static str>,
    /// Each budget held.
    pub limited: Vec<Effect>,
    /// Every event since the last [`Wire::events`].
    pub events: Vec<(VenueMeta, ExecEvent)>,
}

impl Wire {
    pub fn new() -> Wire {
        Wire::of(&config())
    }

    pub fn of(cfg: &VenueConfig) -> Wire {
        let derived = Derived::read();
        Wire {
            exec: MonacoExec::new(cfg, secrets(&derived)).unwrap(),
            derived,
            specs: common::specs(),
            caps: orders::caps(),
            wall: START,
            mono: 77_000_000_000,
            asked: VecDeque::new(),
            frames: Vec::new(),
            timers: Vec::new(),
            reconnects: Vec::new(),
            limited: Vec::new(),
            events: Vec::new(),
        }
    }

    /// Live, its first resync and its second look ended on a flat account.
    pub fn ready() -> Wire {
        let mut wire = Wire::new();
        wire.again(flat);
        wire.look(flat);
        wire.events();
        wire
    }

    /// The next connection, up and through its first resync, its lists as `body` gives them.
    pub fn again(&mut self, body: impl Fn(&str) -> Value) {
        self.drop_connection();
        self.up();
        self.events();
        self.resync();
        self.answer_lists(body);
    }

    pub fn ctx(&self) -> EncodeCtx {
        EncodeCtx {
            wall: WallNs(self.wall),
            mono: MonoNs(self.mono),
            nonces: NonceBlock::EMPTY,
        }
    }

    /// Calls the codec, then takes what it asked for.
    fn call<R>(
        &mut self,
        f: impl FnOnce(&mut MonacoExec, &DecodeScope<'_>, &SpecTable, &mut Sink, &mut Effects) -> R,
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
            match effect {
                Effect::Http {
                    tag,
                    req,
                    rpc,
                    timeout,
                    class,
                    charge,
                    ..
                } => self.asked.push_back(Asked {
                    tag,
                    req,
                    rpc,
                    timeout,
                    class,
                    charge,
                }),
                Effect::Send { stream, frame, .. } => {
                    assert_eq!(stream, STREAM);
                    self.frames
                        .push(serde_json::from_slice(frame.bytes()).unwrap());
                }
                Effect::Timer { tag, after } => {
                    if after.is_zero() {
                        now.push(tag);
                    } else {
                        let after = u64::try_from(after.as_nanos()).unwrap();
                        self.timers.push((tag, self.mono + after));
                    }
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
            }
        }
        for tag in now {
            self.fire(tag);
        }
    }

    /// The second look the codec takes once its reads are sure to show what was before the epoch.
    pub fn look(&mut self, body: impl Fn(&str) -> Value) {
        self.advance(LAG);
        self.answer_lists(body);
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
    }

    /// The epoch's end: its timers and answers never come.
    pub fn drop_connection(&mut self) {
        self.asked.clear();
        self.timers.clear();
        self.frames.clear();
    }

    /// The epoch's opening.
    pub fn open(&mut self) {
        let ctx = self.ctx();
        self.call(|exec, _, _, _, fx| exec.on_open(STREAM, &ctx, fx));
    }

    /// Answers the sign-in's rounds as they are asked, until it asks no more. The message to sign
    /// names the key the challenge was asked with, whenever that was.
    pub fn sign_in(&mut self) {
        let key = field(&self.asked[0].req, "sessionPublicKey");
        let published = self.derived.row("agent", START)["public_key"].clone();
        for round in [Round::Challenge, Round::Verify, Round::Owners, Round::Open] {
            let body = expected(&self.derived, round, START);
            self.answer(200, body.replace(&published, &key));
        }
    }

    /// Opens a connection and answers it until it is live.
    pub fn up(&mut self) {
        self.open();
        if !self.asked.is_empty() {
            self.sign_in();
        }
        self.frame(&private("authenticated"));
        for name in ["orders_snapshot", "positions_snapshot", "account_snapshot"] {
            self.frame(&private(name));
        }
        assert!(self.is_live(), "{:?}", self.events);
    }

    /// Whether the codec has reported its connection authenticated since the last
    /// [`Wire::events`].
    pub fn is_live(&self) -> bool {
        self.conn(ConnState::Authenticated)
    }

    /// Whether it has reported it closed.
    pub fn is_closed(&self) -> bool {
        self.conn(ConnState::Closed)
    }

    fn conn(&self, state: ConnState) -> bool {
        let conn = ExecEvent::Conn {
            stream: STREAM,
            state,
        };
        self.events.iter().any(|(_, event)| *event == conn)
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

    pub fn try_answer_to(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
    ) -> Result<(), DecodeError> {
        self.asked.retain(|asked| asked.tag != tag);
        self.call(|exec, scope, specs, sink, fx| exec.on_http(tag, resp, scope, specs, sink, fx))
    }

    pub fn try_answer(&mut self, status: u16, body: impl ToString) -> Result<(), DecodeError> {
        let asked = self.asked.front().expect("a request in flight").clone();
        let body = body.to_string();
        self.try_answer_to(asked.tag, orders::answer(status, body.as_bytes()))
    }

    /// Answers the earliest request in flight with a body the codec must take.
    pub fn answer(&mut self, status: u16, body: impl ToString) {
        let path = self.asked.front().map(Asked::path);
        self.try_answer(status, body)
            .unwrap_or_else(|e| panic!("{path:?}: {e}"));
    }

    /// Answers each request in flight, and each that brings, with what `body` gives its path. A
    /// page of trades after the first is empty, as after the last trade there is.
    pub fn answer_lists(&mut self, body: impl Fn(&str) -> Value) {
        for _ in 0..100 {
            let Some(path) = self.asked.front().map(Asked::path) else {
                return;
            };
            let later = path.contains("/trades") && !path.ends_with("pageToken=");
            let body = if later {
                json!({"trades": []})
            } else {
                body(&path)
            };
            self.answer(200, body);
        }
        panic!("it never stops asking: {:?}", self.asked);
    }

    /// The paths of the requests in flight; each a `GET` signed by the session.
    pub fn reads(&self) -> Vec<String> {
        let read = |asked: &Asked| {
            assert_eq!(asked.req.method, HttpMethod::Get);
            assert_eq!(asked.rpc, None);
            asked.path()
        };
        self.asked.iter().map(read).collect()
    }

    pub fn resync(&mut self) {
        let ctx = self.ctx();
        self.call(|exec, _, _, _, fx| exec.resync(&ctx, fx));
    }

    pub fn try_send(&mut self, rpc: u64, cmd: &VenueCommand) -> Result<(), NotSentReason> {
        let ctx = self.ctx();
        self.call(|exec, _, specs, _, fx| {
            exec.encode(cmd, RpcId(rpc), specs, &ctx, &mut PathStamps::off(), fx)
                .map(drop)
        })
    }

    /// Sends `cmd` as request `rpc` and answers it, whatever else is in flight.
    pub fn ask(&mut self, rpc: u64, cmd: &VenueCommand, status: u16, body: &str) {
        self.try_send(rpc, cmd).unwrap();
        let asked = self.asked.back().expect("the request").clone();
        self.try_answer_to(asked.tag, orders::answer(status, body.as_bytes()))
            .unwrap();
    }

    /// What was pushed since the last call.
    pub fn events(&mut self) -> Vec<ExecEvent> {
        self.metas().into_iter().map(|(_, event)| event).collect()
    }

    pub fn metas(&mut self) -> Vec<(VenueMeta, ExecEvent)> {
        std::mem::take(&mut self.events)
    }

    /// The frames written since the last call.
    pub fn written(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.frames)
    }
}
