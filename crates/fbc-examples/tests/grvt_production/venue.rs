//! A model of GRVT for grvt_production's test, on the conformance stub: the login, the trading WebSocket
//! however many hold it, the sub-account's orders, trades and positions, its one timer, each order's own
//! expiry, and the public reads. Frames are shaped as `fixtures/grvt/{private,exec,rest}/` holds them.
//!
//! It runs on tokio's clock, which the test pauses: [`Venue::start`]'s pump sends each event when it is due
//! and looks at the timer and the expiries every 50 ms. [`Knobs`] says what goes wrong.
//!
//! The sub-account has a past, an order that was filled before the run began, and each stream begins with a
//! snapshot of what it holds, that past among it.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Pusher, Responder, StubLogin, StubServer, WsScript,
};
use fbc_core::WallNs;
use fbc_runtime::http::Method;
use fbc_venue_grvt::exec::REFUSALS;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::time::Instant;

/// The wall clock as a run begins: that of the fixtures.
pub const START: i64 = 1_790_000_000_123_456_789;
pub const MARKET: &str = "BTC_USDT_Perp";
pub const COOKIE: &str = "gravity=made-up=cookie";
pub const ACCOUNT_ID: &str = "made-up-account";
const TIMER_FIRED: &str = "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED";
/// How long an event takes to come after what caused it.
const EVENT: Duration = Duration::from_millis(40);
const STREAMS: [&str; 3] = ["v1.order", "v1.fill", "v1.position"];

/// How the timer acts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timer {
    /// It cancels every order this long after its time.
    Late(Duration),
    /// It cancels them this long before it.
    Early(Duration),
    Never,
    /// It cancels only the orders that were open at the last refresh.
    LeavesLater,
}

/// How a place goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Normal,
    /// It rests, and its answer is lost.
    RestsUnanswered,
    /// It is lost on its way: nothing of it is anywhere.
    Vanishes,
    Refused(u64),
    /// It is refused under this code, and rests all the same.
    RefusedRests(u64),
    /// The same, and the stream says nothing of it.
    RefusedLists(u64),
    /// The stream tells that it was refused for crossing, and its answer, under this code, comes this much
    /// later.
    RefusedLate(u64, Duration),
    /// It is lost, and rests all the same this much later.
    Haunts(Duration),
    /// All goes well, and its answer comes this much later, as does what the session's own streams tell: the
    /// reading socket hears of it first.
    AnswersLate(Duration),
    /// It is answered, and then trades: this part of it, after so long.
    Trades(Decimal, Duration),
}

/// How a request that is neither a read nor a place goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Goes {
    Unanswered,
    Refused(u64),
    /// Acknowledged, and nothing comes of it.
    Ignored,
}

/// How a login goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Login {
    Status(u16),
    /// Refused for where the caller is, as GRVT's edge does it: a 403 with its error.
    Location,
    Never,
}

/// What goes wrong; nothing by default. Every request is counted from 1.
#[derive(Clone, Debug)]
pub struct Knobs {
    pub timer: Timer,
    /// GRVT ends the orders of a session for this reason as its connection drops.
    pub cancels_on_drop: Option<&'static str>,
    /// An order asked for by its id is not found, whichever it is.
    pub hides: bool,
    /// The list of open orders goes on showing the order placed so (from 1) once it ended.
    pub lingers: Option<usize>,
    /// A new login ends the connection opened under the one before.
    pub one_login: bool,
    /// The logins from this one on go so.
    pub logins: Option<(usize, Login)>,
    pub places: Vec<(usize, Place)>,
    /// The cancels from this one on go so.
    pub cancels: Option<(usize, Goes)>,
    pub refreshes: Option<(usize, Goes)>,
    /// How far the lists of open orders, positions and trades are behind.
    pub lag: Duration,
    /// The part of an IOC buy that trades; the rest is cancelled.
    pub part: Decimal,
    /// No IOC sell trades: each is cancelled.
    pub no_bids: bool,
    /// What the touch is multiplied by once an IOC buy traded.
    pub jump: Decimal,
    /// The stream says nothing of an order's end.
    pub silent_ends: bool,
    /// An order and a position that are not the run's, there from the start.
    pub theirs: (bool, bool),
    /// An order that is not the run's comes as this place does.
    pub stranger: Option<usize>,
    /// A position that is not the run's comes as this place does.
    pub elsewhere: Option<usize>,
    /// The touch is multiplied by this much once this place rests.
    pub moves: Option<(usize, Decimal)>,
    /// An order is found by its id only while it is open.
    pub finds_open_only: bool,
    /// The connection numbered so (from 0) ends as this place comes.
    pub loses: Option<(usize, usize)>,
    /// The touch's reads from this one on are refused with this status.
    pub touches: Option<(usize, u16)>,
    /// The stream tells an end by the timer this much later than any other.
    pub late_ends: Duration,
    /// Once this place came, the lists of open orders and positions are refused under this code.
    pub lists: Option<(usize, u64)>,
    /// The order read numbered so is refused under this code.
    pub read: Option<(usize, u64)>,
    /// The order history lacks the run's first order.
    pub forgets: bool,
    /// A post-only buy that crosses rests.
    pub crosses_rest: bool,
    /// The reading connection, the first of all, ends this long before the timer's time.
    pub loses_before_timer: Option<Duration>,
    /// The snapshots show what was so this long ago.
    pub stale: Duration,
    /// The reading connection is sent client ids as numbers, as a reader that holds 53 bits writes them.
    pub numbers: bool,
    /// The event of this place's order never reaches the reading connection.
    pub drops: Option<usize>,
    /// The reading connection that ends by [`Knobs::loses_before_timer`] is opened again only at the second
    /// try. The new one is told the last end as an event too, this long after its snapshot.
    pub repeats_end: Option<Duration>,
    /// The subscription numbered so, over all connections, is refused.
    pub refuses_follow: Option<usize>,
    /// A trade of an order that is not the run's is told as this place comes, and nothing of the order. Where
    /// client ids are [`Knobs::numbers`], its order has the client id of the run's second, and the reading socket alone is told.
    pub trades_beside: Option<usize>,
    /// The order read numbered so is answered with another order.
    pub answers_another: Option<usize>,
    /// Orders are shown as not taken yet for as long as they rest.
    pub pending: bool,
    /// The list of positions shows one on the market to every connection but the reading one.
    pub held_in_session: bool,
    /// Once this many places came, the list of positions is wrong on the market, for so many readings of the
    /// reading socket, the first to open.
    pub misstates: Option<(usize, usize)>,
    /// The reading socket's next list of positions is answered so late.
    pub slow_positions: Option<Duration>,
    /// Answers and frames have members no page names.
    pub added_members: bool,
}

impl Default for Knobs {
    fn default() -> Knobs {
        Knobs {
            timer: Timer::Late(Duration::from_millis(700)),
            cancels_on_drop: None,
            hides: false,
            lingers: None,
            one_login: false,
            logins: None,
            places: Vec::new(),
            cancels: None,
            refreshes: None,
            lag: Duration::ZERO,
            part: Decimal::ONE,
            no_bids: false,
            jump: Decimal::ONE,
            silent_ends: false,
            late_ends: Duration::ZERO,
            lists: None,
            theirs: (false, false),
            stranger: None,
            elsewhere: None,
            moves: None,
            finds_open_only: false,
            loses: None,
            touches: None,
            read: None,
            forgets: false,
            crosses_rest: false,
            loses_before_timer: None,
            stale: Duration::ZERO,
            numbers: false,
            drops: None,
            repeats_end: None,
            refuses_follow: None,
            trades_beside: None,
            answers_another: None,
            pending: false,
            held_in_session: false,
            misstates: None,
            slow_positions: None,
            added_members: false,
        }
    }
}

/// What GRVT holds at an instant.
#[derive(Clone, Default)]
struct Books {
    open: Vec<Value>,
    /// Newest first, as GRVT lists them.
    ended: Vec<Value>,
    fills: Vec<Value>,
    position: Decimal,
}

pub struct Model {
    pub knobs: Knobs,
    began: Instant,
    books: Books,
    /// What the lists showed, and since when.
    shown: Vec<(Instant, Books)>,
    /// Each connection's streams and the last number each sent.
    conns: Vec<[Option<u64>; 3]>,
    /// The connection that set the timer last.
    session: Option<usize>,
    pub logins: usize,
    pub places: Vec<Value>,
    pub cancels: Vec<Value>,
    pub refreshes: Vec<Value>,
    /// How many places had come when an order taken for lost rested.
    pub placed_before_it: Option<usize>,
    /// When a connection was shown the open orders, and how many; and when the reading socket, the first to
    /// open, was shown the positions.
    pub open_reads: Vec<(Instant, usize)>,
    pub position_reads: Vec<Instant>,
    order_reads: usize,
    touch_reads: usize,
    follows: usize,
    /// The next login is refused, and the connection after it told the last end again.
    slow: (bool, bool),
    /// When the timer was last set and what for; none once it ran out.
    timer: Option<(Instant, Duration)>,
    /// The orders placed since.
    later: Vec<String>,
    /// The frames due, by connection: none for every one that follows the stream.
    due: Vec<(Instant, usize, Value)>,
    /// The orders due to rest.
    haunting: Vec<(Instant, Value)>,
    /// The parts due to trade.
    trades: Vec<(Instant, String, Decimal)>,
    closing: Vec<usize>,
    traded: u64,
    touch: (Decimal, Decimal),
}

fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/grvt")
        .join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
    serde_json::from_str(&text).expect("JSON")
}

pub fn dec(text: &str) -> Decimal {
    text.parse().expect("a decimal")
}

fn size_of(order: &Value) -> Decimal {
    dec(order["legs"][0]["size"].as_str().expect("a size"))
}

fn traded_of(order: &Value) -> Decimal {
    dec(order["state"]["traded_size"][0].as_str().expect("a size"))
}

/// A refusal under `code`, with the status GRVT's page gives it.
fn refused(code: u64) -> Value {
    let row = REFUSALS.iter().find(|row| u64::from(row.code) == code);
    let status = row.map_or(code, |row| row.status.into());
    json!({"jsonrpc": "2.0", "error": {"code": code, "message": "made up", "status": status}})
}

fn result(value: Value) -> Value {
    json!({"jsonrpc": "2.0", "result": value})
}

impl Model {
    fn new(knobs: Knobs) -> Model {
        let (order, fill) = past();
        let mut books = Books {
            ended: vec![order],
            fills: vec![fill],
            ..Books::default()
        };
        if knobs.theirs.0 {
            books.open.push(stranger());
        }
        let mut model = Model {
            knobs,
            began: Instant::now(),
            shown: Vec::new(),
            conns: Vec::new(),
            session: None,
            logins: 0,
            places: Vec::new(),
            cancels: Vec::new(),
            refreshes: Vec::new(),
            placed_before_it: None,
            open_reads: Vec::new(),
            position_reads: Vec::new(),
            order_reads: 0,
            touch_reads: 0,
            follows: 0,
            slow: (false, false),
            timer: None,
            later: Vec::new(),
            due: Vec::new(),
            haunting: Vec::new(),
            trades: Vec::new(),
            closing: Vec::new(),
            traded: 0,
            touch: (dec("62000.0"), dec("62000.2")),
            books,
        };
        model.changed();
        model
    }

    /// GRVT's clock, which this machine's agrees with.
    fn wall(&self) -> i64 {
        START + self.began.elapsed().as_nanos() as i64
    }

    fn changed(&mut self) {
        self.shown.push((Instant::now(), self.books.clone()));
    }

    /// What the lists show now.
    fn listed(&self) -> &Books {
        self.ago(self.knobs.lag)
    }

    /// What there was `lag` ago.
    fn ago(&self, lag: Duration) -> &Books {
        let at = Instant::now();
        let old = |(since, _): &&(Instant, Books)| *since + lag <= at;
        let shown = self.shown.iter().rev().find(old);
        &shown.unwrap_or(&self.shown[0]).1
    }

    /// How many orders rest, and the position.
    pub fn resting(&self) -> usize {
        self.books.open.len()
    }

    /// Answers the next reading of an order with another one, which is over.
    pub fn answer_with_another(&mut self) {
        self.knobs.answers_another = Some(self.order_reads + 1);
    }

    /// Ends the connection numbered so, from 0.
    pub fn lose(&mut self, conn: usize) {
        self.closing.push(conn);
    }

    /// Cancels every order that rests, as another client of the account's does.
    pub fn cancel_by_hand(&mut self) {
        self.end("CLIENT_CANCEL", |_| true);
    }

    /// Trades the first order that rests, whole.
    pub fn fill_first(&mut self) {
        let vid = self.books.open[0]["order_id"].as_str().expect("an id");
        self.trades
            .push((Instant::now(), vid.to_owned(), Decimal::ONE));
    }

    /// An order on another market, not the run's, that a snapshot alone shows: open, or long over.
    pub fn holds_elsewhere(&mut self, open: bool) {
        let mut order = stranger();
        order["legs"][0]["instrument"] = "ETH_USDT_Perp".into();
        if open {
            self.knobs.stranger = Some(usize::MAX);
            self.books.open.push(order);
        } else {
            order["state"]["status"] = "CANCELLED".into();
            self.books.ended.push(order);
        }
        self.changed();
    }

    /// Tells of a trade on another market, not the run's.
    pub fn tell_trade_elsewhere(&mut self) {
        let mut row = past().1;
        row["trade_id"] = "209362-1".into();
        row["instrument"] = "ETH_USDT_Perp".into();
        self.tell(1, &row);
    }

    /// Tells of an order on another market, not the run's: open, or over.
    pub fn tell_elsewhere(&mut self, open: bool) {
        let mut order = stranger();
        order["legs"][0]["instrument"] = "ETH_USDT_Perp".into();
        order["state"]["status"] = if open { "OPEN" } else { "CANCELLED" }.into();
        self.tell(0, &order);
    }

    /// Tells of a position on the market that no fill made and no list shows.
    pub fn tell_position(&mut self, size: &str) {
        let mut row = self.position_row();
        row["size"] = size.into();
        self.tell(2, &row);
    }

    /// When what GRVT holds last changed.
    pub fn last_change(&self) -> Instant {
        self.shown.last().expect("the first").0
    }

    pub fn position(&self) -> Decimal {
        self.books.position
    }

    /// Whether an order may rest beside the run's one: another's, or one it was right to take for lost.
    pub fn strange(&self) -> bool {
        let haunts = |(_, goes): &(usize, Place)| matches!(goes, Place::Haunts(_));
        self.knobs.theirs.0 || self.knobs.stranger.is_some() || self.knobs.places.iter().any(haunts)
    }

    /// The most orders that rested at once.
    pub fn most_at_once(&self) -> usize {
        let most = self.shown.iter().map(|(_, books)| books.open.len()).max();
        most.unwrap_or(0)
    }

    /// Tells every connection that follows `stream`.
    fn tell(&mut self, stream: usize, row: &Value) {
        let at = Instant::now() + EVENT;
        let late = self.answers_late().unwrap_or_default();
        for (conn, seqs) in self.conns.iter_mut().enumerate() {
            let Some(seq) = &mut seqs[stream] else {
                continue;
            };
            *seq += 1;
            if conn == 0 && stream == 0 && self.knobs.drops == Some(self.places.len()) {
                self.knobs.drops = None;
                continue;
            }
            let frame = json!({
                "stream": STREAMS[stream], "selector": MARKET, "sequence_number": seq.to_string(),
                "feed": row, "prev_sequence_number": (*seq - 1).to_string(),
            });
            let at = if conn == 0 { at } else { at + late };
            self.due.push((at, conn, frame));
        }
    }

    /// How late the last place is answered, if it is.
    fn answers_late(&self) -> Option<Duration> {
        self.knobs.places.iter().find_map(|(at, goes)| match goes {
            Place::AnswersLate(after) if *at == self.places.len() => Some(*after),
            _ => None,
        })
    }

    /// The frames for `conn` that go with an answer: what is due by now, a snapshot among it.
    fn with_answer(&mut self, conn: usize) -> Vec<Value> {
        let now = Instant::now();
        let (due, later) = std::mem::take(&mut self.due)
            .into_iter()
            .partition(|(at, to, _)| *to == conn && *at <= now);
        self.due = later;
        let due: Vec<(Instant, usize, Value)> = due;
        let frames = due.into_iter();
        frames
            .map(|(_, _, frame)| self.dressed(conn, frame))
            .collect()
    }

    /// Tells `conn` what `stream` holds, as it begins: how many frames.
    fn snapshot(&mut self, conn: usize, stream: usize) -> usize {
        let books = self.ago(self.knobs.stale);
        let rows: Vec<Value> = match stream {
            0 => books.ended.iter().chain(&books.open).cloned().collect(),
            1 => books.fills.clone(),
            _ => vec![self.position_row()],
        };
        let at = Instant::now();
        for row in &rows {
            let frame = json!({
                "stream": STREAMS[stream], "selector": MARKET, "sequence_number": "0", "feed": row,
                "prev_sequence_number": "0",
            });
            self.due.push((at, conn, frame));
        }
        rows.len()
    }

    // -- orders

    /// The order `create` asks for, before anything came of it.
    fn order(&self, create: &Value) -> Value {
        let asked = &create["params"]["order"];
        let mut row = fixture("private/order")["feed"].clone();
        for member in [
            "legs",
            "time_in_force",
            "post_only",
            "reduce_only",
            "signature",
        ] {
            row[member] = asked[member].clone();
        }
        let now = self.wall().to_string();
        row["order_id"] = format!("0x0d0e{:028x}", self.places.len()).into();
        row["metadata"]["client_order_id"] = asked["metadata"]["client_order_id"].clone();
        row["metadata"]["create_time"] = now.clone().into();
        row["state"]["update_time"] = now.into();
        row["state"]["book_size"] = json!([asked["legs"][0]["size"]]);
        row
    }

    /// `order` over, for `reason`.
    fn over(&mut self, mut order: Value, status: &str, reason: &str) -> Value {
        order["state"]["status"] = status.into();
        order["state"]["reject_reason"] = reason.into();
        order["state"]["book_size"] = json!(["0.0"]);
        order["state"]["update_time"] = self.wall().to_string().into();
        self.books.ended.insert(0, order.clone());
        self.changed();
        if !self.knobs.silent_ends {
            self.tell(0, &order);
            if reason == TIMER_FIRED {
                let told = self.conns.iter().filter(|seqs| seqs[0].is_some()).count();
                let first = self.due.len() - told;
                for (at, ..) in &mut self.due[first..] {
                    *at += self.knobs.late_ends;
                }
            }
        }
        order
    }

    /// Every open order `which` picks ends for `reason`.
    fn end(&mut self, reason: &str, which: impl Fn(&Value) -> bool) {
        let open = std::mem::take(&mut self.books.open);
        let (ending, open) = open.into_iter().partition(which);
        self.books.open = open;
        for order in ending {
            self.over(order, "CANCELLED", reason);
        }
    }

    /// `size` of `order` trades: its trade and the position are told.
    fn trade(&mut self, order: &mut Value, size: Decimal, price: Decimal) {
        self.traded += 1;
        let buys = order["legs"][0]["is_buying_asset"] == true;
        let done = (traded_of(order) + size).normalize().to_string();
        order["state"]["traded_size"] = json!([done]);
        order["state"]["update_time"] = self.wall().to_string().into();
        self.books.position += if buys { size } else { -size };
        let mut row = fixture("private/fill")["feed"].clone();
        row["event_time"] = self.wall().to_string().into();
        row["trade_id"] = format!("20936{}-1", self.traded).into();
        row["order_id"] = order["order_id"].clone();
        row["client_order_id"] = order["metadata"]["client_order_id"].clone();
        row["is_buyer"] = buys.into();
        row["size"] = size.normalize().to_string().into();
        row["price"] = price.to_string().into();
        self.books.fills.insert(0, row.clone());
        self.changed();
        self.tell(1, &row);
        let position = self.position_row();
        self.tell(2, &position);
    }

    pub fn move_touch(&mut self, by: Decimal) {
        let bid = (self.touch.0 * by).round_dp(0);
        self.touch = (bid, bid + dec("0.2"));
    }

    fn position_row(&self) -> Value {
        let mut row = fixture("private/position")["feed"].clone();
        row["size"] = self.books.position.normalize().to_string().into();
        row
    }

    fn place(&mut self, frame: &Value) -> Option<Value> {
        self.places.push(frame.clone());
        let n = self.places.len();
        if self.knobs.stranger == Some(n) {
            self.books.open.push(stranger());
            self.changed();
            self.tell(0, &stranger());
        }
        if self.knobs.trades_beside == Some(n) {
            let mut row = past().1;
            row["trade_id"] = "209361-1".into();
            row["order_id"] = stranger()["order_id"].clone();
            row["client_order_id"] = if self.knobs.numbers {
                self.places[1]["params"]["order"]["metadata"]["client_order_id"].clone()
            } else {
                "12345".into()
            };
            // The session, sent client ids whole, would take it for the run's own.
            let session = self.conns.split_off(if self.knobs.numbers {
                1
            } else {
                self.conns.len()
            });
            self.tell(1, &row);
            self.conns.extend(session);
        }
        if self.knobs.elsewhere == Some(n) {
            self.knobs.theirs.1 = true;
        }
        if let Some((of, at)) = self.knobs.loses
            && at == n
        {
            self.closing.push(of);
        }
        let goes = self.knobs.places.iter().find(|(at, _)| *at == n);
        let goes = goes.map_or(Place::Normal, |(_, goes)| *goes);
        match goes {
            Place::Vanishes => return None,
            Place::Refused(code) => return Some(refused(code)),
            _ => {}
        }
        let mut order = self.order(frame);
        if let Place::Haunts(after) = goes {
            order["signature"]["expiration"] = i64::MAX.to_string().into();
            self.haunting.push((Instant::now() + after, order));
            return None;
        }
        if let Place::RefusedLate(code, after) = goes {
            self.over(order, "REJECTED", "FAIL_POST_ONLY");
            let mut answer = refused(code);
            answer["id"] = frame["id"].clone();
            let conn = self.session.expect("a session places");
            self.due.push((Instant::now() + after, conn, answer));
            return None;
        }
        let vid = order["order_id"].as_str().expect("an id").to_owned();
        self.later.push(vid.clone());
        let leg = order["legs"][0].clone();
        let buys = leg["is_buying_asset"] == true;
        let limit = dec(leg["limit_price"].as_str().expect("a price"));
        let (bid, ask) = self.touch;
        let crosses = if buys { limit >= ask } else { limit <= bid };
        if order["time_in_force"] == "IMMEDIATE_OR_CANCEL" {
            let price = if buys { ask } else { bid };
            let mut size = if buys {
                size_of(&order) * self.knobs.part
            } else {
                size_of(&order).min(self.books.position)
            };
            let trades = crosses && (buys || !self.knobs.no_bids);
            size = if trades { size } else { Decimal::ZERO };
            if !size.is_zero() {
                self.trade(&mut order, size, price);
            }
            let whole = size == size_of(&order);
            let (status, reason) = if whole {
                ("FILLED", "UNSPECIFIED")
            } else {
                ("CANCELLED", "IOC_CANCEL")
            };
            let order = self.over(order, status, reason);
            if buys && !size.is_zero() {
                self.move_touch(self.knobs.jump);
            }
            return Some(result(order));
        }
        if crosses && order["post_only"] == true && !self.knobs.crosses_rest {
            return Some(result(self.over(order, "REJECTED", "FAIL_POST_ONLY")));
        }
        self.books.open.push(order.clone());
        self.changed();
        if !matches!(goes, Place::RefusedLists(_)) {
            self.tell(0, &order);
        }
        if let Some((_, by)) = self.knobs.moves.filter(|(at, _)| *at == n) {
            self.move_touch(by);
        }
        if let Place::Trades(part, after) = goes {
            self.trades.push((Instant::now() + after, vid, part));
        }
        match goes {
            Place::RestsUnanswered => None,
            Place::RefusedRests(code) | Place::RefusedLists(code) => Some(refused(code)),
            _ => Some(result(order)),
        }
    }

    fn cancel(&mut self, frame: &Value) -> Option<Value> {
        self.cancels.push(frame.clone());
        match self.knobs.cancels.filter(|(n, _)| self.cancels.len() >= *n) {
            Some((_, Goes::Unanswered)) => return None,
            Some((_, Goes::Refused(code))) => return Some(refused(code)),
            Some((_, Goes::Ignored)) => return Some(fixture("exec/replies/cancel")),
            None => {}
        }
        // GRVT acknowledges a cancel whether or not it finds the order.
        let params = frame["params"].clone();
        self.end("CLIENT_CANCEL", |order| named(order, &params));
        Some(fixture("exec/replies/cancel"))
    }

    fn refresh(&mut self, conn: usize, frame: &Value) -> Option<Value> {
        self.refreshes.push(frame.clone());
        self.session = Some(conn);
        let goes = self.knobs.refreshes;
        match goes.filter(|(n, _)| self.refreshes.len() >= *n) {
            Some((_, Goes::Unanswered)) => return None,
            Some((_, Goes::Refused(code))) => return Some(refused(code)),
            _ => {}
        }
        let ms = frame["params"]["countdown_time"].as_str();
        let ms = ms.and_then(|ms| ms.parse().ok()).expect("a countdown");
        self.timer = Some((Instant::now(), Duration::from_millis(ms)));
        self.later.clear();
        Some(fixture("exec/replies/dead_man"))
    }

    // -- frames

    /// GRVT's answer to `frame` on `conn`; none when it gives none.
    fn answer(&mut self, conn: usize, frame: &Value) -> Result<Option<Value>, String> {
        let params = &frame["params"];
        let answer = match frame["method"].as_str().unwrap_or_default() {
            "subscribe" => {
                let stream = STREAMS.iter().position(|s| params["stream"] == *s);
                let stream = stream.ok_or("no such stream")?;
                self.follows += 1;
                if self.knobs.refuses_follow == Some(self.follows) {
                    let mut answer = refused(1002);
                    answer["id"] = frame["id"].clone();
                    return Ok(Some(answer));
                }
                self.conns[conn][stream] = Some(0);
                if stream == 0 && std::mem::take(&mut self.slow.1) {
                    self.conns[conn][stream] = Some(1);
                    let again = json!({
                        "stream": STREAMS[0], "selector": MARKET, "sequence_number": "1",
                        "feed": self.books.ended[0], "prev_sequence_number": "0",
                    });
                    let after = self.knobs.repeats_end.expect("the knob");
                    self.due.push((Instant::now() + after, conn, again));
                }
                let mut answer = fixture("private/subscribed");
                answer["result"]["stream"] = params["stream"].clone();
                answer["result"]["num_snapshots"] = json!([self.snapshot(conn, stream)]);
                answer["result"]["first_sequence_number"] = json!(["1"]);
                Some(answer)
            }
            "v1/positions" if conn == 0 && self.knobs.slow_positions.is_some() => {
                let after = self.knobs.slow_positions.take().expect("the knob");
                if let Some(mut answer) = self.answer(conn, frame)? {
                    answer["id"] = frame["id"].clone();
                    self.due.push((Instant::now() + after, conn, answer));
                }
                return Ok(None);
            }
            "v1/create_order" => {
                let answer = self.place(frame);
                match (self.answers_late(), answer) {
                    (Some(after), Some(mut answer)) => {
                        answer["id"] = frame["id"].clone();
                        self.due.push((Instant::now() + after, conn, answer));
                        None
                    }
                    (_, answer) => answer,
                }
            }
            "v1/cancel_order" => self.cancel(frame),
            "v1/cancel_on_disconnect" => self.refresh(conn, frame),
            "v1/open_orders" | "v1/positions"
                if self
                    .knobs
                    .lists
                    .is_some_and(|(n, _)| self.places.len() >= n) =>
            {
                self.knobs.lists.map(|(_, code)| refused(code))
            }
            "v1/open_orders" => {
                let mut rows = self.listed().open.clone();
                if self.knobs.pending {
                    for row in &mut rows {
                        row["state"]["status"] = "PENDING".into();
                    }
                }
                if let Some(n) = self.knobs.lingers.filter(|n| self.places.len() >= *n) {
                    let id = &self.places[n - 1]["params"]["order"]["metadata"]["client_order_id"];
                    let ended = self.books.ended.iter();
                    let mut ended = ended.filter(|o| o["metadata"]["client_order_id"] == *id);
                    rows.extend(ended.next().cloned().map(|mut order| {
                        order["state"]["status"] = "OPEN".into();
                        order["state"]["reject_reason"] = "UNSPECIFIED".into();
                        order
                    }));
                }
                self.open_reads.push((Instant::now(), rows.len()));
                Some(result(rows.into()))
            }
            "v1/positions" => {
                let mut rows = Vec::new();
                let mut position = self.listed().position;
                if conn == 0 {
                    self.position_reads.push(Instant::now());
                    let places = self.places.len();
                    let misstates = self.knobs.misstates.as_mut();
                    if let Some((_, left)) = misstates.filter(|(n, left)| places >= *n && *left > 0)
                    {
                        *left -= 1;
                        position += dec("0.5");
                    }
                }
                if !position.is_zero() {
                    let mut row = self.position_row();
                    row["size"] = position.normalize().to_string().into();
                    rows.push(row);
                }
                if self.knobs.held_in_session && conn != 0 {
                    let mut row = self.position_row();
                    row["size"] = "0.5".into();
                    rows.push(row);
                }
                if self.knobs.theirs.1 {
                    let mut row = self.position_row();
                    row["instrument"] = "ETH_USDT_Perp".into();
                    row["size"] = "1.5".into();
                    rows.push(row);
                }
                Some(result(rows.into()))
            }
            "v1/order_history" => {
                let mut rows = self.books.ended.clone();
                if self.knobs.forgets {
                    let first = format!("0x0d0e{:028x}", 1);
                    rows.retain(|row| row["order_id"] != *first);
                }
                Some(page(&rows, params, |row| &row["state"]["update_time"]))
            }
            "v1/fill_history" => Some(page(&self.listed().fills, params, |row| &row["event_time"])),
            "v1/order" => {
                self.order_reads += 1;
                let books = &self.books;
                let ended = match self.knobs.finds_open_only {
                    true => &[],
                    false => &books.ended[..],
                };
                let found = books.open.iter().chain(ended);
                let found = found.into_iter().find(|order| named(order, params));
                match self.knobs.read.filter(|(n, _)| *n == self.order_reads) {
                    Some((_, code)) => Some(refused(code)),
                    None if self.knobs.hides => Some(refused(1004)),
                    None if self.knobs.answers_another == Some(self.order_reads) => {
                        Some(result(past().0))
                    }
                    None => Some(found.map_or(refused(1004), |order| result(order.clone()))),
                }
            }
            "v1/account_summary" => {
                let mut answer = fixture("private/account_summary");
                answer["result"]["event_time"] = self.wall().to_string().into();
                Some(answer)
            }
            other => return Err(format!("GRVT is asked nothing by {other:?}")),
        };
        Ok(answer.map(|mut answer| {
            answer["id"] = frame["id"].clone();
            answer["method"] = frame["method"].clone();
            self.dressed(conn, answer)
        }))
    }

    /// `frame` as `conn` is sent it.
    fn dressed(&self, conn: usize, mut frame: Value) -> Value {
        if self.knobs.numbers && conn == 0 {
            as_numbers(&mut frame);
        }
        if self.knobs.added_members {
            frame["addedLater"] = json!([]);
            frame["0x5a5a5a5a"] = "5a5a5a5a".into();
        }
        frame
    }

    /// What the time brings.
    fn tick(&mut self, open: &[bool]) {
        let now = Instant::now();
        let wall = self.wall();
        let expired = |order: &Value| {
            let at = order["signature"]["expiration"].as_str();
            at.and_then(|at| at.parse::<i64>().ok())
                .is_some_and(|at| at <= wall)
        };
        if self.books.open.iter().any(expired) {
            self.end("EXPIRED", expired);
        }
        let dropped = self.session.is_some_and(|conn| !open[conn]);
        if let Some(reason) = self.knobs.cancels_on_drop.filter(|_| dropped) {
            self.session = None;
            self.end(reason, |_| true);
        }
        let (due, later) = std::mem::take(&mut self.haunting)
            .into_iter()
            .partition(|(at, _)| *at <= now);
        self.haunting = later;
        let due: Vec<(Instant, Value)> = due;
        for (_, order) in due {
            self.placed_before_it = Some(self.places.len());
            self.books.open.push(order.clone());
            self.changed();
            self.tell(0, &order);
        }
        if let Some((set, length)) = self.timer {
            let lost = |before: &mut Duration| set + length - *before <= now;
            if self.knobs.loses_before_timer.take_if(lost).is_some() {
                self.closing.push(0);
                let again = self.knobs.repeats_end.is_some();
                self.slow = (again, again);
            }
            let fires = match self.knobs.timer {
                Timer::Late(by) => Some(set + length + by),
                Timer::Early(by) => Some(set + length - by),
                Timer::LeavesLater => Some(set + length),
                Timer::Never => None,
            };
            if fires.is_some_and(|at| at <= now) {
                self.timer = None;
                let spared = match self.knobs.timer {
                    Timer::LeavesLater => std::mem::take(&mut self.later),
                    _ => Vec::new(),
                };
                let spares = |order: &Value| spared.iter().any(|vid| order["order_id"] == **vid);
                self.end(TIMER_FIRED, |order| !spares(order));
            }
        }
        let (due, later) = std::mem::take(&mut self.trades)
            .into_iter()
            .partition(|(at, ..)| *at <= now);
        self.trades = later;
        let due: Vec<(Instant, String, Decimal)> = due;
        for (_, vid, part) in due {
            let at = self.books.open.iter().position(|o| o["order_id"] == *vid);
            let Some(at) = at else { continue };
            let mut order = self.books.open.remove(at);
            let price = dec(order["legs"][0]["limit_price"].as_str().expect("a price"));
            let size = size_of(&order) * part;
            self.trade(&mut order, size, price);
            if part == Decimal::ONE {
                self.over(order, "FILLED", "UNSPECIFIED");
            } else {
                self.books.open.insert(at, order.clone());
                self.changed();
                self.tell(0, &order);
            }
        }
    }
}

/// Whether `params` names `order`, by either id.
fn named(order: &Value, params: &Value) -> bool {
    let (vid, cid) = (&params["order_id"], &params["client_order_id"]);
    (!vid.is_null() && order["order_id"] == *vid)
        || (!cid.is_null() && order["metadata"]["client_order_id"] == *cid)
}

/// Every client id in `value` as a number, rounded as a double holds it.
fn as_numbers(value: &mut Value) {
    match value {
        Value::Object(all) => {
            for (name, value) in all {
                let id = value.as_str().and_then(|id| id.parse::<u64>().ok());
                match id.filter(|_| name == "client_order_id") {
                    Some(id) => *value = (id as f64 as u64).into(),
                    None => as_numbers(value),
                }
            }
        }
        Value::Array(all) => all.iter_mut().for_each(as_numbers),
        _ => {}
    }
}

/// An order that was filled 1 s before the run began, and its trade: the histories the run reads hold both.
fn past() -> (Value, Value) {
    let at = (START - 1_000_000_000).to_string();
    let vid = "0x0d0eeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let mut order = fixture("private/order")["feed"].clone();
    order["order_id"] = vid.into();
    order["metadata"]["client_order_id"] = "54321".into();
    order["state"]["status"] = "FILLED".into();
    order["state"]["traded_size"] = json!([order["legs"][0]["size"]]);
    order["state"]["update_time"] = at.clone().into();
    let mut fill = fixture("private/fill")["feed"].clone();
    fill["trade_id"] = "209360-1".into();
    fill["order_id"] = vid.into();
    fill["client_order_id"] = "54321".into();
    fill["event_time"] = at.into();
    (order, fill)
}

/// An order no program of ours sent.
fn stranger() -> Value {
    let mut order = fixture("private/order")["feed"].clone();
    order["order_id"] = "0x0d0effffffffffffffffffffffffffff".into();
    order["metadata"]["client_order_id"] = "12345".into();
    order
}

fn page(rows: &[Value], params: &Value, time: impl Fn(&Value) -> &Value) -> Value {
    let number = |value: &Value| value.as_str().and_then(|v| v.parse::<i64>().ok());
    let from = number(&params["start_time"]).expect("a start");
    let since = |row: &&Value| number(time(row)).expect("a time") >= from;
    let rows: Vec<&Value> = rows.iter().filter(since).collect();
    json!({"jsonrpc": "2.0", "result": rows, "next": ""})
}

/// The stub with the model behind it.
pub struct Venue {
    pub stub: StubServer,
    model: Arc<Mutex<Model>>,
    began: Instant,
    pump: tokio::task::JoinHandle<()>,
}

impl Drop for Venue {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

impl Venue {
    pub async fn start(knobs: Knobs) -> Venue {
        let model = Arc::new(Mutex::new(Model::new(knobs)));
        let (script, pusher) = WsScript::serving({
            let model = Arc::clone(&model);
            move |conn| {
                {
                    let mut model = model.lock().expect("the model");
                    while model.conns.len() <= conn {
                        model.conns.push([None; 3]);
                    }
                    if model.knobs.one_login && conn > 0 {
                        model.closing.push(conn - 1);
                    }
                }
                let model = Arc::clone(&model);
                Responder::new(move |frame| {
                    let Frame::Text(text) = frame else {
                        return Err("a binary frame".into());
                    };
                    let frame = serde_json::from_str(text).map_err(|e| e.to_string())?;
                    let mut model = model.lock().expect("the model");
                    let answer = model.answer(conn, &frame)?;
                    let mut frames: Vec<Value> = answer.into_iter().collect();
                    frames.extend(model.with_answer(conn));
                    Ok(frames.iter().map(|f| Frame::text(f.to_string())).collect())
                })
            }
        });
        let stub = StubServer::start(script, router(&model))
            .await
            .expect("a stub");
        let began = model.lock().expect("the model").began;
        let pump = tokio::spawn(pump(Arc::clone(&model), pusher, stub.connections_view()));
        Venue {
            stub,
            model,
            began,
            pump,
        }
    }

    pub fn state(&self) -> MutexGuard<'_, Model> {
        self.model.lock().expect("the model")
    }

    /// The wall clock the run reads: GRVT's.
    pub fn wall(&self) -> Arc<dyn Fn() -> WallNs + Send + Sync> {
        let began = self.began;
        Arc::new(move || WallNs(START + began.elapsed().as_nanos() as i64))
    }
}

fn reply(status: u16, body: impl Into<String>) -> HttpReply {
    HttpReply {
        status,
        body: body.into().into_bytes(),
    }
}

fn router(model: &Arc<Mutex<Model>>) -> HttpRouter {
    let market = fixture("rest/all_instruments").to_string();
    let (logins, touch) = (Arc::clone(model), Arc::clone(model));
    HttpRouter::new()
        .route(
            Method::POST,
            PathPattern::exact("/full/v1/all_instruments"),
            reply(200, market),
        )
        .route_fn(
            Method::POST,
            PathPattern::exact("/full/v1/mini"),
            move |_| {
                let mut model = touch.lock().expect("the model");
                model.touch_reads += 1;
                if let Some((_, status)) =
                    model.knobs.touches.filter(|(n, _)| model.touch_reads >= *n)
                {
                    return reply(status, "{}");
                }
                let (bid, ask) = model.touch;
                let mini = json!({"result": {
                    "instrument": MARKET,
                    "best_bid_price": bid.to_string(), "best_bid_size": "1.0",
                    "best_ask_price": ask.to_string(), "best_ask_size": "1.0",
                }});
                reply(200, mini.to_string())
            },
        )
        .login(
            Method::POST,
            PathPattern::exact("/auth/api_key/login"),
            move |_| {
                let mut model = logins.lock().expect("the model");
                model.logins += 1;
                if std::mem::take(&mut model.slow.0) {
                    return StubLogin::Refuses {
                        reply: reply(500, "{}"),
                        headers: Vec::new(),
                    };
                }
                match model.knobs.logins.filter(|(n, _)| model.logins >= *n) {
                    Some((_, Login::Never)) => StubLogin::Never,
                    Some((_, Login::Location)) => StubLogin::Refuses {
                        reply: reply(
                            403,
                            r#"{"error":"Access from this location is not allowed."}"#,
                        ),
                        headers: Vec::new(),
                    },
                    Some((_, Login::Status(status))) => StubLogin::Refuses {
                        reply: reply(status, "{}"),
                        headers: Vec::new(),
                    },
                    None => StubLogin::AnswersBody {
                        body: br#"{"status":"success"}"#.to_vec(),
                        headers: vec![
                            ("Set-Cookie".into(), format!("{COOKIE}; Path=/")),
                            ("X-Grvt-Account-Id".into(), ACCOUNT_ID.into()),
                        ],
                    },
                }
            },
        )
}

/// Moves the model on every 50 ms and sends what is due. Each turn gives the kernel a moment of real time,
/// so that the paused clock, which jumps from one turn to the next, never outruns the loopback.
async fn pump(model: Arc<Mutex<Model>>, pusher: Pusher, conns: fbc_conformance::ConnectionsView) {
    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        std::thread::sleep(Duration::from_micros(150));
        let (due, closing) = {
            let open: Vec<bool> = conns.connections().iter().map(|c| c.open).collect();
            let mut model = model.lock().expect("the model");
            model.tick(&open);
            let now = Instant::now();
            let (due, later) = std::mem::take(&mut model.due)
                .into_iter()
                .partition(|(at, ..)| *at <= now);
            model.due = later;
            let mut due: Vec<(Instant, usize, Value)> = due;
            for (_, conn, frame) in &mut due {
                *frame = model.dressed(*conn, frame.take());
            }
            (due, std::mem::take(&mut model.closing))
        };
        for (_, conn, frame) in due {
            // One that ended hears nothing.
            let _ = pusher.push(conn, Frame::text(frame.to_string())).await;
        }
        for conn in closing {
            let _ = pusher.close(conn).await;
        }
    }
}
