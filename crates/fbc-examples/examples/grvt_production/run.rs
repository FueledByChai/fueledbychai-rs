//! grvt_production's run: the steps of decision 0200 item 7 in order, then Stop, whatever came before it,
//! then the files.
//!
//! **Two connections.** The order-entry session is fbc-runtime's `ExecSession` on the adapter's codec under
//! `production_probe`, its events routed into an fbc-oms registry by fbc-live's [`Link`]. Dropping its run
//! drops its socket with no close frame and stops its timer's refreshes, as when a process dies. The
//! [`Reader`] is the run's own socket, which only reads. What GRVT did is judged by the reader, since it
//! stays up while the session is gone: [`Run::absorb`] folds what it hears into [`Order`]s, the run's own
//! record of every order it sent.
//!
//! **Orders.** Every order goes through an fbc-oms authorization under both caps, under the adapter's fence,
//! with a client id minted under the namespace lease and kept on disk before the first session opens. One
//! never answered is never sent again (decision 0005).
//!
//! **Doubt.** GRVT's lists may lag, so an order missing from one is never taken for an ended one. An order
//! is over when its own row says so, on the stream, read by its id or in the history, or when decision
//! 0198's reading found that GRVT never had it. Every wait that ends without that leaves it open here, and
//! Stop names it. An end that is not its own row's (its place was refused, GRVT never had it, the session
//! alone heard) is undone once GRVT shows it open ([`Run::note_row`]).
//!
//! **The files.** `report.md` and `evidence.json` hold no size, cap, price or id. An error of ours may hold
//! any of them, so it goes there by its name alone ([`Run::says`]) and whole to the terminal.
//!
//! **What ends the steps** is in one place, [`Run::trouble`], looked at in every wait.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_core::{
    AccountLease, CancelReason, Channel, CidMint, ClientOrderId, ConnState, InstrumentSpec,
    LoginRefusal, Lots, MarketLease, Namespace, NamespaceLease, NewOrder, NonceBlock, NonceRefused,
    NonceSource, NotSentReason, OrderCaps, OrderKind, RawFrame, Reject, RejectKind, RpcId, Side,
    SignedLots, SpecTable, SubmitOutcome, Ticks, Tif, TrafficClass, VenueCaps, VenueConfig,
    VenueFactory, WallNs, encode_cid,
};
use fbc_journal::{
    JournalSink, JournalWriter, NonceSourceId, Record, RecordRef, Recorded, RedactionKey,
    SinkConfig, WriteRes, journal_queue,
};
use fbc_oms::{
    CancelChoice, CodProbeRun, FillLedger, LadderConfig, LadderConfigError, LeaseKeys, Leases,
    LedgerConfig, MarketCapsConfig, OrdState, OrderRecord, PermittedCommand, PreTradeCaps,
    Registry, TerminalKind,
};
use fbc_runtime::{
    Connector, DeadManAuthority, DeadManSettings, DrainBound, ExecControl, ExecOrders, ExecSession,
    ExecSessionConfig, HttpKeep, InFlight, IngestClock, Journal, Liveness, RandomNonces,
    RateLimiter, ReconnectPacing, ReservedBound, ResyncDeadline, RpcIds, SafetyReserve, WallClock,
    WriteStall,
};
use fbc_venue_grvt::auth::EDGE_URL;
use fbc_venue_grvt::exec::{Ended, KEY_ORDER_EXPIRY, KEY_RPC_TIMEOUT, REASONS};
use fbc_venue_grvt::{Grvt, KEY_EXEC_MODE, KEY_TRADE_WS_URL, MODE_PRODUCTION_PROBE};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::args::Options;
use crate::auth_grvt::{self, Ask, Door, Refused};
use crate::grvt;
use crate::link::{Link, LinkHandler, Note, shown};
use crate::reads::{
    Barred, FillRow, Heard, LIST_PACE, Miss, ORDER_PACE, OrderRow, Reader, Same, Told, Touch, touch,
};
use crate::report::{Came, Report};
use crate::sizes::{self, Room};
use crate::testnet::{ACCT, HighWater, INST, Lines, Out, cap_lots, latest_resync};

/// The venue's label in the lease files, and the account's: never an id of the account's.
const VENUE: &str = "GRVT";
const ACCOUNT: &str = "production";
/// The journal's shard number.
const SHARD: u16 = 0;
/// How long an order request waits for its answer.
const RPC: Duration = Duration::from_secs(5);
/// How long a login, a session's opening, an order's event or a loss may take (0200 item 9).
const PATIENCE: Duration = Duration::from_secs(30);
/// How often an order waited for is read by its id, beside the stream.
const LOOK: Duration = Duration::from_secs(5);
/// The wait between two tries to open the reading socket again.
const REOPEN: Duration = Duration::from_secs(4);
/// How long after a session opened the reading socket is looked at, and how long an event is waited for once a
/// reading showed what it tells.
const SETTLE: Duration = Duration::from_secs(2);
/// How long the reading socket is watched for GRVT cancelling at once as the session's drops.
const AT_ONCE: Duration = Duration::from_secs(10);
/// How long after the timer's time an order still open means that it was not seen to fire.
const OVERDUE: Duration = Duration::from_secs(30);
/// How long after an order's expiry decision 0198 may take to end one GRVT shows no trace of.
const NEVER_HAD: Duration = Duration::from_secs(90);
/// How long a position just bought is held for the lists to show it.
const HOLD: Duration = Duration::from_secs(5);
/// How many reduce-only IOCs the whole run may send (0200 item 10).
const CLOSES: u32 = 3;
/// How many client ids are minted before the first session: the eight buys and the closes.
const IDS: u32 = 8 + CLOSES;
/// How far before the first order the histories are read from.
const BEFORE_FIRST: Duration = Duration::from_secs(10);
/// GRVT's reason for an order its timer cancelled.
const TIMER_FIRED: &str = "CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED";
/// GRVT's reason for an order a cancel of ours ended.
const OUR_CANCEL: &str = "CLIENT_CANCEL";
/// GRVT's codes for a create it refused that do not say why: "Data Not Found" and "Pre-order check failed".
const NO_CAUSE: [&str; 2] = ["1004", "2082"];
/// The method of the timer's refresh.
const REFRESH: &str = "\"v1/cancel_on_disconnect\"";

const OPEN_ORDERS: &str = "open orders";
const POSITIONS: &str = "positions";
const FILLS: &str = "fills";

/// What the environment holds, by name.
pub type Lookup<'a> = &'a dyn Fn(&str) -> Option<String>;
/// The wall clock: the system's when run, one the test moves under test.
pub type Wall = Arc<dyn Fn() -> WallNs + Send + Sync>;

struct WallOf(Wall);

impl WallClock for WallOf {
    fn now(&self) -> WallNs {
        (self.0)()
    }
}

/// One source of nonces for every session of the run, so that none is used twice across them.
#[derive(Clone)]
struct Nonces(Arc<Mutex<RandomNonces>>);

impl NonceSource for Nonces {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        self.0.lock().expect("one thread").reserve(len)
    }

    fn try_reserve(&mut self, len: u16) -> Result<NonceBlock, NonceRefused> {
        self.0.lock().expect("one thread").try_reserve(len)
    }
}

/// How the run ended.
#[derive(Debug)]
pub struct Outcome {
    /// Whether every step ran and ended well.
    pub ok: bool,
    /// Where the report is (the tests read it; the program prints it).
    #[allow(dead_code)]
    pub report: PathBuf,
}

/// Why the steps end before their last.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Halt(String);

impl From<String> for Halt {
    fn from(why: String) -> Halt {
        Halt(why)
    }
}

impl From<&str> for Halt {
    fn from(why: &str) -> Halt {
        Halt(why.to_owned())
    }
}

type Did<T = ()> = Result<T, Halt>;

/// The names an error's `Debug` text begins with, such as `Capped, RestingCap`, and nothing that it holds: a
/// cap, a size, a client id, a path.
fn names(debug: &str) -> String {
    let mut names = Vec::new();
    let mut rest = debug;
    loop {
        let end = rest.find(|c: char| !c.is_ascii_alphabetic());
        let (name, after) = rest.split_at(end.unwrap_or(rest.len()));
        if !name.starts_with(|c: char| c.is_ascii_uppercase()) {
            break;
        }
        names.push(name);
        let Some(within) = after.strip_prefix('(') else {
            break;
        };
        rest = within;
    }
    names.join(", ")
}

/// `what` went wrong, with the names of `debug` alone.
fn in_words(what: &str, debug: &str) -> String {
    match names(debug) {
        names if names.is_empty() => what.to_owned(),
        names => format!("{what} ({names})"),
    }
}

/// What GRVT's reason for an order's end, or for its refusal, says of who ended it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// A cancel of ours.
    Cancel,
    /// Another cancel of the client's side, its connection's or its timer's included.
    Client,
    /// Something else.
    Other,
    /// It does not say.
    Untold,
}

/// Reads `reason` by the adapter's table of GRVT's.
fn cause(reason: &str) -> Cause {
    let row = REASONS.iter().find(|row| row.name == reason);
    match (reason, row.map(|row| row.means)) {
        (OUR_CANCEL, _) => Cause::Cancel,
        ("FILLED", _) => Cause::Other,
        ("UNSPECIFIED", _) | (_, None) => Cause::Untold,
        (
            _,
            Some(Ended::As {
                canceled: CancelReason::Requested | CancelReason::Disconnect,
                ..
            }),
        ) => Cause::Client,
        _ => Cause::Other,
    }
}

/// What a refusal of a place says of its cause.
fn refused_by(reject: &Reject) -> Cause {
    let Some(code) = reject.venue_code.as_deref() else {
        return match reject.kind {
            RejectKind::Other => Cause::Untold,
            _ => Cause::Other,
        };
    };
    match code.bytes().all(|b| b.is_ascii_digit()) {
        // No code of GRVT's says that a cancel kept the order out.
        true if NO_CAUSE.contains(&code) => Cause::Untold,
        true => Cause::Other,
        false => cause(code),
    }
}

/// Step 3's result, from the answer to the place, how the order ended and whether it was seen to rest: what
/// the facts say, or why the steps end there (0200 item 9).
fn raced(placed: &SubmitOutcome, end: &End, rested: bool) -> Result<String, String> {
    match placed {
        SubmitOutcome::NotSent(why) => {
            return Err(format!("the place was not sent ({why:?}): nothing raced"));
        }
        SubmitOutcome::Rejected(r) => {
            let how = format!("{:?}{}", r.kind, code(r));
            return match refused_by(r) {
                Cause::Cancel => Ok(format!(
                    "the cancel won: the place was refused for it, {how}"
                )),
                Cause::Untold => Ok(format!(
                    "the place was refused, {how}, which does not say whether its cancel was the cause"
                )),
                _ => Err(format!(
                    "the place was refused, and not for its cancel: {how}"
                )),
            };
        }
        _ => {}
    }
    let said = match (end.by, end.reason.as_str(), cause(&end.reason)) {
        (By::Never, ..) => {
            "GRVT shows no trace of the order: its cancel kept it out, or the place was lost on its way, \
             which cannot be told apart"
        }
        (By::Refused, ..) => {
            "the place was refused after its answer was due, which does not say whether its cancel was the \
             cause"
        }
        (By::Session, ..) => {
            "the order ended, as the session alone heard, which does not say which of the two won"
        }
        (_, "EXPIRED", _) => {
            "the place won, and its cancel did nothing: the order rested to its expiry"
        }
        (_, _, Cause::Cancel) if rested => {
            "the place won, and its cancel ended the order after it rested"
        }
        (_, _, Cause::Cancel) => "the cancel won: it ended the order, which was not seen to rest",
        (_, _, Cause::Untold) => {
            "the order ended for a reason that does not say whether its cancel was the cause"
        }
        (_, reason, _) => {
            return Err(format!(
                "the order ended neither by its cancel nor by its expiry: {reason}"
            ));
        }
    };
    Ok(said.to_owned())
}

/// What the session's own frames say: when the timer was set, and what GRVT refused.
#[derive(Default)]
struct Wire {
    /// The refresh written and not answered yet.
    waiting: Option<RpcId>,
    /// When the last refresh was written, here and on the wall.
    set: Option<(Instant, WallNs)>,
    /// How many were accepted.
    count: u32,
    /// Why one was not.
    refused: Option<String>,
    barred: Barred,
}

/// The run's journal sink, which reads the session's frames as they pass and hands every record on.
struct Tap<S> {
    inner: S,
    wire: Rc<RefCell<Wire>>,
    wake: Rc<Notify>,
}

impl<S> Tap<S> {
    fn note(&self, now: WallNs, record: &RecordRef<'_>) {
        let mut wire = self.wire.borrow_mut();
        match record {
            RecordRef::Owned(Record::Outbound {
                rpc: Some(rpc),
                frame,
                ..
            }) => {
                let text = std::str::from_utf8(frame.bytes()).unwrap_or_default();
                if text.contains(REFRESH) {
                    wire.waiting = Some(*rpc);
                }
                return;
            }
            RecordRef::Owned(Record::WriteResult {
                rpc: Some(rpc),
                result,
                ..
            }) if wire.waiting == Some(*rpc) => match result {
                // Told after the write, so a timer judged by it is never taken for later than it was.
                WriteRes::Written => wire.set = Some((Instant::now(), now)),
                WriteRes::NotSent(_) => wire.waiting = None,
            },
            RecordRef::Owned(Record::RpcTimeout { rpc, .. }) if wire.waiting == Some(*rpc) => {
                wire.waiting = None;
                wire.refused = Some("a refresh of the timer was not answered".to_owned());
            }
            RecordRef::Inbound {
                frame: RawFrame::Text(text),
                ..
            } => wire.take(text),
            _ => return,
        }
        drop(wire);
        self.wake.notify_waiters();
    }
}

impl Wire {
    fn take(&mut self, text: &str) {
        let Ok(frame) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let error = &frame["error"];
        self.barred = self.barred.or(Barred::of(error));
        let Some(rpc) = self.waiting.filter(|rpc| frame["id"] == rpc.0) else {
            return;
        };
        self.waiting = None;
        if error.is_null() {
            self.count += 1;
        } else {
            let code = error["code"].as_u64().unwrap_or(0);
            self.refused = Some(format!(
                "a refresh of the timer was refused (rpc {}, code {code})",
                rpc.0
            ));
        }
    }
}

impl<S: JournalSink> JournalSink for Tap<S> {
    fn record(&mut self, class: TrafficClass, now: WallNs, record: &Record) -> Recorded {
        self.note(now, &RecordRef::Owned(record));
        self.inner.record(class, now, record)
    }

    fn record_ref(&mut self, class: TrafficClass, now: WallNs, record: RecordRef<'_>) -> Recorded {
        self.note(now, &record);
        self.inner.record_ref(class, now, record)
    }

    fn omit(&mut self, class: TrafficClass, now: WallNs) -> Recorded {
        self.inner.omit(class, now)
    }

    fn open_gap(&self) -> Option<u64> {
        self.inner.open_gap()
    }
}

/// An open order-entry session.
struct Live {
    orders: ExecOrders,
    control: ExecControl,
    task: tokio::task::JoinHandle<()>,
    /// Why its run ended, once it did.
    ended: Rc<RefCell<Option<String>>>,
    /// How many of the link's notes were looked at, and since when its connection is down.
    noted: usize,
    down: Option<Instant>,
    /// Whether Stop opened it, so that it only cancels.
    stops: bool,
}

/// How a row of an order came here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    /// On the stream, as it happened.
    Event,
    /// On the stream as it began: from some time before.
    Snapshot,
    /// Read by its id.
    ById,
    /// In the list of open orders, which may lag.
    List,
    /// In the order history.
    History,
}

/// Whose a row is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Whose {
    /// The run's order at this place.
    Ours(usize),
    /// One of the run's, perhaps: its client id may have been rounded, and GRVT's id for ours is not known.
    Unsure,
    Other,
}

/// Which of the orders `ours`, each by GRVT's id where it is known and by ours, a row is of. GRVT's id comes
/// first: ours is not believed against it.
fn order_of<'a>(
    ours: impl Iterator<Item = (Option<&'a str>, &'a str)>,
    vid: Option<&str>,
    is_of: impl Fn(&str) -> Same,
) -> Whose {
    let mut found = Whose::Other;
    for (i, (known, wire)) in ours.enumerate() {
        if known.is_some() && known == vid {
            return Whose::Ours(i);
        }
        if known.is_some() && vid.is_some() {
            continue;
        }
        match is_of(wire) {
            Same::Yes => found = Whose::Ours(i),
            Same::Perhaps if found == Whose::Other => found = Whose::Unsure,
            _ => {}
        }
    }
    found
}

/// An order GRVT showed open, or a trade it told of, that may be the run's: its client id may have been
/// rounded, and no order of the run is known by GRVT's id for it.
#[derive(Default)]
struct Maybe {
    inst: String,
    /// The run's orders whose client ids it may carry, by their place in the run's record.
    may_be: BTreeSet<usize>,
    /// Whether it was then told of as over with nothing traded, before it ended the steps: it leaves nothing.
    gone: bool,
    /// What GRVT told of it, for the run's order that it may turn out to be.
    told: Vec<Heard>,
}

/// How many of `rows` the orders the run waits for leave unexplained. A row may be any order in `waits` it
/// says `may_be` it, and an order is one row's alone. Ids that round to one number are all the same here, so
/// that the first order that fits a row will do.
fn unexplained<R, O>(
    rows: impl Iterator<Item = R>,
    mut waits: Vec<O>,
    may_be: impl Fn(&R, &O) -> bool,
) -> usize {
    rows.filter(|row| {
        let by = waits.iter().position(|order| may_be(row, order));
        by.map(|by| waits.remove(by)).is_none()
    })
    .count()
}

/// Why no order may be placed now, if none may: another of the run's is `open` or in doubt, or, for a buy, the
/// run Stops or holds a position, by its trades (`held`) or by the registry (`inventory`).
fn kept_back(
    side: Side,
    open: usize,
    stopping: bool,
    held: Decimal,
    inventory: i64,
) -> Option<&'static str> {
    if open > 0 {
        return Some("an earlier order of the run is open or in doubt");
    }
    let holds = !held.is_zero() || inventory != 0;
    (side == Side::Buy && (stopping || holds))
        .then_some("the run holds a position, or Stops: it buys nothing")
}

/// How it is known that an order is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum By {
    /// Its event on the reading socket.
    Stream,
    /// Its row, read by its id or in the history.
    Read,
    /// The session's own events alone.
    Session,
    /// GRVT refused it.
    Refused,
    /// GRVT never had it (decision 0198).
    Never,
}

impl By {
    /// Whether GRVT's own row of the order says so.
    fn its_row(self) -> bool {
        matches!(self, By::Stream | By::Read)
    }
}

#[derive(Clone, Debug)]
struct End {
    by: By,
    /// It was known first by a stream's snapshot, which says nothing of when.
    snapshot: bool,
    /// GRVT's reason, or ours in words.
    reason: String,
    /// When it was known here.
    at: Instant,
    /// GRVT's time for it.
    grvt: Option<i64>,
}

/// An order of the run's.
struct Order {
    step: &'static str,
    side: Side,
    /// Whether the step asks for a fill.
    may_fill: bool,
    cid: ClientOrderId,
    /// The same as GRVT writes it.
    wire: String,
    vid: Option<String>,
    rpc: RpcId,
    /// The link whose registry held it last.
    link: Rc<RefCell<Link>>,
    sent: Instant,
    answered: Option<Duration>,
    /// How soon its first event came on the reading socket.
    heard: Option<Duration>,
    /// Whether GRVT was seen to have it.
    had: bool,
    /// When it was last seen to rest.
    rested: Option<Instant>,
    /// When the last reading by its id that showed it open was asked for.
    read_open: Option<Instant>,
    /// What it traded, as its rows state it.
    traded: Decimal,
    /// The size its fills add up to, by their ids.
    fills: BTreeMap<String, Decimal>,
    /// When its cancel was last written.
    cancelled: Option<Instant>,
    end: Option<End>,
    /// How it was taken for over when GRVT then showed it open. From then on only its own row ends it.
    doubted: Option<By>,
}

impl Order {
    /// What it traded, by whichever account of it says more: the two are never added up (0005).
    fn traded(&self) -> Decimal {
        self.traded.max(self.fills.values().sum())
    }

    /// Whether GRVT showed it open though its place was refused, or though it was taken for never had.
    fn contradicted(&self) -> bool {
        matches!(self.doubted, Some(By::Refused | By::Never))
    }

    fn named(&self) -> Ask {
        match &self.vid {
            Some(vid) => Ask::ById(vid.clone()),
            None => Ask::ByOurId(self.wire.clone()),
        }
    }
}

/// What the timer's run over one order showed.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Fired {
    /// The timer ended it, this long after the timer's time.
    Late(Duration),
    /// The timer ended it, first seen by a reading this long after its time.
    By(Duration),
    /// Its time was not kept, or something else ended the order, or it cannot be told.
    No(String),
}

/// Judges how an order ended against the timer set at `set` (0200 item 8): by GRVT's reason, and by when it
/// was known here, on the steady clock. One told by its event came when that did, or when a reading showed it
/// before. One known by a reading alone, or first by a stream's snapshot, may have come before that: it is the
/// timer's only when a reading by the order's id, `read_open`, was asked for after the timer's time and still
/// showed it open.
fn fired(end: Option<&End>, read_open: Option<Instant>, set: Instant, length: Duration) -> Fired {
    let due = set + length;
    let Some(end) = end else {
        return Fired::No("the timer was not seen to fire: the order is still open".to_owned());
    };
    if end.reason != TIMER_FIRED {
        return Fired::No(format!(
            "the order's end is not the timer's: {}",
            end.reason
        ));
    }
    if end.at < due {
        return Fired::No(format!(
            "the timer cancelled the order {} ms before its time",
            (due - end.at).as_millis()
        ));
    }
    match end.by {
        By::Stream if !end.snapshot => Fired::Late(end.at - due),
        _ if read_open.is_some_and(|at| at >= due) => Fired::By(end.at - due),
        _ => Fired::No(
            "the timer cancelled the order, but whether before its time was not seen".to_owned(),
        ),
    }
}

/// What an order is for.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum How {
    /// A post-only buy, to rest or to be refused.
    PostOnly,
    /// An IOC buy.
    Take,
    /// A reduce-only IOC sell.
    Close,
}

#[cfg(test)]
thread_local! {
    /// Whether the registries hold a resting cap of one lot, which no order of a run fits under: a test's way
    /// to a refusal of theirs, since the caps are judged before every order is built.
    pub static ONE_LOT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether each buy that rests is followed by another at once, which no step asks for: a test's way to
    /// [`kept_back`] through [`Run::place`].
    pub static TWICE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Runs the program: refusals first, before anything connects, then the steps, Stop and the files. An error
/// is a refusal before any order-entry session.
pub async fn run(
    opts: &Options,
    lookup: Lookup<'_>,
    out: Out,
    wall: Wall,
    interrupt: impl Future<Output = ()> + 'static,
) -> Result<Outcome, String> {
    let steps = async {
        let mut run = Run::prepare(opts, lookup, out, wall).await?;
        let (asked, wake) = (Rc::clone(&run.asked), Rc::clone(&run.wake));
        let duration = opts.duration;
        let watching = tokio::task::spawn_local(async move {
            let why = tokio::select! {
                _ = interrupt => "you pressed Ctrl-C",
                _ = tokio::time::sleep(duration) => "--duration-s has passed",
            };
            *asked.borrow_mut() = Some(why.to_owned());
            wake.notify_waiters();
        });
        run.steps().await;
        run.stop().await;
        watching.abort();
        run.finish()
    };
    tokio::task::LocalSet::new().run_until(steps).await
}

struct Run<'a> {
    opts: &'a Options,
    lookup: Lookup<'a>,
    wall: Wall,
    report: Report,
    cfg: VenueConfig,
    order_caps: OrderCaps,
    spec: InstrumentSpec,
    /// The size of every buy.
    qty: Lots,
    caps: MarketCapsConfig,
    keys: LeaseKeys,
    connector: Connector,
    /// The order entry's limits, and the public reads'.
    limiter: RateLimiter,
    public: RateLimiter,
    clock: IngestClock,
    nonces: Nonces,
    rpc_ids: RpcIds,
    journal: Option<Journal>,
    writing: Option<fbc_journal::WriterThread>,
    wire: Rc<RefCell<Wire>>,
    reader: Reader,
    /// When the reading socket was last tried again.
    tried: Option<Instant>,
    ns_lease: Option<NamespaceLease>,
    persisted: u64,
    hwm: HighWater,
    /// Held for as long as an id of the namespace may be used.
    _mint: Option<CidMint>,
    ids: std::vec::IntoIter<ClientOrderId>,
    /// Woken by everything a wait may wait for.
    wake: Rc<Notify>,
    /// Why the owner or the clock asked for Stop.
    asked: Rc<RefCell<Option<String>>>,
    /// Whether the waits go on whatever happens: at Stop, and while a position is being closed.
    steady: bool,
    stopping: bool,
    link: Rc<RefCell<Link>>,
    /// The links of the sessions before, each kept for the orders its registry holds.
    links: Vec<Rc<RefCell<Link>>>,
    live: Option<Live>,
    /// How many sessions were opened, and when the last was closed or dropped.
    opened: u16,
    closed_at: Option<Instant>,
    orders: Vec<Order>,
    /// When the last thing the lists must show was heard, until they were compared.
    since: Option<Instant>,
    /// The orders and positions seen that are not the run's, by market.
    foreign_orders: BTreeMap<String, BTreeSet<String>>,
    foreign_positions: BTreeSet<String>,
    /// Those that may be the run's, by GRVT's id for the order.
    maybe: BTreeMap<String, Maybe>,
    /// Whether one of them was ever there that no order the run waited for explained.
    unsure: bool,
    /// Whether an order of the run's traded while no session was open.
    filled_alone: bool,
    /// How many reduce-only IOCs were sent.
    closes: u32,
    /// The wall time just before the first order.
    first: Option<WallNs>,
    /// How soon GRVT cancelled an order as its session's connection dropped, and its reason.
    cancels_on_drop: Option<(Duration, String)>,
    /// The orders of the run's the last list of open orders showed though GRVT's own row had ended them.
    still_listed: Vec<usize>,
    /// What each timer run came to, for the evidence.
    timers: Vec<Value>,
}

fn millis(of: Duration) -> String {
    format!("{}ms", of.as_millis())
}

/// This run's journal key: 32 bytes from the operating system's random source, never written.
fn run_key() -> Result<Vec<u8>, String> {
    use std::io::Read as _;
    let mut key = vec![0u8; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut key))
        .map_err(|e| format!("no journal key from /dev/urandom: {e}"))?;
    Ok(key)
}

/// `px` moved by `bps` of itself, up or down.
fn moved(px: Ticks, bps: u32, up: bool) -> Ticks {
    let by = px.0 / 10_000 * i64::from(bps) + px.0 % 10_000 * i64::from(bps) / 10_000;
    Ticks(if up { px.0 + by } else { px.0 - by })
}

/// A reason of GRVT's as it may be shown: a word of its list, never free text.
fn word(reason: &str) -> String {
    let plain = |b: u8| b.is_ascii_uppercase() || b == b'_';
    if !reason.is_empty() && reason.len() <= 60 && reason.bytes().all(plain) {
        reason.to_owned()
    } else {
        "a reason that is no word of GRVT's list".to_owned()
    }
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

impl<'a> Run<'a> {
    /// Checks what can be checked, reads the market, and builds what the run keeps.
    async fn prepare(
        opts: &'a Options,
        lookup: Lookup<'a>,
        out: Out,
        wall: Wall,
    ) -> Result<Run<'a>, String> {
        // The origins first: under this mode the adapter's caps refuse any but GRVT's production ones or
        // four loopback ones, naming the key. Nothing has connected.
        let mut cfg = grvt::config(&opts.market());
        for (key, value) in [
            (KEY_EXEC_MODE, MODE_PRODUCTION_PROBE.to_owned()),
            (EDGE_URL, opts.edge.clone()),
            (KEY_TRADE_WS_URL, opts.trade.clone()),
            (KEY_ORDER_EXPIRY, millis(opts.short_expiry)),
            (KEY_RPC_TIMEOUT, millis(RPC)),
        ] {
            cfg.insert(key, &value);
        }
        let caps: VenueCaps = Grvt.caps(&cfg).map_err(|e| e.to_string())?;
        let exec = caps.exec.as_ref().ok_or("the adapter declares no orders")?;
        let order_caps = exec.order.clone();
        // The credentials are read before anything is written or connects.
        let creds = auth_grvt::secrets(lookup)?;
        let limits = |limits| {
            let reserve = SafetyReserve::percent(10).expect("a valid reserve");
            RateLimiter::new(limits, reserve).map_err(|e| format!("{e:?}"))
        };
        let public = limits(&caps.limits)?;
        let limiter = limits(caps.exec_limits.as_deref().unwrap_or(&caps.limits))?;
        let connector = Connector::new(opts.proxy.clone());
        let door = Door::new(
            &cfg,
            creds,
            caps.clone(),
            connector.clone(),
            limiter.clone(),
        )?;

        let dir = &opts.evidence_dir;
        fs::create_dir(dir).map_err(|e| format!("--evidence-dir: {e}"))?;
        fs::create_dir_all(&opts.lease_dir).map_err(|e| format!("--lease-dir: {e}"))?;
        let ns = Namespace::new(opts.namespace);
        let ns_lease = NamespaceLease::acquire(&opts.lease_dir, ACCT, ns)
            .map_err(|e| format!("the client-id namespace's lease is held (another run?): {e}"))?;
        let hwm = HighWater::at(&opts.lease_dir, ns);
        let persisted = hwm.read()?;

        let report = Report::new(Lines {
            out,
            t0: std::time::Instant::now(),
        });
        report.line(format_args!(
            "THE MONEY IS REAL: {}, {}",
            whose(opts),
            opts.symbol
        ));
        report.line(format_args!(
            "WARNING the timer cancels EVERY order of the sub-account when it runs out, on every market, \
             one you placed by hand included. It runs out {} s after it was last set: place nothing there \
             until {} s after this program ends",
            opts.timer.as_secs(),
            opts.timer.as_secs()
        ));
        // On the terminal alone, never in a file (decision 0113).
        report.line(format_args!(
            "CAPS yours, in REAL MONEY: at most {} USD resting a side and {} USD held",
            opts.resting_cap_usd, opts.inventory_cap_usd
        ));

        let factory = (&Grvt as &dyn VenueFactory, &cfg, &caps);
        let spec = grvt::read_market(factory, &opts.market(), INST, &connector, &public).await?;
        let size = opts.size.checked_div(spec.size_step.get());
        let size = size.filter(|lots| lots.is_integer());
        let size = size.and_then(|lots| lots.to_i64()).and_then(Lots::new);
        let qty = size.ok_or("--size: not a whole number of the market's size steps")?;

        let key = Arc::new(RedactionKey::new(&run_key()?).map_err(|e| format!("journal: {e}"))?);
        let bounds = SinkConfig {
            budget_bytes: 64 << 20,
            soft_limit_pct: 90,
        };
        let (sink, drain) =
            journal_queue(bounds, Arc::clone(&key)).map_err(|e| format!("journal: {e}"))?;
        let writer = JournalWriter::create(dir.join("journal"), SHARD, key)
            .map_err(|e| format!("journal: {e}"))?;
        let writing = drain.spawn(writer).map_err(|e| format!("journal: {e}"))?;
        let (wire, wake) = (Rc::<RefCell<Wire>>::default(), Rc::new(Notify::new()));
        let journal = Journal::new(Rc::new(RefCell::new(Tap {
            inner: sink,
            wire: Rc::clone(&wire),
            wake: Rc::clone(&wake),
        })));

        let keys = LeaseKeys::new(VENUE, ACCOUNT, &order_caps)
            .with_market(INST, spec.venue_symbol.clone());
        // Zero until the touch is read.
        let caps = MarketCapsConfig {
            inventory: Some(Lots::ZERO),
            resting: Some(Lots::ZERO),
        };
        let link = link(caps, &keys, &order_caps, wall())?;
        Ok(Run {
            opts,
            lookup,
            report,
            cfg,
            order_caps,
            spec,
            qty,
            caps,
            keys,
            connector,
            limiter,
            public,
            clock: IngestClock::with_wall(WallOf(Arc::clone(&wall))),
            wall,
            nonces: Nonces(Arc::new(Mutex::new(RandomNonces::os()))),
            rpc_ids: RpcIds::default(),
            journal: Some(journal),
            writing: Some(writing),
            wire,
            reader: Reader::new(door, Rc::clone(&wake)),
            tried: None,
            ns_lease: Some(ns_lease),
            persisted,
            hwm,
            _mint: None,
            ids: Vec::new().into_iter(),
            wake,
            asked: Rc::default(),
            steady: false,
            stopping: false,
            link,
            links: Vec::new(),
            live: None,
            opened: 0,
            closed_at: None,
            orders: Vec::new(),
            since: None,
            foreign_orders: BTreeMap::new(),
            foreign_positions: BTreeSet::new(),
            maybe: BTreeMap::new(),
            unsure: false,
            filled_alone: false,
            closes: 0,
            first: None,
            cancels_on_drop: None,
            still_listed: Vec::new(),
            timers: Vec::new(),
        })
    }

    // -- what was heard

    /// Folds what the reading socket and the session said into the run's own record.
    fn absorb(&mut self) {
        // GRVT's ids first: a row may name its order by nothing else.
        for order in &mut self.orders {
            let link = order.link.borrow();
            let Some(record) = link.registry().get(order.cid) else {
                continue;
            };
            if order.vid.is_none() {
                order.vid = record.vid().map(|vid| vid.as_str().to_owned());
                order.had |= order.vid.is_some();
            }
            let counted = record.cum_fills().max(record.cum_venue()).get();
            order.traded = order
                .traded
                .max(Decimal::from(counted) * self.spec.size_step.get());
        }
        for heard in self.reader.heard() {
            match heard {
                Heard::Order(row, at, Told::Live) => self.note_row(&row, at, Seen::Event),
                Heard::Order(row, at, Told::Snapshot) => {
                    self.note_row(&row, at, Seen::Snapshot);
                }
                Heard::Fill(row, at, told) => self.note_fill(&row, at, told == Told::Live),
                Heard::Lost(why) => self
                    .report
                    .line(format_args!("NOTE on the reading socket: {why}")),
            }
        }
        self.sort_out();
        let mut barred = Barred::default();
        for (_, failure) in self.link.borrow_mut().take_login_failures() {
            barred.region |= failure.class == LoginRefusal::Region;
            barred.rate |= failure.status == Some(429);
        }
        let mut wire = self.wire.borrow_mut();
        wire.barred = wire.barred.or(barred).or(self.reader.barred());
        drop(wire);
        if let Some(live) = &mut self.live {
            let link = self.link.borrow();
            for note in &link.notes()[live.noted..] {
                match note {
                    Note::EpochEnd { .. } => live.down = Some(Instant::now()),
                    Note::Conn(ConnState::Authenticated) => live.down = None,
                    _ => {}
                }
            }
            live.noted = link.notes().len();
        }
    }

    /// The run's order a row is of.
    fn whose_row(&self, vid: Option<&str>, is_of: impl Fn(&str) -> Same) -> Whose {
        let ids = self.orders.iter().map(|o| (o.vid.as_deref(), &*o.wire));
        order_of(ids, vid, is_of)
    }

    /// Takes in a row of an order. `at` is when an event or a snapshot arrived, or when a reading was asked
    /// for.
    fn note_row(&mut self, row: &OrderRow, at: Instant, seen: Seen) {
        match self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid)) {
            Whose::Ours(i) => self.note_ours(i, row, at, seen),
            Whose::Unsure => self.note_unsure(row, at, seen),
            // An order that was over before anyone looked is the account's past.
            Whose::Other if row.over() && matches!(seen, Seen::Snapshot | Seen::History) => {}
            Whose::Other => {
                let id = row.vid.clone().unwrap_or_default();
                let others = self.foreign_orders.entry(row.inst.clone()).or_default();
                others.insert(id);
            }
        }
    }

    /// Takes in a row of an order that may be the run's.
    fn note_unsure(&mut self, row: &OrderRow, at: Instant, seen: Seen) {
        let id = row.vid.as_deref().unwrap_or_default();
        // Over with nothing traded, it leaves nothing at GRVT. One that ended the steps is still named.
        let gone = row.over() && row.traded.is_zero() && !self.unsure;
        if row.over() {
            if let Some(kept) = self.maybe.get_mut(id) {
                kept.gone |= gone;
            }
            if seen != Seen::Event {
                // In a snapshot or a history it may be the account's past, and the position shows what it left.
                return;
            }
        } else if !row.rests() && seen != Seen::List {
            // Not taken yet, and GRVT may still refuse it: the next event tells, or the list of open orders.
            return;
        }
        let told = match seen {
            Seen::Event => Some(Told::Live),
            Seen::Snapshot => Some(Told::Snapshot),
            _ => None,
        };
        let told = told.map(|told| Heard::Order(row.clone(), at, told));
        let known = self.maybe.contains_key(id);
        self.may_be_ours(row.vid.as_deref(), &row.inst, |wire| row.is_of(wire), told);
        if let Some(kept) = self.maybe.get_mut(id) {
            if !known {
                kept.gone = gone;
            } else if !row.over() && seen != Seen::Snapshot {
                // It is there after all. A snapshot does not say of when it is.
                kept.gone = false;
            }
        }
    }

    /// Keeps an order that may be the run's, by GRVT's id for it, and what was `told` of it.
    fn may_be_ours(
        &mut self,
        vid: Option<&str>,
        inst: &str,
        is_of: impl Fn(&str) -> Same,
        told: Option<Heard>,
    ) {
        // GRVT has no id for it yet. While any order that it may be is not over, it is taken for that one's:
        // the next row has an id.
        let orders = self.orders.iter().enumerate();
        let may_be = orders.filter(|(_, o)| is_of(&o.wire) == Same::Perhaps);
        let may_be: BTreeSet<usize> = may_be.map(|(i, _)| i).collect();
        if vid.is_none() && may_be.iter().any(|i| self.orders[*i].end.is_none()) {
            return;
        }
        let kept = self.maybe.entry(vid.unwrap_or_default().to_owned());
        let kept = kept.or_default();
        kept.inst = inst.to_owned();
        kept.may_be.extend(may_be);
        kept.told.extend(told);
    }

    /// Goes through the orders that may be the run's: one whose id is by now known for an order of the run's
    /// is that, and what was told of it counts; one that no order the run waits for explains ends the steps.
    fn sort_out(&mut self) {
        for i in 0..self.orders.len() {
            let vid = self.orders[i].vid.as_ref();
            let Some(kept) = vid.and_then(|vid| self.maybe.remove(vid)) else {
                continue;
            };
            for heard in kept.told {
                match heard {
                    Heard::Order(row, at, Told::Live) => self.note_ours(i, &row, at, Seen::Event),
                    Heard::Order(row, at, Told::Snapshot) => {
                        self.note_ours(i, &row, at, Seen::Snapshot);
                    }
                    Heard::Fill(row, at, told) => self.note_fill(&row, at, told == Told::Live),
                    Heard::Lost(_) => {}
                }
            }
        }
        self.unsure |= self.unexplained() > 0;
    }

    /// How many of the orders that may be the run's no order explains that is not over and that GRVT gave no
    /// id yet.
    fn unexplained(&self) -> usize {
        let mut waits = self.left();
        waits.retain(|i| self.orders[*i].vid.is_none());
        unexplained(
            self.maybe.values().filter(|kept| !kept.gone),
            waits,
            |kept, i| kept.may_be.contains(i),
        )
    }

    fn note_ours(&mut self, i: usize, row: &OrderRow, at: Instant, seen: Seen) {
        let by = match seen {
            Seen::Event => By::Stream,
            _ => By::Read,
        };
        let alone = self.live.is_none();
        let order = &mut self.orders[i];
        order.had = true;
        if order.vid.is_none() {
            order.vid.clone_from(&row.vid);
        }
        if row.traded > order.traded() {
            self.filled_alone |= alone;
            order.traded = row.traded;
        }
        if by == By::Stream {
            order.heard.get_or_insert(at - order.sent);
        }
        // One not taken yet is not over either, and a reading that shows it is of the order as it stands.
        let stands = !row.over() && matches!(seen, Seen::ById | Seen::List | Seen::History);
        if row.rests() || stands {
            // A snapshot may be from before anything known since: a reading by the order's id decides.
            if seen == Seen::Snapshot {
                return;
            }
            if seen == Seen::ById && row.rests() {
                order.read_open = order.read_open.max(Some(at));
            }
            // A row read may have been sent before the order's end was. Later it undoes an end that GRVT's own
            // row did not tell.
            let undone = order
                .end
                .as_ref()
                .is_some_and(|end| !end.by.its_row() && (by == By::Stream || at >= end.at));
            if undone {
                order.doubted = order.end.take().map(|end| end.by);
            }
            if order.end.is_none() && row.rests() {
                if order.rested.is_none() {
                    self.since = Some(at);
                }
                order.rested = order.rested.max(Some(at));
            }
            return;
        }
        if !row.over() {
            return;
        }
        // The stream's word stands over a reading's, which is later, and either over what is no row of its own.
        let better = match &order.end {
            None => true,
            Some(end) => !end.by.its_row() || (by == By::Stream && end.by != By::Stream),
        };
        if better {
            // A reading tells of the end only once it is answered.
            let at = match seen {
                Seen::Event | Seen::Snapshot => at,
                _ => Instant::now(),
            };
            let snapshot = order
                .end
                .as_ref()
                .map_or(seen == Seen::Snapshot, |end| end.snapshot);
            // It was over no later than when that was first known: an event that comes late never makes an
            // end look later than it was.
            let at = order.end.as_ref().map_or(at, |end| end.at.min(at));
            order.end = Some(End {
                by,
                snapshot,
                reason: match row.status.as_str() {
                    "FILLED" => "FILLED".to_owned(),
                    _ => word(&row.reason),
                },
                at,
                grvt: row.updated,
            });
            self.since = Some(at);
        }
    }

    /// Takes in a trade, told `live` or read. One of another's that was not told live is the account's past.
    fn note_fill(&mut self, row: &FillRow, at: Instant, live: bool) {
        let i = match self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid)) {
            Whose::Ours(i) => i,
            Whose::Other if live => {
                let others = self.foreign_orders.entry(row.inst.clone()).or_default();
                others.insert(format!("trade {}", row.id));
                return;
            }
            Whose::Unsure if live => {
                let told = Some(Heard::Fill(row.clone(), at, Told::Live));
                self.may_be_ours(row.vid.as_deref(), &row.inst, |wire| row.is_of(wire), told);
                return;
            }
            Whose::Other | Whose::Unsure => return,
        };
        let alone = self.live.is_none();
        let order = &mut self.orders[i];
        if order.fills.insert(row.id.clone(), row.size).is_none() {
            self.filled_alone |= alone;
            self.since = Some(at);
        }
    }

    /// What the run holds, by its own orders' trades.
    fn held(&self) -> Decimal {
        let signed = |o: &Order| match o.side {
            Side::Buy => o.traded(),
            Side::Sell => -o.traded(),
        };
        self.orders.iter().map(signed).sum()
    }

    /// What the session's registry holds.
    fn inventory(&self) -> i64 {
        self.link.borrow().registry().inventory(INST).0
    }

    /// The orders not seen to have ended.
    fn left(&self) -> Vec<usize> {
        let open = |i: &usize| self.orders[*i].end.is_none();
        (0..self.orders.len()).filter(open).collect()
    }

    // -- waiting

    /// What ends the steps, whichever step it comes in (0200 item 9).
    fn trouble(&self) -> Option<String> {
        if let Some(why) = self.asked.borrow().as_ref() {
            return Some(why.clone());
        }
        let wire = self.wire.borrow();
        if let Some(why) = wire.barred.why() {
            return Some(why.to_owned());
        }
        if let Some(why) = &wire.refused {
            return Some(why.clone());
        }
        if !self.foreign_orders.is_empty() {
            return Some("an order that is not the run's is on the sub-account".to_owned());
        }
        if self.unsure {
            return Some(
                "an order that may be the run's is on the sub-account, and no order the run waits for is it"
                    .to_owned(),
            );
        }
        if !self.foreign_positions.is_empty() {
            return Some("a position that is not the run's is on the sub-account".to_owned());
        }
        let unasked = |o: &&Order| !o.may_fill && !o.traded().is_zero();
        if let Some(order) = self.orders.iter().find(unasked) {
            return Some(format!(
                "the order of step {} filled, which it was not to",
                order.step
            ));
        }
        if let Some(order) = self.orders.iter().find(|o| o.contradicted()) {
            return Some(format!(
                "GRVT showed the order of step {} open, though its place was refused or GRVT was taken never \
                 to have had it",
                order.step
            ));
        }
        if let Some(live) = &self.live {
            if let Some(why) = live.ended.borrow().as_ref() {
                return Some(in_words("the session ended by itself", why));
            }
            if live.down.is_some_and(|at| at.elapsed() >= PATIENCE) {
                return Some("the session was not connected for 30 s".to_owned());
            }
        }
        let lost = self.reader.down_for();
        lost.is_some_and(|down| down >= PATIENCE)
            .then(|| "the reading socket was lost, and not back in 30 s".to_owned())
    }

    fn halted(&self) -> Did {
        match self.trouble() {
            Some(why) if !self.steady => Err(Halt(why)),
            _ => Ok(()),
        }
    }

    /// Waits until `found` finds what it looks for, or `within` passes (`None`). Ends early on what ends the
    /// steps. The reading socket is opened again meanwhile, if it was lost.
    async fn wait<T>(
        &mut self,
        within: Duration,
        mut found: impl FnMut(&Run<'a>) -> Option<T>,
    ) -> Did<Option<T>> {
        let until = Instant::now() + within;
        loop {
            let wake = Rc::clone(&self.wake);
            let woken = wake.notified();
            tokio::pin!(woken);
            // Registered before the look, so nothing between the two is missed.
            woken.as_mut().enable();
            self.absorb();
            if let Some(t) = found(self) {
                return Ok(Some(t));
            }
            self.halted()?;
            let now = Instant::now();
            if now >= until {
                return Ok(None);
            }
            self.tend().await;
            let next = until.min(now + Duration::from_secs(1));
            tokio::select! {
                _ = woken => {}
                _ = tokio::time::sleep_until(next) => {}
            }
        }
    }

    /// Opens the reading socket again, if it was lost, no more often than [`REOPEN`].
    async fn tend(&mut self) {
        let lately = self.tried.is_some_and(|at| at.elapsed() < REOPEN);
        // A refusal by region is not asked for again, and one for its rate only at Stop.
        let barred = self.reader.barred();
        if self.reader.up() || lately || barred.region || (barred.rate && !self.stopping) {
            return;
        }
        self.tried = Some(Instant::now());
        if let Err(why) = self.reader.open().await {
            self.report.line(format_args!(
                "NOTE the reading socket did not reopen: {why}"
            ));
        } else {
            self.report
                .line(format_args!("NOTE the reading socket was opened again"));
        }
        self.absorb();
    }

    /// `what` went wrong: the error by its name for the files, and whole on the terminal alone.
    fn says(&self, what: &str, e: &str) -> Halt {
        self.report.line(format_args!("NOTE {what}: {e}"));
        Halt(in_words(what, e))
    }

    fn orders(&self) -> Did<ExecOrders> {
        let live = self.live.as_ref();
        live.map(|l| l.orders.clone())
            .ok_or_else(|| "no session is open".into())
    }

    // -- sessions

    /// Opens a session: logged in, its streams up, its timer set and its resync applied. With `keep` it is
    /// Stop's, on the link that last held an order, and only cancels. Otherwise it is on a registry of its
    /// own, whose position GRVT's own list gives (0201), and Started once the sub-account was read again and
    /// both show it flat; `seek` is the one order that may be open then.
    async fn open(&mut self, keep: Option<Rc<RefCell<Link>>>, seek: Option<usize>) -> Did {
        self.end_session().await;
        let stops = keep.is_some();
        let next = match keep {
            Some(link) => link,
            None => link(self.caps, &self.keys, &self.order_caps, (self.wall)())?,
        };
        let former = std::mem::replace(&mut self.link, next);
        self.links.push(former);
        self.links.retain(|link| !Rc::ptr_eq(link, &self.link));
        if !stops {
            // What the check after it says is of a socket that was up before.
            let up = self.wait(PATIENCE, |run| run.reader.up().then_some(()));
            up.await?.ok_or("the reading socket is not up")?;
        }
        let opens = self.reader.opens();
        let from = self.link.borrow().notes().len();
        let began = Instant::now();
        let cfg = self.session_config()?;
        self.opened += 1;
        let handler = LinkHandler {
            link: Rc::clone(&self.link),
            wake: Box::new({
                let wake = Rc::clone(&self.wake);
                move || wake.notify_waiters()
            }),
        };
        let (mut session, control) = ExecSession::new(cfg, handler)
            .map_err(|e| self.says("the session", &format!("{e:?}")))?;
        if let Some(journal) = &self.journal {
            // At the journal's soft limit a Started market goes to Cancel-only (decision 0139).
            let trip = self.link.borrow_mut().reg().cancel_only_trip();
            journal.cancel_only_at_soft_limit(trip);
            session.set_journal(journal.clone());
        }
        let orders = session.orders();
        self.link.borrow_mut().attach(session.orders(), ACCT);
        let ended = Rc::new(RefCell::new(None));
        let task = tokio::task::spawn_local({
            let (ended, wake) = (Rc::clone(&ended), Rc::clone(&self.wake));
            async move {
                let why = match session.run().await {
                    Ok(()) => "it stopped".to_owned(),
                    Err(e) => format!("{e:?}"),
                };
                *ended.borrow_mut() = Some(why);
                wake.notify_waiters();
            }
        });
        self.live = Some(Live {
            orders: orders.clone(),
            control,
            task,
            ended,
            noted: from,
            down: Some(began),
            stops,
        });
        if stops {
            // It cancels as soon as it is connected, whatever its timer or its resync come to.
            let up = self.wait(PATIENCE, |run| {
                let live = run.live.as_ref()?;
                let over = live.ended.borrow().is_some();
                (over || live.down.is_none()).then_some(!over)
            });
            return match up.await? {
                Some(true) => Ok(()),
                _ => Err("the session to cancel on did not open".into()),
            };
        }
        // Placing begins once the resync has ended and the timer was accepted.
        let up = self.wait(PATIENCE, |run| {
            if !orders.may_place() {
                return None;
            }
            let link = run.link.borrow();
            let applied = latest_resync(&link.notes()[from..])?;
            Some(applied.map(|_| ()).map_err(str::to_owned))
        });
        let up = up
            .await?
            .ok_or("the session did not open, set its timer and read the account in 30 s")?;
        up.map_err(|e| self.says("the session's first reading was refused", &e))?;
        self.report.fact(format_args!(
            "a session opened, its timer set and its first reading applied, in {} ms",
            began.elapsed().as_millis()
        ));

        // Whether its login ended the reading socket's.
        self.wait(SETTLE, |_| None::<()>).await?;
        let answered = self.reader.positions().await;
        if self.reader.opens() != opens || !self.reader.up() || answered.is_err() {
            return Err(
                "the session's login ended the reading socket's, which does not answer any more"
                    .into(),
            );
        }
        self.report.fact(format_args!(
            "the reading socket stayed open and still answers after the session's login"
        ));

        self.clean(seek).await?;
        for former in &self.links {
            former.borrow_mut().reg().disarm(INST);
        }
        let lease = MarketLease::acquire(
            &self.opts.lease_dir,
            VENUE,
            ACCOUNT,
            &self.spec.venue_symbol,
        );
        let lease = lease
            .map_err(|e| self.says("the market's lease is not to be had", &format!("{e:?}")))?;
        let mut link = self.link.borrow_mut();
        let reg = link.reg();
        if reg.position(INST) != Some(SignedLots(0)) {
            return Err("the session's first reading does not show the market flat".into());
        }
        reg.start(INST, Leases::market(lease))
            .map_err(|e| self.says("the market could not be Started", &format!("{e:?}")))?;
        Ok(())
    }

    /// Whether the sub-account is as a registry seeded flat takes it to be (0200 item 4): every earlier
    /// order read again and over, none of them traded but in the finished step 6, no position, and no order
    /// open but `seek`.
    async fn clean(&mut self, seek: Option<usize>) -> Did {
        for i in 0..self.orders.len() {
            if Some(i) == seek {
                continue;
            }
            // One GRVT refused in its answer, or never had (0198), may be found nowhere; any other must be, and
            // the history that holds it may lag.
            let until = Instant::now() + PATIENCE;
            loop {
                let seen = self.look(i).await;
                let end = self.orders[i].end.as_ref();
                let nowhere = end.is_some_and(|end| matches!(end.by, By::Refused | By::Never));
                if seen.as_ref().is_ok_and(|found| *found || nowhere) {
                    break;
                }
                if Instant::now() >= until {
                    return Err(match seen {
                        Err(miss) => format!("an earlier order could not be read: {miss}").into(),
                        Ok(_) => "an earlier order of the run is found nowhere at GRVT".into(),
                    });
                }
                self.wait(Duration::from_secs(2), |_| None::<()>).await?;
            }
            let order = &self.orders[i];
            if order.end.is_none() {
                return Err("an earlier order of the run is not seen to have ended".into());
            }
            if !order.traded().is_zero() && !order.may_fill {
                return Err("an earlier order of the run traded".into());
            }
        }
        if !self.held().is_zero() {
            return Err("the run holds a position".into());
        }
        self.compare().await
    }

    fn session_config(&self) -> Did<ExecSessionConfig> {
        let quarter = self.opts.quarter();
        let mut specs = SpecTable::new();
        specs.insert(self.spec.clone());
        let bound = || ReservedBound::new(16, 16).expect("a valid bound");
        let secs = Duration::from_secs;
        let lease = AccountLease::acquire(&self.opts.lease_dir, VENUE, ACCOUNT).map_err(|e| {
            self.says(
                "the sub-account's lease is not to be had (another run?)",
                &format!("{e:?}"),
            )
        })?;
        Ok(ExecSessionConfig {
            venue: &Grvt,
            cfg: self.cfg.clone(),
            creds: auth_grvt::secrets(self.lookup)?,
            acct: ACCT,
            account_wide_cod_authority: None,
            dead_man: Some(DeadManSettings {
                length: self.opts.timer,
                interval: quarter,
                margin: quarter,
            }),
            // --sole-trader, and the warning printed first: the timer cancels every order of the
            // sub-account.
            dead_man_authority: Some(DeadManAuthority::for_account(ACCT, VENUE, ACCOUNT, [INST])),
            dead_man_lease: Some(lease),
            rpc_ids: self.rpc_ids.clone(),
            ns: Namespace::new(self.opts.namespace),
            specs,
            connector: self.connector.clone(),
            pacing: ReconnectPacing::new(
                Duration::from_millis(250),
                secs(5),
                5,
                secs(60),
                secs(10),
            )
            .expect("valid pacing"),
            clock: self.clock.clone(),
            nonces: Box::new(self.nonces.clone()),
            nonce_source: NonceSourceId(1),
            // Each session its own connection number in the run's one journal.
            conn: self.opened + 1,
            limiter: self.limiter.clone(),
            write_stall: WriteStall::new(secs(10)).expect("a window"),
            resync_deadline: ResyncDeadline::new(secs(60)).expect("a minute"),
            // The timer's answers alone come every quarter of it.
            liveness: Liveness::new((quarter * 2).max(secs(60)), secs(1))
                .expect("a window and a margin"),
            http_max_body: 1 << 20,
            http_keep: HttpKeep::none(),
            outbound: bound(),
            in_flight: InFlight::new(bound()),
        })
    }

    /// Ends the session's run at once, if one is open: its socket goes with no close frame.
    async fn end_session(&mut self) {
        if let Some(live) = self.live.take() {
            live.task.abort();
            let _ = live.task.await;
            drop(live.control);
            self.closed_at = Some(Instant::now());
        }
    }

    /// Closes the session once what it was sent has been read.
    async fn close(&mut self) {
        let Some(mut live) = self.live.take() else {
            return;
        };
        let bound = DrainBound::new(Duration::from_secs(3)).expect("a bound");
        live.control.drain_then_stop(bound);
        let over = tokio::time::timeout(Duration::from_secs(10), &mut live.task).await;
        if over.is_err() {
            live.task.abort();
            let _ = live.task.await;
        }
        self.closed_at = Some(Instant::now());
    }

    /// Waits for a refresh of the timer after `count` were accepted, answered.
    async fn refreshed(&mut self, count: u32) -> Did {
        let within = self.opts.quarter() + PATIENCE;
        let fresh = self.wait(within, |run| {
            let wire = run.wire.borrow();
            (wire.count > count && wire.waiting.is_none()).then_some(())
        });
        fresh.await?.ok_or("the timer was not refreshed in time")?;
        Ok(())
    }

    /// Drops the session's socket with no close frame, as a dead process does, once no refresh of the timer
    /// is under way: when the last one was sent.
    async fn drop_session(&mut self) -> Did<(Instant, WallNs)> {
        let settled = self.wait(RPC * 2, |run| {
            run.wire.borrow().waiting.is_none().then_some(())
        });
        settled
            .await?
            .ok_or("a refresh of the timer had no answer")?;
        let set = self.wire.borrow().set.ok_or("the timer was never set")?;
        self.end_session().await;
        self.report.fact(format_args!(
            "the session's socket was dropped with no close, {} ms after the last refresh",
            set.0.elapsed().as_millis()
        ));
        self.report.line(format_args!("DROPPED"));
        Ok(set)
    }

    // -- orders

    fn submit(&mut self, cmd: PermittedCommand) -> Did<RpcId> {
        let orders = self.orders()?;
        let mut link = self.link.borrow_mut();
        let auth = link.reg().authorize(ACCT, cmd);
        let auth = auth.map_err(|e| self.says("not authorized", &format!("{e:?}")))?;
        let sent = link.submit(&orders, auth);
        sent.map_err(|e| self.says("the session did not take it", &e))
    }

    /// The touch read now, tried for 30 s.
    async fn touch(&mut self) -> Did<Touch> {
        let until = Instant::now() + PATIENCE;
        loop {
            let read = touch(
                &self.connector,
                &self.public,
                &self.opts.data_rest,
                &self.spec,
            );
            match read.await {
                Ok(touch) => return Ok(touch),
                Err(why) => {
                    let barred = Barred {
                        region: why == Refused::Region,
                        rate: why == Refused::Rate,
                    };
                    let mut wire = self.wire.borrow_mut();
                    wire.barred = wire.barred.or(barred);
                    drop(wire);
                    // By region it is not asked for again, not even to close a position.
                    if barred.region || Instant::now() >= until {
                        let why = match why {
                            Refused::Other(why) => why,
                            _ => barred.why().unwrap_or_default().to_owned(),
                        };
                        return Err(why.into());
                    }
                }
            }
            self.wait(Duration::from_secs(2), |_| None::<()>).await?;
        }
    }

    /// `px` on the market's grid, `up` or down.
    fn snap(&self, px: Ticks, up: bool) -> Did<Ticks> {
        let grid = &self.spec.price_grid;
        let px = if up {
            grid.ceil_valid(px)
        } else {
            grid.floor_valid(px)
        };
        let px = px.filter(|px| px.0 > 0);
        Ok(px.ok_or("no price on the market's grid")?)
    }

    /// The price of a buy that rests.
    fn resting(&self, touch: Touch) -> Did<Ticks> {
        self.snap(moved(touch.bid, self.opts.away_bps, false), false)
    }

    /// The price of an order that takes: as far through the touch as the owner allows, and no further.
    fn crossing(&self, touch: Touch, side: Side) -> Did<Ticks> {
        let bps = self.opts.through_bps;
        match side {
            Side::Buy => self.snap(moved(touch.ask, bps, true), false),
            Side::Sell => self.snap(moved(touch.bid, bps, false), true),
        }
    }

    fn room(&self) -> Room {
        Room {
            fall_bps: self.opts.fall_bps,
            through_bps: self.opts.through_bps,
        }
    }

    /// Whether both USD caps admit an order of `qty` at `px`. The registry holds them in lots, converted
    /// once at the first touch, so a price that rose since is judged here before every order: one beyond a
    /// cap is not sent, and never made smaller.
    fn admitted(&self, side: Side, px: Ticks, qty: Lots) -> Did {
        let price = self.spec.price_grid.px_of(px);
        let price = price.and_then(|px| px.to_decimal());
        let price = price.ok_or("the price is off the grid")?;
        let step = self.spec.size_step.get() * self.spec.multiplier;
        let by = match side {
            Side::Buy => qty.get(),
            Side::Sell => -qty.get(),
        };
        let after = SignedLots(self.inventory().saturating_add(by)).abs_lots();
        let within =
            |usd, lots: Option<Lots>| lots.is_some_and(|lots| lots <= cap_lots(usd, price, step));
        if within(self.opts.resting_cap_usd, Some(qty))
            && within(self.opts.inventory_cap_usd, after)
        {
            return Ok(());
        }
        Err("an order was not sent: at the price now it is beyond a cap of yours".into())
    }

    /// Which sizes would do at every price from `low` to `high`: the owner's to choose from, so on the terminal
    /// alone.
    fn say_sizes(&self, low: Ticks, high: Ticks) {
        let step = self.spec.size_step.get();
        let size = |lots: Lots| (Decimal::from(lots.get()) * step).normalize();
        match sizes::that_fit(&self.spec, low, high, self.room()) {
            Some((least, most)) => self.report.line(format_args!(
                "SIZES at the price now a --size from {} to {} would do",
                size(least),
                size(most)
            )),
            None => self.report.line(format_args!(
                "SIZES at the price now no --size would do: a smaller --fall-bps or --through-bps leaves room \
                 for one"
            )),
        }
    }

    /// Sends one order and returns its place in the run's record. Nothing waits from the last look to the
    /// send.
    fn place(&mut self, step: &'static str, how: How, px: Ticks, qty: Lots) -> Did<usize> {
        self.absorb();
        self.halted()?;
        let side = if how == How::Close {
            Side::Sell
        } else {
            Side::Buy
        };
        let open = self.left().len() + self.unexplained();
        let kept = kept_back(side, open, self.stopping, self.held(), self.inventory());
        if let Some(why) = kept {
            return Err(why.into());
        }
        if side == Side::Buy
            && let Err(why) = sizes::fits(&self.spec, qty, px, self.room())
        {
            self.say_sizes(px, px);
            return Err(format!("the size does not fit at the price now: {why}").into());
        }
        self.admitted(side, px, qty)?;
        let cid = self.ids.next().ok_or("no client id is left")?;
        let wire = encode_cid(&self.order_caps.client_id, cid)
            .map_err(|e| self.says("a client id cannot be written", &format!("{e:?}")))?;
        let order = NewOrder {
            cid,
            inst: INST,
            side,
            kind: OrderKind::Limit { px },
            qty,
            tif: if how == How::PostOnly {
                Tif::Gtc
            } else {
                Tif::Ioc
            },
            channel: Channel::Public,
            post_only: how == How::PostOnly,
            reduce_only: how == How::Close,
            reducing: how == How::Close,
        };
        let built = self.link.borrow_mut().reg().place(order);
        let cmd = built.map_err(|e| {
            self.says(
                "the order was refused before it was sent",
                &format!("{e:?}"),
            )
        })?;
        let wall = (self.wall)();
        let sent = Instant::now();
        let rpc = self.submit(cmd)?;
        self.first.get_or_insert(wall);
        self.orders.push(Order {
            step,
            side,
            may_fill: how != How::PostOnly,
            cid,
            wire: wire.to_string(),
            vid: None,
            rpc,
            link: Rc::clone(&self.link),
            sent,
            answered: None,
            heard: None,
            had: false,
            rested: None,
            read_open: None,
            traded: Decimal::ZERO,
            fills: BTreeMap::new(),
            cancelled: None,
            end: None,
            doubted: None,
        });
        // For the owner, should the program be killed: on the terminal alone.
        self.report.line(format_args!(
            "SENT an order of step {step}, client id {wire}"
        ));
        Ok(self.orders.len() - 1)
    }

    /// The answer to the place of order `i`: none within the request's deadline leaves it in doubt.
    async fn answer(&mut self, i: usize) -> Did<SubmitOutcome> {
        let rpc = self.orders[i].rpc;
        let within = RPC + Duration::from_secs(5);
        let outcome = self.wait(within, |run| run.link.borrow().outcome_of(rpc));
        let outcome = outcome.await?.unwrap_or(SubmitOutcome::Unknown);
        let order = &mut self.orders[i];
        let took = order.sent.elapsed();
        let ended = |reason: String| End {
            by: By::Refused,
            snapshot: false,
            reason,
            at: Instant::now(),
            grvt: None,
        };
        let over = match &outcome {
            SubmitOutcome::Unknown => None,
            SubmitOutcome::NotSent(why) => Some(ended(format!("not sent: {why:?}"))),
            SubmitOutcome::Rejected(r) => {
                order.answered = Some(took);
                Some(ended(format!("refused: {:?}{}", r.kind, code(r))))
            }
            _ => {
                order.answered = Some(took);
                None
            }
        };
        // What GRVT's own row said stands: an end it gave, and that the order rests.
        if let Some(over) = over.filter(|_| order.end.is_none()) {
            if order.rested.is_some() {
                order.doubted = Some(over.by);
            } else {
                order.end = Some(over);
            }
        }
        Ok(outcome)
    }

    /// Places a post-only buy under the touch read now, which must rest: accepted, and seen open.
    async fn rest(&mut self, step: &'static str) -> Did<usize> {
        let touch = self.touch().await?;
        self.rest_at(step, touch).await
    }

    async fn rest_at(&mut self, step: &'static str, touch: Touch) -> Did<usize> {
        let px = self.resting(touch)?;
        let i = self.place(step, How::PostOnly, px, self.qty)?;
        self.accepted(i).await?;
        #[cfg(test)]
        if TWICE.get() {
            self.place(step, How::PostOnly, px, self.qty)?;
        }
        // Its event may have been lost with the reading socket, which has 30 s to come back.
        let until = Instant::now() + PATIENCE + LOOK;
        loop {
            let seen = self.wait(LOOK, |run| {
                let order = &run.orders[i];
                (order.rested.is_some() || order.end.is_some()).then_some(())
            });
            if seen.await?.is_some() {
                break;
            }
            match self.look(i).await {
                Ok(true) => break,
                Err(miss) if Instant::now() >= until => {
                    return Err(format!("the order's event did not come, and {miss}").into());
                }
                _ if Instant::now() >= until => break,
                _ => {}
            }
        }
        let order = &self.orders[i];
        if order.end.is_some() || order.rested.is_none() {
            return Err("the order was accepted and does not rest".into());
        }
        self.report.fact(format_args!(
            "a buy rests: answered after {}, its event on the reading socket after {}",
            took(order.answered),
            took(order.heard)
        ));
        // Said once the order is known to rest: from here only its end ends it.
        self.report.line(format_args!("RESTING"));
        Ok(i)
    }

    /// The place of order `i`, answered and accepted.
    async fn accepted(&mut self, i: usize) -> Did {
        match self.answer(i).await? {
            SubmitOutcome::Accepted { .. } => Ok(()),
            SubmitOutcome::Unknown => {
                Err("a place was not answered: it may rest, and is not sent again".into())
            }
            SubmitOutcome::Rejected(r) => {
                Err(format!("a place was refused: {:?}{}", r.kind, code(&r)).into())
            }
            other => Err(format!("a place: {other:?}").into()),
        }
    }

    /// Sends the cancel of order `i`, by GRVT's id once it is known and by ours until then.
    fn send_cancel(&mut self, i: usize) -> Did<RpcId> {
        let cid = self.orders[i].cid;
        let built = {
            let mut link = self.link.borrow_mut();
            let caps = link.caps().clone();
            let permit = link.reg().cancellable(cid);
            permit
                .map(|p| p.cancel(&caps))
                .map_err(|e| self.says("no cancel can be built", &format!("{e:?}")))?
        };
        let CancelChoice::Send(cmd) = built else {
            return Err("the order has no name to cancel it by yet".into());
        };
        let rpc = self.submit(cmd)?;
        self.orders[i].cancelled = Some(Instant::now());
        Ok(rpc)
    }

    /// Cancels order `i`, and waits for the answer and the order's end.
    async fn cancel(&mut self, i: usize) -> Did {
        let sent = Instant::now();
        let rpc = self.send_cancel(i)?;
        let within = RPC + Duration::from_secs(5);
        let outcome = self.wait(within, |run| run.link.borrow().outcome_of(rpc));
        match outcome.await? {
            Some(SubmitOutcome::Accepted { .. }) => {}
            Some(SubmitOutcome::Rejected(r)) => {
                return Err(format!("a cancel was refused: {:?}{}", r.kind, code(&r)).into());
            }
            _ => return Err("a cancel was not answered".into()),
        }
        let answered = sent.elapsed();
        if !self.ended(i, Instant::now() + PATIENCE).await? {
            return Err("a cancelled order was not seen to end in 30 s".into());
        }
        let end = self.orders[i].end.as_ref().expect("just seen");
        self.report.fact(format_args!(
            "its cancel was answered after {} ms, and its end came after {} ms: {}",
            answered.as_millis(),
            end.at.saturating_duration_since(sent).as_millis(),
            end.reason
        ));
        Ok(())
    }

    /// Reads order `i` by its id, and in the order history when GRVT finds no order by an id it gave: whether
    /// it was found.
    async fn look(&mut self, i: usize) -> Result<bool, Miss> {
        let named = self.orders[i].named();
        let asked = Instant::now();
        if let Some(row) = self.reader.order(&named).await? {
            // It rested when it was asked for; that it does as the answer comes is not known.
            let whose = self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid));
            let another = match whose {
                Whose::Ours(found) => found != i,
                // It was asked for by our id, whole, so a rounded one in the answer is that.
                Whose::Unsure => row.is_of(&self.orders[i].wire) != Same::Perhaps,
                Whose::Other => true,
            };
            if another {
                // It is not what was asked for, and open it is still there.
                self.note_row(&row, asked, Seen::History);
                return Err(Miss::Odd("it is of another order".to_owned()));
            }
            self.note_ours(i, &row, asked, Seen::ById);
            return Ok(true);
        }
        let order = &self.orders[i];
        let traded = !order.traded().is_zero();
        let (over, refused) = {
            let link = order.link.borrow();
            let unheard = link.registry().held_unheard();
            let record = link.registry().get(order.cid);
            // One the registry only gave up on is not over.
            let over = |state| match state {
                OrdState::Terminal(TerminalKind::Lost) => false,
                state => state.is_terminal(),
            };
            let ended = record.is_some_and(|r| over(r.state()))
                && unheard.iter().all(|held| held.cid != order.cid);
            let refused = |r: &OrderRecord| {
                matches!(r.state(), OrdState::Terminal(TerminalKind::Rejected(_)))
            };
            (ended, record.is_some_and(refused))
        };
        let mut found = false;
        if order.vid.is_some() {
            let from = self.from();
            let asked = Instant::now();
            let rows = self.reader.order_history(from).await?;
            for row in rows {
                if self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid)) == Whose::Ours(i) {
                    self.note_ours(i, &row, asked, Seen::History);
                    found = true;
                }
            }
        }
        // One GRVT showed open since it was taken for over ends by its own row alone.
        if self.orders[i].end.is_none() && self.orders[i].doubted.is_none() && over {
            // The session's codec ends an order GRVT never named only as decision 0198 says, or on a refusal
            // that came late, and any other only on GRVT's own word.
            let (by, reason) = match self.orders[i].had || traded {
                false if refused => (By::Refused, "refused after its answer was due"),
                false => (By::Never, "GRVT never had it (decision 0198)"),
                true => (By::Session, "ended, as the session alone heard"),
            };
            self.orders[i].end = Some(End {
                by,
                snapshot: false,
                reason: reason.to_owned(),
                at: Instant::now(),
                grvt: None,
            });
        }
        Ok(found)
    }

    /// Waits for the end of order `i` until `until`, by its event, and by reading it every few seconds.
    async fn ended(&mut self, i: usize, until: Instant) -> Did<bool> {
        self.ended_reading(i, until, LOOK).await
    }

    /// As [`Self::ended`], reading it every `pace`.
    async fn ended_reading(&mut self, i: usize, until: Instant, pace: Duration) -> Did<bool> {
        loop {
            let slice = pace.min(until.saturating_duration_since(Instant::now()));
            let end = self.wait(slice, |run| run.orders[i].end.as_ref().map(|_| ()));
            if end.await?.is_some() {
                return Ok(true);
            }
            // One that cannot be read is read again: its event may still come.
            let _ = self.look(i).await;
            self.absorb();
            if self.orders[i].end.is_some() {
                return Ok(true);
            }
            if Instant::now() >= until {
                return Ok(false);
            }
        }
    }

    // -- comparing

    /// Where the histories are read from.
    fn from(&self) -> i64 {
        let first = self.first.unwrap_or_else(|| (self.wall)());
        first.0 - BEFORE_FIRST.as_nanos() as i64
    }

    /// Reads the lists until each agrees with the stream; one that does not in 30 s ends the steps.
    async fn compare(&mut self) -> Did {
        if self.agree(PATIENCE).await? {
            return Ok(());
        }
        Err("a list still disagrees with the stream, or was not read, after 30 s".into())
    }

    /// Reads the open orders, the positions and, once anything traded, the fills until each agrees with what
    /// the stream said, for at most `within`: whether they all did. How far behind each ran is timed from the
    /// last thing it must show, and counts only when a reading showed it behind.
    async fn agree(&mut self, within: Duration) -> Did<bool> {
        self.absorb();
        let since = self.since.take();
        let until = Instant::now() + within;
        let mut lists = vec![OPEN_ORDERS, POSITIONS];
        if self.orders.iter().any(|o| !o.fills.is_empty()) {
            lists.push(FILLS);
        }
        let mut behind = BTreeSet::new();
        loop {
            for list in lists.clone() {
                let agrees = self.reads_right(list).await;
                self.absorb();
                self.halted()?;
                let late = since.map_or(Duration::ZERO, |at| at.elapsed());
                match agrees {
                    Ok(true) => {
                        lists.retain(|other| *other != list);
                        if since.is_some() {
                            let took = if behind.contains(list) {
                                late
                            } else {
                                Duration::ZERO
                            };
                            self.report.lag(list, Some(took));
                        }
                    }
                    Ok(false) => {
                        behind.insert(list);
                    }
                    Err(miss) => self.report.line(format_args!("NOTE {list}: {miss}")),
                }
            }
            if lists.is_empty() {
                return Ok(true);
            }
            if Instant::now() >= until {
                for list in &lists {
                    if let (Some(at), true) = (since, behind.contains(list)) {
                        self.report.missed(list, at.elapsed());
                    }
                }
                return Ok(false);
            }
            self.wait(Duration::from_millis(250), |_| None::<()>)
                .await?;
        }
    }

    /// Whether one reading of `list` shows exactly what the stream said. What is not the run's is noted.
    async fn reads_right(&mut self, list: &str) -> Result<bool, Miss> {
        match list {
            OPEN_ORDERS => {
                let asked = Instant::now();
                let rows = self.reader.open_orders().await?;
                let mut shown = BTreeSet::new();
                let mut unsure = false;
                self.still_listed.clear();
                for row in &rows {
                    match self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid)) {
                        Whose::Ours(i) => {
                            shown.insert(i);
                            // It may lag, so it says nothing of when an order rested: only that one taken for
                            // over may not be.
                            if self.orders[i].end.is_some() {
                                self.note_ours(i, row, asked, Seen::List);
                            }
                            if self.orders[i]
                                .end
                                .as_ref()
                                .is_some_and(|end| end.by.its_row())
                            {
                                self.still_listed.push(i);
                            }
                        }
                        whose => {
                            unsure |= whose == Whose::Unsure;
                            self.note_row(row, asked, Seen::List);
                        }
                    }
                }
                Ok(!unsure && shown == self.left().into_iter().collect())
            }
            POSITIONS => {
                let rows = self.reader.positions().await?;
                let ours = self.spec.venue_symbol.as_wire();
                let mut size = Decimal::ZERO;
                for row in rows {
                    if row.inst == ours {
                        size += row.size;
                    } else {
                        self.foreign_positions.insert(row.inst);
                    }
                }
                Ok(size == self.held())
            }
            _ => {
                let rows = self.reader.fill_history(self.from()).await?;
                let now = Instant::now();
                let mut shown = BTreeSet::new();
                for row in &rows {
                    shown.insert(row.id.clone());
                    // One the stream did not tell counts all the same.
                    self.note_fill(row, now, false);
                }
                let mut told = self.orders.iter().flat_map(|o| o.fills.keys());
                Ok(told.all(|id| shown.contains(id)))
            }
        }
    }

    // -- the steps

    /// The steps in order, ending at the first that cannot be followed by the next.
    async fn steps(&mut self) {
        const STEPS: [&str; 11] = [
            "account",
            "1-open",
            "2-expiry",
            "3-race",
            "4-cancel",
            "5-cross",
            "6-fill",
            "7-drop",
            "8-timer",
            "9-timer",
            "10-history",
        ];
        for step in STEPS {
            self.report.begin(step);
            let did = match step {
                "account" => self.account().await,
                "1-open" => self.first_session().await,
                "2-expiry" => self.expiry(step).await,
                "3-race" => self.race(step).await,
                "4-cancel" => self.by_id(step).await,
                "5-cross" => self.cross(step).await,
                "6-fill" => self.fill(step).await,
                "7-drop" => self.drop_and_find(step).await,
                "8-timer" => self.timer_after_refresh(step).await,
                "9-timer" => self.timer_before_refresh(step).await,
                _ => self.histories().await,
            };
            self.absorb();
            let did = did.and_then(|came| self.halted().map(|()| came));
            match did {
                Ok(came) => self.report.end(came),
                Err(Halt(why)) => {
                    // A step may name the refusal itself; what it means for the run is said beside it.
                    let barred = self.wire.borrow().barred.why();
                    let why = match barred.filter(|barred| *barred != why) {
                        Some(barred) => format!("{why}: {barred}"),
                        None => why,
                    };
                    self.report.end(Came::Failed(why.clone()));
                    self.report.early = Some(format!("in {step}: {why}"));
                    return;
                }
            }
        }
    }

    /// The sub-account read, and empty; the size checked at every price the steps would use; the caps fixed
    /// in lots and the client ids minted. No order-entry session is open, so no timer is set.
    async fn account(&mut self) -> Did<Came> {
        self.reader.open().await?;
        let orders = self
            .reader
            .open_orders()
            .await
            .map_err(|miss| format!("the open orders: {miss}"))?;
        let positions = self
            .reader
            .positions()
            .await
            .map_err(|miss| format!("the positions: {miss}"))?;
        for row in &orders {
            self.note_row(row, Instant::now(), Seen::List);
        }
        for row in &positions {
            self.foreign_positions.insert(row.inst.clone());
        }
        if !orders.is_empty() || !positions.is_empty() {
            return Err(format!(
                "the sub-account is not empty: {} open order{} and {} position{}. No order-entry \
                 session is opened and no timer is set",
                orders.len(),
                plural(orders.len()),
                positions.len(),
                plural(positions.len())
            )
            .into());
        }
        self.report.fact(format_args!(
            "the sub-account holds no open order and no position"
        ));

        let touch = self.touch().await?;
        let (low, high) = (self.resting(touch)?, self.crossing(touch, Side::Buy)?);
        for px in [low, high] {
            if let Err(why) = sizes::fits(&self.spec, self.qty, px, self.room()) {
                self.say_sizes(low, high);
                return Err(format!("--size: {why}").into());
            }
            self.admitted(Side::Buy, px, self.qty)?;
        }
        self.report.fact(format_args!(
            "the size fits at every price the steps would use now"
        ));
        let price = self.spec.price_grid.px_of(high);
        let price = price
            .and_then(|px| px.to_decimal())
            .ok_or("the price is off the grid")?;
        let step = self.spec.size_step.get() * self.spec.multiplier;
        self.caps = MarketCapsConfig {
            inventory: Some(cap_lots(self.opts.inventory_cap_usd, price, step)),
            resting: Some(cap_lots(self.opts.resting_cap_usd, price, step)),
        };
        #[cfg(test)]
        if ONE_LOT.get() {
            self.caps.resting = Lots::new(1);
        }

        // The ids of the whole run, their mark kept on disk before any is used.
        let lease = self.ns_lease.take().ok_or("no namespace lease")?;
        let start = (self.wall)();
        let mut mint = CidMint::new(lease, self.order_caps.client_id, self.persisted, 0, start);
        let ids: Result<Vec<_>, _> = (0..IDS).map(|_| mint.mint()).collect();
        let ids = ids.map_err(|e| self.says("no client id", &format!("{e:?}")))?;
        let kept = self.hwm.write(mint.high_water());
        kept.map_err(|e| self.says("the client ids' mark could not be kept on disk", &e))?;
        self.ids = ids.into_iter();
        self._mint = Some(mint);
        Ok(Came::Ok)
    }

    async fn first_session(&mut self) -> Did<Came> {
        self.open(None, None).await?;
        Ok(Came::Ok)
    }

    /// Step 2: a buy rests until its own expiry, the timer kept alive.
    async fn expiry(&mut self, step: &'static str) -> Did<Came> {
        let refreshes = self.wire.borrow().count;
        let i = self.rest(step).await?;
        let due = self.orders[i].sent + self.opts.short_expiry;
        self.compare().await?;
        if !self.ended(i, due + OVERDUE).await? {
            return Err("the order was still open 30 s after its expiry".into());
        }
        let end = self.orders[i].end.clone().expect("just seen");
        let refreshes = self.wire.borrow().count - refreshes;
        self.report.fact(format_args!(
            "the order ended {}: {} (refreshes of the timer meanwhile: {refreshes})",
            against(end.at, due, "its expiry"),
            end.reason
        ));
        self.compare().await?;
        if end.reason != "EXPIRED" || end.at < due {
            return Ok(Came::Failed(
                "the order did not end by its expiry, at its expiry".to_owned(),
            ));
        }
        Ok(Came::Ok)
    }

    /// Step 3: a buy, and its cancel by our id sent without waiting for the answer. Either may win, and
    /// either may go unanswered; an order GRVT shows no trace of is waited out (decision 0198).
    async fn race(&mut self, step: &'static str) -> Did<Came> {
        let touch = self.touch().await?;
        let px = self.resting(touch)?;
        let i = self.place(step, How::PostOnly, px, self.qty)?;
        let cancel = self.send_cancel(i)?;
        let placed = self.answer(i).await?;
        let within = RPC + Duration::from_secs(5);
        let cancelled = self.wait(within, |run| run.link.borrow().outcome_of(cancel));
        let cancelled = cancelled.await?.unwrap_or(SubmitOutcome::Unknown);
        self.report.fact(format_args!(
            "the place was {}, its cancel sent at once {}",
            told(&placed),
            told(&cancelled)
        ));
        let until = self.orders[i].sent + self.opts.short_expiry + NEVER_HAD;
        if !self.ended(i, until).await? {
            return Err("the order was not seen to end, nor shown never to have been there".into());
        }
        let order = &self.orders[i];
        let end = order.end.as_ref().expect("just seen");
        let won = raced(&placed, end, order.rested.is_some())?;
        self.report.fact(format_args!(
            "{won} ({}, {} ms after it was sent)",
            end.reason,
            (end.at - order.sent).as_millis()
        ));
        self.compare().await?;
        Ok(Came::Ok)
    }

    /// Step 4: a buy rests and is cancelled by GRVT's id, in a session under the long expiry.
    async fn by_id(&mut self, step: &'static str) -> Did<Came> {
        self.close().await;
        self.cfg
            .insert(KEY_ORDER_EXPIRY, &millis(self.opts.long_expiry));
        self.open(None, None).await?;
        let i = self.rest(step).await?;
        self.compare().await?;
        self.cancel(i).await?;
        self.compare().await?;
        Ok(Came::Ok)
    }

    /// Step 5: a post-only buy that would cross.
    async fn cross(&mut self, step: &'static str) -> Did<Came> {
        let touch = self.touch().await?;
        let px = self.crossing(touch, Side::Buy)?;
        let i = self.place(step, How::PostOnly, px, self.qty)?;
        match self.answer(i).await? {
            SubmitOutcome::Rejected(r) if r.kind != RejectKind::PostOnlyWouldCross => {
                let why = format!("{:?}{}", r.kind, code(&r));
                return Err(format!("a post-only buy was refused, not for crossing: {why}").into());
            }
            SubmitOutcome::Rejected(r) => {
                self.report.fact(format_args!(
                    "a post-only buy that would cross was refused after {}: {:?}{}",
                    took(self.orders[i].answered),
                    r.kind,
                    code(&r)
                ));
            }
            SubmitOutcome::Accepted { .. } => {
                if !self.ended(i, Instant::now() + AT_ONCE).await? {
                    return Err("a post-only buy that would cross was accepted and rests".into());
                }
                let end = self.orders[i].end.as_ref().expect("just seen");
                self.report.fact(format_args!(
                    "a post-only buy that would cross was accepted, and ended {} ms after it was sent: {}",
                    (end.at - self.orders[i].sent).as_millis(),
                    end.reason
                ));
                if end.reason != "FAIL_POST_ONLY" {
                    return Err("a post-only buy ended, not for crossing".into());
                }
            }
            other => {
                return Err(
                    format!("a post-only buy that would cross was {}", told(&other)).into(),
                );
            }
        }
        self.compare().await?;
        Ok(Came::Ok)
    }

    /// Step 6: a buy that takes, then its close. From the buy on, nothing but the close's own limits stops
    /// it: Ctrl-C waits.
    async fn fill(&mut self, step: &'static str) -> Did<Came> {
        if !self.opts.allow_fill {
            return Ok(Came::NotRun("--allow-fill was not given".to_owned()));
        }
        let touch = self.touch().await?;
        let px = self.crossing(touch, Side::Buy)?;
        let i = self.place(step, How::Take, px, self.qty)?;
        self.steady = true;
        let did = self.filled(i).await;
        self.steady = false;
        let came = did?;
        self.compare().await?;
        Ok(came)
    }

    async fn filled(&mut self, i: usize) -> Did<Came> {
        self.accepted(i).await?;
        if !self.whole(i).await? {
            return Err("a buy IOC was not seen to end".into());
        }
        if self.orders[i].traded().is_zero() {
            return Ok(Came::Failed("the buy IOC bought nothing".to_owned()));
        }
        self.report.fact(format_args!(
            "a buy IOC filled {}: answered after {}, its event after {}, {} trade{}",
            self.part(i),
            took(self.orders[i].answered),
            took(self.orders[i].heard),
            self.orders[i].fills.len(),
            plural(self.orders[i].fills.len())
        ));
        self.report.line(format_args!("BOUGHT"));
        // How far behind the lists run is seen only while there is something to show.
        self.agree(HOLD).await?;
        self.flatten("6-fill").await?;
        Ok(Came::Ok)
    }

    /// Whether order `i` filled whole, in words.
    fn part(&self, i: usize) -> &'static str {
        let whole = Decimal::from(self.qty.get()) * self.spec.size_step.get();
        if self.orders[i].traded() == whole {
            "whole"
        } else {
            "in part"
        }
    }

    /// Waits for the end of IOC `i` here and in the registry, every fill GRVT's count states heard.
    async fn whole(&mut self, i: usize) -> Did<bool> {
        if !self.ended(i, Instant::now() + PATIENCE).await? {
            return Ok(false);
        }
        let cid = self.orders[i].cid;
        let settled = self.wait(PATIENCE, |run| {
            let link = run.link.borrow();
            let record = link.registry().get(cid)?;
            let whole = record.cum_fills() >= record.cum_venue();
            (record.state().is_terminal() && whole).then_some(())
        });
        Ok(settled.await?.is_some())
    }

    /// Closes what the open session's registry holds, by at most [`CLOSES`] reduce-only IOCs over the run
    /// (0200 item 10). An error says why the position is the owner's to close.
    async fn flatten(&mut self, step: &'static str) -> Did {
        while self.inventory() > 0 {
            if self.wire.borrow().barred.region {
                return Err("GRVT takes no order from where this runs: a position is left".into());
            }
            if self.closes == CLOSES {
                return Err("three closing orders did not close the position".into());
            }
            let qty = Lots::new(self.inventory()).ok_or("the position is not a size")?;
            let touch = self.touch().await?;
            let px = self.crossing(touch, Side::Sell)?;
            let least = self.spec.min_notional.map(|least| least.nanos);
            let least = least.and_then(|n| Decimal::try_from_i128_with_scale(n, 9).ok());
            let none = Room {
                fall_bps: 0,
                through_bps: 0,
            };
            let worth = sizes::worth_after(&self.spec, qty, px, none);
            if worth < least {
                return Err(
                    "the position is worth less than GRVT's smallest order value: it cannot be closed \
                     with an order"
                        .into(),
                );
            }
            let i = self.place(step, How::Close, px, qty)?;
            self.closes += 1;
            self.accepted(i).await?;
            if !self.whole(i).await? {
                return Err("a closing order was not seen to end".into());
            }
            self.report.fact(format_args!(
                "a reduce-only sell IOC ended: answered after {}, its event after {}, the position is {}",
                took(self.orders[i].answered),
                took(self.orders[i].heard),
                if self.inventory() == 0 {
                    "closed"
                } else {
                    "not closed yet"
                }
            ));
        }
        Ok(())
    }

    /// Step 7: the socket dropped with a buy resting. Then, before the timer can run out, a new session as
    /// after a restart finds the order by its client id and cancels it.
    async fn drop_and_find(&mut self, step: &'static str) -> Did<Came> {
        let i = self.rest(step).await?;
        let count = self.wire.borrow().count;
        self.refreshed(count).await?;
        self.drop_session().await?;
        let dropped = Instant::now();
        if self.ended(i, dropped + AT_ONCE).await? {
            let end = self.orders[i].end.clone().expect("just seen");
            let after = end.at.saturating_duration_since(dropped);
            self.report.fact(format_args!(
                "the order ended {} ms after the connection dropped, long before the timer's time: {}",
                after.as_millis(),
                end.reason
            ));
            // GRVT's page does not say which reason a cancel at a plain drop carries, so any cancel of the
            // client's side is taken for the drop's, and no other end is.
            let drops = matches!(cause(&end.reason), Cause::Cancel | Cause::Client);
            if !end.by.its_row() || !drops {
                return Err(format!(
                    "the order ended after the connection dropped, and not by a cancel that may be the \
                     drop's: {}",
                    end.reason
                )
                .into());
            }
            self.report.fact(format_args!(
                "not shown: that a new session finds an order by its client id after a restart, since GRVT \
                 had cancelled it"
            ));
            self.cancels_on_drop = Some((after, end.reason));
            self.compare().await?;
            return Ok(Came::Ok);
        }
        self.report.fact(format_args!(
            "GRVT did not cancel the order in the {} s after the connection dropped",
            AT_ONCE.as_secs()
        ));
        self.open(None, Some(i)).await?;
        let cid = self.orders[i].cid;
        let mut asked: Option<Instant> = None;
        let until = Instant::now() + PATIENCE;
        loop {
            let holds = |run: &Run<'a>| {
                let link = run.link.borrow();
                link.registry().get(cid).map(|_| ())
            };
            if self.wait(Duration::from_secs(1), holds).await?.is_some() {
                break;
            }
            if Instant::now() >= until {
                return Err("the new session did not find the order by its client id".into());
            }
            // The list it was read from may lag.
            if asked.is_none_or(|at| at.elapsed() >= LOOK) {
                asked = Some(Instant::now());
                let orders = self.orders()?;
                let _ = self.link.borrow_mut().resync(&orders);
            }
        }
        self.orders[i].link = Rc::clone(&self.link);
        self.report.fact(format_args!(
            "a new session, on a registry that knew nothing, found the order by its client id"
        ));
        self.cancel(i).await?;
        self.compare().await?;
        Ok(Came::Ok)
    }

    /// What steps 8 and 9 come to when GRVT cancels as the connection drops.
    fn not_shown(&self) -> Option<Came> {
        self.cancels_on_drop.as_ref().map(|_| {
            Came::NotRun(
                "not shown: GRVT cancels as the connection drops, so the timer never ends an order"
                    .to_owned(),
            )
        })
    }

    /// Step 8: the timer runs out over an order that was open at the last refresh.
    async fn timer_after_refresh(&mut self, step: &'static str) -> Did<Came> {
        if let Some(came) = self.not_shown() {
            return Ok(came);
        }
        let i = self.rest(step).await?;
        let count = self.wire.borrow().count;
        self.refreshed(count).await?;
        let set = self.drop_session().await?;
        self.runs_out(step, i, set).await
    }

    /// Step 9: the timer, set again in a new session, runs out over an order placed after its last refresh.
    async fn timer_before_refresh(&mut self, step: &'static str) -> Did<Came> {
        if let Some(came) = self.not_shown() {
            return Ok(came);
        }
        self.open(None, None).await?;
        let count = self.wire.borrow().count;
        self.refreshed(count).await?;
        let count = self.wire.borrow().count;
        let i = self.rest(step).await?;
        if self.wire.borrow().count != count {
            return Err("the timer was set again before the order was seen to rest".into());
        }
        let set = self.drop_session().await?;
        if set.0 > self.orders[i].sent {
            return Err("the timer was set again after the order was sent".into());
        }
        self.runs_out(step, i, set).await
    }

    async fn runs_out(
        &mut self,
        step: &'static str,
        i: usize,
        (set, set_wall): (Instant, WallNs),
    ) -> Did<Came> {
        let length = self.opts.timer;
        self.report.line(format_args!(
            "WAITING up to {} s for the timer",
            (length + OVERDUE).as_secs()
        ));
        // Read often around its time: should the stream say nothing of the end, only a reading after that time
        // that still shows the order open tells that the timer did not end it before. One is asked for at
        // that time, and none just before it, so that it does not wait for its turn.
        let due = set + length;
        if !self.ended(i, due - Duration::from_secs(2)).await?
            && !self.ended_reading(i, due - ORDER_PACE, ORDER_PACE).await?
        {
            let ended = |run: &Run<'a>| run.orders[i].end.as_ref().map(|_| ());
            let left = due.saturating_duration_since(Instant::now());
            if self.wait(left, ended).await?.is_none() {
                let _ = self.look(i).await;
                self.ended_reading(i, due + OVERDUE, ORDER_PACE).await?;
            }
        }
        // A reading may be ahead of the event, which says more.
        self.wait(SETTLE, |run| {
            let end = run.orders[i].end.as_ref();
            end.is_none_or(|end| end.by == By::Stream).then_some(())
        })
        .await?;
        let order = &self.orders[i];
        let verdict = fired(order.end.as_ref(), order.read_open, set, length);
        let grvt = order.end.as_ref().and_then(|end| end.grvt);
        let grvt = grvt.map(|at| (at - set_wall.0) / 1_000_000);
        let late = match &verdict {
            Fired::Late(late) => {
                self.report.fact(format_args!(
                    "the timer cancelled the order {} ms after its time",
                    late.as_millis()
                ));
                Some(*late)
            }
            Fired::By(late) => {
                self.report.fact(format_args!(
                    "the timer cancelled the order, first read ended {} ms after its time",
                    late.as_millis()
                ));
                Some(*late)
            }
            Fired::No(why) => {
                self.report.fact(format_args!("{why}"));
                None
            }
        };
        if let Some(ms) = grvt {
            self.report.fact(format_args!(
                "GRVT's own time for the end is {ms} ms after this machine's when the last refresh was sent; \
                 the timer's length is {} ms",
                length.as_millis()
            ));
        }
        self.timers.push(json!({
            "step": step,
            "length_ms": length.as_millis() as u64,
            "fired": late.is_some(),
            "late_ms": late.map(|l| l.as_millis() as u64),
            "seen_by": match &verdict { Fired::Late(_) => "its event", Fired::By(_) => "a reading", _ => "nothing" },
            "grvt_ms_after_refresh": grvt,
        }));
        if let Fired::No(why) = verdict {
            return Err(why.into());
        }
        self.compare().await?;
        Ok(Came::Ok)
    }

    /// Step 10: the order history holds every order GRVT was seen to have, and the fill history every trade
    /// the run was told of. Either may lag, for 30 s.
    async fn histories(&mut self) -> Did<Came> {
        let until = Instant::now() + PATIENCE;
        let from = self.from();
        loop {
            let asked = Instant::now();
            let orders = self.reader.order_history(from).await;
            let fills = self.reader.fill_history(from).await;
            let missing = match (orders, fills) {
                (Ok(orders), Ok(fills)) => {
                    let now = Instant::now();
                    let mut shown = BTreeSet::new();
                    for row in &orders {
                        let whose = self.whose_row(row.vid.as_deref(), |cid| row.is_of(cid));
                        if let Whose::Ours(i) = whose {
                            shown.insert(i);
                        }
                        self.note_row(row, asked, Seen::History);
                    }
                    for row in &fills {
                        self.note_fill(row, now, false);
                    }
                    let had = (0..self.orders.len()).filter(|i| self.orders[*i].had);
                    let lost = had.filter(|i| !shown.contains(i)).count();
                    let ids: BTreeSet<&String> = fills.iter().map(|row| &row.id).collect();
                    let told = self.orders.iter().flat_map(|o| o.fills.keys());
                    let untold = told.filter(|id| !ids.contains(id)).count();
                    if lost + untold == 0 {
                        self.report.fact(format_args!(
                            "the order history holds every order GRVT was seen to have, and the fill \
                             history {}",
                            if fills.is_empty() {
                                "is empty, as nothing traded"
                            } else {
                                "every trade the run was told of"
                            }
                        ));
                        return Ok(Came::Ok);
                    }
                    format!(
                        "the histories lack {lost} order{} and {untold} trade{} after 30 s",
                        plural(lost),
                        plural(untold)
                    )
                }
                (Err(miss), _) | (_, Err(miss)) => format!("the histories: {miss}"),
            };
            if Instant::now() >= until {
                return Ok(Came::Failed(missing));
            }
            self.wait(Duration::from_secs(3), |_| None::<()>).await?;
        }
    }

    // -- Stop

    /// Always: nothing more is bought. Every order of the run is cancelled and read, a position closed where
    /// decision 0200 item 10 allows it, the session closed, and the account read until it says what is left.
    async fn stop(&mut self) {
        self.steady = true;
        self.stopping = true;
        self.report.begin("stop");
        self.absorb();
        let mut left = self.left();
        let mut cancelled = !left.is_empty();
        self.cancel_left(&left).await;
        // Those it still holds open are waited for below; one it finds open only now is cancelled too.
        self.look_again().await;
        let held = std::mem::take(&mut left);
        left = self.left();
        left.retain(|i| !held.contains(i));
        cancelled |= !left.is_empty();
        self.cancel_left(&left).await;
        if cancelled && self.left().is_empty() && self.unexplained() == 0 {
            self.report.fact(format_args!(
                "every order of the run was cancelled, or had ended"
            ));
        }
        self.absorb();
        let kept = self.close_position().await;
        // Whatever came of either, nothing more is sent, so that the timer runs out.
        self.link.borrow_mut().reg().kill(INST);
        self.close().await;
        if self.opened == 0 {
            self.report.fact(format_args!(
                "no order-entry session was opened: no order was sent and the timer was never set"
            ));
        } else {
            self.wait_out().await;
        }
        self.last_look(kept).await;
        for link in self.links.iter().chain([&self.link]) {
            // Only now does the market's lease go: until the last reading no other program of ours may
            // quote here.
            link.borrow_mut().reg().disarm(INST);
        }
        let problems = self.problems();
        if problems > 0 {
            self.report.fail(format!(
                "{problems} thing{} the session could not read or place (the NOTE lines on the terminal)",
                plural(problems)
            ));
        }
        self.report.end(Came::Ok);
        if self.opened > 0 {
            self.report.owner(format_args!(
                "wait {} s before you place an order by hand on the sub-account: until then the timer may \
                 still run out, and it cancels every order there",
                self.opts.timer.as_secs()
            ));
        }
    }

    /// Reads again every order taken for over on another word than its own row's, by its id and in the open
    /// orders, for at most 30 s until both could be: one GRVT shows open is left to cancel.
    async fn look_again(&mut self) {
        let unsaid = |i: &usize| {
            let end = self.orders[*i].end.as_ref();
            end.is_some_and(|end| !end.by.its_row())
        };
        let unsaid: Vec<usize> = (0..self.orders.len()).filter(unsaid).collect();
        let until = Instant::now() + PATIENCE;
        while !unsaid.is_empty() {
            let mut read = true;
            for &i in &unsaid {
                read &= self.look(i).await.is_ok();
            }
            read &= self.reads_right(OPEN_ORDERS).await.is_ok();
            self.absorb();
            // Where GRVT serves no one, no reading comes.
            if read || self.wire.borrow().barred.region || Instant::now() >= until {
                break;
            }
            let _ = self.wait(Duration::from_secs(1), |_| None::<()>).await;
        }
    }

    /// Cancels the orders `left`, on the registry that held the last of them. One whose registry holds it as
    /// over takes no cancel there: it is found by its client id on a registry that knew nothing, as after a
    /// restart, and cancelled on that.
    async fn cancel_left(&mut self, left: &[usize]) {
        let given_up = |i: &usize| {
            let order = &self.orders[*i];
            let link = order.link.borrow();
            let record = link.registry().get(order.cid);
            order.doubted.is_some() && record.is_none_or(|r| r.state().is_terminal())
        };
        let (given_up, held): (Vec<usize>, Vec<usize>) = left.iter().partition(|i| given_up(i));
        let mut did = Ok(());
        if let Some(&last) = held.last() {
            let link = Rc::clone(&self.orders[last].link);
            did = self.cancel_on(link, &held).await;
        }
        if !given_up.is_empty() {
            let fresh = link(self.caps, &self.keys, &self.order_caps, (self.wall)());
            let on_it = match fresh {
                Ok(fresh) => self.cancel_on(fresh, &given_up).await,
                Err(why) => Err(why.into()),
            };
            did = did.and(on_it);
        }
        if let Err(Halt(why)) = did {
            self.report.line(format_args!("NOTE {why}"));
        }
    }

    /// Cancels the orders `which` for at most 30 s, on the open session when it is on `link`, or on one
    /// opened for it there.
    async fn cancel_on(&mut self, link: Rc<RefCell<Link>>, which: &[usize]) -> Did {
        let live = self.live.as_ref();
        let usable = live.is_some_and(|l| l.ended.borrow().is_none() && l.down.is_none())
            && Rc::ptr_eq(&link, &self.link);
        if !usable {
            self.close().await;
            self.open(Some(link), None).await?;
        }
        let open = |run: &Run<'a>| -> Vec<usize> {
            let left = run.left().into_iter();
            left.filter(|i| which.contains(i)).collect()
        };
        let mut asked: Option<Instant> = None;
        let until = Instant::now() + PATIENCE;
        loop {
            for i in open(self) {
                let cid = self.orders[i].cid;
                if self.link.borrow().registry().get(cid).is_none() {
                    // Its session's own reading may have come too early.
                    if asked.is_some_and(|at| at.elapsed() >= LOOK)
                        && let Ok(orders) = self.orders()
                    {
                        asked = None;
                        let _ = self.link.borrow_mut().resync(&orders);
                    }
                    asked.get_or_insert_with(Instant::now);
                    continue;
                }
                self.orders[i].link = Rc::clone(&self.link);
                let again = Duration::from_secs(5);
                if self.orders[i]
                    .cancelled
                    .is_none_or(|at| at.elapsed() >= again)
                    && let Err(Halt(why)) = self.send_cancel(i)
                {
                    self.report.line(format_args!("NOTE {why}"));
                }
            }
            self.wait(Duration::from_secs(1), |run| {
                open(run).is_empty().then_some(())
            })
            .await?;
            for i in open(self) {
                let _ = self.look(i).await;
            }
            if open(self).is_empty() {
                return Ok(());
            }
            if Instant::now() >= until {
                return Err("an order of the run was not seen to end in 30 s of cancelling".into());
            }
        }
    }

    /// Closes the position where it may be: what kept it from being closed, when one is held.
    async fn close_position(&mut self) -> Option<String> {
        if self.held().is_zero() && self.inventory() == 0 {
            return None;
        }
        let why = if !self.opts.allow_fill {
            "--allow-fill was not given"
        } else if self.wire.borrow().barred.region {
            "GRVT takes no order from where this runs"
        } else if !self.left().is_empty() || self.unexplained() > 0 {
            "an order of the run is still open or in doubt"
        } else if self.filled_alone {
            "it was filled while no session was open"
        } else if self.live.as_ref().is_none_or(|live| live.stops) {
            "no session that may place is open"
        } else {
            // The owner's Flatten: from here the market takes only what reduces the position.
            let exit = self.link.borrow_mut().reg().flatten(INST, Leases::none());
            let did = match exit {
                Ok(_) => self.flatten("stop").await,
                Err(e) => Err(self.says("the market could not go to Exit", &format!("{e:?}"))),
            };
            return did.err().map(|Halt(why)| why);
        };
        Some(why.to_owned())
    }

    /// Reads every order not seen to have ended until it is, or until the timer's time has passed and 30 s
    /// more.
    async fn wait_out(&mut self) {
        let set = self.wire.borrow().set.map(|(at, _)| at);
        let from = set.or(self.closed_at).unwrap_or_else(Instant::now);
        let until = from + self.opts.timer + OVERDUE;
        if !self.left().is_empty() {
            self.report.line(format_args!(
                "WAITING up to {} s for the timer: an order of the run may still rest",
                until.saturating_duration_since(Instant::now()).as_secs() + 1
            ));
        }
        while !self.left().is_empty() && Instant::now() < until {
            for i in self.left() {
                let _ = self.look(i).await;
            }
            let over = |run: &Run<'a>| run.left().is_empty().then_some(());
            let _ = self.wait(Duration::from_secs(2), over).await;
        }
    }

    /// Reads the account until it agrees, for at most 30 s, and says what is left for the owner.
    async fn last_look(&mut self, kept: Option<String>) {
        let until = Instant::now() + PATIENCE;
        // The last reading of each: none when it could not be made.
        let (mut listed, mut positions);
        loop {
            let _ = self.wait(Duration::ZERO, |_| None::<()>).await;
            listed = self.reads_right(OPEN_ORDERS).await.ok();
            positions = self.reads_right(POSITIONS).await.ok();
            self.absorb();
            let agreed = listed == Some(true) && positions == Some(true);
            if agreed || Instant::now() >= until {
                break;
            }
            let _ = self.wait(Duration::from_secs(1), |_| None::<()>).await;
        }
        let symbol = &self.opts.symbol;

        for order in self.orders.iter().filter(|o| o.contradicted()) {
            self.report.fail(format!(
                "GRVT showed the order of step {} open, though its place was refused or GRVT was taken never \
                 to have had it",
                order.step
            ));
        }
        let left = self.left();
        for &i in &left {
            let order = &self.orders[i];
            let ago = |at: Instant| at.elapsed().as_secs();
            let seen = match order.rested {
                Some(at) => format!("it was last seen to rest {} s ago", ago(at)),
                None => "it was never seen to rest, and whether it does is unknown".to_owned(),
            };
            let said = format!(
                "an order of step {} on {symbol}, sent {} s ago, was not seen to end: {seen}. Look for it on \
                 GRVT's site and cancel it by hand (its client id is on the terminal)",
                order.step,
                ago(order.sent)
            );
            self.report.owner(format_args!("{said}"));
            self.report
                .line(format_args!("OWNER its client id is {}", order.wire));
        }
        if !left.is_empty() {
            self.report.fail(format!(
                "{} order{} of the run not seen to end",
                left.len(),
                plural(left.len())
            ));
        }
        for &i in &self.still_listed {
            let order = &self.orders[i];
            let reason = order.end.as_ref().map_or("", |end| end.reason.as_str());
            self.report.fail(format!(
                "GRVT disagrees with itself on the order of step {}: by its own row it ended ({reason}), and \
                 the last list of open orders that could be read still shows it",
                order.step
            ));
            self.report.owner(format_args!(
                "an order of step {} on {symbol} ended by GRVT's own word ({reason}), and its list of open \
                 orders still shows it. Look for it on GRVT's site, and cancel it by hand if it is there (its \
                 client id is on the terminal)",
                order.step
            ));
            self.report
                .line(format_args!("OWNER its client id is {}", order.wire));
        }
        let unsure = self.unexplained();
        if unsure > 0 {
            self.report.fail(format!(
                "{unsure} order{} that may be the run's seen open or trading, and not known for one of its own",
                plural(unsure)
            ));
            let markets: BTreeSet<&str> = self
                .maybe
                .values()
                .filter(|kept| !kept.gone)
                .map(|kept| &*kept.inst)
                .collect();
            self.report.owner(format_args!(
                "{unsure} order{} on {} may be the run's, and this program did not cancel {}: GRVT sent {} \
                 client id in a form that does not say. Look for {} on GRVT's site, and cancel by hand what \
                 rests there (GRVT's id is on the terminal)",
                plural(unsure),
                markets.into_iter().collect::<Vec<_>>().join(" and "),
                if unsure == 1 { "it" } else { "them" },
                if unsure == 1 { "its" } else { "each" },
                if unsure == 1 { "it" } else { "them" },
            ));
            for (vid, _) in self.maybe.iter().filter(|(_, kept)| !kept.gone) {
                self.report.line(format_args!(
                    "OWNER GRVT's id for one that may be the run's is {vid}"
                ));
            }
        }
        let all_ended = left.is_empty() && self.still_listed.is_empty() && unsure == 0;
        if all_ended && !self.orders.is_empty() {
            self.report
                .fact(format_args!("every order of the run was seen to end"));
        }

        let held = self.held();
        match positions {
            Some(true) if held.is_zero() => self.report.fact(format_args!(
                "the last reading shows no position on {symbol}, and what the run's orders filled adds up \
                 to nothing{}",
                if all_ended {
                    ""
                } else {
                    ", though not every one of them was seen to end"
                }
            )),
            Some(_) if held.is_zero() && self.foreign_positions.contains(symbol) => {}
            _ => {
                let what = match positions {
                    None => "is unknown: it could not be read",
                    Some(_) if held.is_zero() => {
                        "is not what the run's orders filled, which adds up to nothing"
                    }
                    Some(true) => "is held",
                    Some(false) => "is held by what the run's orders filled, and GRVT's list differs",
                };
                let why = kept.map_or(String::new(), |why| format!(" ({why})"));
                self.report.fail(format!("a position {what}{why}"));
                self.report.owner(format_args!(
                    "the position on {symbol} {what}{why}. Look at it on GRVT's site, and close what is \
                     there by hand"
                ));
            }
        }

        for (inst, ids) in &self.foreign_orders {
            let n = ids.len();
            let said = format!(
                "{n} order{} or trade{} on {inst} {} not the run's: this program did not touch {}",
                plural(n),
                plural(n),
                if n == 1 { "is" } else { "are" },
                if n == 1 { "it" } else { "them" }
            );
            self.report.owner(format_args!("{said}"));
        }
        for inst in &self.foreign_positions {
            let said =
                format!("a position on {inst} is not the run's: this program did not touch it");
            self.report.owner(format_args!("{said}"));
        }
        if listed.is_none() {
            self.report.fail(
                "the open orders could not be read at the end: whether another rests is unknown"
                    .to_owned(),
            );
            self.report.owner(format_args!(
                "the sub-account's open orders are unknown: look at them on GRVT's site"
            ));
        }
    }

    /// Prints what the links could not read or place, and counts it.
    fn problems(&self) -> usize {
        let mut count = 0;
        for link in self.links.iter().chain([&self.link]) {
            for note in link.borrow().notes() {
                let what = match note {
                    Note::Problem(why) | Note::ResyncRefused(why) => shown(why),
                    Note::Fill {
                        seen,
                        unexplained: true,
                        ..
                    } => shown(seen),
                    _ => continue,
                };
                count += 1;
                self.report.line(format_args!("NOTE {what}"));
            }
        }
        count
    }

    // -- the files

    fn finish(mut self) -> Result<Outcome, String> {
        let head = self.head();
        // Every handle on the journal goes, so that its writer ends.
        drop(self.journal.take());
        if let Some(Err(e)) = self.writing.take().map(|w| w.close()) {
            self.report
                .line(format_args!("NOTE the journal's writer: {e}"));
            self.report
                .fail("the journal was not written whole".to_owned());
        }
        let ok = self.report.ok();
        let write = |name: &str, text: String| {
            let path = self.opts.evidence_dir.join(name);
            fs::write(&path, text).map_err(|e| format!("{name}: {e}"))?;
            Ok::<_, String>(path)
        };
        let evidence = serde_json::to_string_pretty(&self.evidence(ok));
        let evidence = evidence.map_err(|e| format!("evidence.json: {e}"))?;
        write("evidence.json", evidence + "\n")?;
        let report = self.report.markdown("grvt_production", &head);
        let path = write("report.md", report)?;
        self.report.line(format_args!(
            "DONE {} report {}",
            if ok { "ok" } else { "failed" },
            path.display()
        ));
        Ok(Outcome { ok, report: path })
    }

    fn head(&self) -> Vec<String> {
        let mut head = vec![
            format!(
                "network: {}, under the adapter's production_probe (decision 0200); each session on a declared probe's registry, on the position GRVT's own list gave",
                whose(self.opts)
            ),
            format!("market: {}", self.opts.symbol),
            format!(
                "timer: {} s, set again every {} ms; {} refreshes were accepted",
                self.opts.timer.as_secs(),
                self.opts.quarter().as_millis(),
                self.wire.borrow().count
            ),
            format!(
                "order expiry: {} s in steps 2 and 3, {} s after them",
                self.opts.short_expiry.as_secs(),
                self.opts.long_expiry.as_secs()
            ),
            format!("order-entry sessions opened: {}", self.opened),
            format!(
                "how fine the readings are: a list is read at most every {} ms and an order at most every \
                 {} ms, so a lag below may be up to one round of readings shorter than it says",
                LIST_PACE.as_millis(),
                ORDER_PACE.as_millis()
            ),
            "you confirmed with --sole-trader what this program cannot check: nothing else trades the \
             sub-account or sets its timer, it holds no trigger order, no other sub-account spends the main \
             account's rate limits, and the API key may only trade"
                .to_owned(),
            "not shown by this run: what GRVT does with a used nonce; how long it keeps its histories beyond \
             the run; how the open list shows an untriggered stop order; what a short position looks like"
                .to_owned(),
        ];
        if self.orders.iter().all(|o| o.traded().is_zero()) {
            head.push(
                "not shown by this run, since nothing traded: anything of fills, fees and positions, how \
                 far their lists lag included"
                    .to_owned(),
            );
        }
        if let Some((_, reason)) = &self.cancels_on_drop {
            head.push(format!(
                "not shown by this run, since GRVT cancels as the connection drops ({reason}): the timer's \
                 own cancel, and that a new session finds an order by its client id after a restart"
            ));
        }
        head.push(
            "the journal beside this file holds account data, sizes and prices among it, and stays with \
             the owner"
                .to_owned(),
        );
        head
    }

    /// What a later decision rests on, with no id, price, size or amount.
    fn evidence(&self, ok: bool) -> Value {
        let ms = |of: Option<Duration>| of.map(|of| of.as_millis() as u64);
        let orders = self.orders.iter().map(|o| {
            json!({
                "step": o.step,
                "side": if o.side == Side::Buy { "buy" } else { "sell" },
                "answered_ms": ms(o.answered),
                "event_ms": ms(o.heard),
                "seen_to_rest": o.rested.is_some(),
                "traded": !o.traded().is_zero(),
                "ended_ms": ms(o.end.as_ref().map(|end| end.at - o.sent)),
                "end": o.end.as_ref().map(|end| end.reason.as_str()),
                "end_known_by": o.end.as_ref().map(|end| match end.by {
                    By::Stream => "its event",
                    By::Read => "a reading",
                    By::Session => "the session",
                    By::Refused => "the answer",
                    By::Never => "decision 0198",
                }),
            })
        });
        let lags = self.report.lags.iter().map(|(list, lag)| {
            json!({
                "list": list,
                "agreed": lag.agreed,
                "not_in_time": lag.never,
                "longest_behind_ms": lag.longest.as_millis() as u64,
            })
        });
        json!({
            "program": "grvt_production",
            "network": whose(self.opts),
            "market": self.opts.symbol,
            "ok": ok,
            "ended_early": self.report.early,
            "timer_s": self.opts.timer.as_secs(),
            "refreshes_accepted": self.wire.borrow().count,
            "sessions": self.opened,
            "cancels_as_the_connection_drops_ms": ms(self.cancels_on_drop.as_ref().map(|(after, _)| *after)),
            "cancels_as_the_connection_drops_reason": self.cancels_on_drop.as_ref().map(|(_, reason)| reason),
            "timer_runs": self.timers,
            "orders": orders.collect::<Vec<_>>(),
            "lists": lags.collect::<Vec<_>>(),
            "list_pace_ms": LIST_PACE.as_millis() as u64,
            "order_pace_ms": ORDER_PACE.as_millis() as u64,
        })
    }
}

fn took(of: Option<Duration>) -> String {
    of.map_or("no time known".to_owned(), |of| {
        format!("{} ms", of.as_millis())
    })
}

/// When something came against when it was due.
fn against(at: Instant, due: Instant, what: &str) -> String {
    if at >= due {
        format!("{} ms after {what}", (at - due).as_millis())
    } else {
        format!("{} ms before {what}", (due - at).as_millis())
    }
}

/// GRVT's code in a refusal, or the word of its list that it gives: never its message.
fn code(reject: &Reject) -> String {
    match reject.venue_code.as_deref() {
        None => String::new(),
        Some(code) if code.len() <= 6 && code.bytes().all(|b| b.is_ascii_digit()) => {
            format!(" (code {code})")
        }
        Some(reason) => format!(" ({})", word(reason)),
    }
}

fn told(outcome: &SubmitOutcome) -> String {
    match outcome {
        SubmitOutcome::Accepted { .. } => "accepted".to_owned(),
        SubmitOutcome::Rejected(r) => format!("refused, {:?}{}", r.kind, code(r)),
        SubmitOutcome::NotSent(why @ NotSentReason::RateBudget) => {
            format!("not sent for the run's own limits, {why:?}")
        }
        SubmitOutcome::NotSent(why) => format!("not sent, {why:?}"),
        SubmitOutcome::Unknown => "not answered".to_owned(),
    }
}

/// Whose the origins are: the adapter admitted them, so they are GRVT's production ones or this machine's.
pub(crate) fn whose(opts: &Options) -> &'static str {
    let host = opts.trade.split_once("://").map_or("", |(_, rest)| rest);
    let local = ["localhost", "127.", "[::1]"];
    if local.iter().any(|name| host.starts_with(name)) {
        "a loopback test stub, not GRVT"
    } else {
        "GRVT's PRODUCTION, real money"
    }
}

/// A registry declared a probe's place stages on this one market, which never arms any other seed (0148,
/// 0200 item 4), its ledger and its link.
fn link(
    caps: MarketCapsConfig,
    keys: &LeaseKeys,
    order_caps: &OrderCaps,
    now: WallNs,
) -> Result<Rc<RefCell<Link>>, String> {
    let caps = PreTradeCaps::new()
        .with_market(INST, caps)
        .map_err(|e| in_words("the caps", &format!("{e:?}")))?;
    let reg = Registry::with_caps(caps)
        .with_lease_keys(keys.clone())
        .for_cod_probe(CodProbeRun::owner_supervised_places(INST));
    let bounds = LedgerConfig {
        max_age: Duration::from_secs(4 * 3_600),
        max_entries: 10_000,
    };
    let ledger =
        FillLedger::new(bounds, now).map_err(|e| in_words("the fill ledger", &format!("{e:?}")))?;
    let ladder = ladder().map_err(|e| in_words("the Unknown ladder", &format!("{e:?}")))?;
    let link = Link::new(reg, ledger, order_caps.clone(), ladder);
    Ok(Rc::new(RefCell::new(link)))
}

/// The Unknown ladder's numbers. Its settle time never passes, so no order ends because a list of GRVT's
/// leaves it out (decision 0201 item 2).
fn ladder() -> Result<LadderConfig, LadderConfigError> {
    let secs = Duration::from_secs;
    LadderConfig::new(RPC + secs(1), Duration::MAX, secs(60), 2)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Decision 0201 item 2: on what the adapter declares, no absence ever counts.
    #[test]
    fn no_absence_ends_an_order() {
        let caps = fbc_venue_grvt::exec::caps().order;
        assert_eq!(ladder().unwrap().absence_settle(&caps), Duration::MAX);
    }

    /// 0200 item 8, at each side of the timer's time: an end known before it, or that may have come before it,
    /// never counts as the timer's.
    #[tokio::test(start_paused = true)]
    async fn the_timer_fired_only_when_nothing_else_can_have_been() {
        let length = Duration::from_secs(60);
        let set = Instant::now();
        let ms = |ms: u64| set + Duration::from_millis(ms);
        let end = |by, reason: &str, at| End {
            by,
            snapshot: false,
            reason: reason.to_owned(),
            at,
            grvt: None,
        };
        let judge = |end: Option<End>, rested| match fired(end.as_ref(), rested, set, length) {
            Fired::Late(late) => format!("late {}", late.as_millis()),
            Fired::By(late) => format!("by {}", late.as_millis()),
            Fired::No(_) => "no".to_owned(),
        };
        let told = |at| judge(Some(end(By::Stream, TIMER_FIRED, ms(at))), None);
        assert_eq!(told(59_999), "no");
        assert_eq!(told(60_000), "late 0");
        assert_eq!(told(60_700), "late 700");
        let read = |rested| judge(Some(end(By::Read, TIMER_FIRED, ms(60_300))), rested);
        assert_eq!(read(None), "no");
        assert_eq!(read(Some(ms(59_999))), "no");
        assert_eq!(read(Some(ms(60_000))), "by 300");
        let other = Some(end(By::Stream, "CLIENT_CANCEL", ms(60_700)));
        assert_eq!(judge(other, Some(ms(60_100))), "no");
        assert_eq!(judge(None, Some(ms(90_000))), "no");
        // In a snapshot first, and told by an event only later: when it ended is still not known.
        let snapshot_first = |read_open| {
            let mut end = end(By::Stream, TIMER_FIRED, ms(60_300));
            end.snapshot = true;
            judge(Some(end), read_open)
        };
        assert_eq!(snapshot_first(None), "no");
        assert_eq!(snapshot_first(Some(ms(60_100))), "by 300");
    }

    /// No order while another of the run's is open or in doubt, and no buy on a position or once it Stops.
    #[test]
    fn a_place_is_kept_back_by_an_open_order_or_a_position() {
        let flat = Decimal::ZERO;
        let one = Decimal::ONE;
        assert_eq!(kept_back(Side::Buy, 0, false, flat, 0), None);
        for side in [Side::Buy, Side::Sell] {
            let why = kept_back(side, 1, false, flat, 0).expect("kept back");
            assert!(why.contains("open or in doubt"), "{why}");
        }
        for (stopping, held, inventory) in [(true, flat, 0), (false, one, 0), (false, flat, 1)] {
            let why = kept_back(Side::Buy, 0, stopping, held, inventory).expect("kept back");
            assert!(why.contains("it buys nothing"), "{why}");
            // The order that closes a position is a sell.
            assert_eq!(kept_back(Side::Sell, 0, stopping, held, inventory), None);
        }
    }

    /// Each row that may be the run's needs an order of its own that the run waits for.
    #[test]
    fn an_order_the_run_waits_for_explains_one_row() {
        let left = |rows: &[u8], waits: &[u8]| {
            unexplained(rows.iter(), waits.to_vec(), |row, order| **row == *order)
        };
        assert_eq!(left(&[], &[1]), 0);
        assert_eq!(left(&[1], &[1]), 0);
        assert_eq!(left(&[1], &[]), 1);
        assert_eq!(left(&[1], &[2]), 1);
        assert_eq!(left(&[1, 1], &[1]), 1);
        assert_eq!(left(&[1, 1], &[2, 1, 1]), 0);
    }

    /// GRVT's id says whose a row is, before ours: orders of one run whose client ids a reader cannot tell
    /// apart as numbers are not taken for each other.
    #[test]
    fn a_row_is_matched_by_grvts_id_before_ours() {
        let ours = [(Some("0xa"), "1"), (None, "2"), (None, "3")];
        let of = |vid, same: [Same; 3]| {
            order_of(ours.iter().copied(), vid, |wire| {
                same[wire.parse::<usize>().expect("a number") - 1]
            })
        };
        let (yes, no, perhaps) = (Same::Yes, Same::No, Same::Perhaps);
        assert_eq!(of(Some("0xa"), [no, perhaps, yes]), Whose::Ours(0));
        // The first is known by another id.
        assert_eq!(of(Some("0xb"), [yes, no, no]), Whose::Other);
        assert_eq!(of(None, [yes, no, no]), Whose::Ours(0));
        assert_eq!(of(Some("0xb"), [perhaps, yes, perhaps]), Whose::Ours(1));
        assert_eq!(of(Some("0xb"), [no, perhaps, perhaps]), Whose::Unsure);
        assert_eq!(of(Some("0xb"), [no, no, no]), Whose::Other);
    }

    /// Every error of the registry's by its names alone, whatever it holds.
    #[test]
    fn an_error_is_told_by_its_names_and_no_value() {
        let resting = fbc_oms::CapRefusal::RestingCap {
            side: Side::Buy,
            inst: INST,
            resting: Lots::new(918),
            cap: Lots::new(645).expect("a size"),
        };
        for (e, names) in [
            (
                format!("{:?}", fbc_oms::OmsError::Capped(resting)),
                "Capped, RestingCap",
            ),
            (
                "DuplicateCid(ClientOrderId(918273645))".to_owned(),
                "DuplicateCid, ClientOrderId",
            ),
            ("Io { path: \"/a/b\" }".to_owned(), "Io"),
        ] {
            assert_eq!(in_words("refused", &e), format!("refused ({names})"));
        }
        assert_eq!(in_words("refused", "/a/b/mark: denied"), "refused");
        assert_eq!(in_words("refused", ""), "refused");
    }

    /// What GRVT's reasons say, each by the adapter's table.
    #[test]
    fn a_reason_says_who_ended_the_order() {
        for (reason, says) in [
            ("CLIENT_CANCEL", Cause::Cancel),
            ("CLIENT_BULK_CANCEL", Cause::Client),
            ("CLIENT_SESSION_END", Cause::Client),
            (TIMER_FIRED, Cause::Client),
            ("EXPIRED", Cause::Other),
            ("FILLED", Cause::Other),
            ("SYSTEM_FAILOVER", Cause::Other),
            ("LIQUIDATION", Cause::Other),
            ("OVERLAPPING_CLIENT_ORDER_ID", Cause::Other),
            ("UNSPECIFIED", Cause::Untold),
            ("MADE_UP", Cause::Untold),
        ] {
            assert_eq!(cause(reason), says, "{reason}");
        }
    }

    /// Step 3's result claims a winner only where GRVT's word names one, and ends the steps where the place
    /// failed for a reason of its own.
    #[tokio::test(start_paused = true)]
    async fn the_race_is_told_by_what_came() {
        let refused = |kind, code: Option<&str>| {
            SubmitOutcome::Rejected(Reject {
                kind,
                venue_code: code.map(Into::into),
                raw: Default::default(),
            })
        };
        let end = |by, reason: &str| End {
            by,
            snapshot: false,
            reason: reason.to_owned(),
            at: Instant::now(),
            grvt: None,
        };
        let by_answer = end(By::Refused, "refused");
        let not_sent = SubmitOutcome::NotSent(NotSentReason::Disconnected);
        let why = raced(&not_sent, &by_answer, false).expect_err("it ends the steps");
        assert_eq!(why, "the place was not sent (Disconnected): nothing raced");
        for (kind, code) in [
            (RejectKind::InvalidPrice, Some("2064")),
            (RejectKind::Other, Some("2001")),
            (RejectKind::PostOnlyWouldCross, Some("FAIL_POST_ONLY")),
            (RejectKind::Margin, None),
        ] {
            let why = raced(&refused(kind, code), &by_answer, false);
            let why = why.expect_err("it ends the steps");
            assert!(why.contains("not for its cancel"), "{why}");
            assert!(why.contains(&format!("{kind:?}")) && why.contains(code.unwrap_or("")));
        }
        for code in [Some("2082"), Some("1004"), Some("UNSPECIFIED"), None] {
            let said =
                raced(&refused(RejectKind::Other, code), &by_answer, false).expect("goes on");
            assert!(said.contains("does not say whether"), "{said}");
            assert!(said.contains("Other") && said.contains(code.unwrap_or("")));
        }
        let own = refused(RejectKind::Other, Some("CLIENT_CANCEL"));
        let said = raced(&own, &by_answer, false).expect("goes on");
        assert!(said.starts_with("the cancel won"), "{said}");

        let answered = SubmitOutcome::Unknown;
        for (by, reason, rested, said) in [
            (By::Stream, "CLIENT_CANCEL", true, "the place won"),
            (By::Stream, "CLIENT_CANCEL", false, "the cancel won"),
            (
                By::Read,
                "EXPIRED",
                true,
                "the place won, and its cancel did nothing",
            ),
            (
                By::Stream,
                "UNSPECIFIED",
                true,
                "the order ended for a reason that does not say",
            ),
            (By::Never, "never", false, "GRVT shows no trace"),
            (
                By::Refused,
                "late",
                false,
                "the place was refused after its answer was due",
            ),
            (
                By::Session,
                "alone",
                true,
                "the order ended, as the session alone heard",
            ),
        ] {
            let came = raced(&answered, &end(by, reason), rested).expect("goes on");
            assert!(came.starts_with(said), "{came}");
        }
        for reason in ["SYSTEM_FAILOVER", "CLIENT_SESSION_END", "FILLED"] {
            let why = raced(&answered, &end(By::Stream, reason), true).expect_err("ends");
            assert!(why.ends_with(reason), "{why}");
        }
    }
}
