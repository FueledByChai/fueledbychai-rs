//! SimVenue's matching engine: a pure state machine over the shard's market-data envelopes and
//! the frames its codec writes, answering with frames after the configured latency (decision
//! 0046).

use core::fmt;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use fbc_book::{BookError, Books, L2Book};
use fbc_core::{
    AccountKey, AckModel, Aggressor, AmendCaps, AmendQty, AssetSym, BookId, BookSide,
    CancelOnDisconnect, CancelReason, Channel, ClientIdFormat, ClientOrderId, ConnKey,
    DeadManTimer, Envelope, FeeBook, FeeKey, Feed, FeedHealth, FillSource, InstrumentId, Liquidity,
    Lots, MdEvent, MonoNs, NotAmendable, Side, SpecTable, StpScope, TerminalHint, Ticks, TifTag,
    VenueFeeSign, VenueOrderId, WallNs, encode_cid,
};

use crate::config::{SimConfig, SimLatency};
use crate::queue::{
    NewOrder, OrderKey, QueueConfig, QueueError, QueueModel, QueuePos, SimFill, TradeView,
};
use crate::wire::{
    Amend, Command, FillRecord, ItemResult, OrderEvent, Place, Query, Refusal, Reply, SimState,
    Stamp, Target, WireError,
};

/// One frame the engine answers with, due at the codec at `at`: the instant the venue acted
/// plus [`SimLatency::to_client`]. The host hands it to the codec's `on_frame` then.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct Answer {
    pub at: MonoNs,
    pub frame: Vec<u8>,
}

/// An engine call that was refused.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum SimError {
    /// An order-entry frame the engine cannot read, naming the part; nothing was scheduled.
    Malformed(&'static str),
    /// A market-data event the book refused; the book is as `fbc-book` leaves it.
    Book(BookError),
    /// An injected order on an instrument the consumer configured no trading book for, or
    /// whose book the engine has not built yet; nothing was injected.
    NoBook(InstrumentId),
    /// An injected order the queue model refused (no size, a level the book does not know, or
    /// lots past an `i64` there); nothing was injected.
    Queue(QueueError),
    /// A withdrawal naming no order the engine holds as injected.
    NotInjected(OrderKey),
    /// An order-entry frame, or a close, while the simulated stream is closed; nothing was
    /// scheduled.
    StreamClosed,
    /// An open while the simulated stream is open.
    StreamOpen,
    /// A risk reject for a venue that acknowledges in one phase, or due after its
    /// `risk_reject_window`; nothing was configured.
    OutsideRiskWindow,
    /// A risk reject naming a client id the stood-in venue's format cannot carry; nothing was
    /// configured.
    ClientId,
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SimError::Malformed(what) => write!(f, "simulated order-entry frame: bad {what}"),
            SimError::Book(e) => write!(f, "simulated venue's book: {e}"),
            SimError::NoBook(inst) => {
                write!(f, "no simulated trading book for instrument {}", inst.get())
            }
            SimError::Queue(e) => write!(f, "injected order: {e}"),
            SimError::NotInjected(key) => write!(f, "order {} is not injected", key.0),
            SimError::StreamClosed => f.write_str("the simulated order-entry stream is closed"),
            SimError::StreamOpen => f.write_str("the simulated order-entry stream is already open"),
            SimError::OutsideRiskWindow => {
                f.write_str("a risk reject outside the stood-in venue's risk window")
            }
            SimError::ClientId => {
                f.write_str("a client id the stood-in venue's format cannot carry")
            }
        }
    }
}

impl std::error::Error for SimError {}

/// An order another process placed on the venue SimVenue stands in for (design §10.2 step 2:
/// Java's, in calibration), which the consumer injects so the engine models it as its own
/// ([`SimEngine::inject`]). It rests in the real book, so the engine's books show it: unlike
/// SimVenue's own orders, its size is never added to the level the book shows.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct InjectedOrder {
    pub inst: InstrumentId,
    pub side: Side,
    pub px: Ticks,
    pub qty: Lots,
}

/// What a two-phase venue's risk check refuses a placement it accepted provisionally for
/// ([`SimEngine::risk_reject`]; decision 0099): each ends the order, which never rests.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum RiskRefusal {
    /// A post-only order that would cross (`RejectKind::PostOnlyWouldCross`).
    PostOnlyWouldCross,
    /// Below the venue's minimum notional (`RejectKind::MinNotional`).
    MinNotional,
    /// Not enough margin (`RejectKind::Margin`).
    Margin,
    /// Any other refusal (`RejectKind::Other`).
    Other,
}

/// A placement a two-phase venue accepted provisionally and holds for its risk check, which
/// will refuse it: never resting, never matched, and its price `None` for a market order.
#[derive(Clone, Debug)]
struct Held {
    order: Resting,
    px: Option<Ticks>,
}

/// What a two-phase venue says of item `idx` of placement request `rpc` once its risk check
/// is done (decision 0099), at `wall`.
#[derive(Clone, Debug)]
struct Settle {
    wall: WallNs,
    rpc: u64,
    idx: u16,
    phase: Phase,
    /// Its request outcome belongs to the synthetic secondary connection.
    other: bool,
}

#[derive(Clone, Debug)]
enum Phase {
    /// Passed: its final acceptance, naming the order it placed.
    Final { cid: String, vid: String },
    /// Refused: order `n`, held since, ends rejected.
    Reject { n: u64, refusal: RiskRefusal },
}

/// An injected order the engine holds, and how much of it the engine's book has not shown yet
/// (Codex r4186502479): all of it when injected, as it arrives at the venue; the level's
/// growths show it, in injection order, and its fills come out of what is not shown first,
/// since the book shows an order net of its fills.
#[derive(Copy, Clone, Debug)]
struct Injected {
    order: InjectedOrder,
    unshown: Lots,
}

impl Injected {
    fn at(&self, inst: InstrumentId, side: BookSide, px: Ticks) -> bool {
        let o = &self.order;
        o.inst == inst && o.side.book_side() == side && o.px == px
    }
}

/// A resting order the venue holds.
#[derive(Clone, Debug)]
struct Resting {
    cid: String,
    inst: InstrumentId,
    side: Side,
    px: Ticks,
    qty: Lots,
    cum: Lots,
    post_only: bool,
    reduce_only: bool,
    /// Whether a per-connection venue cancels it when the simulated stream closes: it was
    /// placed while the protection was on, or was open when an arm the venue says covers the
    /// orders already open was accepted (FBC-fji).
    guarded: bool,
}

/// An order the venue ended, as a query reports it: its last values, its price (`None` for a
/// market order) and its final state.
#[derive(Clone, Debug)]
struct Ended {
    order: Resting,
    px: Option<Ticks>,
    state: SimState,
}

impl Ended {
    fn hint(&self) -> TerminalHint {
        match self.state {
            SimState::Filled => TerminalHint::Filled,
            SimState::Rejected(_) => TerminalHint::Rejected,
            _ => TerminalHint::Canceled,
        }
    }
}

/// An instant on both of the host's clocks, from a stamp or a frame's encode time.
#[derive(Copy, Clone, Debug)]
struct At {
    mono: MonoNs,
    wall: WallNs,
}

/// An order to match: a placement, or the rest of an amended order.
struct Match {
    inst: InstrumentId,
    side: Side,
    px: Option<Ticks>,
    qty: Lots,
    tif: TifTag,
    post_only: bool,
}

/// What one item of a request did: its outcome, and the events that follow it.
struct Item {
    result: ItemResult,
    events: Vec<Reply>,
}

impl Item {
    fn refused(refusal: Refusal) -> Item {
        Item {
            result: ItemResult::Rejected(refusal),
            events: Vec::new(),
        }
    }

    fn accepted(cid: String, n: u64, events: Vec<Reply>) -> Item {
        let vid = vid(n);
        let provisional = false;
        Item {
            result: ItemResult::Accepted {
                cid,
                vid,
                provisional,
            },
            events,
        }
    }
}

/// SimVenue's engine. It holds its own `fbc-book` books, built from the envelopes it is fed
/// (never the runtime's), one [`QueueModel`] per instrument, the orders its codec placed and
/// those the consumer injected. It reads no clock: a command acts at its encode time (which the
/// codec writes in its frame) plus [`SimLatency::to_venue`], an envelope at its stamp, and
/// answers are due [`SimLatency::to_client`] after the venue acted. Commands act in arrival
/// order, each before any envelope stamped at or after its arrival, and are held until such an
/// envelope (or [`advance`](SimEngine::advance)) passes them.
///
/// - A place for an instrument the spec table does not list is refused (`no_book`), since its
///   size cannot be judged. A place of zero lots is refused (`InvalidQty`), since zero lots is
///   never an order, and so is one below the spec's minimum size or above its largest order,
///   and one that would rest where the level's size with the simulated orders there and its
///   own would not fit in lots. A limit price the spec's grid does not accept is refused
///   (`InvalidPrice`).
/// - A place crosses the trading book's displayed levels, each fill at a level's price up to
///   its size, as the taker; a post-only order that would cross is refused
///   (`PostOnlyWouldCross`). The rest of a good-till-cancelled limit order rests and queues
///   (decision 0038); the rest of an immediate-or-cancel, fill-or-kill or market order is
///   cancelled unfilled, and a fill-or-kill order that cannot fill whole fills nothing. A
///   good-till-cancelled order that would rest where the book does not know the size (past
///   its depth or window, or on a side the book shows no level of, decision 0124) is refused
///   whole (`no_book`), the part that would cross included, since its queue position cannot
///   be set. A resting order queues behind the level's size
///   less the trades printed at its price whose shrink the level has not shown yet; a trade
///   printed through a level counts as taking all of it.
/// - A crossing order also meets SimVenue's own resting orders on the other side (decision
///   0051), each behind the public size ahead of it: where the stood-in venue's
///   `stp_scope` is not `None` the venue expires the crossing order there (`SelfTrade`), and
///   otherwise the two trade, our resting order filled as the maker. The public size it takes
///   from a displayed level stays taken, for later orders, until the book's next event at that
///   level; injected orders are met only as the size the book shows of them.
/// - A batch of places is each item placed in turn, at the same instant, and answered with
///   one outcome per item in one frame, before the items' fills and order events.
/// - Where the stood-in venue acknowledges in two phases (`AckModel::TwoPhase`; decision 0099),
///   each placement it accepts is accepted `Provisional`, matched and resting as above, and its
///   final acceptance (naming its request, item and order) is answered once the venue's
///   `risk_reject_window` has passed since it arrived. One whose client id the consumer
///   configured a risk reject for ([`risk_reject`](SimEngine::risk_reject)) is accepted
///   provisionally, unless a rule refuses it at once as it refuses an ordinary placement (its
///   matching's included), and held unmatched, never resting; at the configured instant it is
///   refused (the reject, then its order event ending it `Rejected`), or, cancelled first,
///   answered as withdrawn, and never accepted final. A query and a resync show
///   a held order open as placed, and every cancel ends it; an amend of it is refused
///   `NotAmendable(Unsupported)` and leaves it held. An accepted amend is answered
///   `Provisional`, as Paradex's modify reply is, and settled by the amended order's event that
///   follows it, with no second phase of its own (decision 0102); a refused one, at once.
///   Cancels are answered in one phase. A venue that acknowledges in one phase answers every
///   acceptance final.
/// - An amend changes a resting order's price, size and flags as the stood-in venue's
///   [`AmendCaps`] allow (an instrument, side or time in force it would change, or a field
///   they do not amend, is `NotAmendable(Unsupported)`; a partially filled order where they do
///   not amend one, `NotAmendable(PartiallyFilled)`), its quantity read under their
///   [`AmendQty`]: a total at or below what the order has filled, or a remaining quantity of
///   zero, is `InvalidQty`. The amended order keeps its queue position only where the caps
///   declare `keeps_priority: Some(true)` and its price is unchanged; otherwise (design §4.5:
///   `None` is not measured yet, and the simulator resets) it is matched again as a new order
///   at its price and queues behind the level's size there, crossing the book as a placement
///   would. An accepted amend is answered with the amended order's event (`Amended`, under
///   its venue id), then any fills it takes and the state they leave it in. Where the caps say
///   a rejected amend does not keep the original, the venue cancels the order it refused to
///   amend.
/// - A cancel ends a resting order; one the venue has ended is refused `AlreadyTerminal`, one
///   it never had `NotFound`. A batch of cancels is each cancelled in turn and answered with
///   one outcome per item in one frame. A cancel-all of an instrument ends every resting order
///   SimVenue placed on that instrument and no other; injected orders are another process's
///   and never end.
/// - A query answers with the order as the venue holds it, or as it ended, or with none.
/// - A resync (decision 0049) acts like any command and is answered in one frame: its watermark
///   the request's wall time, every order SimVenue placed that rests (injected ones are another
///   process's) with its cumulative fill, and one position per instrument SimVenue has a fill
///   in, the signed sum of those fills.
/// - Every answer carries the engine's sequence number and the wall time of the instant the
///   venue acted, which the codec reports as the stood-in venue orders its events (decision
///   0050). A fill carries the price P&L it realized on SimVenue's position in its instrument,
///   kept as the signed lots and the notional they were opened at, and zero funding, since the
///   engine accrues none. A venue whose fills are derived from order status is sent no fill:
///   its order updates carry each fill's cumulative quantity.
/// - A public trade on a trading book fills resting orders, SimVenue's own and injected ones,
///   through the queue model, as the maker. A trade the venue gives no aggressor for is
///   classified against the touch (at or above the offer a buy, at or below the bid a sell),
///   and ignored inside the spread. An injected order's fills are never answered on the
///   order-entry stream ([`take_injected_fills`](SimEngine::take_injected_fills)). An
///   injected order is in the real book, but the engine's book shows it only from the growth
///   of its level that follows its injection (in injection order, net of its fills); until
///   then its size is added to the level, as SimVenue's own orders' always is.
/// - A trading book's level that shrinks by more than the trades at its price since it last
///   changed (and the injected orders withdrawn from it) is a level cancel for the queue
///   model, whether a delta or a replacement snapshot shrinks it; each change ends what those
///   trades explain, and so does every replacement snapshot, which restates the level even
///   where it repeats its size or cannot compare sizes, and a delta that first shows a level
///   the book did not reach.
/// - Every fill's fee is the fee book's rate for the account, instrument, public channel and
///   liquidity at the fill's wall time, times its notional, rounded to the nano, written in the
///   stood-in venue's fee sign so the codec's [`DecodeScope`](fbc_core::DecodeScope) reads it
///   back as a cost (0004); a fee that is not a finite number of nanos strictly inside `i128`'s
///   range is no fee. A place or amend that would take a fill without one is refused
///   (`no_fee`); a resting order a trade would fill without a rate is cancelled by the venue
///   instead, and the trade's size it would have taken goes to the orders behind it. An
///   injected order's fills need no fee.
/// - The simulated stream is closed until the host [opens](SimEngine::open) it, and takes no
///   frame while closed. A [close](SimEngine::close) loses every primary-stream frame still
///   in flight on it; a secondary same-account connection's placement still arrives. Where
///   the stood-in venue cancels per
///   connection, an accepted `ArmCancelOnDisconnect(true)` protects the orders placed after it
///   (and, where the venue says an arm covers the orders already open, those open then), and
///   the close cancels each of them (`Venue`), answered `to_client` after it; turning it off
///   leaves every order resting. Where the protection lapses with the connection
///   (`rearm_on_reconnect`), nothing placed on the next is protected until it is asked for
///   again; otherwise it covers every later connection until turned off.
///   An account-wide venue's accepted arm covers every resting order on this account, including
///   a placement sent from another connection after the arm; the armed connection's close
///   cancels all of them and requires a new arm on reconnect (0121). A dead-man venue keeps a
///   timer for each instrument (decision 0182): an instrument's first `RefreshDeadMan` starts
///   it for the length the refresh names and each later one restarts it so; unrefreshed for that
///   long it lapses, after every command that arrived by then and before anything stamped after
///   it, and the venue cancels every order SimVenue holds on that instrument (`Venue`), and none
///   on another. Where the venue keeps one timer for the whole account (decision 0196), a refresh
///   sets that one, and its lapse cancels every order SimVenue holds, on every instrument. A
///   close alone cancels nothing on either. A protection command the venue does not
///   take (an arm or a disarm on a dead-man venue among them), or a refresh on a venue with no
///   dead-man timer, of a timer of the other scope or for a length outside its range, is refused
///   (`no_protection`). Injected public orders are outside this simulated account and never end on
///   its protection; same-account placements from another connection enter through
///   [`SimEngine::on_other_order_frame`].
#[derive(Clone, Debug)]
pub struct SimEngine {
    fee_sign: VenueFeeSign,
    amend: Option<AmendCaps>,
    latency: SimLatency,
    queue: QueueConfig,
    account: AccountKey,
    fees: FeeBook,
    specs: SpecTable,
    trading: BTreeMap<InstrumentId, BookId>,
    books: Books,
    queues: BTreeMap<InstrumentId, QueueModel>,
    live: BTreeMap<u64, Resting>,
    ended: BTreeMap<u64, Ended>,
    by_cid: BTreeMap<String, u64>,
    injected: BTreeMap<u64, Injected>,
    injected_fills: Vec<SimFill>,
    /// The final flag marks a command from another connection on the same account (0121).
    in_flight: BTreeMap<(MonoNs, u64), (WallNs, Command, bool)>,
    /// A two-phase venue's `risk_reject_window`; `None` for a venue that acknowledges in one
    /// phase.
    risk_window: Option<Duration>,
    /// The stood-in venue's client id format, which spells a risk reject's client id.
    client_id: ClientIdFormat,
    /// The risk rejects the consumer configured, by our wire client id: how long after its
    /// arrival the placement is refused, and why.
    risk_rejects: BTreeMap<String, (Duration, RiskRefusal)>,
    /// The placements held for a risk check that will refuse them, by order number.
    held: BTreeMap<u64, Held>,
    /// Each placement's second phase, by when it is due and the order it was scheduled in.
    settles: BTreeMap<(MonoNs, u64), Settle>,
    /// How many second phases were scheduled.
    settled: u64,
    /// What the stood-in venue cancels when the simulated stream closes, or when a
    /// dead-man timer lapses.
    cancel_on_disconnect: CancelOnDisconnect,
    /// Whether the simulated stream is open.
    open: bool,
    /// Whether a per-connection venue protects the orders placed now.
    protected: bool,
    /// The command currently acting came from another connection of this account.
    placing_other: bool,
    /// When each dead-man timer, an instrument's or the account's, lapses, while it runs
    /// (decisions 0182 and 0196).
    dead_man: BTreeMap<DeadManTimer, At>,
    /// Public size a level lost to trades printed at it, and to injected orders withdrawn from
    /// it, since it last changed, by (instrument, bid side, price).
    traded: BTreeMap<(InstrumentId, bool, Ticks), Lots>,
    /// Public size SimVenue's crossing orders took from a displayed level, which the real book
    /// never shows taken, until the next book event at that level replaces it (decision 0051),
    /// by (instrument, bid side, price).
    depleted: BTreeMap<(InstrumentId, bool, Ticks), Lots>,
    /// Whether the stood-in venue prevents one account's orders trading with each other: every
    /// order SimVenue places is one account's, so any scope but `None` covers them (decision
    /// 0051).
    prevents_self_trade: bool,
    /// SimVenue's position in each instrument it has a fill in, from its own fills: its lots
    /// an `i128`, which no sum of `i64` fills reaches the end of, and its cost.
    positions: BTreeMap<InstrumentId, Position>,
    /// Whether the stood-in venue sends fills of their own; otherwise its order updates carry
    /// them (decision 0050).
    native_fills: bool,
    /// The market-data connection epoch of the last event about each book (decision 0039).
    fed: BTreeMap<(InstrumentId, BookId), ConnKey>,
    out: Vec<Answer>,
    frames: u64,
    orders: u64,
    fills: u64,
    seq: u64,
}

impl SimEngine {
    /// An engine for the venue `config` stands in for, with no books and no orders.
    pub fn new(config: &SimConfig) -> SimEngine {
        SimEngine {
            fee_sign: config.exec.fills.fee_sign,
            amend: config.exec.order.amend,
            latency: config.latency,
            queue: config.queue,
            account: config.account,
            fees: config.fees.clone(),
            specs: config.specs.clone(),
            trading: config.books.clone(),
            books: Books::new(),
            queues: BTreeMap::new(),
            live: BTreeMap::new(),
            ended: BTreeMap::new(),
            by_cid: BTreeMap::new(),
            injected: BTreeMap::new(),
            injected_fills: Vec::new(),
            in_flight: BTreeMap::new(),
            risk_window: match config.exec.order.ack {
                AckModel::SinglePhase => None,
                AckModel::TwoPhase { risk_reject_window } => Some(risk_reject_window),
            },
            client_id: config.exec.order.client_id,
            risk_rejects: BTreeMap::new(),
            held: BTreeMap::new(),
            settles: BTreeMap::new(),
            settled: 0,
            cancel_on_disconnect: config.exec.order.cancel_on_disconnect,
            open: false,
            protected: false,
            placing_other: false,
            dead_man: BTreeMap::new(),
            traded: BTreeMap::new(),
            depleted: BTreeMap::new(),
            prevents_self_trade: config.matching.stp_scope != StpScope::None,
            positions: BTreeMap::new(),
            native_fills: config.exec.fills.source == FillSource::Native,
            fed: BTreeMap::new(),
            out: Vec::new(),
            frames: 0,
            orders: 0,
            fills: 0,
            seq: 0,
        }
    }

    /// A frame the codec wrote: the command acts at its encode time plus
    /// [`SimLatency::to_venue`]. Refused, scheduling nothing, when it cannot be read, or while
    /// the simulated stream is closed.
    pub fn on_order_frame(&mut self, frame: &[u8]) -> Result<(), SimError> {
        let command =
            Command::decode(frame).map_err(|WireError(what)| SimError::Malformed(what))?;
        if !self.open {
            return Err(SimError::StreamClosed);
        }
        let sent = command.sent();
        let mono = sent.mono + self.latency.to_venue;
        let wall = after(sent.wall, self.latency.to_venue);
        self.in_flight
            .insert((mono, self.frames), (wall, command, false));
        self.frames += 1;
        Ok(())
    }

    /// A placement frame from another connection of the same account (0121). It can place
    /// while this engine's primary stream is closed, and its in-flight request survives that
    /// stream's close. Only placements are accepted on this synthetic secondary connection.
    pub fn on_other_order_frame(&mut self, frame: &[u8]) -> Result<(), SimError> {
        let command =
            Command::decode(frame).map_err(|WireError(what)| SimError::Malformed(what))?;
        if !matches!(command, Command::Place(_) | Command::Batch(_, _)) {
            return Err(SimError::Malformed(
                "other connection accepts only placements",
            ));
        }
        let sent = command.sent();
        let mono = sent.mono + self.latency.to_venue;
        let wall = after(sent.wall, self.latency.to_venue);
        self.in_flight
            .insert((mono, self.frames), (wall, command, true));
        self.frames += 1;
        Ok(())
    }

    /// One of the shard's market-data envelopes, in ingest order: the commands that arrived
    /// by its stamp act first, then the event. Book events build the engine's books; a trade
    /// fills resting orders. A prune or a clear of one side changes only the books: it is no
    /// level change and moves no queue (decision 0124). Refused when the book refuses the
    /// event.
    pub fn on_market(&mut self, env: &Envelope<MdEvent>) -> Result<(), SimError> {
        self.advance(env.stamp.recv_mono);
        if let Some(book) = book_of(&env.body) {
            self.fed.insert(book, env.stamp.conn);
        }
        let at = At {
            mono: env.stamp.recv_mono,
            wall: env.stamp.recv_wall,
        };
        match env.body {
            MdEvent::Trade {
                inst,
                aggressor,
                px,
                qty,
                ..
            } => {
                self.trade(inst, aggressor, px, qty, at);
                Ok(())
            }
            MdEvent::Level {
                inst,
                book,
                side,
                px,
                qty,
            } if self.trading.get(&inst) == Some(&book) => {
                self.level(&env.body, inst, side, px, qty)
            }
            MdEvent::BookSnapshotEnd { inst, book } if self.trading.get(&inst) == Some(&book) => {
                self.snapshot_end(&env.body, inst)
            }
            // A trading status changes no book and moves no queue (decision 0130). SimVenue does
            // not yet refuse an order on a market the venue's market data shows halted: the
            // planner withholds places and amends there from the status the consumer passes it.
            MdEvent::Status { .. } => Ok(()),
            ref body => self.books.apply(body).map(drop).map_err(SimError::Book),
        }
    }

    /// Acts on every command that arrived by `now`, a stamp the host read (decision 0046),
    /// gives each placement's second phase due by then (decision 0099), and lapses a dead-man
    /// timer due by then, in time order: at one instant, the commands that arrived by it
    /// first, then the second phases, then the lapse.
    pub fn advance(&mut self, now: MonoNs) {
        loop {
            let due_by = |mono: MonoNs| (mono <= now).then_some(mono);
            let command = self.in_flight.keys().next().and_then(|&(m, _)| due_by(m));
            let settle = self.settles.keys().next().and_then(|&(m, _)| due_by(m));
            let lapsing = self.lapsing();
            let lapse = lapsing.and_then(|(_, due)| due_by(due.mono));
            let Some(first) = [command, settle, lapse].into_iter().flatten().min() else {
                break;
            };
            if command == Some(first) {
                if let Some(((mono, _), (wall, command, other))) = self.in_flight.pop_first() {
                    self.placing_other = other;
                    self.act(command, At { mono, wall });
                    self.placing_other = false;
                }
            } else if settle == Some(first) {
                if let Some(((mono, _), s)) = self.settles.pop_first() {
                    let wall = s.wall;
                    self.placing_other = s.other;
                    self.settle(s, At { mono, wall });
                    self.placing_other = false;
                }
            } else if let Some((timer, due)) = lapsing {
                self.lapse(timer, due);
            }
        }
    }

    /// The dead-man timer that lapses first, and when: the lowest instrument's first at one
    /// instant.
    fn lapsing(&self) -> Option<(DeadManTimer, At)> {
        let first = self
            .dead_man
            .iter()
            .min_by_key(|(timer, due)| (due.mono, **timer));
        first.map(|(timer, due)| (*timer, *due))
    }

    /// The earliest instant at which [`advance`](SimEngine::advance) would act: a command
    /// arriving at the venue, a placement's second phase, or a dead-man timer's lapse. `None`
    /// while nothing waits on time; once `advance` has run to `now`, `None` or later than it.
    pub fn next_due(&self) -> Option<MonoNs> {
        let command = self.in_flight.keys().next().map(|&(mono, _)| mono);
        let settle = self.settles.keys().next().map(|&(mono, _)| mono);
        let lapse = self.lapsing().map(|(_, due)| due.mono);
        [command, settle, lapse].into_iter().flatten().min()
    }

    /// Market-data connection epoch `ended` ended, as the runtime's books are told (FBC-crh,
    /// decision 0039): every book of the engine's last fed by it, or by an earlier epoch of its
    /// connection, is invalidated as a gap until its next complete snapshot, so no order
    /// crosses or rests on it meanwhile (each is refused as one its book cannot place). A book
    /// another connection, or a later epoch, fed last is untouched. Returns how many books it
    /// invalidated.
    pub fn end_epoch(&mut self, ended: ConnKey) -> usize {
        let mut invalidated = 0;
        for (&(inst, book), &from) in &self.fed {
            let exists = self.books.get(inst, book).is_some();
            if exists && from.conn == ended.conn && from.epoch <= ended.epoch {
                let h = FeedHealth::Gap;
                let feed = Feed::Book(book);
                // A gap on a book that exists is never refused.
                let _ = self.books.apply(&MdEvent::Health { inst, feed, h });
                invalidated += 1;
            }
        }
        invalidated
    }

    /// Configures the stood-in venue's risk check to refuse, as `refusal`, the placement whose
    /// client id is `cid` (decision 0099): when it arrives, the venue accepts it
    /// provisionally, holds it unmatched and never resting, and `after` its arrival refuses it
    /// (an asynchronous reject of the placement, then the order ended rejected), unless it was
    /// cancelled first. It is taken by the next placement naming `cid` to arrive, and a later
    /// call for the same `cid` replaces it. Refused, configuring nothing, for a venue that
    /// acknowledges in one phase or an `after` past its `risk_reject_window`
    /// ([`SimError::OutsideRiskWindow`]), and for a client id its format cannot carry
    /// ([`SimError::ClientId`]).
    pub fn risk_reject(
        &mut self,
        cid: ClientOrderId,
        after: Duration,
        refusal: RiskRefusal,
    ) -> Result<(), SimError> {
        let window = self.risk_window.ok_or(SimError::OutsideRiskWindow)?;
        if after > window {
            return Err(SimError::OutsideRiskWindow);
        }
        let wire = encode_cid(&self.client_id, cid).map_err(|_| SimError::ClientId)?;
        self.risk_rejects.insert(wire.to_string(), (after, refusal));
        Ok(())
    }

    /// A placement's second phase, due at `at` (decision 0099).
    fn settle(&mut self, s: Settle, at: At) {
        let reply = match s.phase {
            Phase::Final { cid, vid } => Reply::Final {
                rpc: s.rpc,
                idx: s.idx,
                cid,
                vid,
            },
            Phase::Reject { n, refusal } => {
                // Cancelled while it was held: nothing is left to refuse, and the placement is
                // settled as withdrawn, so the codec awaits it no longer (Codex r4309341215).
                let Some(held) = self.held.remove(&n) else {
                    let (rpc, idx) = (s.rpc, s.idx);
                    if !self.placing_other {
                        self.answer(at, Reply::Withdrawn { rpc, idx });
                    }
                    return;
                };
                let (state, px) = (SimState::Rejected(refusal), held.px);
                let order = order_event(&held.order, &vid(n), state, px);
                let ended = Ended {
                    order: held.order,
                    px,
                    state,
                };
                self.ended.insert(n, ended);
                Reply::RiskReject {
                    rpc: s.rpc,
                    idx: s.idx,
                    refusal,
                    order,
                }
            }
        };
        if self.placing_other {
            if let Reply::RiskReject { order, .. } = reply {
                self.answer(at, Reply::Order(order));
            }
        } else {
            self.answer(at, reply);
        }
    }

    /// The simulated stream opens at `now`, a stamp the host read: what was due by then acts
    /// first, and the engine takes frames again. Refused while it is open.
    pub fn open(&mut self, now: MonoNs) -> Result<(), SimError> {
        if self.open {
            return Err(SimError::StreamOpen);
        }
        self.advance(now);
        self.open = true;
        Ok(())
    }

    /// The simulated stream closes at `now` (`wall` on the host's wall clock): the commands
    /// that arrived by then act first, and every frame still in flight on it is lost. Where
    /// the stood-in venue cancels per connection, every order its protection covers is
    /// cancelled by the venue; account-wide protection cancels all this account's orders.
    /// The primary stream's in-flight frames are lost, but those of the synthetic secondary
    /// connection are retained. A protection that lapses with the connection ends. Refused
    /// while it is closed.
    pub fn close(&mut self, now: MonoNs, wall: WallNs) -> Result<(), SimError> {
        if !self.open {
            return Err(SimError::StreamClosed);
        }
        self.advance(now);
        self.open = false;
        // The primary stream takes none while closed; another connection's frames survive.
        self.in_flight.retain(|_, (_, _, other)| *other);
        match self.cancel_on_disconnect {
            CancelOnDisconnect::PerConnection {
                rearm_on_reconnect, ..
            } => {
                let at = At { mono: now, wall };
                self.end_all(at, SimState::Canceled(CancelReason::Venue), |o| o.guarded);
                if rearm_on_reconnect {
                    self.protected = false;
                }
            }
            CancelOnDisconnect::AccountWide { .. } => {
                if self.protected {
                    let at = At { mono: now, wall };
                    self.end_all(at, SimState::Canceled(CancelReason::Venue), |_| true);
                }
                self.protected = false;
            }
            _ => {}
        }
        Ok(())
    }

    /// Acts on `command`, arrived at `at`.
    fn act(&mut self, command: Command, at: At) {
        match command {
            Command::Place(p) => {
                let rpc = p.rpc;
                let item = self.place(p, 0, at);
                self.answer_item(rpc, item, at);
            }
            Command::Batch(head, places) => {
                let items = places.into_iter().enumerate().map(|(idx, p)| {
                    // A batch the codec writes holds at most a u16 of items.
                    let idx = u16::try_from(idx).unwrap_or(u16::MAX);
                    self.place(p, idx, at)
                });
                let items = items.collect();
                self.answer_items(head.rpc, items, at);
            }
            Command::Amend(a) => {
                let rpc = a.head.rpc;
                let item = self.amend(a, at);
                self.answer_amend(rpc, item, at);
            }
            Command::Cancel(c) => {
                let item = self.cancel(&c.target);
                self.answer_item(c.rpc, item, at);
            }
            Command::Cancels(head, targets) => {
                let items = targets.iter().map(|t| self.cancel(t)).collect();
                self.answer_items(head.rpc, items, at);
            }
            Command::CancelAll(head, inst) => self.cancel_all(head.rpc, inst, at),
            Command::Query(q) => self.query(q, at),
            Command::Resync { sent, req } => self.resync(sent.wall, req, at),
            Command::Protect(head, on) => self.protect(head.rpc, on, at),
            Command::Refresh(head, timer, ttl) => self.refresh(head.rpc, timer, ttl, at),
        }
    }

    /// Turns the stood-in venue's cancel-on-disconnect on or off, as request `rpc`. A venue
    /// with no protection takes neither, nor does a dead-man one, which takes refreshes instead
    /// (decision 0182 item 2), and one offering no disarm refuses turning it off (decision 0141),
    /// leaving the protection as it was.
    fn protect(&mut self, rpc: u64, on: bool, at: At) {
        let cod = self.cancel_on_disconnect;
        let reply = match cod {
            _ if !on && !cod.offers_disarm() => Reply::Rejected {
                rpc,
                refusal: Refusal::NoProtection,
            },
            CancelOnDisconnect::None | CancelOnDisconnect::DeadMan { .. } => Reply::Rejected {
                rpc,
                refusal: Refusal::NoProtection,
            },
            CancelOnDisconnect::PerConnection {
                covers_open_orders, ..
            } => {
                self.protected = on;
                let held = self.held.values_mut().map(|h| &mut h.order);
                for order in self.live.values_mut().chain(held) {
                    // Off, it covers nothing; on, the orders open now only where the venue
                    // says an arm covers them.
                    order.guarded = on && (order.guarded || covers_open_orders);
                }
                Reply::Done { rpc }
            }
            CancelOnDisconnect::AccountWide { .. } => {
                self.protected = on;
                Reply::Done { rpc }
            }
        };
        self.answer(at, reply);
    }

    /// Starts or restarts the dead-man timer `timer` for `ttl`, as request `rpc` (decision 0182
    /// item 1): refused on a venue with no such timer or for a length outside its range.
    fn refresh(&mut self, rpc: u64, timer: DeadManTimer, ttl: Duration, at: At) {
        let reply = match self.cancel_on_disconnect {
            CancelOnDisconnect::DeadMan {
                scope,
                min_ttl,
                max_ttl,
            } if timer.scope() == scope && (min_ttl..=max_ttl).contains(&ttl) => {
                self.dead_man.insert(timer, due(at, ttl));
                Reply::Done { rpc }
            }
            _ => Reply::Rejected {
                rpc,
                refusal: Refusal::NoProtection,
            },
        };
        self.answer(at, reply);
    }

    /// The dead-man timer `timer` lapsed at `at`: the venue cancels every order SimVenue holds on
    /// its instrument, and none on another, or, where it is the account's, every order it holds.
    fn lapse(&mut self, timer: DeadManTimer, at: At) {
        self.dead_man.remove(&timer);
        let state = SimState::Canceled(CancelReason::Venue);
        self.end_all(at, state, |order| timer.covers(order.inst));
    }

    /// Ends, as `state`, every resting order SimVenue placed that `covered` takes, and every
    /// placement held for its risk check that it takes, each answered at `at` in the order the
    /// venue placed them.
    fn end_all(&mut self, at: At, state: SimState, covered: impl Fn(&Resting) -> bool) {
        let (ended, rest): (BTreeMap<_, _>, _) = core::mem::take(&mut self.live)
            .into_iter()
            .partition(|(_, o)| covered(o));
        self.live = rest;
        let (held, rest): (BTreeMap<_, _>, _) = core::mem::take(&mut self.held)
            .into_iter()
            .partition(|(_, h)| covered(&h.order));
        self.held = rest;
        let mut ended: BTreeMap<u64, (Resting, Option<Ticks>)> = ended
            .into_iter()
            .map(|(n, o)| {
                let px = Some(o.px);
                (n, (o, px))
            })
            .collect();
        ended.extend(held.into_iter().map(|(n, h)| (n, (h.order, h.px))));
        for (n, (order, px)) in ended {
            let event = self.end_at(n, order, px, state);
            self.answer(at, event);
        }
    }

    /// The answers produced since the last call, in the order the venue gave them.
    pub fn take_answers(&mut self) -> Vec<Answer> {
        core::mem::take(&mut self.out)
    }

    /// Injects an order another process placed (design §10.2 step 2), arriving at the venue at
    /// `now`: the commands that arrived by then act first. It queues behind its level's size as
    /// the engine's book shows it then, before any update that shows the injected order itself,
    /// less the trades printed there whose shrink the level has not shown yet, as SimVenue's
    /// own orders queue, and it is a modelled order like them: never counted in a later
    /// order's size ahead, matched in arrival order with them, and filled by trades through the
    /// queue model. It is never answered on the order-entry stream, so it never reaches the
    /// consumer's handler as one of its orders, and no command of the codec's can name it.
    /// Gives the key it is modelled under. Refused, injecting nothing, when the instrument has
    /// no trading book yet, or when the queue model refuses it.
    pub fn inject(&mut self, now: MonoNs, order: InjectedOrder) -> Result<OrderKey, SimError> {
        self.advance(now);
        let (side, px) = (order.side.book_side(), order.px);
        let book = self.trading_book(order.inst);
        let book = book.ok_or(SimError::NoBook(order.inst))?;
        let shown = book
            .level(side, px)
            .map_err(|e| SimError::Queue(QueueError::Book(e)))?
            .ok_or(SimError::Queue(QueueError::UnknownLevel { side, px }))?;
        // SimVenue's own orders are not in the real book, so they are added, and so are the
        // injected ones it does not show yet; the queue model takes every modelled order out.
        // The level, they and this order must fit in lots together (Codex r4186502501).
        let shown = self
            .unshown(order.inst, side, px, shown)
            .checked_add(self.own(order.inst, side, px))
            .filter(|shown| shown.checked_add(order.qty).is_some())
            .ok_or(SimError::Queue(QueueError::Overflow { side, px }))?;
        let key = OrderKey(self.orders);
        let modelled = NewOrder {
            side: order.side,
            px,
            channel: Channel::Public,
            qty: order.qty,
        };
        let queue = self.queue_of(order.inst);
        queue
            .accept_shown(key, modelled, shown)
            .map_err(SimError::Queue)?;
        self.orders += 1;
        let unshown = order.qty;
        self.injected.insert(key.0, Injected { order, unshown });
        Ok(key)
    }

    /// The process that placed injected order `key` cancelled it at `now`: the commands that
    /// arrived by then act first, and the order leaves its queue. The size it had left that
    /// the book shows is taken from its level as a trade's is, so the book's shrink when it
    /// shows the cancellation moves no other order, which never had that size ahead of it;
    /// what the book never showed never leaves it. Refused for a key the engine does not hold
    /// as injected (one never injected, or since filled whole).
    pub fn withdraw(&mut self, now: MonoNs, key: OrderKey) -> Result<(), SimError> {
        self.advance(now);
        let held = self
            .injected
            .remove(&key.0)
            .ok_or(SimError::NotInjected(key))?;
        let order = held.order;
        let pos = self.queue_of(order.inst).remove(key);
        let left = pos.map_or(Lots::ZERO, |pos| pos.remaining);
        let left = left.checked_sub(held.unshown).unwrap_or(Lots::ZERO);
        let level = (order.inst, order.side == Side::Buy, order.px);
        let taken = self.traded.entry(level).or_insert(Lots::ZERO);
        *taken = taken.checked_add(left).unwrap_or(MAX_LOTS);
        Ok(())
    }

    /// Where injected order `key` sits, while the engine holds it.
    pub fn injected(&self, key: OrderKey) -> Option<QueuePos> {
        let held = self.injected.get(&key.0)?;
        self.queues.get(&held.order.inst)?.position(key)
    }

    /// The injected orders' fills since the last call, in the order trades gave them.
    pub fn take_injected_fills(&mut self) -> Vec<SimFill> {
        core::mem::take(&mut self.injected_fills)
    }

    /// Where the resting order the venue named `vid` sits in its queue; `None` for an order it
    /// does not hold resting.
    pub fn queue_position(&self, vid: &VenueOrderId) -> Option<QueuePos> {
        let n = self.lookup(&Target::Venue(vid.as_str().to_owned()))?;
        let order = self.live.get(&n)?;
        self.queues.get(&order.inst)?.position(OrderKey(n))
    }

    fn answer(&mut self, at: At, reply: Reply) {
        let stamp = Stamp {
            seq: self.seq,
            ts: Some(at.wall),
        };
        let frame = reply.encode(stamp);
        self.seq += 1;
        let at = at.mono + self.latency.to_client;
        self.out.push(Answer { at, frame });
    }

    /// A single command's outcome, then its events.
    fn answer_item(&mut self, rpc: u64, item: Item, at: At) {
        let reply = match item.result {
            ItemResult::Accepted {
                cid,
                vid,
                provisional,
            } => Reply::Accepted {
                rpc,
                cid,
                vid,
                provisional,
            },
            ItemResult::Rejected(refusal) => Reply::Rejected { rpc, refusal },
        };
        if !self.placing_other {
            self.answer(at, reply);
        }
        for event in item.events {
            self.answer(at, event);
        }
    }

    /// An amend's outcome, then its events. A two-phase venue accepts it provisionally, as
    /// Paradex's modify reply does, and the amended order's event that follows settles it, with
    /// no second phase of its own (decision 0102); a single-phase venue accepts it final.
    fn answer_amend(&mut self, rpc: u64, item: Item, at: At) {
        match item.result {
            ItemResult::Accepted { cid, vid, .. } if self.risk_window.is_some() => {
                self.answer(at, Reply::Amended { rpc, cid, vid });
                for event in item.events {
                    self.answer(at, event);
                }
            }
            _ => self.answer_item(rpc, item, at),
        }
    }

    /// A batch's outcomes, every item's in one frame, then each item's events in turn.
    fn answer_items(&mut self, rpc: u64, items: Vec<Item>, at: At) {
        let (results, events): (Vec<_>, Vec<_>) =
            items.into_iter().map(|i| (i.result, i.events)).unzip();
        if !self.placing_other {
            self.answer(
                at,
                Reply::Items {
                    rpc,
                    items: results,
                },
            );
        }
        for event in events.into_iter().flatten() {
            self.answer(at, event);
        }
    }

    fn trading_book(&self, inst: InstrumentId) -> Option<&L2Book> {
        let book = *self.trading.get(&inst)?;
        self.books.get(inst, book)
    }

    fn queue_of(&mut self, inst: InstrumentId) -> &mut QueueModel {
        let config = self.queue;
        self.queues
            .entry(inst)
            .or_insert_with(|| QueueModel::new(config))
    }

    /// `shown`, the size the book shows at a level, less what trades printed there (or
    /// injected orders withdrawn from it) took before the book showed it, and less what
    /// SimVenue's crossing orders took there since the book's last event at it (decision 0051).
    fn unshown(&self, inst: InstrumentId, side: BookSide, px: Ticks, shown: Lots) -> Lots {
        let key = (inst, side == BookSide::Bid, px);
        [self.traded.get(&key), self.depleted.get(&key)]
            .into_iter()
            .flatten()
            .fold(shown, |left, taken| {
                left.checked_sub(*taken).unwrap_or(Lots::ZERO)
            })
    }

    /// The fee of a fill in the venue's fee sign, its asset and the fill's notional; `None`
    /// without a current rate, or when the notional or fee does not fit.
    fn fee(
        &self,
        inst: InstrumentId,
        liquidity: Liquidity,
        px: Ticks,
        qty: Lots,
        wall: WallNs,
    ) -> Option<Charge> {
        let key = FeeKey {
            account: self.account,
            instrument: inst,
            channel: Channel::Public,
            liquidity,
        };
        let rate = self.fees.rate(&key, wall)?.0.0;
        let notional = self.specs.get(inst)?.notional(px, qty)?;
        // A model's f64 (0004): the rate is in basis points of the notional.
        let cost = (notional.nanos as f64 * rate / 10_000.0).round();
        // Never a saturated or NaN-as-zero fee (Codex r4182154747): it must be a finite number
        // of nanos strictly inside i128's range, since the decode scope refuses i128::MIN
        // (Codex r4182342652) and 2^127 is the first value past i128::MAX.
        let fits = cost.is_finite() && cost > i128::MIN as f64 && cost < i128::MAX as f64;
        let cost = fits.then_some(cost as i128)?;
        // `raw` is the venue's wire number in the venue's own sign, not a `Fee`: the codec
        // turns it into one through `DecodeScope::fee`, the only place a fee's sign is set.
        let raw = match self.fee_sign {
            VenueFeeSign::PositiveIsCost => Some(cost),
            VenueFeeSign::PositiveIsRebate => cost.checked_neg(),
        };
        Some(Charge {
            fee: raw?,
            asset: notional.asset,
            notional: notional.nanos,
        })
    }

    /// The modelled size at `side` and `px` of `inst` that the real book does not show:
    /// SimVenue's own resting orders, which it never shows, and the injected orders' size it
    /// has not shown yet. It fits in lots, since a placement or injection that would push its
    /// level past them is refused; it would saturate.
    fn own(&self, inst: InstrumentId, side: BookSide, px: Ticks) -> Lots {
        let at = self
            .live
            .values()
            .filter(|o| o.inst == inst && o.side.book_side() == side && o.px == px)
            .map(|o| o.qty.checked_sub(o.cum).unwrap_or(Lots::ZERO));
        let unshown = self.injected.values().filter(|i| i.at(inst, side, px));
        let at = at.chain(unshown.map(|i| i.unshown));
        at.fold(Lots::ZERO, |sum, left| {
            sum.checked_add(left).unwrap_or(MAX_LOTS)
        })
    }

    /// The order the venue knows by `target`, live or ended.
    fn lookup(&self, target: &Target) -> Option<u64> {
        match target {
            // Only the exact spelling the venue gave (Codex r4182991987): "S00" is not "S0".
            Target::Venue(v) => {
                let n = v.strip_prefix('S').and_then(|n| n.parse().ok());
                n.filter(|&n| vid(n) == *v)
            }
            Target::Client(cid) => self.by_cid.get(cid).copied(),
        }
    }

    /// The refusal of a command naming order `n`, which does not rest: it ended, or the venue
    /// never had it.
    fn missing(&self, n: Option<u64>) -> Refusal {
        match n.and_then(|n| self.ended.get(&n)) {
            Some(ended) => Refusal::Terminal(ended.hint()),
            None => Refusal::NotFound,
        }
    }

    /// Placement `p`, item `idx` of its request, arrived at `at`. A two-phase venue accepts it
    /// provisionally (decision 0099): one its risk check is configured to refuse is held for
    /// that refusal; any other is placed now, and its final acceptance is due once the
    /// venue's `risk_reject_window` has passed. Its refusals are given at once in either
    /// phase model.
    fn place(&mut self, p: Place, idx: u16, at: At) -> Item {
        let Some(window) = self.risk_window else {
            return self.place_now(p, at);
        };
        let (rpc, risk) = (p.rpc, self.risk_rejects.remove(&p.cid));
        let mut item = match risk {
            Some((after, refusal)) => self.hold(p, (rpc, idx), at, after, refusal),
            None => self.place_now(p, at),
        };
        if let ItemResult::Accepted {
            cid,
            vid,
            provisional,
        } = &mut item.result
        {
            *provisional = true;
            if risk.is_none() {
                let (cid, vid) = (cid.clone(), vid.clone());
                self.settle_at(due(at, window), (rpc, idx), Phase::Final { cid, vid });
            }
        }
        item
    }

    /// Schedules item `item.1` of request `item.0`'s second phase, `phase`, at `when`.
    fn settle_at(&mut self, when: At, item: (u64, u16), phase: Phase) {
        let settle = Settle {
            wall: when.wall,
            rpc: item.0,
            idx: item.1,
            phase,
            other: self.placing_other,
        };
        self.settles.insert((when.mono, self.settled), settle);
        self.settled += 1;
    }

    /// Holds placement `p`, item `item`, arrived at `at`, for a risk check that refuses it as
    /// `refusal` `after` then: refused at once where any rule refuses an ordinary placement,
    /// those its matching judges included (a post-only cross, a level the book does not know,
    /// a fill no rate charges; Codex r4309341209), and otherwise accepted without matching or
    /// resting.
    fn hold(
        &mut self,
        p: Place,
        item: (u64, u16),
        at: At,
        after: Duration,
        refusal: RiskRefusal,
    ) -> Item {
        // Matched as a dry run: its queue is put back, whatever matching did to it.
        let queue = self.queues.get(&p.inst).cloned();
        let judged = self
            .check_place(&p)
            .and_then(|()| self.match_order(&matched(&p), OrderKey(self.orders), at));
        match queue {
            Some(queue) => self.queues.insert(p.inst, queue),
            None => self.queues.remove(&p.inst),
        };
        if let Err(refusal) = judged {
            return Item::refused(refusal);
        }
        let when = due(at, after);
        let n = self.orders;
        self.orders += 1;
        self.by_cid.insert(p.cid.clone(), n);
        let order = self.resting(&p);
        self.held.insert(n, Held { order, px: p.px });
        self.settle_at(when, item, Phase::Reject { n, refusal });
        Item::accepted(p.cid, n, Vec::new())
    }

    /// The order placement `p` places, as the venue holds it before any fill.
    fn resting(&self, p: &Place) -> Resting {
        Resting {
            cid: p.cid.clone(),
            inst: p.inst,
            side: p.side,
            px: p.px.unwrap_or(Ticks(0)),
            qty: p.qty,
            cum: Lots::ZERO,
            post_only: p.post_only,
            reduce_only: p.reduce_only,
            guarded: self.protected
                && (!self.placing_other
                    || matches!(
                        self.cancel_on_disconnect,
                        CancelOnDisconnect::AccountWide { .. }
                    )),
        }
    }

    /// Placement `p`, arrived at `at`, matched and resting or ended now.
    fn place_now(&mut self, p: Place, at: At) -> Item {
        let key = OrderKey(self.orders);
        let taken = self
            .check_place(&p)
            .and_then(|()| self.match_order(&matched(&p), key, at));
        match taken {
            Ok(taken) => self.commit_place(p, taken),
            Err(refusal) => Item::refused(refusal),
        }
    }

    fn check_place(&self, p: &Place) -> Result<(), Refusal> {
        if self.by_cid.contains_key(&p.cid) {
            return Err(Refusal::DuplicateClientId);
        }
        self.check_order(p.inst, p.qty, p.px)
    }

    /// An order of `qty` lots in total at `px` judged by its instrument's spec.
    fn check_order(&self, inst: InstrumentId, qty: Lots, px: Option<Ticks>) -> Result<(), Refusal> {
        // The venue judges an order's size by its spec, so with none it places nothing
        // (Codex r4183669448).
        let spec = self.specs.get(inst).ok_or(Refusal::NoBook)?;
        // Zero lots is never an order (Codex r4182678519; `InstrumentSpec::floor_qty`), nor is
        // one below the spec's minimum or above its largest order (Codex r4183669448).
        let too_big = spec.max_order_size.is_some_and(|max| qty > max);
        if qty == Lots::ZERO || qty < spec.min_size || too_big {
            return Err(Refusal::InvalidQty);
        }
        // A limit price must be one the grid accepts (Codex r4184245564).
        if px.is_some_and(|px| !spec.price_grid.valid_at(px)) {
            return Err(Refusal::InvalidPrice);
        }
        Ok(())
    }

    /// What an order does, decided before anything but its queue changes: the fills it takes,
    /// each with its fee, the resting orders of ours it trades with, and whether its rest was
    /// queued under `key`.
    ///
    /// It meets the opposite side as the venue would (decision 0051): each price best first,
    /// within its limit, where the displayed level has public size left or an order of ours
    /// rests. At a price it takes the public size ahead of each of our orders there, in their
    /// match order, then meets that order: a venue that prevents self-trades expires the
    /// crossing order there (`EXPIRE_TAKER`), one that does not fills both. What is left of the
    /// public size behind them is taken last.
    fn match_order(&mut self, p: &Match, key: OrderKey, at: At) -> Result<Taken, Refusal> {
        let book = self.trading_book(p.inst).ok_or(Refusal::NoBook)?;
        let top = book.top(usize::MAX).map_err(|_| Refusal::NoBook)?;
        let maker = p.side.opposite();
        let maker_bid = maker == Side::Buy;
        let shown = match p.side {
            Side::Buy => top.asks,
            Side::Sell => top.bids,
        };
        // What each opposite level still holds: trades printed there, or through it, whose
        // shrink the book has not shown yet took their size first (Codex r4185186386), and so
        // did our earlier crossing orders since the book's last event there (decision 0051).
        let mut prices: BTreeMap<Ticks, Lots> = shown
            .iter()
            .map(|lvl| {
                (
                    lvl.px,
                    self.unshown(p.inst, maker.book_side(), lvl.px, lvl.qty),
                )
            })
            .filter(|&(_, qty)| qty > Lots::ZERO)
            .collect();
        // Our own resting orders on that side are in the real book, though its feed never
        // shows them.
        let ours = self
            .live
            .values()
            .filter(|o| o.inst == p.inst && o.side == maker);
        for o in ours {
            prices.entry(o.px).or_insert(Lots::ZERO);
        }
        let within = |lvl_px: Ticks| match (p.px, p.side) {
            (None, _) => true,
            (Some(px), Side::Buy) => lvl_px <= px,
            (Some(px), Side::Sell) => lvl_px >= px,
        };
        let mut prices: Vec<(Ticks, Lots)> = prices.into_iter().collect();
        if p.side == Side::Sell {
            prices.reverse();
        }
        prices.retain(|&(px, _)| within(px));
        if p.post_only && !prices.is_empty() {
            return Err(Refusal::PostOnlyWouldCross);
        }
        let mut walk = Walk::default();
        let mut left = p.qty;
        for (px, public) in prices {
            if left == Lots::ZERO || walk.expired {
                break;
            }
            left = self.meet_level(p.inst, maker, px, public, left, &mut walk);
        }
        // A fill-or-kill order that cannot fill whole takes nothing, so it needs no fee
        // (Codex r4182154743): fees are looked up only for the fills that will happen.
        if p.tif == TifTag::Fok && left > Lots::ZERO {
            walk = Walk {
                expired: walk.expired,
                ..Walk::default()
            };
            left = p.qty;
        }
        let mut takes = Vec::new();
        for &(px, qty) in &walk.takes {
            let fee = self.fee(p.inst, Liquidity::Taker, px, qty, at.wall);
            takes.push((px, qty, fee.ok_or(Refusal::NoFee)?));
        }
        let mut makers = Vec::new();
        for &(n, px, qty) in &walk.makers {
            let fee = self.fee(p.inst, Liquidity::Maker, px, qty, at.wall);
            makers.push((n, qty, fee.ok_or(Refusal::NoFee)?));
        }
        let level = |(px, qty)| ((p.inst, maker_bid, px), qty);
        let depleted = walk.depleted.into_iter().map(level).collect();
        let rests = match p.px {
            Some(px) if p.tif == TifTag::Gtc && left > Lots::ZERO && !walk.expired => {
                let side = p.side.book_side();
                let book = self.trading_book(p.inst).ok_or(Refusal::NoBook)?;
                let shown = book.level(side, px).ok().flatten().ok_or(Refusal::NoBook)?;
                // Trades printed at the price whose shrink the level has not shown yet took
                // their size before the order arrived (Codex r4184245578): it queues behind
                // what they left, and that shrink, which they explain, moves nothing.
                let shown = self.unshown(p.inst, side, px, shown);
                // Codex r4183438501: the size at the price, the public size, every simulated
                // order resting there and this one together, must fit in lots, so the venue's
                // own size there is never truncated.
                let shown = shown
                    .checked_add(self.own(p.inst, side, px))
                    .filter(|shown| shown.checked_add(left).is_some())
                    .ok_or(Refusal::InvalidQty)?;
                let order = NewOrder {
                    side: p.side,
                    px,
                    channel: Channel::Public,
                    qty: left,
                };
                self.queue_of(p.inst)
                    .accept_shown(key, order, shown)
                    .map_err(|_| Refusal::NoBook)?;
                true
            }
            _ => false,
        };
        Ok(Taken {
            takes,
            rests,
            expired: walk.expired,
            makers,
            depleted,
            ahead: walk.ahead,
        })
    }

    /// The crossing order, `left` lots still to fill, meets the opposite level at `px` on
    /// `maker`'s side, where `public` lots of public size are left: it takes the public size
    /// ahead of each order of ours there, then meets that order, and takes the public size
    /// behind them last. Records what it did in `walk`; gives what it has left.
    fn meet_level(
        &self,
        inst: InstrumentId,
        maker: Side,
        px: Ticks,
        public: Lots,
        mut left: Lots,
        walk: &mut Walk,
    ) -> Lots {
        let queued = self.queues.get(&inst).map(|q| q.at_level(maker, px));
        // Only our own orders: an injected one is another process's, met only as the public
        // size the book shows of it (decision 0051).
        let ours: Vec<_> = queued
            .unwrap_or_default()
            .into_iter()
            .filter(|(key, _)| self.live.contains_key(&key.0))
            .collect();
        let (mut public_taken, mut traded) = (Lots::ZERO, Lots::ZERO);
        let mut reached = BTreeSet::new();
        for &(key, pos) in &ours {
            // The public size ahead of it, as far as the level still has any.
            let ahead = pos.ahead.checked_sub(public_taken).unwrap_or(Lots::ZERO);
            let rest = public.checked_sub(public_taken).unwrap_or(Lots::ZERO);
            let take = ahead.min(rest).min(left);
            public_taken = sum(public_taken, take);
            left = left.checked_sub(take).unwrap_or(Lots::ZERO);
            if left == Lots::ZERO {
                break;
            }
            // It meets ours: nothing is ahead of ours any more.
            reached.insert(key);
            if self.prevents_self_trade {
                walk.expired = true;
                break;
            }
            let qty = pos.remaining.min(left);
            left = left.checked_sub(qty).unwrap_or(Lots::ZERO);
            traded = sum(traded, qty);
            walk.makers.push((key.0, px, qty));
            if left == Lots::ZERO {
                break;
            }
        }
        if !walk.expired {
            let rest = public.checked_sub(public_taken).unwrap_or(Lots::ZERO);
            let take = rest.min(left);
            public_taken = sum(public_taken, take);
            left = left.checked_sub(take).unwrap_or(Lots::ZERO);
        }
        // The public size it took was at the front of the level, so it was ahead of every
        // order of ours there it did not reach.
        let ahead = ours.iter().map(|&(key, pos)| {
            let ahead = pos.ahead.checked_sub(public_taken).unwrap_or(Lots::ZERO);
            (
                key,
                if reached.contains(&key) {
                    Lots::ZERO
                } else {
                    ahead
                },
            )
        });
        walk.ahead.extend(ahead);
        let at_px = sum(public_taken, traded);
        if at_px > Lots::ZERO {
            walk.takes.push((px, at_px));
        }
        if public_taken > Lots::ZERO {
            walk.depleted.push((px, public_taken));
        }
        left
    }

    fn commit_place(&mut self, p: Place, taken: Taken) -> Item {
        let n = self.orders;
        self.orders += 1;
        self.by_cid.insert(p.cid.clone(), n);
        let order = self.resting(&p);
        let events = self.commit(n, order, p.px, taken);
        Item::accepted(p.cid, n, events)
    }

    /// Order `n`, as `order` with its price `px`, takes `taken`'s fills as the taker and rests
    /// or ends: its fill and order events.
    fn commit(
        &mut self,
        n: u64,
        mut order: Resting,
        px: Option<Ticks>,
        taken: Taken,
    ) -> Vec<Reply> {
        let vid = vid(n);
        let mut events = Vec::new();
        // What it took from the displayed levels stays taken until the book's next event
        // there, and the orders of ours there moved up by what it took ahead of them.
        for (level, qty) in taken.depleted {
            let depleted = self.depleted.entry(level).or_insert(Lots::ZERO);
            *depleted = sum(*depleted, qty);
        }
        if let Some(queue) = self.queues.get_mut(&order.inst) {
            for (key, ahead) in taken.ahead {
                queue.set_ahead(key, ahead);
            }
        }
        let last = taken.takes.len();
        for (i, (fill_px, qty, charge)) in taken.takes.into_iter().enumerate() {
            order.cum = order.cum.checked_add(qty).unwrap_or(order.cum);
            let fill = self.fill_record(&order, &vid, fill_px, qty, Liquidity::Taker, charge);
            if self.native_fills {
                events.push(Reply::Fill(fill));
            } else if i + 1 < last {
                // A derived-fills venue's update carries each fill but the last, which the
                // order's closing event below carries.
                events.push(Reply::Order(order_event(&order, &vid, SimState::Open, px)));
            }
        }
        let state = if taken.rests {
            SimState::Open
        } else if order.cum == order.qty {
            SimState::Filled
        } else if taken.expired {
            SimState::Canceled(CancelReason::SelfTrade)
        } else {
            SimState::Canceled(CancelReason::Unfilled)
        };
        events.push(Reply::Order(order_event(&order, &vid, state, px)));
        if state == SimState::Open {
            self.live.insert(n, order);
        } else {
            self.ended.insert(n, Ended { order, px, state });
        }
        // The orders of ours it traded with, where the venue lets one account trade with
        // itself: each one's maker fill, after the crossing order's own events.
        // Each is one the walk found resting, and no other order has moved it since.
        let makers = taken.makers.into_iter();
        let makers =
            makers.filter_map(|(m, qty, charge)| Some((m, self.live.remove(&m)?, qty, charge)));
        for (m, resting, qty, charge) in makers.collect::<Vec<_>>() {
            let left = resting.qty.checked_sub(resting.cum);
            let remaining = left.and_then(|l| l.checked_sub(qty)).unwrap_or(Lots::ZERO);
            let queue = self.queue_of(resting.inst);
            if remaining == Lots::ZERO {
                queue.remove(OrderKey(m));
            } else {
                queue.set_remaining(OrderKey(m), remaining);
            }
            events.extend(self.maker_events(m, resting, qty, remaining, charge));
        }
        events
    }

    fn fill_record(
        &mut self,
        order: &Resting,
        vid: &str,
        px: Ticks,
        qty: Lots,
        liquidity: Liquidity,
        charge: Charge,
    ) -> FillRecord {
        let fid = format!("F{}", self.fills);
        self.fills += 1;
        let signed = match order.side {
            Side::Buy => i128::from(qty.get()),
            Side::Sell => -i128::from(qty.get()),
        };
        // Its lots saturate only past 2^63 fills of an i64 of lots each, which never happens.
        let position = self.positions.entry(order.inst).or_insert(Position::FLAT);
        let pnl = position.fill(signed, charge.notional);
        FillRecord {
            fid,
            cid: order.cid.clone(),
            vid: vid.to_owned(),
            inst: order.inst,
            side: order.side,
            px,
            qty,
            cum: order.cum,
            liquidity,
            fee: charge.fee,
            pnl,
            // The engine accrues no funding on a position, so a fill realizes none (decision
            // 0050; FBC-uki4).
            funding: Some(0),
            asset: charge.asset,
        }
    }

    fn amend(&mut self, a: Amend, at: At) -> Item {
        let n = self.lookup(&a.target);
        // A placement held for its risk check never rests, so it has nothing to amend; it
        // stays held, neither ended nor unknown to the venue (decision 0102).
        if n.is_some_and(|n| self.held.contains_key(&n)) {
            return Item::refused(Refusal::NotAmendable(NotAmendable::Unsupported));
        }
        let found = n.and_then(|n| self.live.get(&n).map(|o| (n, o.clone())));
        let Some((n, order)) = found else {
            return Item::refused(self.missing(n));
        };
        match self.match_amend(n, &order, &a, at) {
            Ok((amended, taken)) => {
                // The amended order's event first (Codex r4186905749), as the venue reports
                // it or a codec turns its reply into it, then what it takes.
                let vid = vid(n);
                let state = SimState::Amended;
                let event = Reply::Order(order_event(&amended, &vid, state, Some(a.px)));
                let quiet = taken.takes.is_empty() && taken.rests;
                let mut events = self.commit(n, amended, Some(a.px), taken);
                // An amended order that takes nothing rests as the amended event says.
                if quiet {
                    events.clear();
                }
                events.insert(0, event);
                Item::accepted(order.cid, n, events)
            }
            // A venue whose refused amend does not keep the original cancels it.
            Err(refusal) if self.amend.is_some_and(|caps| !caps.reject_keeps_original) => {
                self.live.remove(&n);
                let event = self.end(n, order, SimState::Canceled(CancelReason::Venue));
                Item {
                    result: ItemResult::Rejected(refusal),
                    events: vec![event],
                }
            }
            Err(refusal) => Item::refused(refusal),
        }
    }

    /// What amending resting order `n` (`order`) as `a` does, decided before anything but its
    /// queue changes: the order as amended, and what it takes and whether it rests.
    fn match_amend(
        &mut self,
        n: u64,
        order: &Resting,
        a: &Amend,
        at: At,
    ) -> Result<(Resting, Taken), Refusal> {
        let unsupported = Refusal::NotAmendable(NotAmendable::Unsupported);
        let caps = self.amend.ok_or(unsupported)?;
        // Every resting order is a good-till-cancelled limit order; an amend changes its
        // price, size and flags, never its instrument, side or time in force.
        if a.inst != order.inst || a.side != order.side || a.tif != TifTag::Gtc {
            return Err(unsupported);
        }
        let rest = match caps.qty_semantics {
            AmendQty::TotalIncludingFilled => a.qty.checked_sub(order.cum),
            AmendQty::Remaining => Some(a.qty),
        };
        let rest = rest
            .filter(|rest| *rest > Lots::ZERO)
            .ok_or(Refusal::InvalidQty)?;
        let total = order.cum.checked_add(rest).ok_or(Refusal::InvalidQty)?;
        let flags = (a.post_only, a.reduce_only) != (order.post_only, order.reduce_only);
        let priced = a.px != order.px;
        // The size changes as the venue reads its own quantity: the total, or what remains.
        let sized = match caps.qty_semantics {
            AmendQty::TotalIncludingFilled => total != order.qty,
            AmendQty::Remaining => Some(rest) != order.qty.checked_sub(order.cum),
        };
        if (priced && !caps.price) || (sized && !caps.qty) || (flags && !caps.flags) {
            return Err(unsupported);
        }
        if order.cum > Lots::ZERO && !caps.when_partially_filled {
            return Err(Refusal::NotAmendable(NotAmendable::PartiallyFilled));
        }
        self.check_order(a.inst, total, Some(a.px))?;
        let amended = Resting {
            px: a.px,
            qty: total,
            post_only: a.post_only,
            reduce_only: a.reduce_only,
            ..order.clone()
        };
        let (key, side) = (OrderKey(n), a.side.book_side());
        // Design §4.5: the order keeps its place only where the venue is known to keep it, and
        // only at its price; a place at another price is no place to keep.
        if caps.keeps_priority == Some(true) && !priced {
            let left = order.qty.checked_sub(order.cum).unwrap_or(Lots::ZERO);
            // As a placement (Codex r4183438501): a larger rest must fit in lots with the
            // level's size and the other modelled orders there, so the level must be known
            // (Codex r4186502494); a smaller one fits where the order did.
            if rest > left {
                let book = self.trading_book(a.inst);
                let shown = book.and_then(|b| b.level(side, a.px).ok().flatten());
                let shown = shown.ok_or(Refusal::NoBook)?;
                // Less what trades took that the book has not shown (Codex r4186693205).
                let shown = self.unshown(a.inst, side, a.px, shown);
                let others = self.own(a.inst, side, a.px).checked_sub(left);
                let fits = others
                    .and_then(|o| o.checked_add(shown))
                    .and_then(|o| o.checked_add(rest));
                fits.ok_or(Refusal::InvalidQty)?;
            }
            self.queue_of(a.inst).set_remaining(key, rest);
            return Ok((amended, Taken::resting()));
        }
        // Otherwise it is matched as a new order at its price, without its old place or its
        // old size at the venue, both put back if the venue refuses it.
        let queue = self.queues.get(&a.inst).cloned();
        let resting = self.live.remove(&n);
        self.queue_of(a.inst).remove(key);
        let m = Match {
            inst: a.inst,
            side: a.side,
            px: Some(a.px),
            qty: rest,
            tif: TifTag::Gtc,
            post_only: a.post_only,
        };
        let taken = self.match_order(&m, key, at);
        if taken.is_err() {
            self.queues.extend(queue.map(|q| (a.inst, q)));
            self.live.extend(resting.map(|o| (n, o)));
        }
        Ok((amended, taken?))
    }

    /// Ends the order `target` names: resting, or held for its risk check, which it withdraws
    /// before the check refuses it.
    fn cancel(&mut self, target: &Target) -> Item {
        let n = self.lookup(target);
        let live = |e: &mut SimEngine, n| e.live.remove(&n).map(|o| (Some(o.px), o));
        let held = |e: &mut SimEngine, n| e.held.remove(&n).map(|h| (h.px, h.order));
        let found = n.and_then(|n| live(self, n).or_else(|| held(self, n)).map(|o| (n, o)));
        let Some((n, (px, order))) = found else {
            return Item::refused(self.missing(n));
        };
        let cid = order.cid.clone();
        let event = self.end_at(n, order, px, SimState::Canceled(CancelReason::Requested));
        Item::accepted(cid, n, vec![event])
    }

    /// Ends every resting order SimVenue placed on `inst`, and nothing else (an instrument
    /// cancel-all is never widened to the account, and injected orders are not SimVenue's).
    fn cancel_all(&mut self, rpc: u64, inst: InstrumentId, at: At) {
        self.answer(at, Reply::Done { rpc });
        let state = SimState::Canceled(CancelReason::Requested);
        self.end_all(at, state, |o| o.inst == inst);
    }

    fn query(&mut self, q: Query, at: At) {
        let n = self.lookup(&q.target);
        let live = n.and_then(|n| {
            let o = self.live.get(&n)?;
            Some(order_event(o, &vid(n), SimState::Open, Some(o.px)))
        });
        // One held for its risk check is the venue's, open as placed.
        let held = n.and_then(|n| {
            let h = self.held.get(&n)?;
            Some(order_event(&h.order, &vid(n), SimState::Open, h.px))
        });
        let ended = n.and_then(|n| {
            let e = self.ended.get(&n)?;
            Some(order_event(&e.order, &vid(n), e.state, e.px))
        });
        let reply = Reply::Query {
            rpc: q.head.rpc,
            vid: q.vid,
            cid: q.cid,
            found: live.or(held).or(ended),
        };
        self.answer(at, reply);
    }

    /// Answers resync `req` asked at `asked` (decision 0049), in one frame: the orders resting
    /// and the positions the fills imply when the venue acts, its watermark the request's wall
    /// time, echoing its number.
    fn resync(&mut self, asked: WallNs, req: u64, at: At) {
        let live = self.live.iter();
        let live = live.map(|(&n, o)| (n, order_event(o, &vid(n), SimState::Open, Some(o.px))));
        // The placements held for their risk check are the venue's too, open as placed.
        let held = self.held.iter();
        let held = held.map(|(&n, h)| (n, order_event(&h.order, &vid(n), SimState::Open, h.px)));
        let orders: BTreeMap<u64, OrderEvent> = live.chain(held).collect();
        let reply = Reply::Resync {
            wm: asked,
            req,
            orders: orders.into_values().collect(),
            positions: self.positions.iter().map(|(&i, p)| (i, p.lots)).collect(),
        };
        self.answer(at, reply);
    }

    /// Takes resting order `n` out of its queue and records it as `state` ended it: its order
    /// event.
    fn end(&mut self, n: u64, order: Resting, state: SimState) -> Reply {
        let px = Some(order.px);
        self.end_at(n, order, px, state)
    }

    /// As [`end`](SimEngine::end), for order `n` at price `px` (`None` for a market order).
    fn end_at(&mut self, n: u64, order: Resting, px: Option<Ticks>, state: SimState) -> Reply {
        if let Some(queue) = self.queues.get_mut(&order.inst) {
            queue.remove(OrderKey(n));
        }
        let event = Reply::Order(order_event(&order, &vid(n), state, px));
        self.ended.insert(n, Ended { order, px, state });
        event
    }

    fn level(
        &mut self,
        ev: &MdEvent,
        inst: InstrumentId,
        side: BookSide,
        px: Ticks,
        qty: Lots,
    ) -> Result<(), SimError> {
        let book = self.trading_book(inst);
        let in_snapshot = book.is_some_and(|b| b.snapshot_in_progress().is_some());
        let before = book
            .filter(|_| !in_snapshot)
            .and_then(|b| b.level(side, px).ok().flatten());
        self.books.apply(ev).map_err(SimError::Book)?;
        // The book's event at the level replaces what our crossing orders took there
        // (decision 0051), whatever it shows.
        self.depleted.remove(&(inst, side == BookSide::Bid, px));
        match before {
            Some(before) => {
                self.level_changed(inst, side, px, before, qty);
                Ok(())
            }
            // A snapshot's levels are compared at its end. Outside one, a level the book did
            // not know is a change too (Codex r4183669454): its size already reflects the
            // trades printed there, so they explain none of its next shrink.
            None if !in_snapshot => {
                self.traded.remove(&(inst, side == BookSide::Bid, px));
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// A replacement snapshot of `inst`'s trading book completed: each level a resting or
    /// injected order sits at, or trades printed at, changed from its size in the book replaced
    /// to its size in the snapshot, as a delta would have changed it (Codex r4182154723), and
    /// no trade before the snapshot explains a later change.
    fn snapshot_end(&mut self, ev: &MdEvent, inst: InstrumentId) -> Result<(), SimError> {
        // The levels a modelled order sits at, and those trades printed at since they changed.
        let orders = self.live.values().filter(|o| o.inst == inst);
        let mut held: BTreeSet<(bool, Ticks)> =
            orders.map(|o| (o.side == Side::Buy, o.px)).collect();
        let injected = self.injected.values().filter(|i| i.order.inst == inst);
        held.extend(injected.map(|i| (i.order.side == Side::Buy, i.order.px)));
        let traded = self.traded.keys().filter(|key| key.0 == inst);
        held.extend(traded.map(|&(_, bid, px)| (bid, px)));
        let side = |bid| if bid { BookSide::Bid } else { BookSide::Ask };
        let size = |engine: &SimEngine, bid, px| {
            let book = engine.trading_book(inst);
            book.and_then(|b| b.level(side(bid), px).ok().flatten())
        };
        let before: Vec<_> = held.iter().map(|&(bid, px)| size(self, bid, px)).collect();
        self.books.apply(ev).map_err(SimError::Book)?;
        // It restates every level, so nothing our crossing orders took survives it.
        self.depleted.retain(|key, _| key.0 != inst);
        for (&(bid, px), before) in held.iter().zip(before) {
            if let (Some(before), Some(after)) = (before, size(self, bid, px)) {
                self.level_changed(inst, side(bid), px, before, after);
            }
            // The snapshot restates every level, so it ends what the trades printed there
            // explain whatever it shows: a size equal to the one it replaced (Codex
            // r4184026666), or sizes that cannot be compared, at a level the old or the new
            // book does not reach (Codex r4182678488).
            self.traded.remove(&(inst, bid, px));
        }
        Ok(())
    }

    /// The trading book's level at `side` and `px` changed from `before` to `after`. The
    /// trades printed at it since its last change explain a shrink up to their size, and the
    /// rest of the shrink is a level cancel; the change ends what those trades explain, so
    /// none is carried to a later change (Codex r4182154731).
    fn level_changed(
        &mut self,
        inst: InstrumentId,
        side: BookSide,
        px: Ticks,
        before: Lots,
        after: Lots,
    ) {
        // A repeat of the level's size is no change (Codex r4182448165): the trades still
        // explain its next one.
        if before == after {
            return;
        }
        // A growth shows the injected orders there it has not shown yet, in injection order.
        let mut grown = after.checked_sub(before).unwrap_or(Lots::ZERO);
        for held in self.injected.values_mut().filter(|i| i.at(inst, side, px)) {
            let shown = held.unshown.min(grown);
            held.unshown = held.unshown.checked_sub(shown).unwrap_or(Lots::ZERO);
            grown = grown.checked_sub(shown).unwrap_or(Lots::ZERO);
        }
        let traded = self.traded.remove(&(inst, side == BookSide::Bid, px));
        let shrunk = before.checked_sub(after).unwrap_or(Lots::ZERO);
        let cancelled = shrunk
            .checked_sub(traded.unwrap_or(Lots::ZERO))
            .unwrap_or(Lots::ZERO);
        // The public size and the simulated orders there each fit in lots, but together may
        // not (Codex r4185186401): the level's size before is counted in an i128, so the
        // Middle bracket's share is never taken of a truncated level.
        let own = self.own(inst, side, px);
        let level_before = i128::from(before.get()) + i128::from(own.get());
        if let Some(queue) = self.queues.get_mut(&inst) {
            // `cancelled` is at most the public shrink, so at most `level_before`.
            queue.level_cancel_wide(side, px, cancelled, level_before);
        }
    }

    fn trade(&mut self, inst: InstrumentId, aggressor: Aggressor, px: Ticks, qty: Lots, at: At) {
        // A trade of no size says nothing of any level, the ones it printed through included
        // (Codex r4184778419), as the queue model holds for its own levels.
        if qty == Lots::ZERO {
            return;
        }
        let Some(book) = self.trading_book(inst) else {
            return;
        };
        let taker = match aggressor {
            Aggressor::Buyer => Side::Buy,
            Aggressor::Seller => Side::Sell,
            Aggressor::Unknown => {
                let Ok(touch) = book.touch() else {
                    return;
                };
                if touch.ask.is_some_and(|a| px >= a.px) {
                    Side::Buy
                } else if touch.bid.is_some_and(|b| px <= b.px) {
                    Side::Sell
                } else {
                    return;
                }
            }
        };
        // A print through a level emptied it first (Codex r4184546701): each known level the
        // taker's side shows at a better price than the print's is credited with its whole
        // size, so its removal is explained and an order arriving there queues behind none of
        // it.
        let top = book.top(usize::MAX).map(|top| match taker {
            Side::Buy => top.asks,
            Side::Sell => top.bids,
        });
        let through = top
            .unwrap_or_default()
            .into_iter()
            .filter(|lvl| match taker {
                Side::Buy => lvl.px < px,
                Side::Sell => lvl.px > px,
            });
        let bid = taker == Side::Sell;
        let emptied: Vec<_> = through.map(|lvl| ((inst, bid, lvl.px), lvl.qty)).collect();
        for (key, size) in emptied {
            let traded = self.traded.entry(key).or_insert(Lots::ZERO);
            *traded = (*traded).max(size);
        }
        let key = (inst, bid, px);
        let traded = self.traded.get(&key).copied().unwrap_or(Lots::ZERO);
        // Saturated, never dropped (Codex r4182448176): past an i64 of lots the trades
        // explain any shrink a level can show.
        self.traded
            .insert(key, traded.checked_add(qty).unwrap_or(MAX_LOTS));
        let view = TradeView {
            taker,
            px,
            qty,
            channel: Channel::Public,
        };
        // The trade is matched on a copy of the queues first (Codex r4183669469): an order it
        // would fill with no rate to charge is cancelled by the venue and leaves the queue, and
        // the trade is matched again, so the size it would have taken reaches the orders
        // behind it. Each round takes at least one order out of the queue, so this ends. An
        // injected order's fill needs no rate: it is never answered.
        loop {
            let Some(mut queue) = self.queues.get(&inst).cloned() else {
                return;
            };
            let fills = queue.trade(view);
            let priced: Vec<Option<Option<_>>> = fills
                .iter()
                .map(|f| {
                    let fee = || self.fee(inst, Liquidity::Maker, f.px, f.qty, at.wall);
                    let injected = self.injected.contains_key(&f.key.0);
                    if injected {
                        Some(None)
                    } else {
                        fee().map(Some)
                    }
                })
                .collect();
            if priced.iter().all(Option::is_some) {
                self.queues.insert(inst, queue);
                // The queue model holds only resting and injected orders, so each fill names
                // one.
                for (fill, fee) in fills.into_iter().zip(priced.into_iter().flatten()) {
                    match fee {
                        None => self.injected_fill(fill),
                        Some(fee) => {
                            if let Some(order) = self.live.remove(&fill.key.0) {
                                self.maker_fill(fill, order, fee, at);
                            }
                        }
                    }
                }
                return;
            }
            for (fill, _) in fills.iter().zip(&priced).filter(|(_, fee)| fee.is_none()) {
                let n = fill.key.0;
                // Out of the queue whatever the venue holds, so the next round cannot meet it.
                if let Some(queue) = self.queues.get_mut(&inst) {
                    queue.remove(fill.key);
                }
                if let Some(order) = self.live.remove(&n) {
                    // No rate to charge it at: the venue cancels the order rather than fill it.
                    let event = self.end(n, order, SimState::Canceled(CancelReason::Venue));
                    self.answer(at, event);
                }
            }
        }
    }

    fn injected_fill(&mut self, fill: SimFill) {
        if let Some(held) = self.injected.get_mut(&fill.key.0) {
            held.unshown = held.unshown.checked_sub(fill.qty).unwrap_or(Lots::ZERO);
        }
        if fill.remaining == Lots::ZERO {
            self.injected.remove(&fill.key.0);
        }
        self.injected_fills.push(fill);
    }

    fn maker_fill(&mut self, fill: SimFill, order: Resting, charge: Charge, at: At) {
        let events = self.maker_events(fill.key.0, order, fill.qty, fill.remaining, charge);
        for event in events {
            self.answer(at, event);
        }
    }

    /// Resting order `n` (`order`, out of `live`) filled `qty` lots at its price as the maker,
    /// `remaining` left: its fill and order events. It rests again unless filled whole.
    fn maker_events(
        &mut self,
        n: u64,
        mut order: Resting,
        qty: Lots,
        remaining: Lots,
        charge: Charge,
    ) -> Vec<Reply> {
        let vid = vid(n);
        let mut events = Vec::new();
        order.cum = order.cum.checked_add(qty).unwrap_or(order.cum);
        let record = self.fill_record(&order, &vid, order.px, qty, Liquidity::Maker, charge);
        // A derived-fills venue's order update below carries the fill.
        if self.native_fills {
            events.push(Reply::Fill(record));
        }
        let px = Some(order.px);
        let state = if remaining == Lots::ZERO {
            SimState::Filled
        } else {
            SimState::Open
        };
        events.push(Reply::Order(order_event(&order, &vid, state, px)));
        if state == SimState::Open {
            self.live.insert(n, order);
        } else {
            self.ended.insert(n, Ended { order, px, state });
        }
        events
    }
}

/// What an order takes before it changes anything: its fills, `(px, qty, charge)`, whether
/// its rest was queued, whether the venue expired it where it would have traded with an order
/// of ours, the orders of ours it trades with instead (`(n, qty, charge)`, their maker fills),
/// the public size it takes from each displayed level, and the size then ahead of each order
/// of ours at those levels (decision 0051).
struct Taken {
    takes: Vec<(Ticks, Lots, Charge)>,
    rests: bool,
    expired: bool,
    makers: Vec<(u64, Lots, Charge)>,
    depleted: Vec<((InstrumentId, bool, Ticks), Lots)>,
    ahead: Vec<(OrderKey, Lots)>,
}

impl Taken {
    /// An order that takes nothing and rests where it is.
    fn resting() -> Taken {
        Taken {
            takes: Vec::new(),
            rests: true,
            expired: false,
            makers: Vec::new(),
            depleted: Vec::new(),
            ahead: Vec::new(),
        }
    }
}

/// What a crossing order meets on its way through the opposite side, before its fees: the
/// size it takes at each price, `(n, px, qty)` for each order of ours it trades with, the
/// public size it takes at each price, the size then ahead of each order of ours it passes or
/// meets, and whether the venue expired it at one of ours.
#[derive(Default)]
struct Walk {
    takes: Vec<(Ticks, Lots)>,
    makers: Vec<(u64, Ticks, Lots)>,
    depleted: Vec<(Ticks, Lots)>,
    ahead: Vec<(OrderKey, Lots)>,
    expired: bool,
}

/// `a` plus `b`, saturating at the most lots a `Lots` holds.
fn sum(a: Lots, b: Lots) -> Lots {
    a.checked_add(b).unwrap_or(MAX_LOTS)
}

/// What a fill costs: its fee in the venue's fee sign, the asset of that fee, and the fill's
/// notional in nanos of that asset.
#[derive(Copy, Clone, Debug)]
struct Charge {
    fee: i128,
    asset: AssetSym,
    notional: i128,
}

/// The account's position in one instrument, from SimVenue's own fills (decisions 0049,
/// 0050): its signed lots, buys positive, and the notional its open lots were opened at, in
/// nanos of the quote asset; `None` once that sum stops fitting an `i128`, until the position
/// is flat or flips.
#[derive(Copy, Clone, Debug)]
struct Position {
    lots: i128,
    cost: Option<i128>,
}

impl Position {
    const FLAT: Position = Position {
        lots: 0,
        cost: Some(0),
    };

    /// Books a fill of `signed` lots (buys positive) whose notional is `notional`: the price
    /// P&L it realized, positive for a gain. A fill that adds to the position, or opens one,
    /// realizes nothing. One that reduces it realizes, on the lots it closes, their share of
    /// the fill's notional against their share of the position's cost, each share truncated
    /// and taken off what it was taken from, so a position closed whole leaves no cost behind;
    /// the lots past the position's open a new one at their share of the fill. `None` when the
    /// position's cost cannot be counted.
    fn fill(&mut self, signed: i128, notional: i128) -> Option<i128> {
        let before = self.lots;
        self.lots = before.saturating_add(signed);
        // A fill of no lots, which the engine never books, would only add nothing.
        if before == 0 || signed == 0 || (before > 0) == (signed > 0) {
            self.cost = self.cost.and_then(|cost| cost.checked_add(notional));
            return Some(0);
        }
        let (held, qty) = (before.saturating_abs(), signed.saturating_abs());
        let closed = held.min(qty);
        let closing = share(notional, closed, qty);
        let basis = self.cost.and_then(|cost| share(cost, closed, held));
        self.cost = self.cost.zip(basis).map(|(cost, basis)| cost - basis);
        if closed == held {
            // Flat, or flipped: what is open was opened by this fill alone.
            self.cost = closing.map(|closing| notional - closing);
        }
        let (closing, basis) = (closing?, basis?);
        if before > 0 {
            closing.checked_sub(basis)
        } else {
            basis.checked_sub(closing)
        }
    }
}

/// `x`'s share `part` of `whole` (`0 < part <= whole`), truncated toward zero, without forming
/// `x * part`; `None` only when `whole` passes 2^63, where its remainder times `part` may not
/// fit.
fn share(x: i128, part: i128, whole: i128) -> Option<i128> {
    let (each, rest) = (x / whole, x % whole);
    Some(each * part + rest.checked_mul(part)? / whole)
}

/// The most lots a `Lots` holds.
const MAX_LOTS: Lots = match Lots::new(i64::MAX) {
    Some(lots) => lots,
    None => Lots::ZERO,
};

/// What placement `p` matches as.
fn matched(p: &Place) -> Match {
    Match {
        inst: p.inst,
        side: p.side,
        px: p.px,
        qty: p.qty,
        tif: p.tif,
        post_only: p.post_only,
    }
}

/// The venue's id for its `n`th order.
fn vid(n: u64) -> String {
    format!("S{n}")
}

fn order_event(order: &Resting, vid: &str, state: SimState, px: Option<Ticks>) -> OrderEvent {
    OrderEvent {
        cid: order.cid.clone(),
        vid: vid.to_owned(),
        inst: order.inst,
        side: order.side,
        state,
        cum: order.cum,
        px,
        qty: order.qty,
        post_only: order.post_only,
        reduce_only: order.reduce_only,
    }
}

/// `wall` plus `d`, saturating.
/// The instant `ttl` after `at`, on both clocks.
fn due(at: At, ttl: Duration) -> At {
    At {
        mono: at.mono + ttl,
        wall: after(at.wall, ttl),
    }
}

fn after(wall: WallNs, d: Duration) -> WallNs {
    let nanos = i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
    WallNs(wall.0.saturating_add(nanos))
}

/// The book an event is about, if it is about one. The match names every event, so a new book
/// event cannot fall through to `None` and escape an epoch's end (decision 0124).
fn book_of(ev: &MdEvent) -> Option<(InstrumentId, BookId)> {
    match *ev {
        MdEvent::BookSnapshotBegin { inst, book, .. }
        | MdEvent::BookSnapshotEnd { inst, book }
        | MdEvent::Level { inst, book, .. }
        | MdEvent::Window { inst, book, .. }
        | MdEvent::SidePrune { inst, book, .. }
        | MdEvent::SideClear { inst, book, .. }
        | MdEvent::Health {
            inst,
            feed: Feed::Book(book),
            ..
        } => Some((inst, book)),
        MdEvent::Health { .. }
        | MdEvent::Touch { .. }
        | MdEvent::Trade { .. }
        | MdEvent::Mark { .. }
        | MdEvent::Index { .. }
        | MdEvent::Funding { .. }
        | MdEvent::Stats { .. }
        | MdEvent::Status { .. } => None,
    }
}
