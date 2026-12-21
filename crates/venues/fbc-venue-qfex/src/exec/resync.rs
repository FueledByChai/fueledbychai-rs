//! The probe's resync (FBC-jxau, decision 0132 item 5), under either probe mode (decisions 0143
//! and 0145), under `production_supervised` (decision 0166) and with no mode (FBC-aecm): one
//! `ResyncBegin` ... `ResyncEnd` bracket, its watermark the resync call's wall time, built from
//! three reads and pushed only once every read has answered. With no probe mode, and under
//! `production_supervised`, its third read, of missed fills, and the orders it holds are decision
//! 0164's (below); under either probe mode decision 0132 item 5 and 0147 stand as written, but
//! that an ended order is held owing there too, as decision 0164 item 3 holds one (decision 0173,
//! below).
//!
//! - **A start with no order open, under `production_reconnecting`** (decision 0175 item 3), at
//!   every epoch: the next paragraph's rule, but each non-zero position on a held symbol is pushed
//!   as below; one on a symbol not held still ends the epoch (`start_not_flat`). Its opening forgot every order placed, so no trades are read.
//! - **An empty and flat start, under `production_supervised` alone** (decision 0166's fence
//!   (b)). A `get_user_orders` page listing any row (an order, ours or not, a TWAP, a stop-kind
//!   row, a row on a symbol not held) ends the epoch, counted (`start_listed`), before anything of
//!   it is read; so does a `GET /user/positions` row, on any symbol, held or not, that counts an
//!   open order or states a non-zero position (`start_not_flat`), before any row is skipped or
//!   read, whichever answer comes first. Neither pushes anything: the session's gate places
//!   nothing (decision 0058) and nothing is seeded. Decision 0147 item 2's rule for an unheld row
//!   holds there only for a flat one.
//!
//! - **Positions.** The resync call itself sends the one signed REST read, `GET /user/positions`
//!   on the REST origin its mode's guard admitted (`account_reads::positions_request`), its
//!   headers from the codec's `src/auth` handle (`rest_headers`) with the resync's two nonces:
//!   the public key, the signature and, for a subaccount, `x-qfex-requested-account-id` each
//!   `redact: true`.
//!   It is charged `OpKind::Rest`, Safety traffic, since a resync may use the reserve (decision
//!   0073), and awaited for `qfex.exec.resync_timeout`. A failed read, a status outside 2xx and an
//!   answer `account_reads::decode_positions` refuses each ask to reconnect, as does a position
//!   off the size step on a held symbol; a row on a symbol the spec table does not hold is skipped
//!   and counted (decision 0147 item 2). Each position that is not flat on a held symbol is one
//!   `ResyncPosition`, with no entry price.
//! - **Open orders.** The resync call also sends the first `get_user_orders` page, at
//!   `qfex.exec.page_size` from offset 0 ([`PAGE_WEIGHT`] under `Query`), and later pages one at a
//!   time from the frames that answer them, each at the next offset, until a page lists fewer
//!   orders and TWAPs together than the page size, an empty one included. Every full page is
//!   counted, with its page size and offset kept for the probe's evidence ([`ResyncEvidence`]); a
//!   full page that names no order or TWAP id an earlier page of the resync named asks to
//!   reconnect. Orders are deduplicated by `order_id`, a later row replacing an earlier one,
//!   counted. TWAPs, and rows whose `type` is one of the
//!   [enums page](https://docs.qfex.com/api-reference/enums)'s two stop kinds, `TAKE_PROFIT`
//!   ("Take-profit stop order.") and `STOP_LOSS` ("Stop-loss stop order."), are left out of the
//!   snapshot, though their ids count toward fullness and new ids. A page that names a
//!   `stop_orders` member is refused, as the probe's own read refuses it
//!   (`account_reads::page_rows`); a page's `timestamp`, a number of at least zero, is taken
//!   and not read (decision 0185). A row on a symbol the table does not hold is skipped and
//!   counted, whatever it holds but its `order_id` (decision 0147 item 2). Each other row is read
//!   as an `order_response` is, but for its status, which is not read, its `quantity` always the
//!   order's (decision 0176 item 4; `private::snapshot`), and one not as documented, off the grid
//!   or off the step refuses the page.
//! - **Missed fills, under either probe mode.** Once the orders' pages end, and only when the
//!   codec has a start time, `get_user_trades` pages run the same way from offset 0: `start_ts`,
//!   the earlier of the latest fill time this codec decoded and the send time of the oldest
//!   order a row may be matched to (below), rounded down to whole seconds; with neither, nothing
//!   is read. The
//!   [get_user_trades page](https://docs.qfex.com/websocket/channels/trade/get_user_trades) and
//!   the AsyncAPI give the request's members, `start_ts` an inclusive Unix time in seconds,
//!   `limit` and `offset`, every one optional; neither states a largest `limit` (1000 is the
//!   page's default, and REST's `GET /user/trade` documents 1000 as its largest), so the page size
//!   is `qfex.exec.page_size`, at most 1000. Each page is charged the
//!   [rate page](https://docs.qfex.com/websocket/rate)'s 0.5 under `Query` ([`TRADES_WEIGHT`]).
//!   A row naming an order this codec placed, by our client id or by the venue id an order
//!   update or a page bound to it, on that order's instrument, is a replayed fill
//!   (`FillEvent::replay`) keyed by its `trade_id`, with our side from the order placed, since
//!   the page's row names only the aggressor's. The orders it is matched to are those the
//!   codec has not seen end, and those an order update ended on an epoch whose resync had not
//!   yet pushed its `ResyncEnd` when the order was placed on an earlier epoch: its fills while
//!   the connection was down are read by no resync yet. Such an order is kept, with the venue id
//!   its end names, until a resync pushes its `ResyncEnd`, across every resync whose epoch ends
//!   first: an order a live update ends before or while the reads run still has the fills it
//!   missed replayed. An order placed and ended on one epoch, or ended after its epoch's resync
//!   ended, is forgotten at its end, since its stream carried its fills, unless it is owing
//!   (below). So the codec holds an ended order that is not owing no longer than the first
//!   resync that ends after its end. A replayed fill is untimed, so fbc-oms's ledger refuses it
//!   (`Admission::Untimed`): decision 0132 item 5 gives it a matching-engine time only once
//!   captures show the trade timestamp is one and the `trade_id` is shared. The place stages'
//!   captures show the second (a fill heard live and the same trade replayed share their key)
//!   but not the first: the rows QFEX production listed carried no `timestamp` and no
//!   `client_order_id` (`fixtures/qfex/exec-recorded/drop-production/README.md`, FBC-jdj7), so
//!   no time is given.
//!   Any other row is not pushed: it is counted and kept as evidence. A row on a symbol the
//!   table does not hold is read for its `trade_id` and `order_id` alone (decision 0147 item 2);
//!   one on a held symbol not as documented, off the grid or off the step refuses the page. Rows
//!   are deduplicated by `trade_id`.
//!   - *Owing* (decision 0173, amending decision 0147 item 3 and 0132 item 5 for both probe
//!     modes): QFEX production sent each limit IOC's final `order_response`, `FILLED`, before its
//!     `fill_response` (`fixtures/qfex/exec-recorded/places-production/README.md`), so a drop
//!     between the two would leave the fill read by no resync. As decision 0164 item 3 has it,
//!     an order whose end a live update shows stays held, whatever its epoch, while the lots of
//!     the live `fill_response`s naming its venue id, each `trade_id` counted once, fall short of
//!     the largest filled part a `FILLED` or `IOC_PARTIALLY_FILLED` naming it stated (a
//!     `CANCELLED` or `IOC_CANCELLED` is not read for it). Its send time bounds the start time,
//!     and a row naming it is replayed as ours, with our side. A `fill_response` making up the
//!     shortfall releases it to decision 0147 item 3's rule, judged then. Otherwise the first
//!     finished resync whose trades read began after it went owing forgets it; a resync that
//!     does not finish forgets nothing.
//! - **Missed fills with no probe mode (decision 0164).** QFEX production listed an account's
//!   earlier trades whatever `start_ts` said, its rows naming no `timestamp` and no
//!   `client_order_id` (FBC-qc6y, FBC-9sk2), so with no probe mode the read is one held order at
//!   a time, by its venue id, and the latest fill time starts none.
//!   - *What the codec keeps of each order it places* (item 2), in its lists of orders placed
//!     and not seen end and of ended orders kept for a resync, until it forgets it: beside the
//!     above, its quantity (fixed, since v1 refuses amends); the lots of the live
//!     `fill_response`s naming its venue id, each `trade_id` counted once; those trade ids heard
//!     since the last resync that pushed `ResyncEnd`, each with the opening it was heard on; and
//!     the largest filled part, that quantity less `quantity_remaining` (decision 0176), a
//!     `FILLED` or `IOC_PARTIALLY_FILLED` naming it stated (a `CANCELLED` or `IOC_CANCELLED` is not read for
//!     it).
//!   - *Owing* (item 3): an order whose end a live update shows stays held, whatever its epoch,
//!     while its lots heard live fall short of that filled part, as when its `FILLED` came before
//!     its `fill_response` and the connection dropped between them (FBC-tfxk). A later
//!     `fill_response` making up the shortfall releases it to decision 0147 item 3's rule, judged
//!     then; otherwise the first finished resync whose read of it began after it became owing
//!     forgets it.
//!   - *The read list* (item 4), fixed when the `get_user_orders` pages end: every order held
//!     with a venue id, placed on an earlier opening, in the order sent, once per venue id. An
//!     order with no venue id is counted (`orders_unbound`) and not read, since no row could be
//!     matched to it. An empty list reads no trades.
//!   - *The request* (item 5), one page in flight, for one order at a time:
//!     `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`
//!     (`account_reads::user_trades_by_order_body`), `V` the venue id as `cancel_order` writes
//!     it, with no `start_ts` and no `end_ts`, `L` the page size and `O` from 0 by `L`, Safety
//!     traffic charged as above.
//!   - *Each row* (item 6), in page order: its `order_id` is read first, and one naming no order
//!     or another order ends the epoch (`trades_other_order`), nothing else of it decoded; it is
//!     then decoded as strictly as above, a row not as documented refusing the page; a row on a
//!     symbol that is not the order's instrument, held or not, ends the epoch
//!     (`trades_other_symbol`); rows are deduplicated by `trade_id`, each new one pushed as above,
//!     a trade another order's rows listed in the same resync pushed once; and rows whose lots
//!     together pass the order's quantity end the epoch (`trades_overfilled`). The frame's own
//!     checks, as for every trade frame, come before any row is read: a page that is not one JSON
//!     object, or repeats a member anywhere, a row of another order included, ends the epoch as
//!     an undecodable frame (`undecodable`), not under `trades_other_order`.
//!   - *Each order's paging* (item 7): a page shorter than `L` ends its read, and every trade id
//!     heard on an earlier opening must then be among its rows, or the epoch ends
//!     (`trades_heard_unlisted`); a full page asks the next offset, and one adding no new
//!     `trade_id` ends the epoch (`trades_repeated`); each row is at least one size step, so
//!     asking past `floor(q / L) + 1` pages, `q` the quantity in size steps, or past `u32`'s
//!     offsets ends the epoch (`trades_past_bound`). An err answering a page settles nothing,
//!     and the deadline below ends the epoch. The last order's read ending pushes the bracket.
//!   - *Forgetting* (item 8): as a resync pushes `ResyncEnd` the codec forgets every order it
//!     holds but those its `get_user_orders` pages listed open and an owing order no read of
//!     this resync began after it became owing (`orders_forgotten`), and clears the trade ids
//!     heard; a resync that does not finish forgets nothing. It pushes nothing and ends no order.
//!   - *The bound* (item 9): one resync asks at most the sum, over its read list, of
//!     `floor(q / L) + 1` trades pages, whatever the account's history.
//! - **One read of a kind.** The resync sends a page only while no other read of it is in
//!   flight, and while its orders' pages run the codec refuses a `get_order` query,
//!   `NotSent(Backpressure)` with nothing written: item 5 takes a query's answer for an
//!   `all_orders_response` too. QFEX's pages now give it as a `get_order_response`, which is no
//!   page and which a resync or a history read in flight passes over (FBC-1ef2), but no capture
//!   shows it, so the refusal stands until a record changes it (FBC-39up). An
//!   `all_orders_response` or a trade page that arrives while no page of its kind is asked for
//!   is not read as one.
//! - **Its own deadline.** A timer of `qfex.exec.resync_timeout` asks to reconnect when it fires
//!   before `ResyncEnd`: a page the session's buckets dropped unwritten, an err answering a page
//!   (which settles nothing, decision 0134 item 5) and an answer that never comes all end there.
//!   The consumer sizes it, and its session's `ResyncDeadline`, to cover one round trip per
//!   request (decision 0164 item 9).
//! - **What is pushed.** `ResyncBegin`, the open orders, the positions, the replayed fills, then
//!   `ResyncEnd`, all in the call that read the last answer, with no venue time. The resync ends
//!   no order. Under either probe mode, and in the tests' factory for the codec with no probe
//!   mode, the caps declare `SnapshotSource::Untrustworthy` and `SnapshotReads::Separate`, so no
//!   resync seeds a position (decision 0055). Under `production_supervised` they declare it
//!   trustworthy (decision 0166 item 6), and only an empty page beside REST rows counting no open
//!   order and no position reaches `ResyncEnd`, so the seed is flat, every market flat (under
//!   `production_reconnecting`, the positions stated, every other market flat):
//!   decision 0164 item 1's "seeds no position" holds for an untrustworthy snapshot alone
//!   (decision 0166 item 15).
//!
//! While a page is in flight, the arm's echo window is closed (decision 0132 item 3: the arm is
//! then not the connection's only request in flight), so an echo of another request then is kept
//! as decision 0134 keeps every echo; the arm's own echo is kept as its own all the same.

use std::collections::{HashSet, VecDeque};
use std::num::NonZeroU32;
use std::time::Duration;

use fbc_core::{
    CancelReason, CidMatch, ClientOrderId, DecodeError, DecodeScope, Effect, Effects, EncodeCtx,
    ExecEvent, ExecSink, FillEvent, FillId, FillIdent, FillKey, FillOrigin, HttpFailure,
    HttpResponse, HttpTag, InstrumentId, Liquidity3, Lots, MonoNs, OpKind, OrderUpdate, RateCharge,
    Side, SignedLots, SpecTable, TimerTag, TrafficClass, VenueCommand, VenueMeta, VenueOrderId,
    VenueOrderSnapshot, VenueOrderState, WallNs, WireSlice,
};

use super::json::{self, Member, Node};
use super::private::{Status, TradeAt};
use super::{Mode, Phase, QfexExec, QfexExecCounts, Sent, TRADE, private};
use crate::account_reads::{
    self, AnswerError, HistoricAsk, MAX_PAGE, PAGE_WEIGHT, PageAsk, PositionRow,
};
use crate::probe::{HistoryKeys, Settings};

/// The resync's deadline's tag is this, plus the number of the opening it belongs to.
pub(super) const RESYNC_TIMER: u64 = 2 << 32;

/// The positions read's tag is this, plus the number of the opening it belongs to.
pub(super) const POSITIONS_READ: u64 = 3 << 32;

/// What one `get_user_trades` page costs, in tenths of QFEX's weight unit: the rate page's 0.5.
pub const TRADES_WEIGHT: NonZeroU32 = NonZeroU32::new(5).expect("five is not zero");

/// The order types the enums page calls stop orders.
const STOP_KINDS: [&str; 2] = ["TAKE_PROFIT", "STOP_LOSS"];

/// A count of lots no order reaches: what an order's lots heard live saturate at.
const ALL_LOTS: Lots = Lots::new(i64::MAX).expect("i64::MAX is not negative");

/// An order this codec placed, across its epochs, until it sees it end or, for one ended
/// before its epoch's resync ended or owing, until a resync ends: what a missed fill is matched
/// to, and the start time of the trades read. In every mode that decodes, an order seen to end
/// is kept past its end only while it is owing (decision 0164 item 3; under either probe mode
/// decision 0173 item 3) or as decision 0147 item 3 keeps it, an owing one a `fill_response`
/// releases judged by that rule then. With no probe mode the read list is made of it (decision
/// 0164 item 4), and every order still held as a resync pushes `ResyncEnd` is then kept or
/// forgotten as item 8 says; under either probe mode that `ResyncEnd` forgets every ended order
/// except an owing one that went owing after its trades read began (decision 0173 item 4).
pub(super) struct Placed {
    cid: ClientOrderId,
    /// `client_order_id` exactly as `add_order` wrote it (decision 0174 item 3).
    wire: String,
    inst: InstrumentId,
    side: Side,
    sent: WallNs,
    /// The number of the opening it was placed on.
    opened: u32,
    /// The venue's id for it, once an order update or a page named it with our client id.
    vid: Option<VenueOrderId>,
    /// Its place among the codec's places, in the order sent (decision 0164 item 4).
    seq: u64,
    /// Its quantity, fixed, since v1 refuses amends (decision 0164 item 2).
    qty: Lots,
    /// The trade ids of the live `fill_response`s naming its venue id, each once (item 2;
    /// decision 0173 item 2).
    credited: HashSet<FillKey>,
    /// The lots those carried, all told.
    heard_lots: Lots,
    /// With no probe mode, those heard since the last resync that pushed `ResyncEnd`, each with
    /// the opening it was heard on (item 2).
    heard: Vec<(FillKey, u32)>,
    /// The largest filled part a `FILLED` or `IOC_PARTIALLY_FILLED` naming it stated (item 2;
    /// decision 0173 item 2).
    stated: Lots,
    /// Owing: its end shown while its lots heard live fell short of `stated` (item 3; decision
    /// 0173 item 3).
    owing: bool,
    /// Whether a read of it began, in the resync in flight, after it became owing (item 8): with
    /// no probe mode its read by venue id, under either probe mode the trades read from its start
    /// time (decision 0173 item 4).
    owing_read: bool,
}

impl Placed {
    /// Whether an order update on `inst` naming `cid` and `vid` is this order's: by our client id,
    /// or by the venue id already bound to it.
    fn named_by(
        &self,
        cid: Option<CidMatch>,
        vid: Option<&VenueOrderId>,
        inst: InstrumentId,
    ) -> bool {
        self.inst == inst
            && (cid == Some(CidMatch::Ours(self.cid))
                || self.vid.is_some() && self.vid.as_ref() == vid)
    }

    /// Whether its lots heard live fall short of the filled part an order response stated
    /// (decision 0164 item 3).
    fn short(&self) -> bool {
        self.heard_lots < self.stated
    }
}

/// The read of the resync in flight.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Read {
    Orders(PageAsk),
    /// From `start_ts`.
    Trades(u64, PageAsk),
    /// A page of the trades of the read list's `usize`th order, by its venue id (decision 0164
    /// item 5).
    ByOrder(usize, PageAsk),
}

impl Read {
    /// The frame that asks for it, `list` the resync's read list: Safety traffic as the resync's
    /// reads are.
    fn frame(self, list: &[OrderRead]) -> Effect {
        let (body, weight) = match self {
            Read::Orders(ask) => (account_reads::user_orders_body(ask), PAGE_WEIGHT),
            Read::Trades(start, ask) => (
                format!(
                    r#"{{"type":"get_user_trades","params":{{"start_ts":{start},"limit":{},"offset":{}}}}}"#,
                    ask.limit(),
                    ask.offset()
                ),
                TRADES_WEIGHT,
            ),
            Read::ByOrder(nth, ask) => {
                return by_order_frame(&list[nth].vid, ask, TrafficClass::Safety);
            }
        };
        query_frame(body, weight, TrafficClass::Safety)
    }
}

/// A frame asking `body` on the trade socket, charged `weight` under `Query` and sent as `class`.
fn query_frame(body: String, weight: NonZeroU32, class: TrafficClass) -> Effect {
    Effect::Send {
        stream: TRADE,
        frame: WireSlice::plain(body.into_bytes()),
        rpc: None,
        class,
        charge: RateCharge {
            op: OpKind::Query,
            inst: None,
            weight,
        },
    }
}

/// The frame asking `ask` of the trades of the order `vid` (decision 0164 item 5), sent as
/// `class`: Safety traffic in the resync, Normal in the history's reads (decision 0174 item 5).
fn by_order_frame(vid: &VenueOrderId, ask: PageAsk, class: TrafficClass) -> Effect {
    let body = account_reads::user_trades_by_order_body(vid, ask);
    query_frame(body, TRADES_WEIGHT, class)
}

/// What a resync showed the probe, finished or not (decision 0132 item 5).
#[derive(Clone, Eq, PartialEq, Debug, Default)]
pub struct ResyncEvidence {
    /// Each full `get_user_orders` page: its page size and offset.
    pub full_pages: Vec<PageAsk>,
    /// Every row `GET /user/positions` answered, held or not, once it answered.
    pub positions: Vec<PositionRow>,
    /// The trades read's start time, in Unix seconds; `None` when nothing was read, and with no
    /// probe mode, whose read names an order and no start time (decision 0164 item 5).
    pub start_ts: Option<u64>,
    /// The trades a page listed for an order this codec did not place, or does not know it
    /// placed: none was pushed. Empty with no probe mode, where such a row ends the epoch
    /// (decision 0164 item 6).
    pub unplaced_trades: Vec<FillId>,
    /// Whether it ended in `ResyncEnd`; otherwise its epoch ended first.
    pub finished: bool,
}

/// One order of a resync's read list (decision 0164 item 4), and what its read found so far.
struct OrderRead {
    vid: VenueOrderId,
    inst: InstrumentId,
    /// Our side, which a replayed fill takes.
    side: Side,
    qty: Lots,
    /// The trade ids heard live on an earlier opening since the last `ResyncEnd`: each must be
    /// among its rows (item 7).
    earlier: Vec<FillKey>,
    /// The trade ids its rows listed, each once (item 6).
    rows: HashSet<FillKey>,
    /// The lots of those rows, all told.
    lots: Lots,
}

/// A resync in flight on the current epoch.
pub(super) struct Resync {
    watermark: WallNs,
    /// The held positions that are not flat, once the positions read answered.
    positions: Option<Vec<(InstrumentId, SignedLots)>>,
    /// The page in flight; `None` once the last page answered.
    reading: Option<Read>,
    start_ts: Option<u64>,
    /// Every order id (`false`) and TWAP id (`true`) a page of it listed.
    seen: HashSet<(bool, String)>,
    orders: Vec<VenueOrderSnapshot>,
    trades: HashSet<FillId>,
    fills: Vec<FillEvent>,
    evidence: ResyncEvidence,
    /// Whether it reads each held order's trades by its venue id: with no probe mode (decision
    /// 0164).
    per_order: bool,
    /// The read list, once the orders' pages ended (decision 0164 item 4).
    list: Vec<OrderRead>,
    /// Whether its snapshot must show an account with no order open: under
    /// `production_supervised`, which also wants it flat (decision 0166's fence (b)), and
    /// `production_reconnecting` (decision 0175 item 3).
    empty_start: bool,
}

/// Why a page ends the epoch: not as documented, a decode error; paging that cannot end; with no
/// probe mode, a sign that QFEX did not honour the trades read's filter or paging; or, under
/// `production_supervised` or `production_reconnecting`, a start-up page that is not empty
/// (decision 0166's fence (b), decision 0175 item 3).
enum Stop {
    Malformed,
    Paging(&'static str),
    Fence(Fence),
}

/// A sign, in a page of one order's trades, that QFEX did not honour the filter or the paging
/// (decision 0164 items 6 and 7), or, under `production_supervised` or
/// `production_reconnecting`, a start-up page that is not empty (decision 0166's fence (b),
/// decision 0175 item 3): each ends the epoch, counted.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Fence {
    /// Under either of them, a `get_user_orders` page listing a row: an order, ours or
    /// not, a TWAP, a stop-kind row or a row on a symbol not held.
    Listed,
    /// A row naming no order, or another order than the one asked for.
    OtherOrder,
    /// A row of the order on a symbol that is not its instrument, held or not.
    OtherSymbol,
    /// Rows whose lots together pass the order's quantity.
    Overfilled,
    /// The order's last page, with a trade heard live on an earlier opening not among its rows.
    HeardUnlisted,
    /// A full page adding no new `trade_id`.
    Repeated,
    /// A page past the order's last, `floor(q / L) + 1` pages, or past `u32`'s offsets.
    PastBound,
}

impl Fence {
    /// Why the epoch ends.
    fn why(self) -> &'static str {
        match self {
            Fence::Listed => {
                "QFEX's start-up get_user_orders page listed a row: the account must start with no \
                 order open"
            }
            Fence::OtherOrder => "QFEX get_user_trades listed a row of another order",
            Fence::OtherSymbol => {
                "QFEX get_user_trades listed a row of the order on another symbol"
            }
            Fence::Overfilled => "QFEX get_user_trades listed more than the order's quantity",
            Fence::HeardUnlisted => {
                "QFEX get_user_trades left out a trade heard live on an earlier connection"
            }
            Fence::Repeated => "a full QFEX get_user_trades page added no new trade_id",
            Fence::PastBound => "QFEX get_user_trades paged past the order's last page",
        }
    }

    /// Counts it.
    fn count(self, counts: &mut QfexExecCounts) {
        let count = match self {
            Fence::Listed => &mut counts.start_listed,
            Fence::OtherOrder => &mut counts.trades_other_order,
            Fence::OtherSymbol => &mut counts.trades_other_symbol,
            Fence::Overfilled => &mut counts.trades_overfilled,
            Fence::HeardUnlisted => &mut counts.trades_heard_unlisted,
            Fence::Repeated => &mut counts.trades_repeated,
            Fence::PastBound => &mut counts.trades_past_bound,
        };
        *count += 1;
    }
}

impl From<&'static str> for Stop {
    fn from(_: &'static str) -> Stop {
        Stop::Malformed
    }
}

/// The next page after `ask`, or the paging stopped when its offset would pass `u32`.
fn next(ask: PageAsk) -> Result<PageAsk, Stop> {
    ask.offset()
        .checked_add(u32::from(ask.limit()))
        .and_then(|offset| PageAsk::new(ask.limit(), offset).ok())
        .ok_or(Stop::Paging("a QFEX resync page offset past its range"))
}

/// The next page of an order of `qty` lots after `ask` (decision 0164 item 7): each row is at
/// least one size step, so its rows fill at most `floor(q / L) + 1` pages, the last at offset
/// `floor(q / L) * L`; a page past that, or past `u32`'s offsets, is a fence.
fn next_within(ask: PageAsk, qty: Lots) -> Result<PageAsk, Stop> {
    let limit = u64::from(ask.limit());
    let last = qty.get().unsigned_abs() / limit * limit;
    u64::from(ask.offset())
        .checked_add(limit)
        .filter(|offset| *offset <= last)
        .and_then(|offset| u32::try_from(offset).ok())
        .and_then(|offset| PageAsk::new(ask.limit(), offset).ok())
        .ok_or(Stop::Fence(Fence::PastBound))
}

/// A trade row of an order this codec placed, as the resync pushes it (decision 0132 item 5):
/// a replayed fill keyed by its `trade_id`, with our side from the order, since the row names
/// only the aggressor's, and no venue time.
fn replayed(
    fill: FillId,
    vid: VenueOrderId,
    cid: Option<CidMatch>,
    at: TradeAt,
    side: Side,
) -> FillEvent {
    FillEvent {
        ident: FillIdent::Venue {
            fill,
            vid: Some(vid),
            cum_after: None,
        },
        origin: FillOrigin::Order { cid, px: at.px },
        inst: at.inst,
        side,
        qty: at.qty,
        liquidity: Liquidity3::Unknown,
        fee: at.fee,
        realized_pnl: None,
        realized_funding: None,
        replay: true,
    }
}

/// Whether a live fill naming the venue id `named` names the held order bound to `bound`
/// (decision 0164 item 2): only by a venue id both name, so a fill naming none, or an order no
/// reply bound, is credited nothing.
fn names(bound: Option<&VenueOrderId>, named: Option<&VenueOrderId>) -> bool {
    named.is_some_and(|named| bound == Some(named))
}

/// A read of the order `vid` began (decision 0164 items 3 and 8): each owing order `held` holds
/// under it was read after it became owing.
fn began(vid: &VenueOrderId, held: [&mut Vec<Placed>; 2]) {
    for order in held.into_iter().flatten() {
        if order.vid.as_ref() == Some(vid) {
            order.owing_read |= order.owing;
        }
    }
}

/// Under either probe mode, the resync's trades read from its start time began, as it asked its
/// first page (decision 0173 item 4): each owing order `ended` holds was read after it became
/// owing, and one not owing was not, which clears what a resync left unfinished marked. Its
/// start time is no later than the send time of any order held (decision 0147 item 3), so the
/// read covers them all. Asking a later page of the same read begins no new read.
fn began_from_start(ended: &mut [Placed]) {
    for order in ended {
        order.owing_read = order.owing;
    }
}

/// Binds the venue id of the order `orders` holds under our client id `cid` on `inst`, when it
/// names one, keeps the largest filled part `stated` names (decision 0164 item 2), and takes it
/// out when `ended`, giving back what it took; an order named by a venue id already bound to it
/// is the same order.
fn track(
    orders: &mut Vec<Placed>,
    cid: Option<CidMatch>,
    vid: Option<&VenueOrderId>,
    inst: InstrumentId,
    ended: bool,
    stated: Option<Lots>,
) -> Vec<Placed> {
    orders
        .extract_if(.., |order| {
            let ours = order.named_by(cid, vid, inst);
            if ours {
                order.vid = vid.cloned();
                order.stated = order.stated.max(stated.unwrap_or(Lots::ZERO));
            }
            ours && ended
        })
        .collect()
}

impl QfexExec {
    /// Whether the resync reads each held order's trades by its venue id: with no probe mode
    /// (decision 0164) and under `production_supervised` (decision 0166 item 12, its fence (a)
    /// leaving no order placed on an earlier opening to read), and never under either probe
    /// mode, where decision 0132 item 5's read from a start time stands, and decision 0147 item 3
    /// as decision 0173 amends it.
    fn per_order(&self) -> bool {
        matches!(self.mode, Mode::Unprobed(_)) || self.mode.production()
    }

    /// Whether a page of the resync is in flight.
    pub(super) fn resync_reading(&self) -> bool {
        self.resync.as_ref().is_some_and(|r| r.reading.is_some())
    }

    /// Whether the resync's `get_user_orders` pages are still running.
    pub(super) fn orders_paging(&self) -> bool {
        self.resync
            .as_ref()
            .is_some_and(|r| matches!(r.reading, Some(Read::Orders(_))))
    }

    /// Ends the resync in flight, if one is, unfinished: its evidence is kept.
    pub(super) fn drop_resync(&mut self) {
        if let Some(resync) = self.resync.take() {
            self.counts.resyncs_unfinished += 1;
            self.last_resync = Some(resync.evidence);
        }
    }

    /// Records a place the codec sent as `sent`: an order it placed until it sees it end.
    pub(super) fn record_place(&mut self, cmd: &VenueCommand, sent: &Sent, ctx: &EncodeCtx) {
        if let (VenueCommand::Place(order), Sent::Place(key)) = (cmd, sent) {
            self.places += 1;
            self.placed.push(Placed {
                cid: order.cid,
                wire: key.wire.clone(),
                inst: order.inst,
                side: order.side,
                sent: ctx.wall,
                opened: self.opens,
                vid: None,
                seq: self.places,
                qty: order.qty,
                credited: HashSet::new(),
                heard_lots: Lots::ZERO,
                heard: Vec::new(),
                stated: Lots::ZERO,
                owing: false,
                owing_read: false,
            });
        }
    }

    /// Reads the filled part and the total of `update`, a `FILLED` or an `IOC_PARTIALLY_FILLED`
    /// with `left` lots left, off the order it names (decision 0176): the quantity the codec
    /// placed it at, which never changes, less `left`. An `IOC_PARTIALLY_FILLED`'s is never above
    /// its trade's, since no capture shows whether a cancelled remainder is still in its
    /// `quantity_remaining`. An order the codec does not hold keeps what the frame states: its
    /// trade's quantity and no total.
    pub(super) fn read_fill_part(
        &self,
        update: &mut OrderUpdate,
        status: Status,
        left: Lots,
    ) -> Result<(), DecodeError> {
        let (cid, vid) = (update.cid, update.vid.as_ref());
        let Some(order) = (self.placed.iter().chain(&self.ended))
            .find(|order| order.named_by(cid, vid, update.inst))
        else {
            return Ok(());
        };
        let part = (order.qty.checked_sub(left)).ok_or(DecodeError::Malformed(
            "a QFEX fill leaves more than the order's quantity",
        ))?;
        update.cum_filled = match status {
            Status::IocPartiallyFilled => part.min(update.cum_filled),
            _ => part,
        };
        update.qty = Some(order.qty);
        Ok(())
    }

    /// Reads an order update off the stream, its status `status`, for the orders the codec
    /// placed: binds the venue id it names under our client id, and takes out an order it shows
    /// ended, keeping it, with the venue id every QFEX order update names, among the ended
    /// orders a resync still reads when the epoch's resync has not ended and the order was
    /// placed on an earlier epoch, and forgetting it otherwise.
    ///
    /// In every mode that decodes (decision 0164 items 2 and 3, and under either probe mode
    /// decision 0173) it also keeps the filled part a `FILLED` or `IOC_PARTIALLY_FILLED` states,
    /// of an order held ended too, and an order shown ended whose lots heard live fall short of
    /// it is kept, owing, whatever its epoch.
    pub(super) fn track_update(&mut self, update: &OrderUpdate, status: Status) {
        let ended = !matches!(
            update.state,
            VenueOrderState::Open | VenueOrderState::Amended { .. }
        );
        // Item 2: no other status is read for the filled part.
        let stated = matches!(status, Status::Filled | Status::IocPartiallyFilled)
            .then_some(update.cum_filled);
        let (cid, vid, inst) = (update.cid, update.vid.as_ref(), update.inst);
        let gone = track(&mut self.placed, cid, vid, inst, ended, stated);
        track(&mut self.ended, cid, vid, inst, false, stated);
        let (resynced, opens) = (self.resynced, self.opens);
        let unread = gone
            .into_iter()
            .filter(|order| order.short() || !resynced && order.opened != opens);
        self.ended.extend(unread);
        self.owe();
    }

    /// Decision 0164 item 3, and under either probe mode decision 0173 item 3: each ended order
    /// the codec holds whose lots heard live fall short of the filled part stated becomes owing,
    /// a read of it begun before then not counting.
    fn owe(&mut self) {
        for order in self.ended.iter_mut().filter(|o| !o.owing && o.short()) {
            order.owing = true;
            order.owing_read = false;
            self.counts.orders_owing += 1;
        }
    }

    /// A live `fill_response`, in every mode that decodes (decision 0164 item 2, and under either
    /// probe mode decision 0173 item 2): each held order whose venue id it names counts its trade
    /// id once, with its lots, and, with no probe mode, the opening it was heard on; and an owing
    /// order whose shortfall it makes up is released to decision 0147 item 3's rule (decision 0164
    /// item 3, decision 0173 item 3), judged now: kept for a resync when the epoch's resync has
    /// not ended and the order was placed on an earlier epoch, and forgotten otherwise.
    pub(super) fn credit_fill(&mut self, fill: &FillEvent) {
        let (key, opens, resynced) = (fill.key(), self.opens, self.resynced);
        // Only decision 0164's read list checks the trade ids heard (its item 7).
        let per_order = self.per_order();
        let named =
            |order: &&mut Placed| order.inst == fill.inst && names(order.vid.as_ref(), fill.vid());
        for order in self.placed.iter_mut().chain(&mut self.ended).filter(named) {
            if order.credited.insert(key.clone()) {
                order.heard_lots = order.heard_lots.checked_add(fill.qty).unwrap_or(ALL_LOTS);
                if per_order {
                    order.heard.push((key.clone(), opens));
                }
            }
        }
        let released: Vec<Placed> = self
            .ended
            .extract_if(.., |order| order.owing && !order.short())
            .collect();
        let kept = released
            .into_iter()
            .filter(|order| !resynced && order.opened != opens);
        self.ended.extend(kept.map(|order| Placed {
            owing: false,
            ..order
        }));
    }

    /// The resync call (decision 0132 item 5): the positions read, the first `get_user_orders`
    /// page and the resync's own deadline, in that order. Refused, asking to reconnect, for the
    /// recording-only codec, off an authenticated epoch, while another resync or a query is in
    /// flight, and when the read cannot be signed.
    pub(super) fn start_resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        let Some(settings) = self.mode.settings() else {
            return self.end(fx, "QFEX resync is not implemented: recording only");
        };
        let query = self
            .in_flight
            .iter()
            .any(|(_, sent)| matches!(sent, Sent::Query(_)));
        if self.phase != Phase::Authenticated || self.resync.is_some() || query {
            return self.end(fx, "QFEX resync asked out of turn");
        }
        let (Ok(headers), Ok(ask)) = (
            self.auth.rest_headers(ctx),
            PageAsk::new(settings.page_size(), 0),
        ) else {
            return self.end(fx, "QFEX resync's positions read could not be signed");
        };
        let opens = u64::from(self.opens);
        let read = account_reads::positions_request(&self.rest, headers);
        fx.push(Effect::Http {
            tag: HttpTag(POSITIONS_READ | opens),
            req: read.req,
            rpc: None,
            timeout: settings.resync_timeout(),
            class: TrafficClass::Safety,
            charge: read.charge,
        });
        fx.push(Read::Orders(ask).frame(&[]));
        fx.push(Effect::Timer {
            tag: TimerTag(RESYNC_TIMER | opens),
            after: settings.resync_timeout(),
        });
        let sent = self
            .placed
            .iter()
            .chain(&self.ended)
            .map(|order| order.sent.0.div_euclid(1_000_000_000))
            .min()
            .and_then(|secs| u64::try_from(secs).ok());
        // Decision 0164 item 4: with no probe mode the latest fill time starts no read.
        let per_order = self.per_order();
        let start_ts = [self.latest_fill_secs, sent].into_iter().flatten().min();
        let start_ts = start_ts.filter(|_| !per_order);
        self.resync = Some(Resync {
            watermark: ctx.wall,
            positions: None,
            reading: Some(Read::Orders(ask)),
            start_ts,
            seen: HashSet::new(),
            orders: Vec::new(),
            trades: HashSet::new(),
            fills: Vec::new(),
            evidence: ResyncEvidence {
                start_ts,
                ..ResyncEvidence::default()
            },
            per_order,
            list: Vec::new(),
            empty_start: self.mode.production(),
        });
    }

    /// The resync's deadline, when `tag` is the current epoch's: past it with the resync still
    /// in flight, the epoch ends. Whether `tag` was it.
    pub(super) fn on_resync_timer(&mut self, tag: TimerTag, fx: &mut Effects) -> bool {
        if tag != TimerTag(RESYNC_TIMER | u64::from(self.opens)) {
            return false;
        }
        if self.resync.is_some() {
            self.end(fx, "QFEX resync not ended within qfex.exec.resync_timeout");
        }
        true
    }

    /// A page the resync's read in flight asked for, `top` a frame's top-level members naming
    /// one private envelope: `None` when no page of its kind is in flight.
    pub(super) fn on_resync_page(
        &mut self,
        top: &[Member<'_>],
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Option<Result<(), DecodeError>> {
        let reading = self.resync.as_ref()?.reading?;
        let mut found = top
            .iter()
            .filter(|(name, _)| private::ENVELOPES.contains(&name.as_ref()));
        let (Some((name, body)), None) = (found.next(), found.next()) else {
            return None;
        };
        let resync = self.resync.as_mut()?;
        let (counts, placed) = (&mut self.counts, &mut self.placed);
        let step = match (reading, name.as_ref()) {
            (Read::Orders(ask), "all_orders_response") => {
                resync.orders_page(top, ask, scope, specs, counts, placed)
            }
            (Read::Trades(start, ask), "user_trades" | "user_trades_response") => {
                let placed = [&placed[..], &self.ended[..]];
                resync.trades_page((name, body, top), start, ask, scope, specs, counts, placed)
            }
            (Read::ByOrder(nth, ask), "user_trades" | "user_trades_response") => {
                resync.order_trades_page((name, body, top), nth, ask, scope, specs, counts)
            }
            _ => return None,
        };
        self.counts.private_state += 1;
        // Decision 0164 item 4: with no probe mode the read list is fixed as the orders' pages
        // end.
        let step = match (step, reading) {
            (Ok(None), Read::Orders(ask)) if resync.per_order => {
                let held = [&mut self.placed, &mut self.ended];
                Ok(resync.read_list(held, self.opens, ask, &mut self.counts))
            }
            (step, _) => step,
        };
        Some(match step {
            Ok(next) => {
                resync.reading = next;
                match next {
                    Some(Read::ByOrder(nth, ask)) if ask.offset() == 0 => {
                        began(&resync.list[nth].vid, [&mut self.placed, &mut self.ended]);
                    }
                    Some(Read::Trades(_, ask)) if ask.offset() == 0 => {
                        began_from_start(&mut self.ended);
                    }
                    _ => {}
                }
                match next {
                    Some(read) => fx.push(read.frame(&resync.list)),
                    None => self.finish(sink, fx),
                }
                Ok(())
            }
            Err(Stop::Paging(why)) => {
                self.end(fx, why);
                Ok(())
            }
            Err(Stop::Fence(fence)) => {
                fence.count(&mut self.counts);
                self.end(fx, fence.why());
                Ok(())
            }
            Err(Stop::Malformed) => {
                self.end(fx, "an invalid QFEX resync page");
                Err(DecodeError::Malformed("invalid QFEX resync page"))
            }
        })
    }

    /// The answer to the resync's positions read; any other HTTP answer is refused, as one the
    /// codec never asked for.
    pub(super) fn on_positions(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let asked = tag == HttpTag(POSITIONS_READ | u64::from(self.opens));
        if !asked || !self.resync.as_ref().is_some_and(|r| r.positions.is_none()) {
            return Err(DecodeError::Malformed(
                "unexpected QFEX private HTTP response",
            ));
        }
        let answer = resp
            .map_err(|_| None)
            .and_then(|resp| account_reads::decode_positions(&resp, scope).map_err(Some));
        let rows = match answer {
            Ok(positions) => positions.rows().to_vec(),
            Err(why) => {
                self.end(fx, "QFEX resync's positions read failed");
                return match why {
                    None | Some(AnswerError::Status(_)) => Ok(()),
                    Some(_) => Err(DecodeError::Malformed("invalid QFEX positions answer")),
                };
            }
        };
        // Decision 0166's fence (b): under production_supervised the start is flat, so a row on
        // any symbol, held or not, counting an open order or stating a position ends the epoch.
        let empty_start = self.resync.as_ref().is_some_and(|r| r.empty_start);
        // Decision 0175 item 3: under production_reconnecting a position on a held symbol is what
        // the start seeds; one on a symbol not held, which no event could tell the consumer of,
        // still ends the epoch.
        let reconnecting = matches!(self.mode, Mode::Reconnecting(_));
        let seeds =
            |row: &PositionRow| reconnecting && specs.by_symbol(row.symbol.as_wire()).is_some();
        let unflat =
            |row: &PositionRow| row.open_orders > 0 || !row.position.is_zero() && !seeds(row);
        if empty_start && rows.iter().any(unflat) {
            if let Some(resync) = self.resync.as_mut() {
                resync.evidence.positions = rows;
            }
            self.counts.start_not_flat += 1;
            self.end(
                fx,
                "QFEX's start-up positions counted an open order, or stated a position this start \
                 cannot seed",
            );
            return Ok(());
        }
        let mut held = Vec::new();
        for row in &rows {
            let Some(spec) = specs.by_symbol(row.symbol.as_wire()) else {
                self.counts.unheld_rows += 1;
                continue;
            };
            let Some(qty) = private::steps(spec, row.position) else {
                self.end(fx, "QFEX resync's positions read failed");
                return Err(DecodeError::Malformed("invalid QFEX positions answer"));
            };
            if qty != 0 {
                held.push((spec.id, SignedLots(qty)));
            }
        }
        if let Some(resync) = self.resync.as_mut() {
            resync.positions = Some(held);
            resync.evidence.positions = rows;
        }
        self.finish(sink, fx);
        Ok(())
    }

    /// Pushes the resync's bracket once every read has answered: `ResyncBegin`, the open orders,
    /// the positions, the replayed fills and `ResyncEnd`. Under either probe mode its trades
    /// read matched every ended order the codec kept, so it forgets them except an owing one that
    /// went owing after that read began (decision 0173 item 4): a resync holding an owing order
    /// finishes only after a trades read, since that order's send time gives it a start time.
    /// With no probe mode it forgets as decision 0164 item 8 says ([`QfexExec::forget`]), and,
    /// with both history keys set, the epoch's own resync first watches the orders it left
    /// unseen and, once its `ResyncEnd` is pushed, arms the history timer at once while anything
    /// is watched (decision 0174 items 3 and 4).
    fn finish(&mut self, sink: &mut dyn ExecSink, fx: &mut Effects) {
        let Some(resync) = self
            .resync
            .take_if(|r| r.positions.is_some() && r.reading.is_none())
        else {
            return;
        };
        // Decision 0174 item 3: the epoch's own resync (an on-demand one is unsupported, 0171
        // item 2), before decision 0164 item 8 forgets anything.
        let watching = resync.per_order && !self.resynced;
        if let Some(history) = self.history.as_mut().filter(|_| watching) {
            history.watch_unlisted(&resync, &self.placed);
        }
        if resync.per_order {
            self.forget(&resync.orders);
        } else {
            self.ended.retain(|order| order.owing && !order.owing_read);
        }
        self.resynced = true;
        let push = |sink: &mut dyn ExecSink, event| sink.push(VenueMeta::NONE, event);
        push(
            sink,
            ExecEvent::ResyncBegin {
                watermark: resync.watermark,
            },
        );
        for order in resync.orders {
            push(sink, ExecEvent::ResyncOrder(order));
        }
        for (inst, qty) in resync.positions.into_iter().flatten() {
            push(
                sink,
                ExecEvent::ResyncPosition {
                    inst,
                    qty,
                    avg_entry: None,
                },
            );
        }
        for fill in resync.fills {
            push(sink, ExecEvent::Fill(fill));
        }
        push(sink, ExecEvent::ResyncEnd);
        self.counts.resyncs += 1;
        self.last_resync = Some(ResyncEvidence {
            finished: true,
            ..resync.evidence
        });
        // Decision 0174 item 4: after the bracket, at once.
        if let Some(history) = self.history.as_mut().filter(|_| watching) {
            history.arm(self.opens, Duration::ZERO, fx);
        }
    }
}

// ----- Decision 0174: the history read after ResyncEnd -----

/// The history timer's tag (decision 0174 item 4) is this, plus the number of the opening it
/// belongs to (item 9).
pub(super) const HISTORY_TIMER: u64 = 4 << 32;

/// The history read's HTTP tag (item 4) is this, plus the number of the opening it belongs to
/// (item 9).
pub(super) const HISTORY_READ: u64 = 5 << 32;

/// A history trades page's deadline (item 5) is this, plus the opening's number and, in bits 40
/// to 63, the page's number on that opening, so that a deadline names its own page alone.
const HISTORY_DEADLINE: u64 = 6 << 32;

/// The bits of a tag that say its kind: [`RESYNC_TIMER`], [`POSITIONS_READ`] or decision 0174's.
const KIND: u64 = 0xff << 32;

/// Item 4's margin for QFEX's clock and ours to disagree, in seconds: the probe's (FBC-qc6y).
const HISTORY_MARGIN_SECS: i64 = 600;

/// An order of ours the history read watches (decision 0174 item 3).
struct Watched {
    cid: ClientOrderId,
    /// `client_order_id` exactly as `add_order` wrote it, which a row names byte for byte (item
    /// 5).
    wire: String,
    vid: VenueOrderId,
    inst: InstrumentId,
    side: Side,
    qty: Lots,
    sent: WallNs,
    /// Its place among the codec's places, which keeps the watch in the order sent.
    seq: u64,
    /// The larger of the lots its live `fill_response`s carried and the lots its rows in the
    /// resync's trades read listed (decision 0164 items 2 and 6).
    part: Lots,
    /// The `ctx.mono` of the first firing that asked a read while it was watched (item 7).
    first_read: Option<MonoNs>,
    /// The trade ids heard live on an earlier opening that the resync's read of it held: its
    /// trades read again must list them (decision 0164 item 7, as item 5 reads it).
    earlier: Vec<FillKey>,
}

impl Watched {
    /// It, listed `CANCELLED` by a whole read, before its trades are read again (item 5).
    fn listed(&self) -> Listed {
        Listed {
            cid: self.cid,
            part: self.part,
            read: OrderRead {
                vid: self.vid.clone(),
                inst: self.inst,
                side: self.side,
                qty: self.qty,
                earlier: self.earlier.clone(),
                rows: HashSet::new(),
                lots: Lots::ZERO,
            },
        }
    }
}

/// A watched order a whole read listed `CANCELLED`, and its trades read again (item 5).
struct Listed {
    cid: ClientOrderId,
    part: Lots,
    read: OrderRead,
}

impl Listed {
    /// Its end, once its trades read ended at a short page (item 5): ours by client id, with its
    /// venue id, instrument and side, `Canceled(Venue)` as a live `CANCELLED` maps, the larger of
    /// its filled part and the lots its trades read listed, its quantity, no price and no flags.
    fn end(self) -> OrderUpdate {
        OrderUpdate {
            cid: Some(CidMatch::Ours(self.cid)),
            vid: Some(self.read.vid),
            inst: self.read.inst,
            side: self.read.side,
            state: VenueOrderState::Canceled(CancelReason::Venue),
            cum_filled: self.part.max(self.read.lots),
            px: None,
            qty: Some(self.read.qty),
            post_only: None,
            reduce_only: None,
        }
    }
}

/// Where the history read stands on the current opening (decision 0174 items 4, 5 and 9).
enum HistoryStep {
    /// No timer pending and no read in flight.
    Idle,
    /// The history timer is pending.
    Armed,
    /// The `GET /user/historic-orders` read is in flight.
    Asked,
    /// A page `ask` of `order`'s trades is in flight with its `deadline`; `rest` the orders the
    /// read listed after it, in the order sent.
    Trades {
        order: Listed,
        rest: VecDeque<Listed>,
        ask: PageAsk,
        deadline: TimerTag,
    },
    /// A trades page passed its deadline unanswered. A page names no request, so it is still in
    /// flight until it comes, and nothing more is read on this opening before then (item 4's
    /// one read in flight).
    Late,
}

/// Decision 0174: with no probe mode and both history keys set, the orders of ours a finished
/// resync left resting unseen, and the reads that may end them.
pub(super) struct History {
    keys: HistoryKeys,
    /// An order's first trades page: `qfex.exec.page_size` from offset 0 (decision 0164 item 5).
    page: PageAsk,
    /// `qfex.exec.resync_timeout`: the read's timeout and each trades page's (items 4 and 5).
    timeout: Duration,
    /// In the order sent. An order leaves it only as items 3, 5 and 7 say: a live frame ending
    /// it does not, so a history end may follow that end, and fbc-oms ignores the second as
    /// late, since a terminal state absorbs every later update (`Applied::IgnoredLate`).
    watch: Vec<Watched>,
    step: HistoryStep,
    /// The trades pages asked on the current opening.
    pages: u32,
}

impl History {
    pub(super) fn new(keys: HistoryKeys, settings: Settings) -> History {
        let page = PageAsk::new(settings.page_size(), 0).expect("a page size from 1 to 1000");
        History {
            keys,
            page,
            timeout: settings.resync_timeout(),
            watch: Vec::new(),
            step: HistoryStep::Idle,
            pages: 0,
        }
    }

    pub(super) fn keys(&self) -> HistoryKeys {
        self.keys
    }

    pub(super) fn watched(&self) -> usize {
        self.watch.len()
    }

    /// Whether a trades page of its own is in flight, asked or past its deadline.
    fn reading(&self) -> bool {
        matches!(self.step, HistoryStep::Trades { .. } | HistoryStep::Late)
    }

    /// Item 3, as the epoch's own resync pushes `ResyncEnd` and before decision 0164 item 8
    /// forgets anything: takes off the watch each order `resync`'s pages listed open, by its
    /// venue id or by its client id, and takes on each order `placed` holds (placed and not seen
    /// end) with a venue id that they did not list and that it does not watch yet.
    fn watch_unlisted(&mut self, resync: &Resync, placed: &[Placed]) {
        let open = |cid: ClientOrderId, vid: &VenueOrderId| {
            (resync.orders.iter()).any(|o| o.vid == *vid || o.cid == Some(CidMatch::Ours(cid)))
        };
        self.watch
            .retain(|watched| !open(watched.cid, &watched.vid));
        for order in placed {
            let Some(vid) = (order.vid.clone())
                .filter(|vid| !open(order.cid, vid) && self.watch.iter().all(|w| w.vid != *vid))
            else {
                continue;
            };
            let read = resync.list.iter().find(|read| read.vid == vid);
            let listed = read.map_or(Lots::ZERO, |read| read.lots);
            self.watch.push(Watched {
                cid: order.cid,
                wire: order.wire.clone(),
                vid,
                inst: order.inst,
                side: order.side,
                qty: order.qty,
                sent: order.sent,
                seq: order.seq,
                part: order.heard_lots.max(listed),
                first_read: None,
                earlier: read.map(|read| read.earlier.clone()).unwrap_or_default(),
            });
        }
        self.watch.sort_by_key(|watched| watched.seq);
    }

    /// Arms the history timer of opening `opens` to fire `after` while anything is watched, and
    /// is idle otherwise (item 4).
    fn arm(&mut self, opens: u32, after: Duration, fx: &mut Effects) {
        if self.watch.is_empty() {
            self.step = HistoryStep::Idle;
            return;
        }
        self.step = HistoryStep::Armed;
        fx.push(Effect::Timer {
            tag: TimerTag(HISTORY_TIMER | u64::from(opens)),
            after,
        });
    }

    /// Asks the page `ask` of `order`'s trades on opening `opens`, with its deadline (item 5).
    fn ask(
        &mut self,
        order: Listed,
        rest: VecDeque<Listed>,
        ask: PageAsk,
        opens: u32,
        fx: &mut Effects,
    ) {
        self.pages = self.pages.wrapping_add(1);
        let page = u64::from(self.pages & 0x00ff_ffff) << 40;
        let deadline = TimerTag(HISTORY_DEADLINE | page | u64::from(opens));
        fx.push(by_order_frame(&order.read.vid, ask, TrafficClass::Normal));
        fx.push(Effect::Timer {
            tag: deadline,
            after: self.timeout,
        });
        self.step = HistoryStep::Trades {
            order,
            rest,
            ask,
            deadline,
        };
    }

    /// Reads the trades of the next order `rest` holds, or, once none is left, arms the timer
    /// again (item 4).
    fn next(&mut self, mut rest: VecDeque<Listed>, opens: u32, fx: &mut Effects) {
        match rest.pop_front() {
            Some(order) => self.ask(order, rest, self.page, opens, fx),
            None => self.arm(opens, self.keys.reread(), fx),
        }
    }
}

/// The one trades page among a frame's top-level members, when they name exactly one private
/// envelope and it is a trades page: its name and body.
fn trades_envelope<'n, 'a>(top: &'n [Member<'a>]) -> Option<(&'n str, &'n Node<'a>)> {
    let mut found = top
        .iter()
        .filter(|(name, _)| private::ENVELOPES.contains(&name.as_ref()));
    let (name, body) = found.next().filter(|_| found.next().is_none())?;
    let page = matches!(name.as_ref(), "user_trades" | "user_trades_response");
    page.then_some((name.as_ref(), body))
}

/// One row of a history answer `decode_historic` accepted, read again from its bytes (decision
/// 0174 item 5).
struct HistoryRow {
    /// Its `client_order_id` as decoded, its escapes read: the row names the watched order whose
    /// client id this is.
    cid: Option<String>,
    /// Whether that `client_order_id` is written with no escape, so its bytes are the decoded
    /// text: only such a row lists the order it names.
    plain: bool,
    /// Its `terminal_status`.
    status: String,
}

/// Each row of a history answer `decode_historic` accepted, read again from its bytes.
fn raw_rows(body: &[u8]) -> Vec<HistoryRow> {
    let root = core::str::from_utf8(body).ok().and_then(json::parse);
    let top = root.as_ref().and_then(Node::members).unwrap_or_default();
    let data = json::get(top, "data")
        .and_then(Node::items)
        .unwrap_or_default();
    (data.iter().filter_map(Node::members))
        .map(|row| {
            let cid = json::get(row, "client_order_id");
            let status = json::get(row, "terminal_status").and_then(Node::str);
            HistoryRow {
                cid: cid.and_then(Node::str).map(str::to_owned),
                plain: cid.and_then(Node::plain_str).is_some(),
                status: status.unwrap_or_default().to_owned(),
            }
        })
        .collect()
}

impl QfexExec {
    /// Whether `tag` is the current opening's history timer, pending: the one firing that asks
    /// two nonces, to sign its read (decision 0174 item 4).
    pub(super) fn history_firing(&self, tag: TimerTag) -> bool {
        let armed = (self.history.as_ref()).is_some_and(|h| matches!(h.step, HistoryStep::Armed));
        armed && tag == TimerTag(HISTORY_TIMER | u64::from(self.opens))
    }

    /// Whether a trades page of the history's is in flight, asked or past its deadline: the
    /// arm is then not the connection's only request in flight (decision 0132 item 3).
    pub(super) fn history_reading(&self) -> bool {
        self.history.as_ref().is_some_and(History::reading)
    }

    /// The next opening (decision 0174 item 9): the read in flight, its trades reads, the orders
    /// it listed and the pending timer belonged to the epoch that asked; the watch, with each
    /// order's first read's time, carries over.
    pub(super) fn history_open(&mut self) {
        if let Some(history) = self.history.as_mut() {
            history.step = HistoryStep::Idle;
            history.pages = 0;
        }
    }

    /// Whether an HTTP answer's `tag` is of the history read's kind with both keys set: the
    /// answer is then judged as the history's ([`QfexExec::on_history_answer`]), and otherwise as
    /// the positions read's.
    pub(super) fn history_answer(&self, tag: HttpTag) -> bool {
        self.history.is_some() && tag.0 & KIND == HISTORY_READ
    }

    /// Decision 0174's timers with both keys set, and whether `tag` is one of them.
    ///
    /// The history timer of the current opening, while it is pending, first lets each order
    /// leave the watch that is still watched `qfex.exec.history_wait` or more past its first
    /// read by `ctx.mono` (item 7), then, while anything is watched, writes item 4's read from
    /// the oldest watched send time in whole seconds less 600 s, signed with the two nonces
    /// `ctx` holds, Normal traffic. A trades page's deadline, while that page is in flight, ends
    /// its order's read with nothing ended (item 5), and holds the opening's reads until the page
    /// comes (item 4). Any other firing of either writes nothing: none comes live, but decoder
    /// replay can give one whose context the journal lost (item 9).
    pub(super) fn on_history_timer(
        &mut self,
        tag: TimerTag,
        ctx: &EncodeCtx,
        fx: &mut Effects,
    ) -> bool {
        let (kind, opens) = (tag.0 & KIND, self.opens);
        let ours = kind == HISTORY_TIMER || kind == HISTORY_DEADLINE;
        let Some(history) = self.history.as_mut().filter(|_| ours) else {
            return false;
        };
        if kind == HISTORY_DEADLINE {
            if matches!(&history.step, HistoryStep::Trades { deadline, .. } if *deadline == tag) {
                history.step = HistoryStep::Late;
                self.counts.history_trades_failed += 1;
            }
            return true;
        }
        let current = tag == TimerTag(HISTORY_TIMER | u64::from(opens));
        if !current || !matches!(history.step, HistoryStep::Armed) {
            return true;
        }
        history.step = HistoryStep::Idle;
        // Item 7: the bound, before the codec decides whether to read.
        let wait = u64::try_from(history.keys.wait().as_nanos()).unwrap_or(u64::MAX);
        let held = history.watch.len();
        let kept = |first: MonoNs| ctx.mono.0 < first.0.saturating_add(wait);
        history.watch.retain(|w| w.first_read.is_none_or(kept));
        let left = held - history.watch.len();
        self.counts.history_expired += u64::try_from(left).unwrap_or(u64::MAX);
        let secs = |w: &Watched| w.sent.0.div_euclid(1_000_000_000);
        let Some(oldest) = history.watch.iter().map(secs).min() else {
            return true;
        };
        let start = u64::try_from(oldest - HISTORY_MARGIN_SECS).ok();
        let ask = start.and_then(|t| HistoricAsk::new(MAX_PAGE, 0).and_then(|a| a.since(t)).ok());
        let (Some(ask), Ok(headers)) = (ask, self.auth.rest_headers(ctx)) else {
            return true;
        };
        let read = account_reads::historic_orders_request(&self.rest, &ask, headers);
        fx.push(Effect::Http {
            tag: HttpTag(HISTORY_READ | u64::from(opens)),
            req: read.req,
            rpc: None,
            timeout: history.timeout,
            // Normal, never the safety reserve, which the epoch's own resync alone may use
            // (item 4; decision 0073 item 2): stated here, not taken from the probe's read.
            class: TrafficClass::Normal,
            charge: read.charge,
        });
        self.counts.history_reads += 1;
        for watched in &mut history.watch {
            watched.first_read.get_or_insert(ctx.mono);
        }
        history.step = HistoryStep::Asked;
        true
    }

    /// The answer to decision 0174's history read, with both keys set; it returns `Ok(())`
    /// whatever it holds (item 6). An answer when no read of the codec's own is in flight on its
    /// epoch is counted unasked, and nothing more. Otherwise a read that is not whole (an
    /// `HttpFailure`, a status outside 2xx, an answer `decode_historic` refuses, or 1000 rows)
    /// is counted and ends nothing; a whole one lists each watched order one row alone names,
    /// written byte for byte as `add_order` wrote its client id, `CANCELLED`, counting each one
    /// row names under another status and each two or more rows name, a row naming it with an
    /// escape among them (item 5's match on the safe side). The listed orders' trades are
    /// then read again one at a time, in the order sent (item 5), and once they end, or when
    /// none is listed, the timer is armed again.
    pub(super) fn on_history_answer(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let opens = self.opens;
        let asked = tag == HttpTag(HISTORY_READ | u64::from(opens));
        let history = (self.history.as_mut())
            .filter(|history| asked && matches!(history.step, HistoryStep::Asked));
        let Some(history) = history else {
            self.counts.history_unasked += 1;
            return Ok(());
        };
        let reread = history.keys.reread();
        let decoded = resp
            .ok()
            .map(|resp| (account_reads::decode_historic(&resp), resp.body));
        let body = match decoded {
            Some((Ok(answer), body)) if answer.rows().len() < usize::from(MAX_PAGE) => body,
            Some((Ok(_), _)) => {
                self.counts.history_full += 1;
                history.arm(opens, reread, fx);
                return Ok(());
            }
            _ => {
                self.counts.history_failed += 1;
                history.arm(opens, reread, fx);
                return Ok(());
            }
        };
        let rows = raw_rows(body);
        let mut listed = VecDeque::new();
        for watched in &history.watch {
            // Item 5's match, read on the safe side of both readings of "byte for byte": a row
            // names the order when its decoded client id is the order's, and lists it only when
            // it is the one row naming it, written as `add_order` wrote it and `CANCELLED`. A row
            // written with an escape lists nothing, and beside another row naming the order it
            // makes two (item 6).
            let wire = Some(watched.wire.as_str());
            let mut named = rows.iter().filter(|row| row.cid.as_deref() == wire);
            match (named.next(), named.next()) {
                (Some(row), None) if row.status == "CANCELLED" => {
                    if row.plain {
                        listed.push_back(watched.listed());
                    }
                }
                (Some(_), None) => self.counts.history_other_status += 1,
                (Some(_), Some(_)) => self.counts.history_repeated += 1,
                (None, _) => {}
            }
        }
        history.next(listed, opens, fx);
        Ok(())
    }

    /// A trades page while one of the history's is in flight (decision 0174 item 5), `top` a
    /// frame's top-level members naming one trades envelope: `None` otherwise. A page past its
    /// deadline is read for no order, as an unasked page is, and the timer is armed again. A
    /// page of the order being read is read as decision 0164 items 6 and 7 read one, pushing no
    /// fill: a full one asks the next; a short one ends the order with one update and leaves the
    /// watch; one those items would refuse, or that ends the epoch there, ends nothing. Either
    /// way the next listed order is read, and once none is left the timer is armed again.
    pub(super) fn on_history_page(
        &mut self,
        top: &[Member<'_>],
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Option<Result<(), DecodeError>> {
        let history = self.history.as_mut().filter(|history| history.reading())?;
        let (name, body) = trades_envelope(top)?;
        let opens = self.opens;
        let HistoryStep::Trades {
            mut order,
            rest,
            ask,
            ..
        } = std::mem::replace(&mut history.step, HistoryStep::Idle)
        else {
            // Late: its answer came, so its read has ended (item 4), and it is read for no
            // order, as decision 0132 item 5 reads an unasked page.
            history.arm(opens, history.keys.reread(), fx);
            return None;
        };
        self.counts.private_state += 1;
        let read = order
            .read
            .page((name, body, top), ask, scope, specs, None, &mut 0);
        match read {
            Ok(Some(next)) => history.ask(order, rest, next, opens, fx),
            Ok(None) => {
                history
                    .watch
                    .retain(|watched| watched.vid != order.read.vid);
                self.counts.history_ended += 1;
                sink.push(VenueMeta::NONE, ExecEvent::Order(order.end()));
                history.next(rest, opens, fx);
            }
            Err(_) => {
                self.counts.history_trades_failed += 1;
                history.next(rest, opens, fx);
            }
        }
        Some(Ok(()))
    }
}

impl QfexExec {
    /// Decision 0164 item 8, as a resync pushes `ResyncEnd`: forgets every order the codec holds
    /// but those `listed`, the orders its `get_user_orders` pages listed open, and an owing
    /// order no read of this resync began after it became owing, and clears every trade id
    /// heard since the last `ResyncEnd`. It pushes nothing and ends no order.
    fn forget(&mut self, listed: &[VenueOrderSnapshot]) {
        let keep = |order: &Placed| {
            let shown = listed.iter().any(|o| order.vid.as_ref() == Some(&o.vid));
            shown || order.owing && !order.owing_read
        };
        let held = self.placed.len() + self.ended.len();
        self.placed.retain(keep);
        self.ended.retain(keep);
        let forgotten = held - self.placed.len() - self.ended.len();
        self.counts.orders_forgotten += u64::try_from(forgotten).unwrap_or(u64::MAX);
        for order in self.placed.iter_mut().chain(&mut self.ended) {
            order.heard.clear();
        }
    }
}

impl Resync {
    /// Decision 0164 item 4, as the `get_user_orders` pages end at page size `ask`'s: the read
    /// list, every order `held` holds (those placed and not seen end, then those kept ended)
    /// with a venue id and placed on an earlier opening than `opens`, in the order sent, once
    /// per venue id, each with the trade ids heard on an earlier opening since the last
    /// `ResyncEnd`; an order with no venue id is counted and not read. Its first order's first
    /// page, `None` when it is empty.
    fn read_list(
        &mut self,
        held: [&mut Vec<Placed>; 2],
        opens: u32,
        ask: PageAsk,
        counts: &mut QfexExecCounts,
    ) -> Option<Read> {
        let mut orders: Vec<&mut Placed> = held.into_iter().flatten().collect();
        orders.sort_by_key(|order| order.seq);
        for order in orders {
            order.owing_read = false;
            let Some(vid) = order.vid.clone() else {
                counts.orders_unbound += 1;
                continue;
            };
            let earlier = (order.heard.iter())
                .filter(|(_, on)| *on != opens)
                .map(|(key, _)| key.clone());
            match self.list.iter_mut().find(|read| read.vid == vid) {
                Some(read) => read.earlier.extend(earlier),
                // None can be placed on the current opening: 0058 holds places until ResyncEnd.
                None if order.opened == opens => {}
                None => self.list.push(OrderRead {
                    vid,
                    inst: order.inst,
                    side: order.side,
                    qty: order.qty,
                    earlier: earlier.collect(),
                    rows: HashSet::new(),
                    lots: Lots::ZERO,
                }),
            }
        }
        (!self.list.is_empty()).then(|| Read::ByOrder(0, ask.first()))
    }

    /// One `get_user_orders` page answering `ask`: the next read, `None` once the reads are
    /// done.
    fn orders_page(
        &mut self,
        top: &[Member<'_>],
        ask: PageAsk,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        counts: &mut super::QfexExecCounts,
        placed: &mut Vec<Placed>,
    ) -> Result<Option<Read>, Stop> {
        let (rows, twaps) = account_reads::page_rows(top, ask.limit())?;
        // Decision 0166's fence (b): under production_supervised the start is empty, so any row
        // ends the epoch before anything of it is read.
        if self.empty_start && !(rows.is_empty() && twaps.is_empty()) {
            return Err(Stop::Fence(Fence::Listed));
        }
        let mut new = false;
        for twap in twaps {
            let id = twap
                .members()
                .and_then(|twap| json::get(twap, "twap_id"))
                .and_then(Node::str);
            if let Some(id) = id {
                new |= self.seen.insert((true, id.to_owned()));
            }
        }
        for row in rows {
            let row = row.members().ok_or("an order row")?;
            let id = json::get(row, "order_id")
                .and_then(Node::str)
                .ok_or("order_id")?;
            new |= self.seen.insert((false, id.to_owned()));
            let kind = json::get(row, "type").and_then(Node::str);
            if kind.is_some_and(|kind| STOP_KINDS.contains(&kind)) {
                continue;
            }
            let Some(order) = private::snapshot(row, scope, specs)? else {
                counts.unheld_rows += 1;
                continue;
            };
            track(placed, order.cid, Some(&order.vid), order.inst, false, None);
            match self.orders.iter_mut().find(|kept| kept.vid == order.vid) {
                Some(kept) => {
                    counts.duplicate_rows += 1;
                    *kept = order;
                }
                None => self.orders.push(order),
            }
        }
        if rows.len() + twaps.len() < usize::from(ask.limit()) {
            let Some(start) = self.start_ts else {
                return Ok(None);
            };
            let first = PageAsk::new(ask.limit(), 0).map_err(|_| Stop::Malformed)?;
            return Ok(Some(Read::Trades(start, first)));
        }
        counts.full_pages += 1;
        self.evidence.full_pages.push(ask);
        if !new {
            return Err(Stop::Paging(
                "a full QFEX get_user_orders page added no new id",
            ));
        }
        Ok(Some(Read::Orders(next(ask)?)))
    }

    /// One `get_user_trades` page answering `ask`, `page` its envelope's name and body among
    /// the frame's top-level members, `placed` the codec's orders not seen end and those it
    /// keeps ended: the next read, `None` once the reads are done.
    #[expect(
        clippy::too_many_arguments,
        reason = "the page, its read and the codec's state"
    )]
    fn trades_page(
        &mut self,
        page: (&str, &Node<'_>, &[Member<'_>]),
        start: u64,
        ask: PageAsk,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        counts: &mut super::QfexExecCounts,
        placed: [&[Placed]; 2],
    ) -> Result<Option<Read>, Stop> {
        let (name, body, top) = page;
        let rows = private::trade_rows(name, body, top)?;
        for row in rows {
            let trade = private::trade(row, scope, specs)?;
            if !self.trades.insert(trade.fill.clone()) {
                counts.duplicate_rows += 1;
                continue;
            }
            let ours = trade.at.as_ref().and_then(|at| {
                placed
                    .iter()
                    .flat_map(|orders| orders.iter())
                    .find(|order| {
                        order.inst == at.inst
                            && (trade.cid == Some(CidMatch::Ours(order.cid))
                                || order.vid.as_ref() == Some(&trade.vid))
                    })
            });
            let (Some(order), Some(at)) = (ours, trade.at) else {
                counts.unplaced_trades += 1;
                self.evidence.unplaced_trades.push(trade.fill);
                continue;
            };
            let fill = replayed(trade.fill, trade.vid, trade.cid, at, order.side);
            self.fills.push(fill);
        }
        if rows.len() < usize::from(ask.limit()) {
            return Ok(None);
        }
        Ok(Some(Read::Trades(start, next(ask)?)))
    }

    /// One page of the read list's `nth` order's trades answering `ask` (decision 0164 items 6
    /// and 7), `page` its envelope's name and body among the frame's top-level members: the next
    /// read, `None` once the last order's read ended; a fence when a row or the paging shows
    /// QFEX did not honour the read.
    fn order_trades_page(
        &mut self,
        page: (&str, &Node<'_>, &[Member<'_>]),
        nth: usize,
        ask: PageAsk,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        counts: &mut super::QfexExecCounts,
    ) -> Result<Option<Read>, Stop> {
        let replays = Some((&mut self.trades, &mut self.fills));
        let repeated = &mut counts.duplicate_rows;
        match self.list[nth].page(page, ask, scope, specs, replays, repeated)? {
            Some(next) => Ok(Some(Read::ByOrder(nth, next))),
            None => {
                let more = nth + 1 < self.list.len();
                Ok(more.then(|| Read::ByOrder(nth + 1, ask.first())))
            }
        }
    }
}

impl OrderRead {
    /// One page of its trades answering `ask` (decision 0164 items 6 and 7), `page` its
    /// envelope's name and body among the frame's top-level members: its next page, `None` once
    /// its read ended at a short page; a fence when a row or the paging shows QFEX did not honour
    /// the read. Each row it lists again is counted in `repeated`; each new one is pushed into
    /// `replays` as a replayed fill, a trade the bracket already holds once, when the resync
    /// reads it, and nowhere when the history reads it again (decision 0174 item 5).
    fn page(
        &mut self,
        page: (&str, &Node<'_>, &[Member<'_>]),
        ask: PageAsk,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        mut replays: Option<(&mut HashSet<FillId>, &mut Vec<FillEvent>)>,
        repeated: &mut u64,
    ) -> Result<Option<PageAsk>, Stop> {
        let (name, body, top) = page;
        let rows = private::trade_rows(name, body, top)?;
        let mut new = false;
        for row in rows {
            // Item 6: its order_id first; nothing else of a row of another order is decoded.
            let named = (row.members())
                .and_then(|row| json::get(row, "order_id"))
                .and_then(Node::str);
            if named != Some(self.vid.as_str()) {
                return Err(Stop::Fence(Fence::OtherOrder));
            }
            let trade = private::trade(row, scope, specs)?;
            let Some(at) = trade.at.filter(|at| at.inst == self.inst) else {
                return Err(Stop::Fence(Fence::OtherSymbol));
            };
            if !self.rows.insert(FillKey::Venue(trade.fill.clone())) {
                *repeated += 1;
                continue;
            }
            new = true;
            self.lots = (self.lots.checked_add(at.qty))
                .filter(|lots| *lots <= self.qty)
                .ok_or(Stop::Fence(Fence::Overfilled))?;
            // One trade is pushed once in a bracket, whichever orders' rows list it.
            if let Some((trades, fills)) = replays.as_mut()
                && trades.insert(trade.fill.clone())
            {
                fills.push(replayed(trade.fill, trade.vid, trade.cid, at, self.side));
            }
        }
        if rows.len() < usize::from(ask.limit()) {
            // Item 7: every trade heard live on an earlier opening is among its rows.
            if !self.earlier.iter().all(|key| self.rows.contains(key)) {
                return Err(Stop::Fence(Fence::HeardUnlisted));
            }
            return Ok(None);
        }
        if !new {
            return Err(Stop::Fence(Fence::Repeated));
        }
        Ok(Some(next_within(ask, self.qty)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(limit: u16, offset: u32) -> PageAsk {
        PageAsk::new(limit, offset).unwrap()
    }

    fn within(limit: u16, offset: u32, lots: i64) -> Option<PageAsk> {
        next_within(ask(limit, offset), Lots::new(lots).unwrap()).ok()
    }

    /// Decision 0164 item 7: an order of `q` lots read at page size `L` asks at most
    /// `floor(q / L) + 1` pages, the last at offset `floor(q / L) * L`, and no offset past
    /// `u32`'s.
    #[test]
    fn an_orders_pages_stop_past_floor_q_over_l_plus_one_and_past_u32s_offsets() {
        // Fewer lots than a page: one page alone.
        assert_eq!(within(1000, 0, 999), None);
        // Four lots at two a page: offsets 0, 2 and 4, then none.
        assert_eq!(within(2, 0, 4), Some(ask(2, 2)));
        assert_eq!(within(2, 2, 4), Some(ask(2, 4)));
        assert_eq!(within(2, 4, 4), None);
        // Five lots at two a page: still three pages, the last holding one row.
        assert_eq!(within(2, 4, 5), None);
        // A row a page: q full pages and an empty last.
        assert_eq!(within(1, 99, 100), Some(ask(1, 100)));
        assert_eq!(within(1, 100, 100), None);
        // Past u32's offsets, however many lots the order holds.
        let many = 10_000_000_000;
        assert_eq!(
            within(1000, 4_294_966_000, many),
            Some(ask(1000, 4_294_967_000))
        );
        assert_eq!(within(1000, 4_294_967_000, many), None);
        assert!(matches!(
            next_within(ask(1000, 4_294_967_000), Lots::new(many).unwrap()),
            Err(Stop::Fence(Fence::PastBound))
        ));
    }

    /// Decision 0164 item 2: a live fill is credited to a held order only by a venue id both
    /// name, so a fill naming none credits no order no reply bound, and none it names credits
    /// one bound to another. Every QFEX `fill_response` names one today (`private::fill`).
    #[test]
    fn a_fill_credits_only_an_order_bound_to_the_venue_id_it_names() {
        let caps = crate::caps::caps();
        let vid = |wire: &str| {
            fbc_core::dispatch_market_data(&caps, |scope| scope.venue_order_id(wire)).unwrap()
        };
        let (a, b) = (
            vid("0000000a-0000-4000-8000-00000000000a"),
            vid("0000000b-0000-4000-8000-00000000000b"),
        );
        assert!(names(Some(&a), Some(&a)));
        assert!(!names(Some(&a), Some(&b)));
        assert!(!names(None, Some(&a)));
        assert!(!names(Some(&a), None));
        assert!(!names(None, None));
    }
}
